const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const crypto = require('crypto');
const path = require('path');
const fs = require('fs');
const { Pool } = require('pg');
const { S3Client, PutObjectCommand } = require('@aws-sdk/client-s3');

const app = express();
app.use(express.json({ limit: '100mb' }));
app.use(express.static(path.join(__dirname, 'public')));

const uploadsDir = path.join(__dirname, 'public', 'uploads');
const dataDir = path.join(__dirname, 'data');
const storeFile = path.join(dataDir, 'store.json');
if (!fs.existsSync(uploadsDir)) fs.mkdirSync(uploadsDir, { recursive: true });
if (!fs.existsSync(dataDir)) fs.mkdirSync(dataDir, { recursive: true });
const store = { rooms: [], templates: {} };
const pool = process.env.DATABASE_URL ? new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
  max: 5,
  connectionTimeoutMillis: 15000,
  idleTimeoutMillis: 30000
}) : null;
const r2Configured = Boolean(process.env.R2_ENDPOINT && process.env.R2_ACCESS_KEY_ID && process.env.R2_SECRET_ACCESS_KEY && process.env.R2_BUCKET && process.env.R2_PUBLIC_URL);
const r2 = r2Configured ? new S3Client({
  region: 'auto', endpoint: process.env.R2_ENDPOINT,
  credentials: { accessKeyId: process.env.R2_ACCESS_KEY_ID, secretAccessKey: process.env.R2_SECRET_ACCESS_KEY }
}) : null;
if (!pool) console.warn('DATABASE_URL is not set: persistent database is DISABLED.');
if (!r2) console.warn('Cloudflare R2 is not fully configured: uploads will use the temporary local disk.');
app.use('/uploads', express.static(uploadsDir));

/* ===== Загрузка медиа ===== */
app.post('/upload', async (req, res) => {
  try {
    const { filename, mime, data } = req.body || {};
    if (!data || typeof data !== 'string') return res.status(400).json({ error: 'no data' });
    const cleanMime = String(mime || '').toLowerCase().split(';')[0].trim();
    const isImage = ['image/jpeg','image/png','image/webp','image/gif'].includes(cleanMime);
    // iPhone often supplies audio as a video container (video/quicktime or video/mp4).
    // Keep the original container; browsers can play its audio track through <audio>.
    const videoAudioMimes = ['video/mp4','video/quicktime','video/x-m4v','video/webm','video/3gpp','video/3gpp2'];
    const isAudio = cleanMime.startsWith('audio/');
    const isVideoContainer = videoAudioMimes.includes(cleanMime);
    if (!isImage && !isAudio && !isVideoContainer) return res.status(415).json({ error: 'unsupported media type: ' + (cleanMime || 'unknown') });
    const buf = Buffer.from(data, 'base64');
    const maxBytes = isImage ? 8 * 1024 * 1024 : 60 * 1024 * 1024;
    if (!buf.length || buf.length > maxBytes) return res.status(413).json({ error: 'Файл пустой или больше лимита 60 МБ' });
    const extMap = { 'image/jpeg':'.jpg', 'image/png':'.png', 'image/webp':'.webp', 'image/gif':'.gif', 'audio/mpeg':'.mp3', 'audio/mp4':'.m4a', 'audio/aac':'.aac', 'audio/ogg':'.ogg', 'audio/wav':'.wav', 'audio/x-wav':'.wav', 'audio/webm':'.webm', 'video/mp4':'.mp4', 'video/quicktime':'.mov', 'video/x-m4v':'.m4v', 'video/webm':'.webm', 'video/3gpp':'.3gp', 'video/3gpp2':'.3g2' };
    const ext = extMap[cleanMime] || (isAudio ? '.audio' : (isVideoContainer ? '.media' : '.img'));
    const name = uid() + ext;
    if (pool && !r2) return res.status(503).json({ error: 'Постоянное хранилище медиа не настроено. Добавьте переменные Cloudflare R2 в Render.' });
    if (r2) {
      const key = 'uploads/' + name;
      await r2.send(new PutObjectCommand({ Bucket: process.env.R2_BUCKET, Key: key, Body: buf,
        ContentType: cleanMime || 'application/octet-stream', CacheControl: 'public, max-age=31536000, immutable' }));
      const publicBase = process.env.R2_PUBLIC_URL.replace(/\/+$/, '');
      res.json({ url: publicBase + '/' + key.split('/').map(encodeURIComponent).join('/') });
    } else {
      fs.writeFileSync(path.join(uploadsDir, name), buf, { flag:'wx' });
      res.json({ url: '/uploads/' + name });
    }
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const rooms = new Map();
let buzzSeq = 0;
let persistQueue = Promise.resolve();
function makeStoreSnapshot() {
  return { rooms: [...rooms.values()].map(r => ({
    id:r.id, adminId:r.adminId, adminToken:r.adminToken, phase:r.phase, teams:r.teams, categories:r.categories,
    usedQuestions:[...r.usedQuestions], players:[...r.players.values()].map(p => ({...p, connected:false})),
    currentQuestion:r.currentQuestion, qPhase:r.qPhase, buzzes:r.buzzes, buzzWinner:r.buzzWinner,
    lockedTeams:[...r.lockedTeams], answerShown:r.answerShown
  })), templates: store.templates || {} };
}
function persistStore() {
  if (!pool) return Promise.resolve(false);
  const payload = makeStoreSnapshot();
  const write = persistQueue.then(() => pool.query(
    `INSERT INTO app_state (id, payload, updated_at) VALUES (1, $1::jsonb, NOW())
     ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload, updated_at = NOW()`,
    [JSON.stringify(payload)]
  )).then(() => true);
  persistQueue = write.catch(err => { console.error('PostgreSQL persistence failed:', err.message); return false; });
  return write.catch(err => { console.error('PostgreSQL persistence failed:', err.message); return false; });
}
function restoreRooms() {
  for (const r of (store.rooms || [])) {
    if (!r || !r.id || !r.adminToken) continue;
    const room = { ...r, usedQuestions:new Set(r.usedQuestions || []), players:new Map((r.players || []).map(p => [p.id, {...p, connected:false}])), clients:new Set(), lockedTeams:new Set(r.lockedTeams || []) };
    rooms.set(room.id, room);
  }
}
async function initializePersistence() {
  if (!pool) throw new Error('DATABASE_URL не задан. Настройте PostgreSQL в Render перед запуском.');
  await pool.query(`CREATE TABLE IF NOT EXISTS app_state (
    id INTEGER PRIMARY KEY CHECK (id = 1), payload JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
  const result = await pool.query('SELECT payload FROM app_state WHERE id = 1');
  if (result.rows.length) {
    const payload = result.rows[0].payload || {};
    store.rooms = Array.isArray(payload.rooms) ? payload.rooms : [];
    store.templates = payload.templates && typeof payload.templates === 'object' ? payload.templates : {};
    console.log(`Loaded persistent state from PostgreSQL: ${store.rooms.length} rooms, ${Object.keys(store.templates).length} templates.`);
  } else {
    try { if (fs.existsSync(storeFile)) Object.assign(store, JSON.parse(fs.readFileSync(storeFile, 'utf8'))); }
    catch (e) { console.error('Could not import local store.json:', e.message); }
    await pool.query('INSERT INTO app_state (id, payload, updated_at) VALUES (1, $1::jsonb, NOW()) ON CONFLICT (id) DO NOTHING',
      [JSON.stringify({ rooms: store.rooms || [], templates: store.templates || {} })]);
    console.log('Initialized PostgreSQL state (imported local store.json if available).');
  }
  restoreRooms();
}

const uid = () => crypto.randomBytes(6).toString('hex');
const roomCode = () => crypto.randomBytes(3).toString('hex').toUpperCase();

function defaultTeams() {
  return [
    { name: '🐺 Волки', score: 0 },
    { name: '🐻 Медведи', score: 0 },
    { name: '🦊 Лисы', score: 0 }
  ];
}

function defaults() {
  return [
    { id: uid(), name: '🎄 Новый год', questions: [
      { id: uid(), value: 100, q: 'Какого числа в России официально встречают Новый год?', a: 'В ночь с 31 декабря на 1 января' },
      { id: uid(), value: 200, q: 'Как зовут главного зимнего волшебника в России?', a: 'Дед Мороз' },
      { id: uid(), value: 300, q: 'Как зовут внучку Деда Мороза?', a: 'Снегурочка' },
      { id: uid(), value: 400, q: 'По какой башне Московского Кремля встречают Новый год?', a: 'По Спасской башне' },
      { id: uid(), value: 500, q: 'Какой правитель ввёл в России празднование Нового года 1 января?', a: 'Пётр I (указ 1699 года)' }
    ]},
    { id: uid(), name: '❄️ Зимние загадки', questions: [
      { id: uid(), value: 100, q: 'Белая морковка зимой растёт.', a: 'Сосулька' },
      { id: uid(), value: 200, q: 'С неба падают зимой и кружатся над землёй лёгкие пушинки, белые…', a: 'Снежинки' },
      { id: uid(), value: 300, q: 'Два серебряных коня по льду возят меня.', a: 'Коньки' },
      { id: uid(), value: 400, q: 'Всё лето стояли, зимы ожидали. Дождались поры — помчались с горы.', a: 'Санки' },
      { id: uid(), value: 500, q: 'Зимой греет, весной тлеет, летом умирает, осенью оживает.', a: 'Снег' }
    ]},
    { id: uid(), name: '🎬 Кино и мультфильмы', questions: [
      { id: uid(), value: 100, q: 'Как звали мальчика, который остался один дома?', a: 'Кевин' },
      { id: uid(), value: 200, q: 'Как называется мультфильм о девочке Эльзе и её ледяной магии?', a: '«Холодное сердце»' },
      { id: uid(), value: 300, q: 'Какой герой не любит Рождество и крадёт его у жителей Ктотогорска?', a: 'Гринч' },
      { id: uid(), value: 400, q: 'Как зовут главного героя фильма «Ирония судьбы, или С лёгким паром!»?', a: 'Женя Лукашин' },
      { id: uid(), value: 500, q: 'Из какого фильма фраза: «Какая гадость эта ваша заливная рыба!»?', a: '«Ирония судьбы, или С лёгким паром!»' }
    ]},
    { id: uid(), name: '🌍 История и география', questions: [
      { id: uid(), value: 100, q: 'В какой стране появилась традиция украшать ёлку на Рождество?', a: 'В Германии' },
      { id: uid(), value: 200, q: 'Какой город считается резиденцией Деда Мороза в России?', a: 'Великий Устюг' },
      { id: uid(), value: 300, q: 'В какой стране на Новый год съедают 12 виноградин под бой часов?', a: 'В Испании' },
      { id: uid(), value: 400, q: 'В какой стране Новый год встречают раньше всех на планете?', a: 'В Новой Зеландии' },
      { id: uid(), value: 500, q: 'В какой стране в новогоднюю ночь выбрасывают старую мебель из окон?', a: 'В Италии' }
    ]},
    { id: uid(), name: '🧠 Логика и смекалка', questions: [
      { id: uid(), value: 100, q: 'Сколько месяцев в году имеют 28 дней?', a: 'Все 12' },
      { id: uid(), value: 200, q: 'Что можно увидеть с закрытыми глазами?', a: 'Сон' },
      { id: uid(), value: 300, q: 'Что идёт вверх, но никогда не опускается?', a: 'Возраст' },
      { id: uid(), value: 400, q: 'У отца Мэри пять дочерей: Чача, Чече, Чичи, Чочо. Как зовут пятую?', a: 'Мэри' },
      { id: uid(), value: 500, q: 'Чем больше из неё берёшь, тем больше она становится. Что это?', a: 'Яма' }
    ]}
  ];
}

function newRoom(adminId, adminToken, opts = {}) {
  return {
    id: opts.id || roomCode(),
    adminId,
    adminToken,
    phase: 'lobby',
    teams: (Array.isArray(opts.teams) && opts.teams.length >= 1 && opts.teams.length <= 12)
      ? opts.teams.map(t => ({ name: String((t && t.name) || 'Команда').slice(0, 24), score: (t && typeof t.score === 'number') ? t.score : 0 }))
      : defaultTeams(),
    categories: (Array.isArray(opts.categories) && opts.categories.length) ? opts.categories : defaults(),
    usedQuestions: new Set(),
    players: new Map(),
    clients: new Set(),
    currentQuestion: null,
    qPhase: null,
    buzzes: [],
    buzzWinner: null,
    lockedTeams: new Set(),
    answerShown: false
  };
}

function stateFor(room, isAdmin = false) {
  const categories = isAdmin ? room.categories : room.categories.map(c => ({ ...c, questions: c.questions.map(q => { const { a, answerMediaUrl, answerMediaType, ...safe } = q; if (safe.mediaType === 'audio') delete safe.mediaUrl; return safe; }) }));
  let currentQuestion = room.currentQuestion ? { ...room.currentQuestion } : null;
  if (currentQuestion && !isAdmin && !room.answerShown) { delete currentQuestion.a; delete currentQuestion.answerMediaUrl; delete currentQuestion.answerMediaType; }
  if (currentQuestion && !isAdmin && currentQuestion.mediaType === 'audio') delete currentQuestion.mediaUrl;
  return {
    id: room.id, phase: room.phase, teams: room.teams, categories,
    usedQuestions: [...room.usedQuestions], players: [...room.players.values()],
    currentQuestion, qPhase: room.qPhase, buzzes: room.buzzes, buzzWinner: room.buzzWinner,
    lockedTeams: [...room.lockedTeams], answerShown: room.answerShown
  };
}
function sendState(ws, room) { send(ws, { type: 'state', state: stateFor(room, !!ws.isAdmin) }); }
function broadcast(room, msg) {
  if (msg && msg.type === 'state') {
    persistStore();
    for (const ws of room.clients) if (ws.readyState === 1) sendState(ws, room);
    return;
  }
  const data = JSON.stringify(msg);
  for (const ws of room.clients) if (ws.readyState === 1) ws.send(data);
}
function send(ws, msg) { if (ws.readyState === 1) ws.send(JSON.stringify(msg)); }
function findQuestion(room, catId, qId) {
  const cat = room.categories.find(c => c.id === catId);
  return cat && cat.questions.find(q => q.id === qId);
}

function updatePlayerConnection(room, playerId) {
  if (!room || !playerId) return;
  // A Mini App can reconnect before its previous socket's close event fires.
  // Keep the player online while any live socket for the same player remains.
  const hasLiveSocket = [...room.clients].some(client =>
    client !== null && client.readyState === 1 && !client.isAdmin && client.playerId === playerId && client.roomId === room.id
  );
  const player = room.players.get(playerId);
  if (player) player.connected = hasLiveSocket;
}

wss.on('connection', (ws) => {
  ws.roomId = null; ws.playerId = null; ws.isAdmin = false;

  ws.on('message', async (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.type === 'create-room') {
      const adminToken = uid();
      const room = newRoom(m.playerId, adminToken);
      rooms.set(room.id, room);
      ws.roomId = room.id; ws.playerId = m.playerId; ws.isAdmin = true;
      room.clients.add(ws);
      send(ws, { type: 'room-created', roomId: room.id, adminToken });
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'rejoin-admin') {
      let room = m.roomId ? rooms.get(m.roomId) : null;
      if (!room) {
        const token = m.adminToken || uid();
        room = newRoom(m.playerId || 'admin', token, {
          id: m.roomId || roomCode(),
          categories: m.categories,
          teams: m.teams
        });
        rooms.set(room.id, room);
      } else if (room.adminToken !== m.adminToken) {
        send(ws, { type: 'error', message: 'Не удалось восстановить права ведущего' });
        return;
      }
      ws.roomId = room.id; ws.playerId = room.adminId; ws.isAdmin = true;
      room.clients.add(ws);
      send(ws, { type: 'room-created', roomId: room.id, adminToken: room.adminToken });
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'check-room') {
      const room = rooms.get(String(m.roomId || '').toUpperCase());
      if (!room) { send(ws, { type: 'error', message: 'Комната не найдена' }); return; }
      send(ws, { type: 'room-preview', state: stateFor(room, false) });
      return;
    }

    if (m.type === 'leave-room') {
      const room = ws.roomId ? rooms.get(ws.roomId) : null;
      if (room) {
        room.clients.delete(ws);
        if (!ws.isAdmin && ws.playerId && room.players.has(ws.playerId)) {
          updatePlayerConnection(room, ws.playerId);
        }
        persistStore();
        broadcast(room, { type: 'state' });
      }
      ws.roomId = null; ws.playerId = null; ws.isAdmin = false;
      send(ws, { type: 'left-room' });
      return;
    }

    if (m.type === 'join-room') {
      const room = rooms.get(m.roomId);
      if (!room) { send(ws, { type: 'error', message: 'Комната не найдена' }); return; }
      ws.roomId = room.id; ws.playerId = m.playerId; ws.isAdmin = false;
      room.clients.add(ws);

      const existing = room.players.get(m.playerId);
      if (existing) {
        existing.connected = true;
        if (m.name) existing.name = m.name;
        if (typeof m.teamIndex === 'number' && m.teamIndex >= 0 && m.teamIndex < room.teams.length) existing.teamIndex = m.teamIndex;
      } else {
        room.players.set(m.playerId, {
          id: m.playerId,
          name: m.name || 'Гость',
          teamIndex: (typeof m.teamIndex === 'number' && m.teamIndex >= 0 && m.teamIndex < room.teams.length) ? m.teamIndex : 0,
          connected: true
        });
      }
      send(ws, { type: 'joined', roomId: room.id });
      broadcast(room, { type: 'state' });
      return;
    }

    const room = rooms.get(ws.roomId);
    if (!room) return;

    if (m.type === 'template-list' && ws.isAdmin) {
      const list = Object.entries(store.templates || {}).filter(([, t]) => t.ownerId === room.adminId || t.ownerToken === room.adminToken).map(([id, t]) => ({ id, name:t.name, updatedAt:t.updatedAt, categoryCount:(t.categories || []).length }));
      send(ws, { type:'template-list', templates:list });
      return;
    }
    if (m.type === 'template-save' && ws.isAdmin) {
      const name = String(m.name || '').trim().slice(0, 80);
      if (!name || !Array.isArray(m.categories) || !m.categories.length) { send(ws, {type:'error', message:'Укажите название и добавьте хотя бы одну категорию'}); return; }
      const id = m.templateId && store.templates[m.templateId] && store.templates[m.templateId].ownerToken === room.adminToken ? m.templateId : uid();
      store.templates[id] = { id, ownerId:room.adminId, ownerToken:room.adminToken, name, categories:m.categories, teams: Array.isArray(m.teams) ? m.teams : room.teams, updatedAt:new Date().toISOString() };
      const saved = await persistStore();
      if (!saved) { send(ws, { type:'error', message:'Не удалось сохранить шаблон в базе. Проверьте подключение PostgreSQL в Render и попробуйте ещё раз.' }); return; }
      send(ws, { type:'template-saved', templateId:id, name });
      const list = Object.entries(store.templates).filter(([, t]) => t.ownerId === room.adminId || t.ownerToken === room.adminToken).map(([tid, t]) => ({ id:tid, name:t.name, updatedAt:t.updatedAt, categoryCount:(t.categories || []).length }));
      send(ws, { type:'template-list', templates:list });
      return;
    }
    if (m.type === 'template-load' && ws.isAdmin) {
      const t = store.templates[m.templateId];
      if (!t || (t.ownerId !== room.adminId && t.ownerToken !== room.adminToken)) { send(ws, {type:'error', message:'Шаблон не найден'}); return; }
      room.categories = JSON.parse(JSON.stringify(t.categories || []));
      if (Array.isArray(t.teams) && t.teams.length >= 1 && t.teams.length <= 12) { room.teams = t.teams.map(x => ({name:String(x.name || 'Команда').slice(0,24), score:0})); for (const p of room.players.values()) if (p.teamIndex >= room.teams.length) p.teamIndex = 0; }
      broadcast(room, {type:'state'});
      send(ws, {type:'template-loaded', name:t.name});
      return;
    }
    if (m.type === 'template-delete' && ws.isAdmin) {
      const t = store.templates[m.templateId];
      if (t && (t.ownerId === room.adminId || t.ownerToken === room.adminToken)) { delete store.templates[m.templateId]; persistStore(); }
      const list = Object.entries(store.templates).filter(([, t]) => t.ownerId === room.adminId || t.ownerToken === room.adminToken).map(([id, t]) => ({ id, name:t.name, updatedAt:t.updatedAt, categoryCount:(t.categories || []).length }));
      send(ws, {type:'template-list', templates:list});
      return;
    }

    if (m.type === 'update-config' && ws.isAdmin) {
      if (Array.isArray(m.teams) && m.teams.length >= 1 && m.teams.length <= 12) {
        room.teams = m.teams.map((t, i) => ({
          name: String((t && t.name) || ('Команда ' + (i + 1))).trim().slice(0, 24) || ('Команда ' + (i + 1)),
          score: Number.isFinite(Number(t && t.score)) ? Number(t.score) : 0
        }));
        for (const p of room.players.values()) {
          if (!Number.isInteger(p.teamIndex) || p.teamIndex < 0 || p.teamIndex >= room.teams.length) p.teamIndex = 0;
        }
        room.lockedTeams = new Set([...room.lockedTeams].filter(i => i >= 0 && i < room.teams.length));
      }
      if (Array.isArray(m.categories)) room.categories = m.categories;
      persistStore();
      for (const client of room.clients) if (client !== ws && client.readyState === 1) sendState(client, room);
      return;
    }

    if (m.type === 'assign-team' && ws.isAdmin) {
      const p = room.players.get(m.playerId);
      if (p && typeof m.teamIndex === 'number' && m.teamIndex >= 0 && m.teamIndex < room.teams.length) {
        p.teamIndex = m.teamIndex;
        broadcast(room, { type: 'state' });
      }
      return;
    }
    if (m.type === 'remove-team' && ws.isAdmin) {
      const index = Number(m.teamIndex);
      if (!Number.isInteger(index) || index < 0 || index >= room.teams.length || room.teams.length <= 1) return;
      room.teams.splice(index, 1);
      for (const p of room.players.values()) {
        if (p.teamIndex === index) p.teamIndex = 0;
        else if (p.teamIndex > index) p.teamIndex -= 1;
      }
      room.buzzes = room.buzzes.filter(b => b.teamIndex !== index).map(b => ({ ...b, teamIndex: b.teamIndex > index ? b.teamIndex - 1 : b.teamIndex }));
      if (room.buzzWinner) {
        if (room.buzzWinner.teamIndex === index) room.buzzWinner = null;
        else if (room.buzzWinner.teamIndex > index) room.buzzWinner.teamIndex -= 1;
      }
      room.lockedTeams = new Set([...room.lockedTeams].filter(i => i !== index).map(i => i > index ? i - 1 : i));
      persistStore();
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'start-game' && ws.isAdmin) {
      room.phase = 'board';
      room.usedQuestions = new Set();
      room.teams.forEach(t => t.score = 0);
      room.currentQuestion = null; room.qPhase = null;
      room.buzzes = []; room.buzzWinner = null;
      room.lockedTeams = new Set(); room.answerShown = false;
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'back-to-lobby' && ws.isAdmin) {
      room.phase = 'lobby';
      room.usedQuestions = new Set();
      room.currentQuestion = null; room.qPhase = null;
      room.buzzes = []; room.buzzWinner = null;
      room.lockedTeams = new Set(); room.answerShown = false;
      room.teams.forEach(t => t.score = 0);
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'open-question' && ws.isAdmin) {
      const key = m.catId + '-' + m.qId;
      if (room.usedQuestions.has(key)) return;
      const q = findQuestion(room, m.catId, m.qId);
      if (!q) return;
      const cat = room.categories.find(c => c.id === m.catId);
      room.currentQuestion = {
        catId: m.catId, qId: m.qId,
        value: q.value, q: q.q, a: q.a,
        mediaUrl: q.mediaUrl || '',
        mediaType: q.mediaType || '',
        answerMediaUrl: q.answerMediaUrl || '',
        answerMediaType: q.answerMediaType || '',
        catName: cat.name
      };
      room.qPhase = 'question';
      room.buzzes = []; room.buzzWinner = null;
      room.lockedTeams = new Set(); room.answerShown = false;
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'buzz' && !ws.isAdmin) {
      if (room.qPhase !== 'question') return;
      const player = room.players.get(ws.playerId);
      if (!player) return;
      if (room.lockedTeams.has(player.teamIndex)) return;
      if (room.buzzes.some(b => b.playerId === ws.playerId)) return;

      const now = Date.now();
      const newBuzz = {
        playerId: ws.playerId, teamIndex: player.teamIndex,
        name: player.name, timestamp: now, seq: ++buzzSeq
      };
      room.buzzes.push(newBuzz);
      room.buzzes.sort((a, b) => a.timestamp - b.timestamp || a.seq - b.seq);
      for (const client of room.clients) if (client.isAdmin && client.readyState === 1) send(client, { type:'ready-signal', playerName:player.name });
      // После неверного ответа buzzWinner сбрасывается, но история нажатий остаётся.
      // Победителем должен стать новый игрок, а не первый из истории предыдущей попытки.
      if (!room.buzzWinner) {
        room.buzzWinner = newBuzz;
        room.qPhase = 'buzzed';
      }
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'verdict' && ws.isAdmin) {
      if (!room.buzzWinner || !room.currentQuestion) return;
      const teamIdx = Number(room.buzzWinner.teamIndex);
      const points = Math.max(0, Number(room.currentQuestion.value) || 0);
      if (!room.teams[teamIdx]) return;
      if (m.correct) {
        room.teams[teamIdx].score = (Number(room.teams[teamIdx].score) || 0) + points;
        room.usedQuestions.add(room.currentQuestion.catId + '-' + room.currentQuestion.qId);
        room.qPhase = 'answered';
        room.answerShown = true;
      } else {
        room.teams[teamIdx].score = (Number(room.teams[teamIdx].score) || 0) - points;
        room.lockedTeams.add(teamIdx);
        room.buzzWinner = null;
        if (room.lockedTeams.size >= room.teams.length) {
          room.usedQuestions.add(room.currentQuestion.catId + '-' + room.currentQuestion.qId);
          room.qPhase = 'answered';
          room.answerShown = true;
        } else {
          room.qPhase = 'question';
        }
      }
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'reveal-answer' && ws.isAdmin) {
      if (room.currentQuestion) room.usedQuestions.add(room.currentQuestion.catId + '-' + room.currentQuestion.qId);
      room.answerShown = true;
      room.qPhase = 'answered';
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'close-question' && ws.isAdmin) {
      room.currentQuestion = null; room.qPhase = null;
      room.buzzes = []; room.buzzWinner = null;
      room.lockedTeams = new Set(); room.answerShown = false;
      const total = room.categories.reduce((s, c) => s + c.questions.length, 0);
      if (room.usedQuestions.size >= total) room.phase = 'finished';
      broadcast(room, { type: 'state' });
      return;
    }

    if (m.type === 'adjust-score' && ws.isAdmin) {
      const t = room.teams[m.teamIndex];
      if (t) t.score += m.delta;
      broadcast(room, { type: 'state' });
      return;
    }
  });

  ws.on('close', () => {
    const room = rooms.get(ws.roomId);
    if (!room) return;
    room.clients.delete(ws);
    if (!ws.isAdmin && ws.playerId) {
      const p = room.players.get(ws.playerId);
      if (p) updatePlayerConnection(room, ws.playerId);
      broadcast(room, { type: 'state' });
    }
  });
});

async function shutdown(signal) {
  console.log(`${signal} received; saving state before shutdown...`);
  await persistStore();
  try { if (pool) await pool.end(); } catch (e) { console.error('PostgreSQL shutdown error:', e.message); }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 8000).unref();
}
process.on('SIGTERM', () => { shutdown('SIGTERM').catch(err => { console.error(err); process.exit(1); }); });
process.on('SIGINT', () => { shutdown('SIGINT').catch(err => { console.error(err); process.exit(1); }); });
const PORT = process.env.PORT || 3000;
initializePersistence().then(() => {
  server.listen(PORT, () => console.log('🎄 Server on port ' + PORT + ' — PostgreSQL persistence enabled.'));
}).catch(err => { console.error('FATAL: could not initialize persistent storage:', err.message); process.exit(1); });