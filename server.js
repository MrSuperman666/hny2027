const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const crypto = require('crypto');
const path = require('path');
const fs = require('fs');

const app = express();
app.use(express.json({ limit: '40mb' }));
app.use(express.static(path.join(__dirname, 'public')));

const uploadsDir = path.join(__dirname, 'public', 'uploads');
if (!fs.existsSync(uploadsDir)) fs.mkdirSync(uploadsDir, { recursive: true });
app.use('/uploads', express.static(uploadsDir));

const uid = () => crypto.randomBytes(6).toString('hex');
const roomCode = () => crypto.randomBytes(3).toString('hex').toUpperCase();

/* ===== Загрузка медиа ===== */
app.post('/upload', (req, res) => {
  try {
    const { filename, mime, data } = req.body || {};
    if (!data) return res.status(400).json({ error: 'no data' });
    const buf = Buffer.from(data, 'base64');
    let ext = path.extname(filename || '');
    if (!ext || ext.length > 8) {
      ext = mime && mime.startsWith('image/') ? '.jpg'
          : mime && mime.startsWith('audio/') ? '.mp3' : '.bin';
    }
    ext = ext.replace(/[^a-zA-Z0-9.]/g, '').toLowerCase();
    const name = uid() + ext;
    fs.writeFileSync(path.join(uploadsDir, name), buf);
    res.json({ url: '/uploads/' + name });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const rooms = new Map();
let buzzSeq = 0;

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
  let teams;
  if (Array.isArray(opts.teams) && opts.teams.length) {
    teams = opts.teams.map((t, i) => ({
      name: (t && t.name) ? String(t.name) : ('Команда ' + (i + 1)),
      score: (t && typeof t.score === 'number') ? t.score : 0
    }));
  } else {
    teams = defaultTeams();
  }
  return {
    id: opts.id || roomCode(),
    adminId,
    adminToken,
    phase: 'lobby',
    teams,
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

function stateFor(room) {
  return {
    id: room.id,
    phase: room.phase,
    teams: room.teams,
    categories: room.categories,
    usedQuestions: [...room.usedQuestions],
    players: [...room.players.values()],
    currentQuestion: room.currentQuestion,
    qPhase: room.qPhase,
    buzzes: room.buzzes,
    buzzWinner: room.buzzWinner,
    lockedTeams: [...room.lockedTeams],
    answerShown: room.answerShown
  };
}

function broadcast(room, msg) {
  const data = JSON.stringify(msg);
  for (const ws of room.clients) if (ws.readyState === 1) ws.send(data);
}
function send(ws, msg) { if (ws.readyState === 1) ws.send(JSON.stringify(msg)); }
function findQuestion(room, catId, qId) {
  const cat = room.categories.find(c => c.id === catId);
  return cat && cat.questions.find(q => q.id === qId);
}

wss.on('connection', (ws) => {
  ws.roomId = null; ws.playerId = null; ws.isAdmin = false;

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.type === 'create-room') {
      const adminToken = uid();
      const room = newRoom(m.playerId, adminToken);
      rooms.set(room.id, room);
      ws.roomId = room.id; ws.playerId = m.playerId; ws.isAdmin = true;
      room.clients.add(ws);
      send(ws, { type: 'room-created', roomId: room.id, adminToken });
      broadcast(room, { type: 'state', state: stateFor(room) });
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
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'peek-room') {
      const room = rooms.get(m.roomId);
      if (!room) { send(ws, { type: 'error', message: 'Комната не найдена' }); return; }
      send(ws, { type: 'peek-state', state: stateFor(room) });
      return;
    }

    if (m.type === 'join-room') {
      const room = rooms.get(m.roomId);
      if (!room) { send(ws, { type: 'error', message: 'Комната не найдена' }); return; }
      ws.roomId = room.id; ws.playerId = m.playerId; ws.isAdmin = false;
      room.clients.add(ws);

      let ti = typeof m.teamIndex === 'number' ? m.teamIndex : 0;
      if (ti < 0 || ti >= room.teams.length) ti = 0;

      const existing = room.players.get(m.playerId);
      if (existing) {
        existing.connected = true;
        if (m.name) existing.name = m.name;
        existing.teamIndex = (typeof m.teamIndex === 'number' && m.teamIndex >= 0 && m.teamIndex < room.teams.length)
          ? m.teamIndex : existing.teamIndex;
        if (typeof existing.teamIndex !== 'number' || existing.teamIndex < 0 || existing.teamIndex >= room.teams.length) existing.teamIndex = 0;
      } else {
        room.players.set(m.playerId, {
          id: m.playerId,
          name: m.name || 'Гость',
          teamIndex: ti,
          connected: true
        });
      }
      send(ws, { type: 'joined', roomId: room.id });
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    const room = rooms.get(ws.roomId);
    if (!room) return;

    if (m.type === 'leave-room') {
      room.clients.delete(ws);
      if (ws.isAdmin) {
        rooms.delete(room.id);
        const data = JSON.stringify({ type: 'room-closed', message: 'Ведущий закрыл комнату' });
        for (const client of room.clients) {
          if (client.readyState === 1) client.send(data);
          client.roomId = null;
        }
        room.clients.clear();
      } else if (ws.playerId) {
        room.players.delete(ws.playerId);
        room.buzzes = room.buzzes.filter(b => b.playerId !== ws.playerId);
        if (room.buzzWinner && room.buzzWinner.playerId === ws.playerId) {
          room.buzzWinner = room.buzzes.length ? room.buzzes[0] : null;
          room.qPhase = room.buzzWinner ? 'buzzed' : 'question';
        }
        broadcast(room, { type: 'state', state: stateFor(room) });
      }
      ws.roomId = null;
      ws.playerId = null;
      ws.isAdmin = false;
      return;
    }

    if (m.type === 'update-config' && ws.isAdmin) {
      if (Array.isArray(m.categories)) room.categories = m.categories;
      if (Array.isArray(m.teams) && m.teams.length) {
        room.teams = m.teams.map((t, i) => ({
          name: (t && t.name) ? String(t.name) : ('Команда ' + (i + 1)),
          score: (t && typeof t.score === 'number') ? t.score : 0
        }));
        for (const p of room.players.values()) {
          if (typeof p.teamIndex !== 'number' || p.teamIndex < 0 || p.teamIndex >= room.teams.length) p.teamIndex = 0;
        }
      }
      const data = JSON.stringify({ type: 'state', state: stateFor(room) });
      for (const client of room.clients) {
        if (client !== ws && client.readyState === 1) client.send(data);
      }
      return;
    }

    if (m.type === 'add-team' && ws.isAdmin) {
      if (room.teams.length >= 8) { send(ws, { type: 'error', message: 'Максимум 8 команд' }); return; }
      room.teams.push({ name: 'Команда ' + (room.teams.length + 1), score: 0 });
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'remove-team' && ws.isAdmin) {
      if (room.teams.length <= 1) { send(ws, { type: 'error', message: 'Должна остаться хотя бы одна команда' }); return; }
      const idx = m.teamIndex;
      if (typeof idx !== 'number' || idx < 0 || idx >= room.teams.length) return;
      room.teams.splice(idx, 1);
      for (const p of room.players.values()) {
        if (p.teamIndex === idx) p.teamIndex = 0;
        else if (p.teamIndex > idx) p.teamIndex -= 1;
      }
      const newLocked = new Set();
      for (const t of room.lockedTeams) {
        if (t === idx) newLocked.add(0);
        else if (t > idx) newLocked.add(t - 1);
        else newLocked.add(t);
      }
      room.lockedTeams = newLocked;
      room.buzzes.forEach(b => {
        if (b.teamIndex === idx) b.teamIndex = 0;
        else if (b.teamIndex > idx) b.teamIndex -= 1;
      });
      if (room.buzzWinner) {
        if (room.buzzWinner.teamIndex === idx) room.buzzWinner.teamIndex = 0;
        else if (room.buzzWinner.teamIndex > idx) room.buzzWinner.teamIndex -= 1;
      }
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'assign-team' && ws.isAdmin) {
      const p = room.players.get(m.playerId);
      if (p && typeof m.teamIndex === 'number' && m.teamIndex >= 0 && m.teamIndex < room.teams.length) {
        p.teamIndex = m.teamIndex;
        broadcast(room, { type: 'state', state: stateFor(room) });
      }
      return;
    }

    if (m.type === 'start-game' && ws.isAdmin) {
      room.phase = 'board';
      room.usedQuestions = new Set();
      room.teams.forEach(t => t.score = 0);
      room.currentQuestion = null; room.qPhase = null;
      room.buzzes = []; room.buzzWinner = null;
      room.lockedTeams = new Set(); room.answerShown = false;
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'back-to-lobby' && ws.isAdmin) {
      room.phase = 'lobby';
      room.usedQuestions = new Set();
      room.currentQuestion = null; room.qPhase = null;
      room.buzzes = []; room.buzzWinner = null;
      room.lockedTeams = new Set(); room.answerShown = false;
      room.teams.forEach(t => t.score = 0);
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'open-question' && ws.isAdmin) {
      const key = m.catId + '-' + m.qId;
      if (room.usedQuestions.has(key)) return;
      const q = findQuestion(room, m.catId, m.qId);
      if (!q) return;
      const cat = room.categories.find(c => c.id === m.catId);
      room.usedQuestions.add(key);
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
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'buzz' && !ws.isAdmin) {
      if (room.qPhase !== 'question') return;
      const player = room.players.get(ws.playerId);
      if (!player) return;
      if (typeof player.teamIndex !== 'number' || player.teamIndex < 0 || player.teamIndex >= room.teams.length) player.teamIndex = 0;
      if (room.lockedTeams.has(player.teamIndex)) return;
      if (room.buzzes.some(b => b.playerId === ws.playerId)) return;

      const now = Date.now();
      room.buzzes.push({
        playerId: ws.playerId, teamIndex: player.teamIndex,
        name: player.name, timestamp: now, seq: ++buzzSeq
      });
      room.buzzes.sort((a, b) => a.timestamp - b.timestamp || a.seq - b.seq);
      if (!room.buzzWinner) {
        room.buzzWinner = room.buzzes[0];
        room.qPhase = 'buzzed';
      }
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'verdict' && ws.isAdmin) {
      if (!room.buzzWinner || !room.currentQuestion) return;
      const teamIdx = room.buzzWinner.teamIndex;
      if (!room.teams[teamIdx]) return;
      if (m.correct) {
        room.teams[teamIdx].score += room.currentQuestion.value;
        room.qPhase = 'answered';
        room.answerShown = true;
      } else {
        room.teams[teamIdx].score -= room.currentQuestion.value;
        room.lockedTeams.add(teamIdx);
        room.buzzWinner = null;
        if (room.lockedTeams.size >= room.teams.length) {
          room.qPhase = 'answered';
          room.answerShown = true;
        } else {
          room.qPhase = 'question';
        }
      }
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'reveal-answer' && ws.isAdmin) {
      room.answerShown = true;
      room.qPhase = 'answered';
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'close-question' && ws.isAdmin) {
      room.currentQuestion = null; room.qPhase = null;
      room.buzzes = []; room.buzzWinner = null;
      room.lockedTeams = new Set(); room.answerShown = false;
      const total = room.categories.reduce((s, c) => s + c.questions.length, 0);
      if (room.usedQuestions.size >= total) room.phase = 'finished';
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    if (m.type === 'adjust-score' && ws.isAdmin) {
      const t = room.teams[m.teamIndex];
      if (t) t.score += m.delta;
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }
  });

  ws.on('close', () => {
    const room = rooms.get(ws.roomId);
    if (!room) return;
    room.clients.delete(ws);
    if (!ws.isAdmin && ws.playerId) {
      const p = room.players.get(ws.playerId);
      if (p) p.connected = false;
      broadcast(room, { type: 'state', state: stateFor(room) });
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('🎄 Server on http://localhost:' + PORT));
