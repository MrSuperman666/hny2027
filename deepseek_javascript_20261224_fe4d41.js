const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const crypto = require('crypto');
const path = require('path');

const app = express();
app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const rooms = new Map();       // roomId -> room
let buzzSeq = 0;               // глобальный счётчик для тай-брейка

const uid = () => crypto.randomBytes(6).toString('hex');
const roomCode = () => crypto.randomBytes(3).toString('hex').toUpperCase();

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

function newRoom(adminId, adminToken) {
  return {
    id: roomCode(),
    adminId,
    adminToken,
    phase: 'lobby',            // lobby | board | finished
    teams: [
      { name: '🐺 Волки', score: 0 },
      { name: '🐻 Медведи', score: 0 },
      { name: '🦊 Лисы', score: 0 }
    ],
    categories: defaults(),
    usedQuestions: new Set(),
    players: new Map(),        // playerId -> {id, name, teamIndex, connected}
    clients: new Set(),        // ws
    currentQuestion: null,     // { catId, qId, value, q, a }
    qPhase: null,              // null | 'question' | 'buzzed' | 'answered'
    buzzes: [],                // [{playerId, teamIndex, name, timestamp, seq}]
    buzzWinner: null,
    lockedTeams: new Set(),    // teamIndex's, которые уже ответили неверно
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
  for (const ws of room.clients) {
    if (ws.readyState === 1) ws.send(data);
  }
}

function send(ws, msg) {
  if (ws.readyState === 1) ws.send(JSON.stringify(msg));
}

function findQuestion(room, catId, qId) {
  const cat = room.categories.find(c => c.id === catId);
  return cat?.questions.find(q => q.id === qId);
}

wss.on('connection', (ws) => {
  ws.roomId = null;
  ws.playerId = null;
  ws.isAdmin = false;

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    // ===== СОЗДАТЬ КОМНАТУ =====
    if (m.type === 'create-room') {
      const adminToken = uid();
      const room = newRoom(m.playerId, adminToken);
      rooms.set(room.id, room);
      ws.roomId = room.id;
      ws.playerId = m.playerId;
      ws.isAdmin = true;
      room.clients.add(ws);
      send(ws, { type: 'room-created', roomId: room.id, adminToken });
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // ===== АДМИН ПЕРЕПОДКЛЮЧИЛСЯ =====
    if (m.type === 'rejoin-admin') {
      const room = rooms.get(m.roomId);
      if (!room || room.adminToken !== m.adminToken) {
        send(ws, { type: 'error', message: 'Не удалось восстановить права ведущего' });
        return;
      }
      ws.roomId = room.id;
      ws.playerId = room.adminId;
      ws.isAdmin = true;
      room.clients.add(ws);
      send(ws, { type: 'room-created', roomId: room.id, adminToken: m.adminToken });
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // ===== ИГРОК ВХОДИТ =====
    if (m.type === 'join-room') {
      const room = rooms.get(m.roomId);
      if (!room) { send(ws, { type: 'error', message: 'Комната не найдена' }); return; }
      ws.roomId = room.id;
      ws.playerId = m.playerId;
      ws.isAdmin = false;
      room.clients.add(ws);

      const existing = room.players.get(m.playerId);
      if (existing) {
        existing.connected = true;
        if (m.name) existing.name = m.name;
        if (typeof m.teamIndex === 'number') existing.teamIndex = m.teamIndex;
      } else {
        room.players.set(m.playerId, {
          id: m.playerId,
          name: m.name || 'Гость',
          teamIndex: typeof m.teamIndex === 'number' ? m.teamIndex : 0,
          connected: true
        });
      }
      send(ws, { type: 'joined', roomId: room.id });
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // Все остальные сообщения требуют комнаты
    const room = rooms.get(ws.roomId);
    if (!room) return;

    // ===== ОБНОВИТЬ КОНФИГ (только админ) =====
    if (m.type === 'update-config' && ws.isAdmin) {
      if (Array.isArray(m.teams)) room.teams = m.teams;
      if (Array.isArray(m.categories)) room.categories = m.categories;
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // ===== СТАРТ ИГРЫ =====
    if (m.type === 'start-game' && ws.isAdmin) {
      room.phase = 'board';
      room.usedQuestions = new Set();
      room.teams.forEach(t => t.score = 0);
      room.currentQuestion = null;
      room.qPhase = null;
      room.buzzes = [];
      room.buzzWinner = null;
      room.lockedTeams = new Set();
      room.answerShown = false;
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // ===== ОТКРЫТЬ ВОПРОС =====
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
        catName: cat.name
      };
      room.qPhase = 'question';
      room.buzzes = [];
      room.buzzWinner = null;
      room.lockedTeams = new Set();
      room.answerShown = false;
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // ===== ИГРОК ЖМЁТ КНОПКУ =====
    if (m.type === 'buzz' && !ws.isAdmin) {
      if (room.qPhase !== 'question') return;
      const player = room.players.get(ws.playerId);
      if (!player) return;
      if (room.lockedTeams.has(player.teamIndex)) return;
      if (room.buzzes.some(b => b.playerId === ws.playerId)) return;

      const now = Date.now();
      room.buzzes.push({
        playerId: ws.playerId,
        teamIndex: player.teamIndex,
        name: player.name,
        timestamp: now,
        seq: ++buzzSeq
      });
      // Сортируем по серверному времени — это авторитетно
      room.buzzes.sort((a, b) => a.timestamp - b.timestamp || a.seq - b.seq);

      if (!room.buzzWinner) {
        room.buzzWinner = room.buzzes[0];
        room.qPhase = 'buzzed';
      }
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // ===== ВЕРДИКТ АДМИНА =====
    if (m.type === 'verdict' && ws.isAdmin) {
      if (!room.buzzWinner || !room.currentQuestion) return;
      const teamIdx = room.buzzWinner.teamIndex;

      if (m.correct) {
        room.teams[teamIdx].score += room.currentQuestion.value;
        room.qPhase = 'answered';
        room.answerShown = true;
      } else {
        room.teams[teamIdx].score -= room.currentQuestion.value;
        room.lockedTeams.add(teamIdx);
        room.buzzWinner = null;
        // Если все команды уже пробовали — показываем ответ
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

    // ===== ПОКАЗАТЬ ОТВЕТ =====
    if (m.type === 'reveal-answer' && ws.isAdmin) {
      room.answerShown = true;
      room.qPhase = 'answered';
      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // ===== ЗАКРЫТЬ ВОПРОС =====
    if (m.type === 'close-question' && ws.isAdmin) {
      room.currentQuestion = null;
      room.qPhase = null;
      room.buzzes = [];
      room.buzzWinner = null;
      room.lockedTeams = new Set();
      room.answerShown = false;

      const total = room.categories.reduce((s, c) => s + c.questions.length, 0);
      if (room.usedQuestions.size >= total) room.phase = 'finished';

      broadcast(room, { type: 'state', state: stateFor(room) });
      return;
    }

    // ===== РУЧНАЯ КОРРЕКТИРОВКА СЧЁТА =====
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
    // Чистим через 10 минут, если пусто
    if (room.clients.size === 0) {
      setTimeout(() => {
        if (room.clients.size === 0) rooms.delete(room.id);
      }, 10 * 60 * 1000);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`🎄 Server on http://localhost:${PORT}`));