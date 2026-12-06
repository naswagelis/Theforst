const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'rooms-data.json');

// Единственная комната на двоих. Живёт всегда, прогресс хранится на сервере.
const ROOM_ID = 'room1';
const ROOM_NAME = 'Комната 1';
const MAX_PLAYERS = 2;
const MAX_MSG_BYTES = 1024 * 1024;      // 1 МБ на сообщение (мир с деревьями)
const SAVE_DEBOUNCE_MS = 3000;

/* ---------- постоянное хранилище ---------- */
// persisted = { world: {...}|null, players: { [pid]: {...player snapshot} } }
let persisted = { world: null, players: {} };
try {
  const d = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
  if (d && typeof d === 'object') {
    persisted.world = d.world || null;
    persisted.players = d.players && typeof d.players === 'object' ? d.players : {};
  }
  console.log('Данные комнаты загружены:', Object.keys(persisted.players).length, 'игрок(ов)');
} catch { /* первого файла может не быть */ }

let dirty = false;
let saveTimer = null;
function markDirty() {
  dirty = true;
  if (saveTimer) return;
  saveTimer = setTimeout(flush, SAVE_DEBOUNCE_MS);
}
function flush() {
  saveTimer = null;
  if (!dirty) return;
  dirty = false;
  const tmp = DATA_FILE + '.tmp';
  try {
    fs.writeFileSync(tmp, JSON.stringify(persisted));
    fs.renameSync(tmp, DATA_FILE);
  } catch (e) {
    console.error('Не удалось сохранить данные:', e.message);
  }
}

/* ---------- онлайн-состояние ---------- */
/** pid -> { ws, name, x, z, yaw } */
const clients = new Map();

function send(ws, payload) {
  if (ws && ws.readyState === 1) {
    // дублируем type и t: клиент игры читает t, старые клиенты — type
    ws.send(JSON.stringify({ t: payload.type, ...payload }));
  }
}

function broadcast(payload, excludePid = null) {
  for (const [pid, c] of clients) {
    if (pid !== excludePid) send(c.ws, payload);
  }
}

function roomInfo() {
  return {
    id: ROOM_ID,
    code: ROOM_ID,
    name: ROOM_NAME,
    players: clients.size,
    max: MAX_PLAYERS,
    maxPlayers: MAX_PLAYERS
  };
}

function safeJson(raw) {
  try { return JSON.parse(raw); } catch { return null; }
}

const num = (v, d = 0) => (typeof v === 'number' && Number.isFinite(v) ? v : d);
const cleanPid = (v) => String(v || '').replace(/[^\w-]/g, '').slice(0, 32);
const cleanName = (v, fallback) => String(v || fallback).slice(0, 20);

function leave(ws) {
  const pid = ws.pid;
  if (!pid) return;
  const c = clients.get(pid);
  ws.pid = null;
  // если игрок уже переподключился с новым сокетом — старый не трогаем
  if (!c || c.ws !== ws) return;
  clients.delete(pid);
  broadcast({ type: 'left', pid, id: pid, players: clients.size });
}

/* ---------- HTTP ---------- */
const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const json = (code, obj) => {
    res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify(obj));
  };

  if (url.pathname === '/' || url.pathname === '/health') {
    return json(200, {
      ok: true,
      service: 'lesorub-relay',
      online: clients.size,
      saved: Object.keys(persisted.players).length,
      uptime: Math.floor(process.uptime())
    });
  }
  if (url.pathname === '/rooms') return json(200, { rooms: [roomInfo()] });

  json(404, { error: 'Not found' });
});

/* ---------- WebSocket ---------- */
const wss = new WebSocketServer({ server, maxPayload: MAX_MSG_BYTES });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.pid = null;

  send(ws, { type: 'welcome', rooms: [roomInfo()] });

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    const data = safeJson(raw.toString());
    if (!data || typeof data !== 'object') return;
    const type = data.type || data.t || data.action;

    if (type === 'ping') {
      send(ws, { type: 'pong', ts: data.ts || Date.now() });
      return;
    }

    if (type === 'rooms' || type === 'list' || type === 'get_rooms') {
      send(ws, { type: 'rooms', rooms: [roomInfo()] });
      return;
    }

    if (type === 'join' || type === 'create') {
      const pid = cleanPid(data.pid);
      if (!pid) {
        send(ws, { type: 'error', msg: 'Нет id игрока', message: 'Нет id игрока' });
        return;
      }

      // тот же игрок зашёл повторно (обрыв связи, второе окно) — старое соединение закрываем
      const old = clients.get(pid);
      if (old && old.ws !== ws) {
        clients.delete(pid);
        old.ws.pid = null;
        try { old.ws.close(4000, 'replaced'); } catch { /* ignore */ }
      }

      if (!clients.has(pid) && clients.size >= MAX_PLAYERS) {
        send(ws, { type: 'full', msg: 'Комната заполнена', message: 'Комната заполнена' });
        return;
      }

      const name = cleanName(data.name, 'Игрок ' + pid.slice(-3).toUpperCase());
      const me = { ws, name, x: 0, z: 0, yaw: 0 };
      clients.set(pid, me);
      ws.pid = pid;

      const others = [];
      for (const [id, c] of clients) {
        if (id !== pid) others.push({ pid: id, id, name: c.name, x: c.x, z: c.z, yaw: c.yaw });
      }

      send(ws, {
        type: 'joined',
        room: ROOM_ID,
        code: ROOM_ID,
        name: ROOM_NAME,
        id: pid,
        pid,
        player: persisted.players[pid] || null,   // личный прогресс игрока
        world: persisted.world,                   // общий мир: постройки, срубленные деревья
        others,
        players: others
      });

      broadcast({
        type: 'player_joined',
        pid,
        player: { id: pid, pid, name, x: 0, z: 0, yaw: 0 },
        players: clients.size
      }, pid);
      return;
    }

    if (type === 'leave') {
      leave(ws);
      send(ws, { type: 'left' });
      return;
    }

    // дальше — только для тех, кто в комнате
    const pid = ws.pid;
    const me = pid && clients.get(pid);
    if (!me || me.ws !== ws) return;

    if (type === 'pos' || type === 'state' || type === 'move' || type === 'sync') {
      me.x = num(data.x, me.x);
      me.z = num(data.z, me.z);
      me.yaw = num(data.yaw, me.yaw);
      if (data.name !== undefined) me.name = cleanName(data.name, me.name);
      broadcast({ type: 'pos', pid, id: pid, name: me.name, x: me.x, z: me.z, yaw: me.yaw }, pid);
      return;
    }

    if (type === 'save') {
      if (data.player && typeof data.player === 'object') {
        persisted.players[pid] = data.player;
      }
      if (data.world && typeof data.world === 'object') {
        persisted.world = data.world;
        // второй игрок сразу получает новые постройки / срубленные деревья
        broadcast({ type: 'world', world: data.world }, pid);
      }
      markDirty();
      return;
    }

    // любые другие игровые события — просто пересылаем напарнику (чат, удары и т.п.)
    broadcast({ ...data, type: type || 'event', from: pid }, pid);
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => leave(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      leave(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on('close', () => clearInterval(heartbeat));

function shutdown() {
  dirty = true;
  flush();
  process.exit(0);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Lesorub relay server listening on port ${PORT}`);
});
