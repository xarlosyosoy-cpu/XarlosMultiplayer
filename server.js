/**
 * FNF Replay — Server v2.0
 * ----------------------------------------------------------
 * WebSocket (primario) + HTTP POST /replay (fallback Android)
 * Auth: register / login / guest / token (scrypt + tokens 7d)
 * Salas: create / join / join_random / leave  (isPublic)
 * Sync: hit / miss / chat / poll
 * Amigos: friends / friend_add / who
 * Mods: hostMods en create/join
 * Resiliente para Render free (wake, keep-alive, cleanup)
 * ----------------------------------------------------------
 */
'use strict';

const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

// ===================== CONFIG =====================
const PORT = Number(process.env.PORT) || 7777;
const MAX_PLAYERS = Number(process.env.MAX_PLAYERS) || 4;
const MAX_BODY = 96 * 1024;
const MAX_QUEUE = 400;
const SESSION_TTL_MS = 90 * 1000;       // HTTP idle
const ROOM_EMPTY_TTL_MS = 30 * 1000;    // sala vacia
const TOKEN_TTL_MS = 7 * 24 * 60 * 60 * 1000;
const RATE_WINDOW_MS = 1000;
const RATE_MAX = 40;                    // msgs / segundo / jugador
const CODE_LEN = 5;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // sin 0/O/1/I
const USERS_FILE = path.join(__dirname, 'users.json');
const VERSION = '2.0.0';

// ===================== STATE =====================
/** @type {Map<string, Room>} */
const rooms = new Map();
/** @type {Map<string, Player>} HTTP sessions by id */
const sessions = new Map();
/** @type {Map<string, UserRecord>} */
const users = new Map();
/** @type {Map<string, { username: string, expires: number }>} */
const tokens = new Map();
/** @type {Map<string, Player>} todos los conectados (ws+http) */
const online = new Map();
/** @type {Map<string, Map<string, string>>} ownerKey -> (friendKey -> name) */
const friends = new Map();

const startedAt = Date.now();
let totalMsgs = 0;
let totalRoomsCreated = 0;

// ===================== TYPES (JSDoc) =====================
/**
 * @typedef {{ username: string, salt: string, hash: string, created: number }} UserRecord
 * @typedef {{
 *   id: string, name: string, authed: boolean, token: string|null,
 *   room: string|null, ws: import('ws').WebSocket|null,
 *   queue: object[], lastSeen: number, rate: number[],
 *   send: (obj: object) => void
 * }} Player
 * @typedef {{
 *   code: string, isPublic: boolean, hostId: string,
 *   players: Map<string, Player>, mods: any, created: number, lastActive: number
 * }} Room
 */

// ===================== UTILS =====================
function log(...args) {
  const t = new Date().toISOString().slice(11, 19);
  console.log(`[${t}]`, ...args);
}

function generateCode() {
  let code = '';
  for (let i = 0; i < CODE_LEN; i++) {
    code += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
  }
  if (rooms.has(code)) return generateCode();
  return code;
}

function safeName(name) {
  if (typeof name !== 'string') return 'Player';
  const s = name.trim().slice(0, 20).replace(/[^\w\s\-\.]/g, '');
  return s.length ? s : 'Player';
}

function safeUser(name) {
  if (typeof name !== 'string') return null;
  const s = name.trim().slice(0, 20);
  if (!/^[a-zA-Z0-9_\-\.]{3,20}$/.test(s)) return null;
  return s;
}

function safePass(pass) {
  if (typeof pass !== 'string') return null;
  if (pass.length < 4 || pass.length > 64) return null;
  return pass;
}

function hashPassword(password, salt) {
  return crypto.scryptSync(String(password), salt, 32).toString('hex');
}

function makeSalt() {
  return crypto.randomBytes(16).toString('hex');
}

function makeToken() {
  return crypto.randomBytes(24).toString('hex');
}

function timingSafeEqualHex(a, b) {
  try {
    const ba = Buffer.from(String(a), 'hex');
    const bb = Buffer.from(String(b), 'hex');
    if (ba.length !== bb.length) return false;
    return crypto.timingSafeEqual(ba, bb);
  } catch {
    return false;
  }
}

function normalizeMods(mods) {
  if (!mods) return [];
  if (Array.isArray(mods)) {
    return mods.slice(0, 50).map((m) => {
      if (m && typeof m === 'object') {
        return { id: String(m.id || m.name || '').slice(0, 64), name: String(m.name || m.id || '').slice(0, 80) };
      }
      return { id: String(m).slice(0, 64), name: String(m).slice(0, 80) };
    }).filter((m) => m.id);
  }
  if (typeof mods === 'object') {
    return Object.keys(mods).slice(0, 50).map((k) => ({ id: k.slice(0, 64), name: String(mods[k] || k).slice(0, 80) }));
  }
  return [];
}

// ===================== AUTH PERSISTENCE =====================
function loadUsers() {
  try {
    if (!fs.existsSync(USERS_FILE)) return;
    const data = JSON.parse(fs.readFileSync(USERS_FILE, 'utf8'));
    if (!Array.isArray(data)) return;
    for (const u of data) {
      if (u && u.username && u.salt && u.hash) users.set(String(u.username).toLowerCase(), u);
    }
    log(`[Auth] ${users.size} usuarios`);
  } catch (e) {
    log('[Auth] load fail:', e.message);
  }
}

function saveUsers() {
  try {
    const arr = [...users.values()];
    fs.writeFileSync(USERS_FILE, JSON.stringify(arr, null, 2));
  } catch (e) {
    log('[Auth] save fail:', e.message);
  }
}

function createToken(username) {
  const token = makeToken();
  tokens.set(token, { username, expires: Date.now() + TOKEN_TTL_MS });
  return token;
}

function resolveAuth(msg) {
  if (!msg || typeof msg.token !== 'string' || !msg.token) {
    return { username: null, authed: false };
  }
  const t = tokens.get(msg.token);
  if (!t || t.expires <= Date.now()) {
    if (t) tokens.delete(msg.token);
    return { username: null, authed: false };
  }
  return { username: t.username, authed: true };
}

// ===================== RATE LIMIT =====================
function allowRate(player) {
  const now = Date.now();
  if (!player.rate) player.rate = [];
  player.rate = player.rate.filter((t) => now - t < RATE_WINDOW_MS);
  if (player.rate.length >= RATE_MAX) return false;
  player.rate.push(now);
  return true;
}

// ===================== PLAYER =====================
function makePlayer(id, opts = {}) {
  /** @type {Player} */
  const player = {
    id,
    name: safeName(opts.name || 'Player'),
    authed: !!opts.authed,
    token: opts.token || null,
    room: null,
    ws: opts.ws || null,
    queue: [],
    lastSeen: Date.now(),
    rate: [],
    send(obj) {
      if (!obj || typeof obj !== 'object') return;
      if (this.ws && this.ws.readyState === 1) {
        try {
          this.ws.send(JSON.stringify(obj));
        } catch (e) {
          log('ws send fail', this.id, e.message);
        }
      } else {
        if (this.queue.length >= MAX_QUEUE) this.queue.shift();
        this.queue.push(obj);
      }
    },
  };
  return player;
}

function touch(player) {
  player.lastSeen = Date.now();
  online.set(player.id, player);
}

function listPlayers(room) {
  const out = [];
  for (const p of room.players.values()) {
    out.push({ id: p.id, name: p.name, authed: !!p.authed });
  }
  return out;
}

// ===================== ROOMS =====================
function leaveRoom(player) {
  if (!player || !player.room) return;
  const code = player.room;
  const room = rooms.get(code);
  player.room = null;
  if (!room) return;

  room.players.delete(player.id);
  room.lastActive = Date.now();

  if (room.players.size === 0) {
    rooms.delete(code);
    log(`Sala ${code} eliminada (vacia)`);
    return;
  }

  if (room.hostId === player.id) {
    const next = room.players.values().next().value;
    if (next) room.hostId = next.id;
  }

  broadcastToRoom(code, {
    type: 'player_left',
    id: player.id,
    name: player.name,
    players: room.players.size,
    hostId: room.hostId,
  }, player.id);
}

function joinRoom(player, code, hostMods) {
  const room = rooms.get(code);
  if (!room) return { ok: false, error: 'Sala no encontrada' };
  if (room.players.size >= MAX_PLAYERS) return { ok: false, error: 'Sala llena' };

  if (player.room && player.room !== code) leaveRoom(player);

  room.players.set(player.id, player);
  player.room = code;
  room.lastActive = Date.now();

  broadcastToRoom(code, {
    type: 'player_joined',
    id: player.id,
    name: player.name,
    authed: !!player.authed,
    players: room.players.size,
  }, player.id);

  player.send({
    type: 'joined',
    code,
    players: room.players.size,
    hostMods: room.mods || [],
    hostId: room.hostId,
    playersList: listPlayers(room),
  });

  return { ok: true, room };
}

function broadcastToRoom(code, msg, exceptId) {
  const room = rooms.get(code);
  if (!room) return;
  for (const p of room.players.values()) {
    if (exceptId && p.id === exceptId) continue;
    p.send(msg);
  }
}

function createRoom(player, isPublic, mods) {
  leaveRoom(player);
  const code = generateCode();
  /** @type {Room} */
  const room = {
    code,
    isPublic: isPublic !== false,
    hostId: player.id,
    players: new Map([[player.id, player]]),
    mods: normalizeMods(mods),
    created: Date.now(),
    lastActive: Date.now(),
  };
  rooms.set(code, room);
  player.room = code;
  totalRoomsCreated++;
  log(`Sala ${code} creada por ${player.name} public=${room.isPublic}`);
  player.send({
    type: 'created',
    code,
    isPublic: room.isPublic,
    name: player.name,
    authed: !!player.authed,
  });
  return room;
}

// ===================== FRIENDS =====================
function friendKey(player) {
  if (player.authed && player.name) return ('u:' + player.name).toLowerCase();
  return 'id:' + player.id;
}

function getFriendMap(player) {
  const k = friendKey(player);
  if (!friends.has(k)) friends.set(k, new Map());
  return friends.get(k);
}

function sendFriends(player) {
  const map = getFriendMap(player);
  const list = [];
  for (const [key, name] of map.entries()) {
    let onlineNow = false;
    for (const p of online.values()) {
      if (friendKey(p) === key) {
        onlineNow = true;
        break;
      }
    }
    list.push({ key, name, online: onlineNow });
  }
  player.send({ type: 'friends', list });
}

// ===================== AUTH HANDLERS =====================
function handleAuth(player, msg) {
  switch (msg.type) {
    case 'register': {
      const username = safeUser(msg.username);
      const pass = safePass(msg.password);
      if (!username || !pass) {
        player.send({ type: 'auth_error', message: 'Usuario 3-20 (a-z,0-9,_,-,.) y pass 4-64' });
        return;
      }
      const key = username.toLowerCase();
      if (users.has(key)) {
        player.send({ type: 'auth_error', message: 'Usuario ya existe' });
        return;
      }
      const salt = makeSalt();
      const hash = hashPassword(pass, salt);
      users.set(key, { username, salt, hash, created: Date.now() });
      saveUsers();
      const token = createToken(username);
      player.name = username;
      player.authed = true;
      player.token = token;
      player.send({ type: 'auth_ok', username, token, mode: 'register' });
      log(`Register: ${username}`);
      return;
    }
    case 'login': {
      const username = safeUser(msg.username);
      const pass = safePass(msg.password);
      if (!username || !pass) {
        player.send({ type: 'auth_error', message: 'Datos invalidos' });
        return;
      }
      const u = users.get(username.toLowerCase());
      if (!u || !timingSafeEqualHex(u.hash, hashPassword(pass, u.salt))) {
        player.send({ type: 'auth_error', message: 'Usuario o contraseña incorrectos' });
        return;
      }
      const token = createToken(u.username);
      player.name = u.username;
      player.authed = true;
      player.token = token;
      player.send({ type: 'auth_ok', username: u.username, token, mode: 'login' });
      log(`Login: ${u.username}`);
      return;
    }
    case 'auth': {
      const a = resolveAuth(msg);
      if (!a.authed) {
        player.send({ type: 'auth_error', message: 'Token invalido o expirado' });
        return;
      }
      player.name = a.username;
      player.authed = true;
      player.token = msg.token;
      player.send({ type: 'auth_ok', username: a.username, token: msg.token, mode: 'token' });
      return;
    }
    case 'guest': {
      player.name = safeName(msg.name || msg.username || 'Guest');
      player.authed = false;
      player.token = null;
      player.send({ type: 'auth_ok', username: player.name, token: null, mode: 'guest' });
      return;
    }
  }
}

// ===================== MESSAGE ROUTER =====================
function handleMessage(player, msg) {
  if (!msg || typeof msg !== 'object' || typeof msg.type !== 'string') return;
  totalMsgs++;
  touch(player);

  if (!allowRate(player)) {
    player.send({ type: 'error', message: 'Demasiado rapido, espera un momento' });
    return;
  }

  // Auth messages
  if (msg.type === 'register' || msg.type === 'login' || msg.type === 'auth' || msg.type === 'guest') {
    handleAuth(player, msg);
    return;
  }

  // Optional token on any message
  const a = resolveAuth(msg);
  if (a.authed) {
    player.authed = true;
    player.name = a.username;
    player.token = msg.token;
  }

  switch (msg.type) {
    case 'create': {
      const isPublic = msg.isPublic !== false && msg.public !== false;
      createRoom(player, isPublic, msg.mods);
      break;
    }
    case 'join': {
      const code = String(msg.code || '').trim().toUpperCase();
      if (!code) {
        player.send({ type: 'error', message: 'Codigo vacio' });
        break;
      }
      const res = joinRoom(player, code);
      if (!res.ok) player.send({ type: 'error', message: res.error });
      break;
    }
    case 'join_random': {
      let found = null;
      for (const [code, room] of rooms) {
        if (room.isPublic && room.players.size < MAX_PLAYERS) {
          found = code;
          break;
        }
      }
      if (found) {
        const res = joinRoom(player, found);
        if (!res.ok) player.send({ type: 'error', message: res.error });
      } else {
        // No hay salas: crea una publica
        createRoom(player, true, msg.mods);
      }
      break;
    }
    case 'leave': {
      leaveRoom(player);
      player.send({ type: 'left' });
      break;
    }
    case 'hit': {
      if (!player.room) break;
      broadcastToRoom(player.room, {
        type: 'hit',
        id: player.id,
        name: player.name,
        direction: msg.direction,
        rating: msg.rating,
        time: msg.time,
      }, player.id);
      break;
    }
    case 'miss': {
      if (!player.room) break;
      broadcastToRoom(player.room, {
        type: 'miss',
        id: player.id,
        name: player.name,
        direction: msg.direction,
      }, player.id);
      break;
    }
    case 'chat': {
      if (!player.room) break;
      const text = String(msg.text || '').slice(0, 200);
      if (!text) break;
      broadcastToRoom(player.room, {
        type: 'chat',
        id: player.id,
        name: player.name,
        text,
      });
      break;
    }
    case 'ping': {
      player.send({ type: 'pong', t: msg.t || Date.now() });
      break;
    }
    case 'poll': {
      // HTTP: solo vacia cola (se hace en handler HTTP)
      break;
    }
    case 'who': {
      const list = [];
      for (const p of online.values()) {
        if (Date.now() - p.lastSeen > SESSION_TTL_MS) continue;
        list.push({
          id: p.id,
          name: p.name,
          authed: !!p.authed,
          room: p.room || null,
          friend: getFriendMap(player).has(friendKey(p)),
        });
      }
      player.send({ type: 'online_list', list: list.slice(0, 100) });
      break;
    }
    case 'friends': {
      sendFriends(player);
      break;
    }
    case 'friend_add': {
      const targetId = String(msg.target || msg.id || '');
      let target = online.get(targetId);
      if (!target) {
        for (const p of online.values()) {
          if (p.name && p.name.toLowerCase() === targetId.toLowerCase()) {
            target = p;
            break;
          }
        }
      }
      if (!target) {
        player.send({ type: 'error', message: 'Jugador no encontrado' });
        break;
      }
      const map = getFriendMap(player);
      map.set(friendKey(target), target.name);
      player.send({ type: 'friend_added', id: target.id, name: target.name });
      sendFriends(player);
      break;
    }
    case 'whoami': {
      player.send({
        type: 'whoami',
        id: player.id,
        name: player.name,
        authed: !!player.authed,
        room: player.room,
      });
      break;
    }
    default:
      player.send({ type: 'error', message: 'Tipo desconocido: ' + msg.type });
  }
}

// ===================== HTTP =====================
function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > MAX_BODY) {
        reject(new Error('body too large'));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Headers': 'Content-Type',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function getOrCreateHttpPlayer(msg) {
  let id = typeof msg.id === 'string' && msg.id.length > 0 ? msg.id.slice(0, 40) : '';
  if (!id) id = 'h' + crypto.randomBytes(8).toString('hex');

  let player = sessions.get(id);
  if (!player) {
    player = makePlayer(id, { name: msg.name });
    sessions.set(id, player);
  }
  if (msg.name) player.name = safeName(msg.name);
  touch(player);
  return player;
}

async function handleReplayHttp(req, res) {
  try {
    const raw = await readBody(req);
    let msg = {};
    try {
      msg = raw ? JSON.parse(raw) : {};
    } catch {
      return sendJson(res, 400, { msgs: [{ type: 'error', message: 'JSON invalido' }] });
    }

    const player = getOrCreateHttpPlayer(msg);
    const queued = player.queue.splice(0, player.queue.length);

    if (msg.type && msg.type !== 'poll') {
      handleMessage(player, msg);
    }

    // Incluir lo nuevo generado por handleMessage
    const more = player.queue.splice(0, player.queue.length);
    const msgs = queued.concat(more);
    return sendJson(res, 200, { msgs, id: player.id, serverTime: Date.now() });
  } catch (e) {
    log('HTTP /replay error', e.message);
    return sendJson(res, 500, { msgs: [{ type: 'error', message: 'server error' }] });
  }
}

function handleHealth(req, res) {
  sendJson(res, 200, {
    ok: true,
    version: VERSION,
    uptime: Math.floor((Date.now() - startedAt) / 1000),
    rooms: rooms.size,
    online: online.size,
    users: users.size,
    msgs: totalMsgs,
    roomsCreated: totalRoomsCreated,
  });
}

// ===================== HTTP SERVER + WS =====================
const server = http.createServer(async (req, res) => {
  const url = (req.url || '/').split('?')[0];

  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Headers': 'Content-Type',
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    });
    return res.end();
  }

  if (req.method === 'GET' && (url === '/' || url === '/health')) {
    return handleHealth(req, res);
  }

  if (req.method === 'POST' && (url === '/replay' || url === '/')) {
    return handleReplayHttp(req, res);
  }

  sendJson(res, 404, { error: 'not found', hint: 'POST /replay or GET /health' });
});

const wss = new WebSocketServer({ server, path: '/' });

wss.on('connection', (ws, req) => {
  const id = 'w' + crypto.randomBytes(8).toString('hex');
  const player = makePlayer(id, { ws });
  touch(player);
  log(`WS connect ${id}`);

  ws.on('message', (data) => {
    let msg;
    try {
      msg = JSON.parse(String(data));
    } catch {
      player.send({ type: 'error', message: 'JSON invalido' });
      return;
    }
    // permitir reusar id de cliente
    if (typeof msg.id === 'string' && msg.id && msg.id !== player.id) {
      // no cambiamos id de mapa para no romper; el id de servidor manda
    }
    handleMessage(player, msg);
  });

  ws.on('close', () => {
    log(`WS close ${player.id}`);
    leaveRoom(player);
    online.delete(player.id);
    player.ws = null;
  });

  ws.on('error', (e) => {
    log('WS error', player.id, e.message);
  });

  player.send({ type: 'welcome', id: player.id, version: VERSION });
});

// ===================== CLEANUP =====================
setInterval(() => {
  const now = Date.now();

  // HTTP sessions idle
  for (const [id, p] of sessions) {
    if (now - p.lastSeen > SESSION_TTL_MS) {
      leaveRoom(p);
      sessions.delete(id);
      online.delete(id);
    }
  }

  // online stale (sin ws)
  for (const [id, p] of online) {
    if (p.ws && p.ws.readyState === 1) continue;
    if (now - p.lastSeen > SESSION_TTL_MS) {
      leaveRoom(p);
      online.delete(id);
    }
  }

  // salas vacias / inactivas
  for (const [code, room] of rooms) {
    if (room.players.size === 0 && now - room.lastActive > ROOM_EMPTY_TTL_MS) {
      rooms.delete(code);
    }
  }

  // tokens expirados
  for (const [tok, t] of tokens) {
    if (t.expires <= now) tokens.delete(tok);
  }
}, 15 * 1000);

// Keep-alive log cada 5 min (ayuda a ver que Render sigue vivo)
setInterval(() => {
  log(`heartbeat rooms=${rooms.size} online=${online.size} msgs=${totalMsgs}`);
}, 5 * 60 * 1000);

// ===================== START =====================
loadUsers();

server.listen(PORT, () => {
  log(`FNF Replay server v${VERSION} en :${PORT}`);
  log(`Health: GET /health`);
  log(`HTTP:   POST /replay`);
  log(`WS:     ws(s)://host/`);
});

function shutdown(sig) {
  log(`shutdown ${sig}`);
  try {
    wss.close();
    server.close(() => process.exit(0));
  } catch {
    process.exit(0);
  }
  setTimeout(() => process.exit(0), 3000);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
