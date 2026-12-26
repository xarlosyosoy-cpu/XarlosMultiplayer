// FNF Replay server v1.3 — WebSocket + HTTP + Auth
const WebSocket = require('ws');
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 7777;
const MAX_PLAYERS = 4;
const MAX_BODY = 64 * 1024;
const SESSION_TIMEOUT_MS = 60 * 1000;
const MAX_QUEUE = 500;
const TOKEN_TTL_MS = 7 * 24 * 60 * 60 * 1000;
const USERS_FILE = path.join(__dirname, 'users.json');

const rooms = new Map();
const sessions = new Map();
const users = new Map();
const tokens = new Map();

function loadUsers() {
  try {
    if (fs.existsSync(USERS_FILE)) {
      const data = JSON.parse(fs.readFileSync(USERS_FILE, 'utf8'));
      if (Array.isArray(data)) {
        for (const u of data) {
          if (u && u.username && u.salt && u.hash) users.set(u.username.toLowerCase(), u);
        }
        console.log('[Auth] ' + users.size + ' usuarios cargados');
      }
    }
  } catch (e) {
    console.log('[Auth] No se pudo cargar users.json:', e.message);
  }
}

function saveUsers() {
  try {
    const arr = [];
    for (const u of users.values()) arr.push(u);
    fs.writeFileSync(USERS_FILE, JSON.stringify(arr, null, 2));
  } catch (e) {}
}

function hashPassword(password, salt) {
  return crypto.scryptSync(String(password), salt, 32).toString('hex');
}

function makeSalt() { return crypto.randomBytes(16).toString('hex'); }
function makeToken() { return crypto.randomBytes(24).toString('hex'); }

function safeUser(name) {
  const s = typeof name === 'string' ? name.trim().slice(0, 20) : '';
  if (!/^[a-zA-Z0-9_\-\.]{3,20}$/.test(s)) return null;
  return s;
}

function safePass(pass) {
  if (typeof pass !== 'string') return null;
  if (pass.length < 4 || pass.length > 64) return null;
  return pass;
}

function createToken(username) {
  const token = makeToken();
  tokens.set(token, { username, expires: Date.now() + TOKEN_TTL_MS });
  return token;
}

function resolveAuth(msg) {
  if (!msg) return { username: null, authed: false };
  if (msg.token && typeof msg.token === 'string') {
    const t = tokens.get(msg.token);
    if (t && t.expires > Date.now()) return { username: t.username, authed: true };
    tokens.delete(msg.token);
  }
  return { username: null, authed: false };
}

function handleAuth(player, msg) {
  switch (msg.type) {
    case 'register': {
      const username = safeUser(msg.username);
      const password = safePass(msg.password);
      if (!username || !password) {
        player.send({ type: 'auth_error', message: 'Usuario 3-20 chars (a-z,0-9,_,-,.) y pass 4-64' });
        return;
      }
      const key = username.toLowerCase();
      if (users.has(key)) {
        player.send({ type: 'auth_error', message: 'Usuario ya existe' });
        return;
      }
      const salt = makeSalt();
      const hash = hashPassword(password, salt);
      users.set(key, { username, salt, hash, created: Date.now() });
      saveUsers();
      const token = createToken(username);
      player.name = username;
      player.authed = true;
      player.username = username;
      player.send({ type: 'auth_ok', username, token, mode: 'register' });
      console.log('[Auth] Registro: ' + username);
      break;
    }
    case 'login': {
      const username = safeUser(msg.username);
      const password = safePass(msg.password);
      if (!username || !password) {
        player.send({ type: 'auth_error', message: 'Datos invalidos' });
        return;
      }
      const key = username.toLowerCase();
      const u = users.get(key);
      if (!u) {
        player.send({ type: 'auth_error', message: 'Usuario o contraseña incorrectos' });
        return;
      }
      if (hashPassword(password, u.salt) !== u.hash) {
        player.send({ type: 'auth_error', message: 'Usuario o contraseña incorrectos' });
        return;
      }
      const token = createToken(u.username);
      player.name = u.username;
      player.authed = true;
      player.username = u.username;
      player.send({ type: 'auth_ok', username: u.username, token, mode: 'login' });
      console.log('[Auth] Login: ' + u.username);
      break;
    }
    case 'auth': {
      const a = resolveAuth(msg);
      if (!a.authed) {
        player.send({ type: 'auth_error', message: 'Token invalido o expirado' });
        return;
      }
      player.name = a.username;
      player.authed = true;
      player.username = a.username;
      player.send({ type: 'auth_ok', username: a.username, token: msg.token, mode: 'token' });
      break;
    }
    case 'guest': {
      const name = safeName(msg.name, 'Guest' + Math.floor(Math.random() * 9000 + 1000));
      player.name = name;
      player.authed = false;
      player.username = null;
      player.send({ type: 'auth_ok', username: name, token: null, mode: 'guest' });
      break;
    }
  }
}

function generateCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code;
  do {
    code = '';
    for (let i = 0; i < 5; i++) code += chars[Math.floor(Math.random() * chars.length)];
  } while (rooms.has(code));
  return code;
}

function safeName(name, fallback) {
  const s = typeof name === 'string' ? name.trim().slice(0, 20) : '';
  return s.length > 0 ? s : fallback;
}

function makePlayer(id, send) {
  return { id, send, roomCode: null, name: 'Player', mods: {}, authed: false, username: null };
}

function broadcastToRoom(roomCode, message, excludeId = null) {
  const room = rooms.get(roomCode);
  if (!room) return;
  for (const [id, player] of room.players) {
    if (id !== excludeId) player.send(message);
  }
}

function leaveRoom(player) {
  const code = player.roomCode;
  if (!code) return;
  player.roomCode = null;
  const room = rooms.get(code);
  if (!room) return;
  room.players.delete(player.id);
  broadcastToRoom(code, { type: 'player_left', id: player.id, name: player.name, players: room.players.size });
  if (room.players.size === 0) {
    rooms.delete(code);
    console.log('[Sala] ' + code + ' eliminada');
  }
}

function listPlayers(room) {
  const list = [];
  for (const p of room.players.values()) list.push({ id: p.id, name: p.name, authed: !!p.authed });
  return list;
}

function addToRoom(player, code, room, name) {
  player.roomCode = code;
  if (player.authed && player.username) player.name = player.username;
  else player.name = safeName(name, player.name || 'Player');
  room.players.set(player.id, player);
  broadcastToRoom(code, {
    type: 'player_joined', id: player.id, name: player.name, authed: !!player.authed, players: room.players.size
  }, player.id);
  player.send({ type: 'joined', code, players: room.players.size, hostMods: room.mods, playersList: listPlayers(room) });
}

function handleMessage(player, msg) {
  if (!msg || typeof msg.type !== 'string') return;

  if (msg.type === 'register' || msg.type === 'login' || msg.type === 'auth' || msg.type === 'guest') {
    handleAuth(player, msg);
    return;
  }

  const a = resolveAuth(msg);
  if (a.authed) {
    player.authed = true;
    player.username = a.username;
    player.name = a.username;
  }

  switch (msg.type) {
    case 'create': {
      leaveRoom(player);
      const code = generateCode();
      const isPublic = msg.public !== false;
      rooms.set(code, { players: new Map([[player.id, player]]), isPublic, hostId: player.id, mods: msg.mods || {} });
      player.roomCode = code;
      if (!(player.authed && player.username)) player.name = safeName(msg.name, 'Host');
      player.send({ type: 'created', code, isPublic, name: player.name, authed: !!player.authed });
      console.log('[Sala] ' + code + ' creada por ' + player.name);
      break;
    }
    case 'join': {
      const code = String(msg.code || '').toUpperCase();
      const room = rooms.get(code);
      if (!room) { player.send({ type: 'error', message: 'Sala no encontrada' }); break; }
      if (player.roomCode !== code) {
        if (room.players.size >= MAX_PLAYERS) { player.send({ type: 'error', message: 'Sala llena' }); break; }
        leaveRoom(player);
        addToRoom(player, code, room, msg.name);
      } else {
        player.send({ type: 'joined', code, players: room.players.size, hostMods: room.mods, playersList: listPlayers(room) });
      }
      break;
    }
    case 'join_random': {
      leaveRoom(player);
      let found = null;
      for (const [code, room] of rooms) {
        if (room.isPublic && room.players.size < MAX_PLAYERS) { found = code; break; }
      }
      if (found) addToRoom(player, found, rooms.get(found), msg.name);
      else {
        const code = generateCode();
        rooms.set(code, { players: new Map([[player.id, player]]), isPublic: true, hostId: player.id, mods: msg.mods || {} });
        player.roomCode = code;
        if (!(player.authed && player.username)) player.name = safeName(msg.name, 'Player');
        player.send({ type: 'created', code, isPublic: true, name: player.name, authed: !!player.authed });
      }
      break;
    }
    case 'leave':
      leaveRoom(player);
      break;
    case 'ping':
      player.send({ type: 'pong', t: msg.t });
      break;
    case 'hit':
    case 'miss':
    case 'chat':
    case 'game':
    case 'ready':
    case 'start':
      if (player.roomCode) {
        broadcastToRoom(player.roomCode, { ...msg, from: player.id, name: player.name, authed: !!player.authed }, player.id);
      }
      break;
    case 'whoami':
      player.send({ type: 'whoami', id: player.id, name: player.name, authed: !!player.authed, username: player.username, roomCode: player.roomCode });
      break;
  }
}

const server = http.createServer((req, res) => {
  if (req.method === 'GET' && (req.url === '/' || req.url === '/health')) {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, users: users.size, version: '1.3' }));
    return;
  }
  if (req.method !== 'POST' || req.url !== '/replay') {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found');
    return;
  }
  const chunks = [];
  let size = 0;
  req.on('data', (c) => {
    size += c.length;
    if (size > MAX_BODY) { req.destroy(); return; }
    chunks.push(c);
  });
  req.on('end', () => {
    let msg = null;
    try { msg = JSON.parse(Buffer.concat(chunks).toString('utf8')); } catch (e) { msg = null; }
    res.setHeader('Content-Type', 'application/json');
    if (!msg || typeof msg.id !== 'string' || msg.id.length === 0 || msg.id.length > 32) {
      res.writeHead(400);
      res.end(JSON.stringify({ msgs: [] }));
      return;
    }
    const sid = 'h' + msg.id;
    let session = sessions.get(sid);
    if (!session) {
      const queue = [];
      const player = makePlayer(sid, (obj) => { if (queue.length < MAX_QUEUE) queue.push(obj); });
      session = { player, queue, lastSeen: Date.now() };
      sessions.set(sid, session);
    }
    session.lastSeen = Date.now();
    if (msg.type !== 'poll') handleMessage(session.player, msg);
    const out = session.queue.splice(0, session.queue.length);
    res.writeHead(200);
    res.end(JSON.stringify({ msgs: out }));
  });
  req.on('error', () => {});
});

const wss = new WebSocket.Server({ server });
wss.on('connection', (ws) => {
  const id = 'w' + Math.random().toString(36).substring(2, 10);
  const player = makePlayer(id, (obj) => {
    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
  });
  console.log('[+] Conectado: ' + id);
  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
    handleMessage(player, msg);
  });
  ws.on('close', () => {
    leaveRoom(player);
    console.log('[-] Desconectado: ' + id);
  });
});

setInterval(() => {
  const now = Date.now();
  for (const [sid, s] of sessions) {
    if (now - s.lastSeen > SESSION_TIMEOUT_MS) {
      leaveRoom(s.player);
      sessions.delete(sid);
    }
  }
  for (const [tok, t] of tokens) {
    if (t.expires <= now) tokens.delete(tok);
  }
}, 15000);

loadUsers();
server.listen(PORT, () => {
  console.log('FNF Replay server v1.3 en puerto ' + PORT + ' (WS + HTTP + Auth)');
});
