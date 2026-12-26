// FNF Replay server v1.2 — WebSocket + HTTP POST /replay
// Optimizado: sesiones HTTP 60s, cola limitada, limpieza cada 15s.
const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 7777;
const MAX_PLAYERS = 4;
const MAX_BODY = 64 * 1024;
const SESSION_TIMEOUT_MS = 60 * 1000;
const MAX_QUEUE = 500;

const rooms = new Map();    // código -> { players: Map<id, player>, isPublic, hostId, mods }
const sessions = new Map(); // id HTTP -> { player, queue, lastSeen }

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

// Un jugador tiene id, sala, nombre y una función send(obj) que lo entrega
// por WebSocket o lo deja en la cola de su sesión HTTP.
function makePlayer(id, send) {
  return { id, send, roomCode: null, name: 'Player', mods: {} };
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
  broadcastToRoom(code, { type: 'player_left', id: player.id, players: room.players.size });
  if (room.players.size === 0) {
    rooms.delete(code);
    console.log(`[Sala] ${code} eliminada`);
  }
}

function addToRoom(player, code, room, name) {
  player.roomCode = code;
  player.name = safeName(name, 'Player');
  room.players.set(player.id, player);
  broadcastToRoom(code, {
    type: 'player_joined',
    id: player.id,
    name: player.name,
    players: room.players.size
  }, player.id);
  player.send({ type: 'joined', code, players: room.players.size, hostMods: room.mods });
}

function handleMessage(player, msg) {
  if (!msg || typeof msg.type !== 'string') return;

  switch (msg.type) {
    case 'create': {
      leaveRoom(player);
      const code = generateCode();
      const isPublic = msg.public !== false;
      rooms.set(code, {
        players: new Map([[player.id, player]]),
        isPublic,
        hostId: player.id,
        mods: msg.mods || {}
      });
      player.roomCode = code;
      player.name = safeName(msg.name, 'Host');
      player.send({ type: 'created', code, isPublic });
      console.log(`[Sala] ${code} creada (${isPublic ? 'pública' : 'privada'})`);
      break;
    }

    case 'join': {
      const code = String(msg.code || '').toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        player.send({ type: 'error', message: 'Sala no encontrada' });
        break;
      }
      if (player.roomCode !== code) {
        if (room.players.size >= MAX_PLAYERS) {
          player.send({ type: 'error', message: 'Sala llena' });
          break;
        }
        leaveRoom(player);
        addToRoom(player, code, room, msg.name);
      } else {
        player.send({ type: 'joined', code, players: room.players.size, hostMods: room.mods });
      }
      break;
    }

    case 'join_random': {
      leaveRoom(player);
      let found = null;
      for (const [code, room] of rooms) {
        if (room.isPublic && room.players.size < MAX_PLAYERS) {
          found = code;
          break;
        }
      }
      if (found) {
        addToRoom(player, found, rooms.get(found), msg.name);
      } else {
        const code = generateCode();
        rooms.set(code, {
          players: new Map([[player.id, player]]),
          isPublic: true,
          hostId: player.id,
          mods: msg.mods || {}
        });
        player.roomCode = code;
        player.name = safeName(msg.name, 'Player');
        player.send({ type: 'created', code, isPublic: true });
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
        broadcastToRoom(player.roomCode, { ...msg, from: player.id, name: player.name }, player.id);
      }
      break;

    default:
      break;
  }
}

// ---- HTTP: POST /replay con JSON {id, type, ...}. Responde {"msgs": [...]} ----
const server = http.createServer((req, res) => {
  if (req.method !== 'POST' || req.url !== '/replay') {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found');
    return;
  }

  const chunks = [];
  let size = 0;
  req.on('data', (c) => {
    size += c.length;
    if (size > MAX_BODY) {
      req.destroy();
      return;
    }
    chunks.push(c);
  });

  req.on('end', () => {
    let msg = null;
    try {
      msg = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    } catch (e) {
      msg = null;
    }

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
      const player = makePlayer(sid, (obj) => {
        if (queue.length < MAX_QUEUE) queue.push(obj);
      });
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

// ---- WebSocket (mismo servidor HTTP) ----
const wss = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
  const id = 'w' + Math.random().toString(36).substring(2, 10);
  const player = makePlayer(id, (obj) => {
    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
  });
  console.log(`[+] Conectado: ${id}`);

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch (e) {
      return;
    }
    handleMessage(player, msg);
  });

  ws.on('close', () => {
    leaveRoom(player);
    console.log(`[-] Desconectado: ${id}`);
  });
});

// Sesiones HTTP inactivas: se sacan de la sala tras SESSION_TIMEOUT_MS sin actividad.
setInterval(() => {
  const now = Date.now();
  for (const [sid, s] of sessions) {
    if (now - s.lastSeen > SESSION_TIMEOUT_MS) {
      leaveRoom(s.player);
      sessions.delete(sid);
    }
  }
}, 15000);

server.listen(PORT, () => {
  console.log(`FNF Replay server en puerto ${PORT} (WebSocket + POST /replay)`);
});
