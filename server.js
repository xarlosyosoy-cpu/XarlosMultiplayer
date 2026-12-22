const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 7777;
const server = http.createServer();
const wss = new WebSocket.Server({ server });

// roomCode -> { players: Map, isPublic: bool, hostId: string, mods: object }
const rooms = new Map();

function generateCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 5; i++) {
    code += chars[Math.floor(Math.random() * chars.length)];
  }
  return code;
}

function broadcastToRoom(roomCode, message, excludeId = null) {
  const room = rooms.get(roomCode);
  if (!room) return;

  for (const [id, player] of room.players) {
    if (id !== excludeId && player.ws.readyState === WebSocket.OPEN) {
      player.ws.send(JSON.stringify(message));
    }
  }
}

function sendToPlayer(roomCode, playerId, message) {
  const room = rooms.get(roomCode);
  if (!room) return;
  const player = room.players.get(playerId);
  if (player && player.ws.readyState === WebSocket.OPEN) {
    player.ws.send(JSON.stringify(message));
  }
}

wss.on('connection', (ws) => {
  const player = {
    id: Math.random().toString(36).substring(2, 10),
    ws: ws,
    roomCode: null,
    name: 'Player',
    mods: {}
  };

  console.log(`[+] Conectado: ${player.id}`);

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch (e) {
      return;
    }

    switch (msg.type) {

      // ======================
      // SALAS
      // ======================
      case 'create': {
        const code = generateCode();
        const isPublic = msg.public !== false;

        rooms.set(code, {
          players: new Map([[player.id, player]]),
          isPublic,
          hostId: player.id,
          mods: msg.mods || {}
        });

        player.roomCode = code;
        player.name = msg.name || 'Host';
        player.mods = msg.mods || {};

        ws.send(JSON.stringify({
          type: 'created',
          code,
          isPublic
        }));

        console.log(`[Sala] ${code} creada (${isPublic ? 'pública' : 'privada'})`);
        break;
      }

      case 'join': {
        const room = rooms.get(msg.code);
        if (!room) {
          ws.send(JSON.stringify({ type: 'error', message: 'Sala no encontrada' }));
          return;
        }
        if (room.players.size >= 4) {
          ws.send(JSON.stringify({ type: 'error', message: 'Sala llena' }));
          return;
        }

        player.roomCode = msg.code;
        player.name = msg.name || 'Player';
        player.mods = msg.mods || {};
        room.players.set(player.id, player);

        broadcastToRoom(msg.code, {
          type: 'player_joined',
          id: player.id,
          name: player.name,
          players: room.players.size
        }, player.id);

        ws.send(JSON.stringify({
          type: 'joined',
          code: msg.code,
          players: room.players.size,
          hostMods: room.mods
        }));
        break;
      }

      case 'join_random': {
        let found = null;
        for (const [code, room] of rooms) {
          if (room.isPublic && room.players.size < 4) {
            found = code;
            break;
          }
        }

        if (!found) {
          const newCode = generateCode();
          rooms.set(newCode, {
            players: new Map([[player.id, player]]),
            isPublic: true,
            hostId: player.id,
            mods: msg.mods || {}
          });
          player.roomCode = newCode;
          player.name = msg.name || 'Player';
          player.mods = msg.mods || {};

          ws.send(JSON.stringify({
            type: 'created',
            code: newCode,
            isPublic: true
          }));
        } else {
          const room = rooms.get(found);
          player.roomCode = found;
          player.name = msg.name || 'Player';
          player.mods = msg.mods || {};
          room.players.set(player.id, player);

          broadcastToRoom(found, {
            type: 'player_joined',
            id: player.id,
            name: player.name,
            players: room.players.size
          }, player.id);

          ws.send(JSON.stringify({
            type: 'joined',
            code: found,
            players: room.players.size,
            hostMods: room.mods
          }));
        }
        break;
      }

      // ======================
      // SEÑALIZACIÓN WEBRTC (P2P)
      // ======================
      case 'webrtc_offer':
      case 'webrtc_answer':
      case 'webrtc_ice': {
        if (!player.roomCode) return;
        sendToPlayer(player.roomCode, msg.to, {
          type: msg.type,
          from: player.id,
          data: msg.data
        });
        break;
      }

      // ======================
      // COMPROBACIÓN DE MODS
      // ======================
      case 'check_mods': {
        if (!player.roomCode) return;
        const room = rooms.get(player.roomCode);
        if (!room) return;

        if (player.id === room.hostId) {
          broadcastToRoom(player.roomCode, {
            type: 'mods_list',
            mods: room.mods || msg.mods || {}
          });
        }
        break;
      }

      case 'request_mod': {
        if (!player.roomCode) return;
        broadcastToRoom(player.roomCode, {
          type: 'mod_request',
          from: player.id,
          modName: msg.modName
        }, player.id);
        break;
      }

      // ======================
      // RELAY DE ARCHIVOS (fallback)
      // ======================
      case 'file_chunk': {
        if (!player.roomCode || !msg.to) return;
        sendToPlayer(player.roomCode, msg.to, {
          type: 'file_chunk',
          from: player.id,
          modName: msg.modName,
          chunkIndex: msg.chunkIndex,
          totalChunks: msg.totalChunks,
          data: msg.data
        });
        break;
      }

      case 'file_complete': {
        if (!player.roomCode || !msg.to) return;
        sendToPlayer(player.roomCode, msg.to, {
          type: 'file_complete',
          from: player.id,
          modName: msg.modName
        });
        break;
      }

      // ======================
      // MENSAJES DE JUEGO
      // ======================
      case 'game':
      case 'hit':
      case 'miss':
      case 'ping':
      case 'pong':
      case 'ready':
      case 'start':
      case 'chat': {
        if (player.roomCode) {
          broadcastToRoom(player.roomCode, {
            ...msg,
            from: player.id,
            name: player.name
          }, player.id);
        }
        break;
      }
    }
  });

  ws.on('close', () => {
    if (player.roomCode) {
      const room = rooms.get(player.roomCode);
      if (room) {
        room.players.delete(player.id);

        broadcastToRoom(player.roomCode, {
          type: 'player_left',
          id: player.id,
          players: room.players.size
        });

        if (room.players.size === 0) {
          rooms.delete(player.roomCode);
          console.log(`[Sala] ${player.roomCode} eliminada`);
        }
      }
    }
    console.log(`[-] Desconectado: ${player.id}`);
  });
});

server.listen(PORT, () => {
  console.log(`Servidor FNF Online corriendo en puerto ${PORT}`);
});
