// server.js - Standalone Socket.io + HTTP server (runs on port 3001)
// This handles WebRTC signaling ONLY - no media relay = zero cost!
const { createServer } = require('http');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3001;
const FRONTEND_URL = process.env.FRONTEND_URL;

const httpServer = createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', rooms: rooms.size }));
    return;
  }
  res.writeHead(404);
  res.end();
});

const io = new Server(httpServer, {
  cors: {
    origin: [FRONTEND_URL, 'http://localhost:3000'],
    methods: ['GET', 'POST'],
    credentials: true,
  },
  pingTimeout: 20000,
  pingInterval: 10000,
});

// In-memory room state (fast, no DB call per signal)
// Structure: Map<roomId, { hostSocketId, activeCallSocketId, lobby: Set<socketId>, participants: Map<socketId, {userId, userName, status}> }>
const rooms = new Map();

function getRoomState(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, {
      hostSocketId: null,
      activeCallSocketId: null,
      lobby: new Set(),
      participants: new Map(),
    });
  }
  return rooms.get(roomId);
}

function broadcastLobbyUpdate(roomId) {
  const room = getRoomState(roomId);
  const lobbyList = [];
  room.lobby.forEach((sid) => {
    const p = room.participants.get(sid);
    if (p) lobbyList.push({ socketId: sid, userId: p.userId, userName: p.userName, waitingSince: p.joinedAt });
  });
  io.to(roomId).emit('lobby:update', { lobbyList, activeCallSocketId: room.activeCallSocketId, hostSocketId: room.hostSocketId });
}

io.on('connection', (socket) => {
  console.log(`[Socket] Connected: ${socket.id}`);

  // ─── JOIN ROOM ───────────────────────────────────────────────────────────────
  socket.on('room:join', ({ roomId, userId, userName, isHost }) => {
    socket.join(roomId);
    const room = getRoomState(roomId);

    room.participants.set(socket.id, { userId, userName, isHost: !!isHost, joinedAt: Date.now() });

    if (isHost) {
      room.hostSocketId = socket.id;
      console.log(`[Room ${roomId}] Host joined: ${userName}`);
    } else {
      room.lobby.add(socket.id);
      console.log(`[Room ${roomId}] ${userName} joined lobby (${room.lobby.size} waiting)`);
    }

    // Tell everyone about the update
    broadcastLobbyUpdate(roomId);

    // Let this user know their current status
    const inCall = room.activeCallSocketId === socket.id;
    socket.emit('room:joined', {
      status: isHost ? 'host' : 'lobby',
      position: isHost ? 0 : room.lobby.size,
      activeCallSocketId: room.activeCallSocketId,
    });
  });

  // ─── HOST: ADMIT USER FROM LOBBY ────────────────────────────────────────────
  socket.on('host:admit', ({ roomId, targetSocketId }) => {
    const room = getRoomState(roomId);
    if (room.hostSocketId !== socket.id) return; // Only host can admit

    // End previous call if active
    if (room.activeCallSocketId && room.activeCallSocketId !== targetSocketId) {
      const prevSocket = room.participants.get(room.activeCallSocketId);
      io.to(room.activeCallSocketId).emit('call:ended', { reason: 'host_admitted_new' });
      room.lobby.add(room.activeCallSocketId);
      console.log(`[Room ${roomId}] Moved ${prevSocket?.userName} back to lobby`);
    }

    room.lobby.delete(targetSocketId);
    room.activeCallSocketId = targetSocketId;

    // Signal both parties to start WebRTC
    io.to(targetSocketId).emit('call:admitted', { initiator: false, hostSocketId: room.hostSocketId });
    socket.emit('call:start', { initiator: true, peerSocketId: targetSocketId });

    console.log(`[Room ${roomId}] Host admitted ${room.participants.get(targetSocketId)?.userName}`);
    broadcastLobbyUpdate(roomId);
  });

  // ─── HOST: SEND BACK TO LOBBY ────────────────────────────────────────────────
  socket.on('host:send_to_lobby', ({ roomId, targetSocketId }) => {
    const room = getRoomState(roomId);
    if (room.hostSocketId !== socket.id) return;

    if (room.activeCallSocketId === targetSocketId) {
      room.activeCallSocketId = null;
    }
    room.lobby.add(targetSocketId);
    io.to(targetSocketId).emit('call:ended', { reason: 'sent_to_lobby' });
    broadcastLobbyUpdate(roomId);
  });

  // ─── HOST: END ROOM ──────────────────────────────────────────────────────────
  socket.on('host:end_room', ({ roomId }) => {
    const room = getRoomState(roomId);
    if (room.hostSocketId !== socket.id) return;

    io.to(roomId).emit('room:ended', { reason: 'host_ended' });
    rooms.delete(roomId);
    console.log(`[Room ${roomId}] Ended by host`);
  });

  // ─── WebRTC SIGNALING ────────────────────────────────────────────────────────
  // Pure pass-through: signal data goes directly to peer (no relay of media!)
  socket.on('webrtc:signal', ({ roomId, targetSocketId, signal }) => {
    io.to(targetSocketId).emit('webrtc:signal', { fromSocketId: socket.id, signal });
  });

  // ─── ICE CANDIDATE ───────────────────────────────────────────────────────────
  socket.on('webrtc:ice', ({ targetSocketId, candidate }) => {
    io.to(targetSocketId).emit('webrtc:ice', { fromSocketId: socket.id, candidate });
  });

  // ─── CHAT MESSAGE ────────────────────────────────────────────────────────────
  socket.on('chat:message', ({ roomId, message, userName }) => {
    io.to(roomId).emit('chat:message', {
      id: Date.now().toString(),
      message,
      userName,
      socketId: socket.id,
      timestamp: new Date().toISOString(),
    });
  });

  // ─── CALL ENDED BY PARTICIPANT ───────────────────────────────────────────────
  socket.on('call:leave', ({ roomId }) => {
    const room = rooms.get(roomId);
    if (!room) return;

    const participant = room.participants.get(socket.id);
    if (room.activeCallSocketId === socket.id) {
      room.activeCallSocketId = null;
      room.lobby.add(socket.id);
      // Notify host
      if (room.hostSocketId) {
        io.to(room.hostSocketId).emit('call:peer_left', { socketId: socket.id, userName: participant?.userName });
      }
      broadcastLobbyUpdate(roomId);
    }
  });

  // ─── DISCONNECT ──────────────────────────────────────────────────────────────
  socket.on('disconnecting', () => {
    socket.rooms.forEach((roomId) => {
      if (roomId === socket.id) return;
      const room = rooms.get(roomId);
      if (!room) return;

      const participant = room.participants.get(socket.id);
      room.participants.delete(socket.id);
      room.lobby.delete(socket.id);

      if (room.activeCallSocketId === socket.id) {
        room.activeCallSocketId = null;
        if (room.hostSocketId) {
          io.to(room.hostSocketId).emit('call:peer_left', { socketId: socket.id, userName: participant?.userName });
        }
      }

      if (room.hostSocketId === socket.id) {
        // Host left - notify all
        io.to(roomId).emit('room:host_left', { roomId });
        rooms.delete(roomId);
        console.log(`[Room ${roomId}] Host disconnected, room closed`);
        return;
      }

      broadcastLobbyUpdate(roomId);
      console.log(`[Room ${roomId}] ${participant?.userName || socket.id} disconnected`);
    });
  });
});

httpServer.listen(PORT, () => {
  console.log(`✅ Socket.io signaling server running on port ${PORT}`);
  console.log(`   Allowing connections from: ${FRONTEND_URL}`);
});
