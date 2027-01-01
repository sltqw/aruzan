const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' }, transports: ['websocket', 'polling'] });
const PORT = process.env.PORT || 3000;

app.use(express.static(path.join(__dirname, 'public')));
app.get('/health', (_req, res) => res.send('ok'));

const rooms = new Map(); // code -> { peers: Map<socketId, {name,id}> }

function genCode() {
  const c = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let s = '';
  for (let i = 0; i < 5; i++) s += c[Math.floor(Math.random() * c.length)];
  return s;
}
function genId() {
  return '#' + Math.floor(1000 + Math.random() * 9000) + '-' + 'ABCDEFXYZ'[Math.floor(Math.random() * 7)];
}

io.on('connection', (socket) => {
  let room = null;
  let info = null;

  socket.on('create', ({ name }) => {
    let code;
    do { code = genCode(); } while (rooms.has(code));
    info = { name: (name || 'Guest').slice(0, 20), id: genId(), socketId: socket.id };
    rooms.set(code, { peers: new Map([[socket.id, info]]), created: Date.now() });
    room = code;
    socket.join(code);
    socket.emit('created', { code, peerId: info.id, name: info.name });
  });

  socket.on('join', ({ code, name }) => {
    code = (code || '').toUpperCase().trim();
    const r = rooms.get(code);
    if (!r) return socket.emit('err', { msg: 'Room not found' });
    if (r.peers.size >= 2) return socket.emit('err', { msg: 'Room is full' });
    info = { name: (name || 'Guest').slice(0, 20), id: genId(), socketId: socket.id };
    r.peers.set(socket.id, info);
    room = code;
    socket.join(code);
    socket.emit('joined', { code, peerId: info.id, name: info.name });
    const other = [...r.peers.entries()].find(([id]) => id !== socket.id);
    if (other) {
      const [oid, oinfo] = other;
      socket.to(oid).emit('peer-joined', { peerId: info.id, name: info.name });
      socket.emit('peer-joined', { peerId: oinfo.id, name: oinfo.name });
    }
  });

  socket.on('signal', ({ data }) => {
    if (!room) return;
    const r = rooms.get(room);
    if (!r) return;
    for (const [sid] of r.peers) {
      if (sid !== socket.id) {
        io.to(sid).emit('signal', { from: info?.id, data });
        break;
      }
    }
  });

  socket.on('chat', ({ text }) => {
    if (!room || !info) return;
    const t = (text || '').trim().slice(0, 400);
    if (!t) return;
    socket.to(room).emit('chat', { from: info.id, name: info.name, text: t, ts: Date.now() });
  });

  // Generic sync for games / video / reactions
  socket.on('sync', (payload) => {
    if (!room) return;
    socket.to(room).emit('sync', { ...payload, from: info?.id, name: info?.name });
  });

  socket.on('disconnect', () => {
    if (!room) return;
    const r = rooms.get(room);
    if (!r) return;
    r.peers.delete(socket.id);
    if (r.peers.size === 0) rooms.delete(room);
    else socket.to(room).emit('peer-left', { peerId: info?.id });
    room = null;
    info = null;
  });
});

setInterval(() => {
  const now = Date.now();
  for (const [c, r] of rooms) {
    if (r.peers.size === 0 || now - r.created > 6 * 3600 * 1000) rooms.delete(c);
  }
}, 10 * 60 * 1000);

server.listen(PORT, () => console.log('Vdvoem on', PORT));
