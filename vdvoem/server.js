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

// Fixed room for two: seats by nick
// seats: { Dexter: socketId|null, Rita: socketId|null }
const seats = { Dexter: null, Rita: null };
const peerInfo = new Map(); // socketId -> { name }

function otherName(name) {
  return name === 'Dexter' ? 'Rita' : 'Dexter';
}

function broadcastPresence() {
  const online = {
    Dexter: !!seats.Dexter,
    Rita: !!seats.Rita
  };
  io.emit('presence', online);
}

io.on('connection', (socket) => {
  socket.emit('presence', { Dexter: !!seats.Dexter, Rita: !!seats.Rita });

  socket.on('claim', ({ name }) => {
    name = name === 'Rita' ? 'Rita' : 'Dexter';
    // seat taken by someone else?
    if (seats[name] && seats[name] !== socket.id) {
      socket.emit('err', { msg: name + ' уже в сети' });
      return;
    }
    // leave previous seat if any
    for (const n of ['Dexter', 'Rita']) {
      if (seats[n] === socket.id) seats[n] = null;
    }
    seats[name] = socket.id;
    peerInfo.set(socket.id, { name });
    socket.join('pair');
    socket.emit('claimed', { name });
    broadcastPresence();

    // if both online, notify each other
    const other = otherName(name);
    if (seats[other]) {
      io.to(seats[other]).emit('peer-joined', { name });
      socket.emit('peer-joined', { name: other });
    }
  });

  socket.on('signal', ({ data }) => {
    const me = peerInfo.get(socket.id);
    if (!me) return;
    const other = otherName(me.name);
    const oid = seats[other];
    if (oid) io.to(oid).emit('signal', { from: me.name, data });
  });

  socket.on('chat', ({ text }) => {
    const me = peerInfo.get(socket.id);
    if (!me) return;
    const t = (text || '').trim().slice(0, 400);
    if (!t) return;
    const other = otherName(me.name);
    const oid = seats[other];
    if (oid) io.to(oid).emit('chat', { from: me.name, name: me.name, text: t, ts: Date.now() });
  });

  socket.on('sync', (payload) => {
    const me = peerInfo.get(socket.id);
    if (!me) return;
    const other = otherName(me.name);
    const oid = seats[other];
    if (oid) io.to(oid).emit('sync', { ...payload, from: me.name, name: me.name });
  });

  socket.on('disconnect', () => {
    const me = peerInfo.get(socket.id);
    if (me) {
      if (seats[me.name] === socket.id) seats[me.name] = null;
      const other = otherName(me.name);
      const oid = seats[other];
      if (oid) io.to(oid).emit('peer-left', { name: me.name });
      peerInfo.delete(socket.id);
      broadcastPresence();
    }
  });
});

server.listen(PORT, () => console.log('Vdvoem on', PORT));
