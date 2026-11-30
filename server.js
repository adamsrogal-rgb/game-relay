const WebSocket = require('ws');
const wss = new WebSocket.Server({ port: process.env.PORT || 8080 });
const rooms = {};

wss.on('connection', (ws) => {
  let room = null;
  let peerId = 0;

  ws.on('message', (raw, isBinary) => {
    if (!isBinary) {
      const msg = raw.toString();
      if (msg.startsWith('HOST:')) {
        room = msg.slice(5).trim();
        peerId = 1;
        rooms[room] = { host: ws, clients: new Map() };
        ws.send('HOSTED:' + room);
        return;
      }
      if (msg.startsWith('JOIN:')) {
        const parts = msg.split(':');
        room = parts[1].trim();
        peerId = parseInt(parts[2], 10);
        if (!rooms[room] || rooms[room].host.readyState !== WebSocket.OPEN) {
          ws.send('ERR:NO_ROOM');
          return;
        }
        rooms[room].clients.set(peerId, ws);
        ws.send('JOINED:' + peerId);
        rooms[room].host.send('PEER_CONN:' + peerId);
        return;
      }
    } else if (room && rooms[room]) {
      if (peerId === 1) {
        const targetId = raw.readUInt32LE(0);
        const payload = raw.subarray(4);
        if (targetId === 0) {
          for (const client of rooms[room].clients.values()) {
            if (client.readyState === WebSocket.OPEN) client.send(payload, { binary: true });
          }
        } else {
          const target = rooms[room].clients.get(targetId);
          if (target && target.readyState === WebSocket.OPEN) target.send(payload, { binary: true });
        }
      } else {
        const header = Buffer.alloc(4);
        header.writeUInt32LE(peerId, 0);
        const framed = Buffer.concat([header, raw]);
        if (rooms[room].host.readyState === WebSocket.OPEN) {
          rooms[room].host.send(framed, { binary: true });
        }
      }
    }
  });

  ws.on('close', () => {
    if (!room || !rooms[room]) return;
    if (peerId === 1) {
      for (const client of rooms[room].clients.values()) {
        if (client.readyState === WebSocket.OPEN) client.send('HOST_LEFT');
      }
      delete rooms[room];
    } else {
      rooms[room].clients.delete(peerId);
      if (rooms[room].host.readyState === WebSocket.OPEN) {
        rooms[room].host.send('PEER_DISC:' + peerId);
      }
    }
  });
});
