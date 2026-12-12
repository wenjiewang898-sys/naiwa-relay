// Naiwa Relay: room-based WebSocket relay for Naiwa games.
// Protocol (JSON text frames):
//   client -> {t:"create", game:"nai-jing"}        => {t:"created", code:"12345"}
//   client -> {t:"join", game:"nai-jing", code}    => {t:"joined", code} ; host gets {t:"peer-joined"}
//   client -> {t:"msg", d:<any>}                   => peer gets {t:"msg", d:<any>}
//   peer disconnect                                => {t:"peer-left"}
//   client -> {t:"ping"}                           => {t:"pong"}
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const rooms = new Map(); // key: game + ':' + code -> {host, guest, created}

function makeCode() {
  for (let i = 0; i < 50; i++) {
    const c = String(Math.floor(10000 + Math.random() * 90000));
    let taken = false;
    for (const k of rooms.keys()) if (k.endsWith(':' + c)) { taken = true; break; }
    if (!taken) return c;
  }
  return String(Date.now() % 100000).padStart(5, '0');
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('naiwa-relay ok, rooms=' + rooms.size + '\n');
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  let roomKey = null, role = null;

  const send = (o) => { try { ws.send(JSON.stringify(o)); } catch (e) {} };
  const peer = () => {
    const r = rooms.get(roomKey);
    if (!r) return null;
    return role === 'host' ? r.guest : r.host;
  };

  ws.on('message', (data) => {
    let m;
    try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (m.t === 'ping') return send({ t: 'pong' });
    if (m.t === 'create') {
      const game = String(m.game || 'naiwa').slice(0, 32);
      const code = makeCode();
      roomKey = game + ':' + code; role = 'host';
      rooms.set(roomKey, { host: ws, guest: null, created: Date.now() });
      return send({ t: 'created', code });
    }
    if (m.t === 'join') {
      const game = String(m.game || 'naiwa').slice(0, 32);
      const code = String(m.code || '');
      const r = rooms.get(game + ':' + code);
      if (!r) return send({ t: 'error', msg: 'room-not-found' });
      if (r.guest) return send({ t: 'error', msg: 'room-full' });
      roomKey = game + ':' + code; role = 'guest';
      r.guest = ws;
      send({ t: 'joined', code });
      try { r.host.send(JSON.stringify({ t: 'peer-joined' })); } catch (e) {}
      return;
    }
    if (m.t === 'msg') {
      const p = peer();
      if (p && p.readyState === 1) { try { p.send(JSON.stringify({ t: 'msg', d: m.d })); } catch (e) {} }
      return;
    }
  });

  ws.on('close', () => {
    const r = rooms.get(roomKey);
    if (!r) return;
    const p = peer();
    if (p && p.readyState === 1) { try { p.send(JSON.stringify({ t: 'peer-left' })); } catch (e) {} }
    if (role === 'host') rooms.delete(roomKey);
    else r.guest = null;
  });
});

// heartbeat + stale room cleanup
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  });
  const now = Date.now();
  for (const [k, r] of rooms) {
    if (!r.guest && now - r.created > 30 * 60 * 1000) rooms.delete(k);
  }
}, 30000);

server.listen(PORT, '0.0.0.0', () => console.log('naiwa-relay listening on', PORT));
