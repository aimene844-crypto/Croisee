const express = require('express');
const { WebSocketServer } = require('ws');
const app = express();
app.use(express.static('public'));
const wss = new WebSocketServer({ server: app.listen(process.env.PORT || 3000) });
let waiting = null;
const send = (ws, m) => ws && ws.readyState === 1 && ws.send(JSON.stringify(m));

function leave(ws) {
  if (waiting === ws) waiting = null;
  const p = ws.peer;
  ws.peer = null;
  if (p) { p.peer = null; send(p, { type: 'left' }); }
}
function find(ws) {
  leave(ws);
  const w = waiting;
  if (w && w.readyState === 1 && !w.blocked.has(ws.ip) && !ws.blocked.has(w.ip)) {
    waiting = null;
    ws.peer = w; w.peer = ws;
    send(w, { type: 'match', caller: false });
    send(ws, { type: 'match', caller: true });
  } else if (!w || w.readyState !== 1) waiting = ws;
  else setTimeout(() => ws.readyState === 1 && !ws.peer && ws.searching && find(ws), 2000);
}
wss.on('connection', (ws, req) => {
  ws.ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress).split(',').pop().trim();
  ws.blocked = new Set();
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    if (m.type === 'find') { ws.searching = true; find(ws); }
    else if (m.type === 'stop') { ws.searching = false; leave(ws); }
    else if (m.type === 'report' && ws.peer) {
      console.log('SIGNALEMENT', new Date().toISOString(), ws.peer.ip);
      ws.blocked.add(ws.peer.ip); find(ws);
    } else if (m.type === 'signal') send(ws.peer, m);
  });
  ws.on('close', () => { ws.searching = false; leave(ws); });
});
