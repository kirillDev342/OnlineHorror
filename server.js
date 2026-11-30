// «Отделение №6» — online co-op server.
// Serves index.html and relays game messages between players of the same room over WebSocket.
// The game logic (and the monster) runs in the browser of the room's host (the first player).
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 4;
const ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const html = fs.readFileSync(path.join(__dirname, 'index.html'));

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
    return res.end(html);
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }); res.end('Не найдено');
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 512 * 1024 });
const rooms = new Map(); // code -> { code, players: Map(id -> ws), host, started, next }

function newCode() { let c; do { c = ''; for (let i = 0; i < 4; i++) c += ALPHABET[Math.floor(Math.random() * ALPHABET.length)]; } while (rooms.has(c)); return c; }
function send(ws, m) { if (ws.readyState === 1) ws.send(JSON.stringify(m)); }
function roster(r) { return [...r.players.values()].map(p => ({ id: p.id, name: p.name, slot: p.slot })); }
function broadcast(r, m, except) { const s = JSON.stringify(m); for (const p of r.players.values()) if (p !== except && p.readyState === 1) p.send(s); }

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', data => {
    let m; try { m = JSON.parse(data); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'join') {
      if (ws.room) return;
      let code = String(m.room || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6); let r;
      if (code) {
        r = rooms.get(code);
        if (!r) return send(ws, { t: 'error', msg: 'Комната ' + code + ' не найдена. Проверь код или создай новую.' });
        if (r.players.size >= MAX_PLAYERS) return send(ws, { t: 'error', msg: 'Комната заполнена (максимум ' + MAX_PLAYERS + ').' });
      } else { code = newCode(); r = { code, players: new Map(), host: null, started: false, next: 1 }; rooms.set(code, r); }
      const used = new Set([...r.players.values()].map(p => p.slot)); let slot = 0; while (used.has(slot)) slot++;
      ws.id = 'p' + (r.next++); ws.slot = slot; ws.name = String(m.name || 'Игрок').slice(0, 16); ws.room = r;
      r.players.set(ws.id, ws); if (!r.host) r.host = ws.id;
      send(ws, { t: 'welcome', id: ws.id, room: code, host: r.host === ws.id, slot, started: r.started });
      broadcast(r, { t: 'roster', players: roster(r), host: r.host });
      console.log(`[${code}] ${ws.name} joined (${r.players.size} players)`);
      return;
    }
    const r = ws.room; if (!r) return;
    if (m.t === 'start') { if (r.host !== ws.id) return; r.started = true; broadcast(r, { t: 'start' }); return; }
    m.from = ws.id; const s = JSON.stringify(m);
    if (m.to) { const t = r.players.get(m.to); if (t && t.readyState === 1) t.send(s); }
    else for (const p of r.players.values()) if (p !== ws && p.readyState === 1) p.send(s);
  });
  ws.on('close', () => {
    const r = ws.room; if (!r) return;
    r.players.delete(ws.id);
    console.log(`[${r.code}] ${ws.name} left (${r.players.size} players)`);
    if (!r.players.size) { rooms.delete(r.code); return; }
    if (r.host === ws.id) r.host = r.players.keys().next().value;
    broadcast(r, { t: 'left', id: ws.id });
    broadcast(r, { t: 'roster', players: roster(r), host: r.host });
  });
});

// keep connections alive behind proxies and drop dead ones
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} } }, 25000);

server.listen(PORT, () => console.log('Отделение №6 online: http://localhost:' + PORT));
