// «Остров Бури» — сервер игры.
// Раздаёт саму игру (папка public) и связывает игроков по коду комнаты через WebSocket,
// чтобы играть с другом без аккаунтов и без обмена длинными кодами.
// Внешних пакетов нет: нужен только Node.js 18 или новее.
// Запуск: node server.js   (порт берётся из переменной PORT, по умолчанию 8080)
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 8080;
const PUB = path.join(__dirname, 'public');
const TYPES = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.json': 'application/json', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png', '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon', '.webp': 'image/webp', '.txt': 'text/plain; charset=utf-8',
};

// ---- rooms: a name the players agreed on → the pages in it, each with its presence (the game's own state object)
const rooms = new Map();          // name → Map(id → { conn, p, timer })
const conns = new Set();
const NAME = /^[a-z0-9][a-z0-9_.-]{0,47}$/;
const ID = /^[a-z0-9]{6,24}$/;
const MAX_PEERS = 6;              // a squad is up to four people; two more places for someone reconnecting or waiting
const GRACE_MS = 15000;           // a page that lost its connection keeps its place this long
const MAX_MSG = 64 * 1024;
const MAX_PER_SEC = 120;
const BAD_KEYS = new Set(['__proto__', 'constructor', 'prototype']);
function clean(o){
  const out = {};
  if (o && typeof o === 'object' && !Array.isArray(o)) for (const k of Object.keys(o)) if (!BAD_KEYS.has(k)) out[k] = o[k];
  return out;
}

// ---- the site: the game itself, and a health check the game uses to find out it has a server
const server = http.createServer((req, res) => {
  let url;
  try { url = new URL(req.url, 'http://local'); } catch (e) { res.writeHead(400); res.end(); return; }
  if (url.pathname === '/ob/health'){
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    res.end(JSON.stringify({ ob: 1, rooms: rooms.size, players: conns.size }));
    return;
  }
  if (req.method !== 'GET' && req.method !== 'HEAD'){ res.writeHead(405); res.end(); return; }
  let p;
  try { p = decodeURIComponent(url.pathname); } catch (e) { res.writeHead(400); res.end(); return; }
  if (p === '/') p = '/index.html';
  const file = path.normalize(path.join(PUB, p));
  if (!file.startsWith(PUB + path.sep)){ res.writeHead(403); res.end(); return; }
  fs.readFile(file, (err, data) => {
    if (err){ res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }); res.end('Не найдено'); return; }
    const ext = path.extname(file).toLowerCase();
    res.writeHead(200, {
      'content-type': TYPES[ext] || 'application/octet-stream',
      'content-length': data.length,
      'cache-control': ext === '.html' ? 'no-cache' : 'public, max-age=86400',
      'x-content-type-options': 'nosniff',
    });
    res.end(req.method === 'HEAD' ? undefined : data);
  });
});

// ---- a minimal WebSocket (RFC 6455): text frames, fragments, ping/pong, close
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
server.on('upgrade', (req, socket) => {
  let pathname = '';
  try { pathname = new URL(req.url, 'http://local').pathname; } catch (e) {}
  const key = req.headers['sec-websocket-key'];
  if (pathname !== '/ob/ws' || !key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket'){
    socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
    return;
  }
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  attach(socket);
});
function frame(op, payload){
  const len = payload.length;
  let head;
  if (len < 126){ head = Buffer.alloc(2); head[1] = len; }
  else if (len < 65536){ head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  head[0] = 0x80 | op;
  return Buffer.concat([head, payload]);
}
function attach(socket){
  const conn = { socket, open: true, alive: true, room: null, name: null, id: null, buf: Buffer.alloc(0), frag: null, count: 0, sec: 0 };
  conn.sendRaw = (s) => { if (conn.open) try { socket.write(frame(1, Buffer.from(s, 'utf8'))); } catch (e) {} };
  conn.send = (o) => conn.sendRaw(JSON.stringify(o));
  conn.close = () => {
    if (!conn.open) return;
    conn.open = false;
    try { socket.write(frame(8, Buffer.alloc(0))); socket.end(); } catch (e) {}
  };
  conns.add(conn);
  socket.on('data', (chunk) => {
    conn.buf = conn.buf.length ? Buffer.concat([conn.buf, chunk]) : chunk;
    if (conn.buf.length > MAX_MSG * 2) return kill(conn);
    for (;;){
      const b = conn.buf;
      if (b.length < 2) break;
      const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f, off = 2;
      if (len === 126){ if (b.length < 4) break; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127){
        if (b.length < 10) break;
        const big = b.readBigUInt64BE(2);
        if (big > BigInt(MAX_MSG)) return kill(conn);
        len = Number(big); off = 10;
      }
      if (!masked || len > MAX_MSG) return kill(conn);   // browsers always mask what they send
      if (b.length < off + 4 + len) break;
      const mask = b.subarray(off, off + 4), data = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
      conn.buf = b.subarray(off + 4 + len);
      if (op === 8){ conn.close(); return kill(conn); }
      if (op === 9){ try { socket.write(frame(10, data)); } catch (e) {} continue; }
      if (op === 10){ conn.alive = true; continue; }
      if (op === 0 || op === 1 || op === 2){
        const part = op === 0 ? Buffer.concat([conn.frag || Buffer.alloc(0), data]) : data;
        if (part.length > MAX_MSG) return kill(conn);
        if (!fin){ conn.frag = part; continue; }
        conn.frag = null;
        conn.alive = true;
        onMessage(conn, part.toString('utf8'));
      }
    }
  });
  socket.on('close', () => left(conn));
  socket.on('error', () => left(conn));
}
function kill(conn){ conn.open = false; try { conn.socket.destroy(); } catch (e) {} left(conn); }
function left(conn){
  if (!conns.has(conn)) return;
  conns.delete(conn); conn.open = false;
  drop(conn, false);
}

// ---- the protocol: join a room, keep your presence there, hear everyone else's
//   → { t:'join', room, id, p }   ← { t:'joined', id, peers:[{ id, p }] }  or  { t:'full' }
//   → { t:'p', patch }            ← { t:'p', id, patch }   (a field set to null is removed)
//   → { t:'leave' }               ← { t:'peer', id, p } when someone (re)joins, { t:'gone', id } when they leave
function others(room, id, o){
  const s = JSON.stringify(o);
  for (const [pid, e] of room) if (pid !== id && e.conn) e.conn.sendRaw(s);
}
function onMessage(conn, text){
  const now = Date.now();
  if (now - conn.sec > 1000){ conn.sec = now; conn.count = 0; }
  if (++conn.count > MAX_PER_SEC) return;
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'join'){
    if (conn.room || typeof m.room !== 'string' || !NAME.test(m.room) || typeof m.id !== 'string' || !ID.test(m.id)) return;
    let room = rooms.get(m.room);
    if (!room){ room = new Map(); rooms.set(m.room, room); }
    let e = room.get(m.id);
    if (!e && room.size >= MAX_PEERS){ conn.send({ t: 'full' }); conn.close(); return; }
    if (!e){ e = { conn: null, p: {}, timer: null }; room.set(m.id, e); }
    if (e.timer){ clearTimeout(e.timer); e.timer = null; }
    if (e.conn && e.conn !== conn){ const old = e.conn; old.room = null; old.close(); }   // the same page came back on a new connection
    e.conn = conn; e.p = clean(m.p);
    conn.room = room; conn.name = m.room; conn.id = m.id;
    conn.send({ t: 'joined', id: m.id, peers: [...room].filter(([pid]) => pid !== m.id).map(([pid, x]) => ({ id: pid, p: x.p })) });
    others(room, m.id, { t: 'peer', id: m.id, p: e.p });
    return;
  }
  const room = conn.room;
  if (!room) return;
  const e = room.get(conn.id);
  if (!e || e.conn !== conn) return;
  if (m.t === 'p' && m.patch && typeof m.patch === 'object' && !Array.isArray(m.patch)){
    const patch = clean(m.patch);
    for (const k of Object.keys(patch)){ if (patch[k] === null) delete e.p[k]; else e.p[k] = patch[k]; }
    others(room, conn.id, { t: 'p', id: conn.id, patch });
  } else if (m.t === 'leave') drop(conn, true);
}
function drop(conn, now){
  const room = conn.room, id = conn.id, name = conn.name;
  conn.room = null;
  if (!room) return;
  const e = room.get(id);
  if (!e || e.conn !== conn) return;
  e.conn = null;
  const gone = () => {
    if (room.get(id) !== e || e.conn) return;
    room.delete(id);
    others(room, id, { t: 'gone', id });
    if (!room.size && rooms.get(name) === room) rooms.delete(name);
  };
  if (now) gone(); else e.timer = setTimeout(gone, GRACE_MS);
}

// a silent connection is checked with a ping, and closed if it doesn't answer
setInterval(() => {
  for (const conn of conns){
    if (!conn.alive){ kill(conn); continue; }
    conn.alive = false;
    try { conn.socket.write(frame(9, Buffer.alloc(0))); } catch (e) {}
  }
}, 25000);

server.listen(PORT, () => console.log('Остров Бури работает: http://localhost:' + PORT));
