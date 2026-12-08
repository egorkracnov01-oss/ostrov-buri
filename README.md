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
const MAX_PEERS = 4;              // the game pairs two people; a couple of extra tabs may look in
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
{
  "name": "ostrov-buri-server",
  "version": "1.0.0",
  "private": true,
  "description": "Остров Бури: сайт игры и комнаты для игры с другом",
  "main": "server.js",
  "scripts": {
    "start": "node server.js"
  },
  "engines": {
    "node": ">=18"
  }
}
<title>Остров Бури</title>
<meta name="claude:search" content="Браузерная 3D-игра в жанре королевской битвы: прыжок с дирижабля на остров, сбор оружия и припасов, стройка стен и рамп, буря сжимает круг. Можно играть одному против ботов, вдвоём с ботом-напарником или онлайн с другом — вместе против ботов или в дуэли один на один. Яркая низкополигональная графика, дневной цикл и погода.">
<link rel="artifact-thumbnail" href="thumb.jpg">
<meta name="claude:viewport-fit-sides" content="cover">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Russo+One&family=Rubik:wght@400;500;700&display=swap">
<style>
/* Layout: full-bleed 3D island; HUD pinned to the four screen corners; menus are left-weighted slabs over the live scene */
:root{
  --bg:#0b1322;
  --panel:rgba(9,15,28,.80);
  --panel-soft:rgba(9,15,28,.55);
  --line:rgba(226,232,255,.16);
  --fg:#f2f5fb;
  --dim:#a4b1c9;
  --storm:#b36bff;
  --storm-deep:#5b21b6;
  --sun:#ffc83d;
  --sun-ink:#2a1a00;
  --hp:#5ee06a;
  --shield:#4fb4ff;
  --danger:#ff5468;
  --wood:#d19a55;
  --display:'Russo One','Arial Black',Impact,sans-serif;
  --body:'Rubik','Segoe UI',system-ui,-apple-system,sans-serif;
  color-scheme:dark;
}
[hidden]{display:none!important}
html,body{height:100%}
body{margin:0;background:var(--bg);color:var(--fg);font-family:var(--body);overflow:hidden;-webkit-user-select:none;user-select:none}
#game{position:fixed;inset:0}
#game canvas{display:block;width:100%;height:100%}
kbd{font:12px/1 var(--display);background:var(--panel-soft);border:1px solid var(--line);border-bottom-width:2px;border-radius:4px;padding:4px 6px;color:var(--fg);white-space:nowrap}

/* ---------- HUD ---------- */
.hud{position:fixed;inset:0;pointer-events:none;font-family:var(--body)}
#stormTint{position:absolute;inset:0;background:radial-gradient(ellipse at center,rgba(150,70,255,.18),rgba(90,20,180,.55));opacity:0;transition:opacity .4s}
#vig{position:absolute;inset:0;box-shadow:inset 0 0 160px 40px rgba(255,40,60,.75);opacity:0}
#scope{position:absolute;inset:0;background:radial-gradient(circle at center,transparent 0,transparent 31vmin,rgba(0,0,0,.94) 31.3vmin)}
#scope::before,#scope::after{content:"";position:absolute;left:50%;top:50%;background:rgba(0,0,0,.85)}
#scope::before{width:62vmin;height:1px;transform:translate(-50%,-50%)}
#scope::after{width:1px;height:62vmin;transform:translate(-50%,-50%)}
#cross{position:absolute;left:50%;top:50%;width:0;height:0;--g:6px}
#cross i{position:absolute;background:#fff;box-shadow:0 0 0 1px rgba(0,0,0,.45)}
#cross .ct{left:-1px;width:2px;height:8px;top:calc(-1*var(--g) - 8px)}
#cross .cb{left:-1px;width:2px;height:8px;top:var(--g)}
#cross .cl{top:-1px;height:2px;width:8px;left:calc(-1*var(--g) - 8px)}
#cross .cr{top:-1px;height:2px;width:8px;left:var(--g)}
#cross .cd{left:-1.5px;top:-1.5px;width:3px;height:3px;border-radius:50%}
#cross.lock i{background:#ffb44a}
#hit{position:absolute;left:50%;top:50%;width:0;height:0;opacity:0}
#hit i{position:absolute;width:3px;height:9px;background:#fff;box-shadow:0 0 0 1px rgba(0,0,0,.4);left:-1.5px;top:-4.5px}
#hit i:nth-child(1){transform:rotate(45deg) translateY(-13px)}
#hit i:nth-child(2){transform:rotate(135deg) translateY(-13px)}
#hit i:nth-child(3){transform:rotate(225deg) translateY(-13px)}
#hit i:nth-child(4){transform:rotate(315deg) translateY(-13px)}
#hit.head i{background:var(--sun)}
#hit.kill i{background:var(--danger);height:13px}
#dirs{position:absolute;left:50%;top:50%;width:0;height:0}
.dir{position:absolute;left:-90px;top:-90px;width:180px;height:180px;border-radius:50%;border-top:6px solid rgba(255,70,90,.9);border-left:6px solid transparent;border-right:6px solid transparent;border-bottom:6px solid transparent;transition:opacity 1.1s linear}
#nums{position:absolute;inset:0;overflow:hidden}
.num{position:absolute;left:0;top:0;font:22px/1 var(--display);color:#fff;text-shadow:0 2px 0 rgba(0,0,0,.55);white-space:nowrap;will-change:transform,opacity}
.num.sh{color:#9fd8ff}
.num.head{color:var(--sun);font-size:28px}
.num.mat{color:#f3c27f;font-size:18px}
.num.veh{color:#c9d3df;font-size:17px}

#top{position:absolute;top:calc(14px + env(safe-area-inset-top,0px));left:50%;transform:translateX(-50%);display:flex;flex-direction:column;align-items:center;gap:6px}
#stormBox{display:flex;align-items:center;gap:10px;background:var(--panel);border:1px solid var(--line);padding:8px 14px;font:14px/1 var(--display);letter-spacing:.02em;white-space:nowrap}
#stormBox .dot{width:10px;height:10px;border-radius:50%;background:var(--storm);box-shadow:0 0 10px var(--storm)}
#stormBox.danger{border-color:var(--storm);background:rgba(70,20,130,.85)}
#trainBox{position:absolute;left:calc(16px + env(safe-area-inset-left,0px));top:calc(14px + env(safe-area-inset-top,0px));background:var(--panel);border:1px solid var(--line);border-top:3px solid var(--sun);padding:10px 12px;min-width:210px;display:grid;gap:6px}
#trainBox p{margin:0}
#trainBox .tt{font:15px/1 var(--display);color:var(--sun);letter-spacing:.04em;text-transform:uppercase}
#trainBox dl{margin:0;display:grid;gap:4px}
#trainBox dl div{display:flex;justify-content:space-between;gap:14px;align-items:baseline}
#trainBox dt{font-size:12px;color:var(--dim)}
#trainBox dd{margin:0;font:16px/1 var(--display);font-variant-numeric:tabular-nums}
#trAim{font:13px/1.3 var(--display);color:var(--sun)}
#trainBox .hint2{font-size:11px;color:var(--dim)}
.topts{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
.tbtn{font:14px/1.2 var(--body);text-align:left;background:var(--panel-soft);color:var(--fg);border:1px solid var(--line);padding:11px 12px;cursor:pointer}
.tbtn:hover{border-color:var(--fg)}
.tbtn[aria-pressed]::after{content:" · выкл";color:var(--dim)}
.tbtn[aria-pressed="true"]{border-color:var(--sun)}
.tbtn[aria-pressed="true"]::after{content:" · вкл";color:var(--sun)}
.tbtn:focus-visible{outline:2px solid var(--sun);outline-offset:2px}
@media (max-width:640px){ .topts{grid-template-columns:minmax(0,1fr)} }
#todBox{background:var(--panel-soft);border:1px solid var(--line);color:var(--dim);padding:4px 9px;font:12px/1 var(--display);letter-spacing:.03em;font-variant-numeric:tabular-nums}
#fpsBox{background:var(--panel-soft);border:1px solid var(--line);color:var(--hp);padding:3px 8px;font:11px/1 var(--display);letter-spacing:.03em;font-variant-numeric:tabular-nums}
#fpsBox.slow{color:var(--danger)}
#evBox{background:var(--panel);border:1px solid rgba(179,107,255,.6);color:#e9dcff;padding:5px 10px;font:12px/1 var(--display);letter-spacing:.03em;white-space:nowrap;font-variant-numeric:tabular-nums}
#evBox.on{background:rgba(70,20,130,.85);border-color:var(--storm);color:#fff}
#tutBox{margin-top:4px;width:min(440px,calc(100vw - 32px));box-sizing:border-box;background:var(--panel);border:1px solid var(--line);border-top:3px solid var(--sun);padding:10px 14px 12px;display:grid;gap:5px;text-align:center;transition:border-color .2s,background .2s}
#tutBox p{margin:0}
#tutBox .te{font-size:11px;letter-spacing:.12em;text-transform:uppercase;color:var(--sun)}
#tutBox .tn{font:20px/1.1 var(--display)}
#tutBox .td{font-size:13px;line-height:1.4;color:var(--fg)}
#tutBox .td kbd{font-size:11px;padding:2px 5px}
#tutBox .tc{color:var(--dim);font:12px/1 var(--display);font-variant-numeric:tabular-nums}
#tutBox .tc:empty{display:none}
#tutBox .prog{margin-top:2px;transition:none}
#tutBox.ok{border-color:var(--hp);background:rgba(20,70,35,.88)}
#tutBox.ok .tn::after{content:" ✓";color:var(--hp)}
body.touch #tutBox{width:min(360px,46vw);padding:7px 10px 8px;gap:3px}
body.touch #tutBox .tn{font-size:16px}
body.touch #tutBox .td{font-size:11px}
#buff{background:var(--panel);border:1px solid var(--sun);color:var(--sun);padding:5px 10px;font:12px/1 var(--display);letter-spacing:.04em}

#corner{position:absolute;top:calc(14px + env(safe-area-inset-top,0px));right:calc(14px + env(safe-area-inset-right,0px));display:grid;gap:6px;justify-items:end}
#mini{width:184px;height:184px;border:2px solid var(--line);background:#2b78bd;display:block}
#stats{display:flex;gap:6px}
#stats div{background:var(--panel);border:1px solid var(--line);padding:6px 10px;display:flex;align-items:baseline;gap:6px}
#stats b{font:18px/1 var(--display);font-variant-numeric:tabular-nums}
#stats span{font-size:11px;color:var(--dim);letter-spacing:.06em;text-transform:uppercase}

#feed{position:absolute;left:calc(16px + env(safe-area-inset-left,0px));top:calc(40% - 80px);display:flex;flex-direction:column;gap:4px;max-width:min(380px,40vw)}
.fi{background:var(--panel-soft);padding:5px 10px;font-size:13px;border-left:3px solid var(--line);transition:opacity .5s, transform .5s}
.fi b{font-weight:700}
.fi .me{color:var(--sun)}
.fi .w{color:var(--dim);font-size:12px}
.fi.out{opacity:0;transform:translateX(-12px)}
.fi.mine{border-left-color:var(--sun)}

#center{position:absolute;left:50%;top:24%;transform:translateX(-50%);text-align:center;width:min(90vw,720px)}
#bigMsg{font:clamp(26px,4vw,44px)/1.05 var(--display);color:#fff;text-shadow:0 3px 0 rgba(0,0,0,.35),0 0 24px rgba(0,0,0,.35);letter-spacing:.02em;text-wrap:balance}
#subMsg{margin-top:8px;font:500 16px/1.3 var(--body);color:#fff;text-shadow:0 1px 3px rgba(0,0,0,.8)}
#center.kill #bigMsg{color:var(--sun)}

#prompt{position:absolute;left:50%;bottom:calc(150px + env(safe-area-inset-bottom,0px));transform:translateX(-50%);background:var(--panel);border:1px solid var(--line);padding:9px 14px;font-size:14px;display:flex;align-items:center;gap:10px;white-space:nowrap}
#prompt .rn{font-weight:700}
#prompt{max-width:min(92vw,620px);white-space:normal}
#prompt kbd{flex:none}
#prompt .st{display:block;margin-top:3px;font-size:12px;color:var(--dim)}
#prompt .st .up{color:var(--hp)}
#prompt .st .down{color:var(--danger)}
#useBar{position:absolute;left:50%;top:calc(50% + 46px);transform:translateX(-50%);display:grid;gap:5px;justify-items:center}
#useBar span{font:13px var(--display);letter-spacing:.04em;text-shadow:0 1px 2px #000}
#useBar .track{width:180px;height:6px;background:rgba(0,0,0,.5);border:1px solid var(--line)}
#useBar i{display:block;height:100%;width:0;background:var(--sun)}

#mateBox{position:absolute;left:calc(18px + env(safe-area-inset-left,0px));bottom:calc(74px + env(safe-area-inset-bottom,0px));width:min(240px,32vw);display:grid;gap:3px;background:var(--panel-soft);border:1px solid var(--line);border-left:3px solid var(--shield);padding:6px 8px}
#mateBox p{margin:0;display:flex;justify-content:space-between;gap:8px;align-items:baseline;font-size:12px;color:var(--dim);white-space:nowrap}
#mateBox p b{font:13px/1 var(--display);font-weight:400;color:#9fd8ff;overflow:hidden;text-overflow:ellipsis}
#mateBox p span{overflow:hidden;text-overflow:ellipsis}
.mbar{height:5px;background:rgba(0,0,0,.45)}
.mbar.hp{height:7px}
.mbar i{display:block;height:100%;width:0;background:var(--hp);transition:width .15s}
.mbar.sh i{background:var(--shield)}
#mateBox.down{border-left-color:var(--danger)}
#mateBox.down .mbar.hp i{background:var(--danger)}
#mateBox.down p span{color:var(--danger)}
#mateBox.out{opacity:.55}
.fi .mt{color:#9fd8ff}
body.touch #mateBox{left:calc(12px + env(safe-area-inset-left,0px));top:calc(104px + env(safe-area-inset-top,0px));bottom:auto;width:min(190px,30vw);padding:4px 6px}
body.touch.duo #feed{top:calc(150px + env(safe-area-inset-top,0px))}
#vitals{position:absolute;left:calc(18px + env(safe-area-inset-left,0px));bottom:calc(18px + env(safe-area-inset-bottom,0px));display:grid;gap:6px;width:min(300px,34vw)}
.bar{position:relative;height:24px;background:var(--panel);border:1px solid var(--line);overflow:hidden;clip-path:polygon(0 0,100% 0,calc(100% - 10px) 100%,0 100%)}
.bar i{position:absolute;left:0;top:0;bottom:0;width:0;transition:width .15s}
.bar.hp i{background:var(--hp)}
.bar.sh i{background:var(--shield)}
.bar b{position:relative;z-index:1;display:block;padding-left:9px;font:17px/24px var(--display);text-shadow:0 1px 2px rgba(0,0,0,.7);font-variant-numeric:tabular-nums}
.bar.sh{height:16px}
.bar.sh b{font-size:12px;line-height:16px}

#right{position:absolute;right:calc(18px + env(safe-area-inset-right,0px));bottom:calc(18px + env(safe-area-inset-bottom,0px));display:grid;gap:8px;justify-items:end}
#matsBox{display:flex;align-items:center;gap:8px;background:var(--panel);border:1px solid var(--line);padding:6px 10px}
#matsBox b{font:18px/1 var(--display);font-variant-numeric:tabular-nums}
#matsBox .u{font-size:11px;color:var(--dim);text-transform:uppercase;letter-spacing:.06em}
.plank{width:22px;height:14px;background:repeating-linear-gradient(0deg,var(--wood) 0 4px,#8a5a2b 4px 5px);border:1px solid #6b4423}
#ammoBox{display:grid;justify-items:end;gap:2px;min-height:40px}
#ammoBox b{font:34px/1 var(--display);text-shadow:0 2px 0 rgba(0,0,0,.4);font-variant-numeric:tabular-nums}
#ammoBox span{font-size:13px;color:var(--fg);text-shadow:0 1px 2px #000}
#buildBar{display:flex;gap:6px}
.bp{display:grid;justify-items:center;gap:5px;background:var(--panel);border:2px solid var(--line);padding:7px 10px;font-size:12px;min-width:58px}
.bp.on{border-color:var(--shield);background:rgba(30,80,140,.85)}
.bp.cost{color:var(--dim);font-size:11px;border:none;background:none;align-self:end;min-width:0;padding:0 0 4px}

#hotbar{position:absolute;left:50%;bottom:calc(18px + env(safe-area-inset-bottom,0px));transform:translateX(-50%);display:flex;gap:6px}
.slot{--rc:var(--dim);position:relative;width:76px;height:62px;box-sizing:border-box;background:var(--panel);border:2px solid var(--line);display:grid;grid-template-rows:auto 1fr auto;padding:4px 6px 7px;transition:transform .12s}
.slot .k{font:11px/1 var(--display);color:var(--dim)}
.slot .n{font:500 12px/1.15 var(--body);align-self:center;overflow:hidden;white-space:nowrap;text-overflow:ellipsis}
.slot .a{font:14px/1 var(--display);text-align:right;font-variant-numeric:tabular-nums}
.slot .rar{position:absolute;left:0;right:0;bottom:0;height:4px;background:var(--rc)}
.slot.sel{border-color:var(--sun);transform:translateY(-6px)}
.slot.empty{background:var(--panel-soft)}
#mapWrap{position:absolute;inset:0;display:grid;place-items:center;align-content:center;gap:8px;background:rgba(5,9,18,.55)}
#bigmap{width:min(82vh,88vw,760px);height:min(82vh,88vw,760px);border:2px solid var(--line);display:block}
#mapWrap p{margin:0;font-size:13px;color:var(--dim)}

/* ---------- screens ---------- */
.screen{position:fixed;inset:0;display:flex;align-items:center;box-sizing:border-box;padding-left:max(16px,env(safe-area-inset-left,0px));padding-right:max(16px,env(safe-area-inset-right,0px));padding-block:calc(24px + env(safe-area-inset-top,0px)) calc(24px + env(safe-area-inset-bottom,0px));background:linear-gradient(90deg,rgba(6,10,20,.9) 0%,rgba(6,10,20,.66) 45%,rgba(6,10,20,.1) 85%);overflow-y:auto}
.slab{width:100%;max-width:580px;margin-left:clamp(0px,5vw,80px);display:grid;gap:20px;margin-block:auto}
.eyebrow{margin:0;font:500 12px/1.4 var(--body);letter-spacing:.18em;text-transform:uppercase;color:var(--storm)}
.title{margin:0;font:clamp(56px,10vw,112px)/.86 var(--display);color:var(--sun);text-transform:uppercase;letter-spacing:.005em;text-wrap:balance;text-shadow:0 6px 0 var(--storm-deep)}
.title2{margin:0;font:clamp(36px,6vw,60px)/.95 var(--display);color:var(--sun);text-transform:uppercase;text-wrap:balance;text-shadow:0 4px 0 var(--storm-deep)}
.lead{margin:0;font:400 17px/1.5 var(--body);color:var(--fg);max-width:46ch}
.opts{display:flex;flex-wrap:wrap;gap:14px 26px;align-items:end}
.opt{display:grid;gap:8px}
.lbl{font-size:12px;letter-spacing:.08em;text-transform:uppercase;color:var(--dim)}
.lbl b{color:var(--fg);font-family:var(--display);letter-spacing:0;margin-left:4px}
.seg{display:flex;flex-wrap:wrap;border:1px solid var(--line)}
.seg button{font:15px var(--display);background:transparent;color:var(--fg);border:0;padding:9px 16px;cursor:pointer}
.seg button+button{border-left:1px solid var(--line)}
.seg button[aria-checked="true"]{background:var(--fg);color:var(--bg)}
.seg button:focus-visible,.cta:focus-visible,.ghost:focus-visible,input:focus-visible{outline:2px solid var(--sun);outline-offset:2px}
input[type=range]{width:min(200px,70vw);accent-color:var(--sun)}
.cta-row{display:flex;flex-wrap:wrap;gap:12px;align-items:center}
.cta{font:22px/1 var(--display);text-transform:uppercase;letter-spacing:.03em;background:var(--sun);color:var(--sun-ink);border:0;padding:16px 34px;cursor:pointer;clip-path:polygon(0 0,100% 0,calc(100% - 14px) 100%,0 100%);transition:transform .12s}
.cta:hover{transform:translateY(-2px)}
.cta:disabled{opacity:.4;cursor:not-allowed;transform:none}
.ghost{font:15px/1 var(--display);background:transparent;color:var(--fg);border:1px solid var(--line);padding:14px 20px;cursor:pointer}
.ghost:hover{border-color:var(--fg)}
.hint{font-size:13px;color:var(--dim)}
.err{margin:0;color:var(--danger);font-size:14px}
.keys{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px 22px;padding-top:18px;border-top:1px solid var(--line)}
.keys div{display:flex;align-items:center;gap:10px;font-size:13px;color:var(--dim);min-width:0}
.keys kbd{flex:none}
.place{display:flex;align-items:flex-start;font-family:var(--display);color:var(--fg);line-height:.8}
.place span{font-size:40px;color:var(--storm);margin-top:10px}
.place b{font-size:clamp(96px,16vw,160px);font-weight:400}
.stats{margin:0;display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:0;border-block:1px solid var(--line)}
.stats div{padding:12px 0;display:grid;gap:4px}
.stats div+div{padding-left:14px;border-left:1px solid var(--line)}
.stats dt{font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:var(--dim)}
.stats dd{margin:0;font:24px/1 var(--display);font-variant-numeric:tabular-nums}
/* ---------- profile, achievements, toasts ---------- */
.slab.wide{max-width:840px}
.tabs{display:flex;flex-wrap:wrap;border-bottom:1px solid var(--line)}
.tabs button{font:14px var(--display);background:none;border:0;border-bottom:3px solid transparent;color:var(--dim);padding:10px 14px;cursor:pointer}
.tabs button[aria-selected="true"]{color:var(--fg);border-bottom-color:var(--sun)}
.tabs button:focus-visible{outline:2px solid var(--sun);outline-offset:-2px}
.tabs b{color:var(--sun);font-weight:400;margin-left:4px}
.pan{display:grid;gap:18px}
#statGrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:8px}
.tile{background:var(--panel-soft);border:1px solid var(--line);padding:10px 12px;display:grid;gap:5px;min-width:0}
.tile span{font-size:11px;color:var(--dim);letter-spacing:.05em;text-transform:uppercase}
.tile b{font:22px/1 var(--display);font-weight:400;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
#weapBars{display:grid;gap:6px}
.wbar{display:grid;grid-template-columns:minmax(0,150px) minmax(0,1fr) 40px;gap:10px;align-items:center;font-size:13px}
.wbar span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.wbar i{height:8px;background:linear-gradient(90deg,var(--sun) var(--w),rgba(255,255,255,.08) var(--w))}
.wbar b{font:14px var(--display);font-weight:400;text-align:right;font-variant-numeric:tabular-nums}
#achGrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(240px,1fr));gap:8px}
.ach{display:flex;gap:12px;align-items:flex-start;background:var(--panel-soft);border:1px solid var(--line);padding:10px 12px;min-width:0}
.ach:not(.got){opacity:.62}
.ach.got{border-color:rgba(255,200,61,.5)}
.ach p{margin:0}
.an{font:15px/1.15 var(--display)}
.ad{font-size:12px;color:var(--dim);margin-top:3px}
.ach small{display:block;margin-top:5px;font-size:11px;color:var(--dim)}
.prog{display:block;height:5px;margin-top:7px;background:linear-gradient(90deg,var(--sun) var(--w),rgba(255,255,255,.1) var(--w))}
.badge{flex:none;width:18px;height:18px;margin:4px 2px 0;transform:rotate(45deg);background:var(--line)}
.ach.got .badge,.toast .badge{background:var(--sun);box-shadow:0 0 0 3px rgba(255,200,61,.22)}
.histwrap{overflow-x:auto}
.hist{width:100%;border-collapse:collapse;font-size:13px;font-variant-numeric:tabular-nums}
.hist th{text-align:left;font-weight:500;font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:var(--dim);padding:6px 8px;border-bottom:1px solid var(--line)}
.hist td{padding:8px;border-bottom:1px solid var(--line);white-space:nowrap}
.hist tr.win td{color:var(--sun)}
.ghost.danger{border-color:rgba(255,84,104,.5);color:var(--danger)}
#endExtra{display:grid;gap:8px}
#endExtra p{margin:0}
.achmini{display:flex;flex-wrap:wrap;gap:6px}
.chip{font:13px var(--display);background:rgba(255,200,61,.12);border:1px solid rgba(255,200,61,.5);color:var(--sun);padding:5px 10px}
#toasts{position:fixed;right:calc(16px + env(safe-area-inset-right,0px));top:calc(250px + env(safe-area-inset-top,0px));display:grid;gap:8px;z-index:50;pointer-events:none;width:min(320px,calc(100vw - 32px))}
.toast{display:flex;gap:12px;align-items:center;background:var(--panel);border:1px solid var(--line);border-left:4px solid var(--sun);padding:10px 14px;transform:translateX(30px);opacity:0;transition:transform .35s,opacity .35s}
.toast.in{transform:none;opacity:1}
.toast p{margin:0}
.toast .te{font-size:11px;letter-spacing:.12em;text-transform:uppercase;color:var(--sun)}
.toast .tn{margin-top:2px;font:16px/1.1 var(--display)}
.toast .td{margin-top:2px;font-size:12px;color:var(--dim)}
/* ---------- character customisation: panel left, live 3D figure on the right (on top for narrow screens) ---------- */
#custom{background:linear-gradient(90deg,rgba(6,10,20,.92) 0%,rgba(6,10,20,.78) 38%,rgba(6,10,20,0) 62%);cursor:grab}
#custom.drag{cursor:grabbing}
#custom .slab{cursor:auto;gap:16px}
.cname{display:flex;flex-wrap:wrap;gap:8px 16px;align-items:end}
#cName{font:18px/1 var(--display);background:var(--panel-soft);color:var(--fg);border:1px solid var(--line);padding:10px 12px;width:min(300px,100%);box-sizing:border-box;-webkit-user-select:text;user-select:text}
#cName::placeholder{color:var(--dim)}
.cpan{display:grid;gap:14px}
.crow{display:grid;gap:7px}
.sws{display:flex;flex-wrap:wrap;gap:6px}
.sw{width:30px;height:30px;padding:0;border:2px solid rgba(255,255,255,.18);background:var(--c);cursor:pointer;box-shadow:inset 0 -6px 0 rgba(0,0,0,.18)}
.sw:hover{border-color:rgba(255,255,255,.6)}
.sw[aria-checked="true"]{border-color:var(--sun);box-shadow:0 0 0 2px var(--bg),0 0 0 4px var(--sun)}
.sw:focus-visible{outline:2px solid var(--fg);outline-offset:3px}
.seg button.lock{color:var(--dim)}
.seg button.lock::before{content:"";display:inline-block;width:6px;height:6px;margin-right:8px;vertical-align:2px;border:1.5px solid currentColor;transform:rotate(45deg)}
.seg button.try{outline:1px dashed var(--sun);outline-offset:-4px}
.seg.sm{border:0;gap:4px}
.seg.sm button,.seg.sm button+button{font-size:14px;padding:8px 12px;border:1px solid var(--line)}
#cHint{min-height:1.4em;margin:0}
#cHint b{color:var(--sun);font-weight:500}
.newdot{display:inline-block;margin-left:8px;padding:3px 6px;font:11px/1 var(--body);font-weight:700;letter-spacing:.06em;text-transform:uppercase;background:var(--sun);color:var(--sun-ink);vertical-align:2px}
.toast .un,.ach small.rw{color:var(--sun)}
/* ---------- weekly challenge ---------- */
.chcard{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:12px 16px;align-items:center;padding:12px 14px;background:linear-gradient(100deg,rgba(91,33,182,.45),rgba(9,15,28,.55) 70%);border:1px solid rgba(179,107,255,.5);border-left:3px solid var(--storm)}
.chcard p{margin:0}
.chi{display:grid;gap:4px;min-width:0}
.chcard .lbl{color:#d6b4ff}
.chn{font:19px/1.1 var(--display);color:#fff}
.chd{font-size:13px;line-height:1.4;color:#e4dcf5}
.chrw{color:var(--sun)}
.chrec{color:var(--sun);font-weight:700}
#endCh{border-left-color:var(--storm)}
#endChBody{display:grid;gap:6px}
@media (max-width:640px){ .chcard{grid-template-columns:minmax(0,1fr)} .chcard .cta{justify-self:start} }
/* ---------- death replay ---------- */
#replayUI{position:fixed;inset:0;z-index:8;pointer-events:none}
#replayUI::before,#replayUI::after{content:"";position:absolute;left:0;right:0;height:9vh;background:#000}
#replayUI::before{top:0}
#replayUI::after{bottom:0}
.rptop{position:absolute;left:50%;top:calc(9vh + 12px);transform:translateX(-50%);display:flex;align-items:center;gap:10px;background:var(--panel);border:1px solid var(--line);padding:8px 14px;white-space:nowrap;max-width:calc(100vw - 32px);z-index:1}
.rpbadge{font:12px/1 var(--display);letter-spacing:.1em;text-transform:uppercase;background:var(--danger);color:#fff;padding:4px 7px}
.rpwho{font-size:14px;overflow:hidden;text-overflow:ellipsis}
.rpwho b{font-weight:700}
.rpprog{position:absolute;left:0;right:0;bottom:9vh;height:3px;background:rgba(255,255,255,.15);z-index:1}
.rpprog i{display:block;height:100%;width:0;background:var(--danger)}
.rpslow{position:absolute;left:50%;top:calc(9vh + 58px);transform:translateX(-50%);font:12px/1 var(--display);letter-spacing:.14em;text-transform:uppercase;color:var(--sun);opacity:0;transition:opacity .3s;z-index:1}
#replayUI.slow .rpslow{opacity:1}
#rpSkip{position:absolute;right:calc(16px + env(safe-area-inset-right,0px));bottom:calc(9vh + 14px);pointer-events:auto;font:14px/1 var(--display);background:var(--panel);color:var(--fg);border:1px solid var(--line);padding:10px 16px;cursor:pointer;z-index:1}
#rpSkip:hover{border-color:var(--fg)}
#rpHint{position:absolute;left:50%;bottom:calc(9vh - 30px);transform:translateX(-50%);margin:0;font-size:12px;color:#c8cfda;z-index:2;white-space:nowrap}
.recap p{margin:0;font-size:14px;line-height:1.45}
.recap b{font-weight:700}
.recap .rcmain{font:17px/1.3 var(--display)}
.recap .rcmain b{font-weight:400;color:var(--danger)}
.rclist{display:grid;gap:4px;margin-top:4px}
.rclist div{display:grid;grid-template-columns:minmax(0,1.2fr) minmax(0,1fr) auto auto;gap:10px;font-size:13px;color:var(--dim)}
.rclist div span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.rclist div span:first-child{color:var(--fg)}
.rclist div b{color:var(--danger);font-variant-numeric:tabular-nums}
.recap .rctip{color:var(--sun);font-size:13px}
#endRecap{display:grid;gap:8px;border-left-color:var(--danger)}
#endRecapBody{display:grid;gap:6px}
#recapPanel{position:absolute;right:calc(14px + env(safe-area-inset-right,0px));top:calc(250px + env(safe-area-inset-top,0px));width:min(360px,calc(100vw - 32px));display:grid;gap:6px;background:var(--panel);border:1px solid var(--line);border-left:4px solid var(--danger);padding:10px 12px;pointer-events:none}
#recapPanel #recapBody{display:grid;gap:5px}
/* ---------- cloud save ---------- */
.cloudst{margin:0;font-size:12px;color:var(--dim)}
.cloudst::before{content:"";display:inline-block;width:7px;height:7px;margin-right:7px;border-radius:50%;background:var(--dim);vertical-align:1px}
.cloudst.ok::before{background:var(--hp)}
.cloudst.saving::before{background:var(--shield)}
.cloudst.error::before,.cloudst.conflict::before{background:var(--danger)}
.cloudst.conflict{color:var(--danger)}
.cpgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px}
.cpcard{display:grid;gap:10px;justify-items:start;padding:14px;background:var(--panel-soft);border:1px solid var(--line)}
.cpcard p{margin:0}
.cpv{font:17px/1.35 var(--display);color:var(--fg)}
/* ---------- leaderboard ---------- */
.bdjoin{display:grid;gap:10px;justify-items:start;padding:12px 14px;background:var(--panel-soft);border:1px solid var(--line);border-left:3px solid var(--sun)}
.bdjoin p{margin:0;font-size:14px;line-height:1.45}
.bdjoin b{color:var(--sun);font-weight:500}
.cta.sm{font-size:16px;padding:12px 22px}
.hist.board td:first-child{font-family:var(--display);color:var(--dim);width:2.5em}
.hist.board tr.top td:first-child{color:var(--sun)}
.hist.board tr.me td{background:rgba(255,200,61,.1)}
.hist.board .bdn{max-width:220px;overflow:hidden;text-overflow:ellipsis}
.hist.board .you{font:11px/1 var(--body);font-weight:700;letter-spacing:.06em;text-transform:uppercase;background:var(--sun);color:var(--sun-ink);padding:2px 5px;margin-left:6px}
.bdx{font:11px/1 var(--body);background:none;border:1px solid rgba(255,84,104,.5);color:var(--danger);padding:3px 6px;margin-left:8px;cursor:pointer}
/* ---------- online duo ---------- */
.olbox{display:grid;gap:14px;padding:14px;background:var(--panel-soft);border:1px solid var(--line);border-left:3px solid var(--shield)}
.olbox p{margin:0}
.oljoin{display:flex;flex-wrap:wrap;gap:10px;align-items:end}
#olCode{font:18px/1 var(--display);background:rgba(0,0,0,.25);color:var(--fg);border:1px solid var(--line);padding:10px 12px;width:min(220px,100%);box-sizing:border-box;text-transform:uppercase;-webkit-user-select:text;user-select:text}
#olCode::placeholder{color:var(--dim);text-transform:none}
.olcode{font:clamp(34px,7vw,52px)/1 var(--display);color:var(--sun);letter-spacing:.04em;text-transform:uppercase;-webkit-user-select:text;user-select:text}
.olppl{margin:0;padding:0;list-style:none;display:grid;gap:6px}
.olppl li{display:flex;gap:10px;align-items:center;font-size:15px}
.olppl li::before{content:"";width:9px;height:9px;border-radius:50%;background:var(--dim);flex:none}
.olppl li.on::before{background:var(--hp)}
.olppl li.wait{color:var(--dim)}
.olppl b{font:16px/1.2 var(--display);font-weight:400;color:var(--fg)}
#olMsg.bad{color:var(--danger)}
.olsec{display:grid;gap:12px}
.olsec+.olsec{padding-top:14px;border-top:1px solid var(--line)}
.dcbox{display:grid;gap:10px}
.dcstep{font-size:15px;line-height:1.5;color:var(--fg)}
#dcOut,#dcIn{font:13px/1.35 ui-monospace,Menlo,Consolas,monospace;background:rgba(0,0,0,.25);color:var(--fg);border:1px solid var(--line);padding:10px 12px;width:100%;box-sizing:border-box;resize:vertical;word-break:break-all;-webkit-user-select:text;user-select:text}
#dcIn::placeholder{color:var(--dim);font-family:var(--body)}
/* ---------- player level ---------- */
.lvlcard{display:grid;grid-template-columns:auto minmax(0,1fr);gap:14px;align-items:center;padding:12px 14px;background:var(--panel-soft);border:1px solid var(--line);border-left:3px solid var(--storm)}
.lvlcard p{margin:0}
.lvlcard b{font:16px/1 var(--display);font-weight:400;color:var(--fg)}
.lvi{display:grid;gap:6px;min-width:0}
.lvi .prog{margin:0;height:7px;background:linear-gradient(90deg,var(--storm) var(--w),rgba(255,255,255,.1) var(--w))}
.lvb{display:grid;place-items:center;width:46px;height:46px;font:20px/1 var(--display);color:#fff;background:var(--storm-deep);border:2px solid var(--storm);clip-path:polygon(50% 0,100% 25%,100% 75%,50% 100%,0 75%,0 25%)}
.lvb.sm{width:34px;height:34px;font-size:15px}
.xptot{font:18px/1 var(--display);font-weight:400;color:var(--storm)}
.xplist{display:grid;gap:4px;font-size:13px}
.xplist div{display:flex;justify-content:space-between;gap:12px;color:var(--dim)}
.xplist b{font:13px/1 var(--display);font-weight:400;color:var(--fg);font-variant-numeric:tabular-nums}
.lvrow{display:grid;grid-template-columns:auto minmax(0,1fr);gap:10px;align-items:center}
.lvrow .prog{margin:0;height:8px;background:linear-gradient(90deg,var(--storm) var(--w),rgba(255,255,255,.1) var(--w))}
.lvrow .prog.fill{transition:--w 1.2s}
#endXp.up{border-left-color:var(--storm);box-shadow:0 0 0 1px rgba(179,107,255,.4)}
#endXp.up #endLvTxt b{color:var(--storm);font-weight:500}
@property --w{syntax:'<percentage>';inherits:true;initial-value:0%}
/* ---------- daily quests ---------- */
.daily{display:grid;gap:10px;padding:12px 14px;background:var(--panel-soft);border:1px solid var(--line);border-left:3px solid var(--sun)}
.daily p{margin:0}
.dhead{display:flex;justify-content:space-between;align-items:baseline;gap:6px 14px;flex-wrap:wrap}
.dhead .lbl{color:var(--sun)}
.dlist{display:grid;gap:10px}
.qrow{display:grid;grid-template-columns:auto minmax(0,1fr) auto auto;gap:10px;align-items:center}
.qrow p{font-size:14px;line-height:1.3}
.qrow .prog{margin-top:5px}
.qrow > b{font:13px/1 var(--display);font-weight:400;font-variant-numeric:tabular-nums;color:var(--dim);white-space:nowrap}
.qck{width:10px;height:10px;transform:rotate(45deg);border:2px solid var(--line)}
.qrow.done .qck{background:var(--hp);border-color:var(--hp)}
.qrow.done p,.qrow.done > b{color:var(--hp)}
.qrow.done .prog{background:var(--hp)}
.qplus{color:var(--sun);font-weight:500}
.qnote{color:var(--dim);font-size:12px}
body.nobuild #matsBox,body.nobuild #buildBar,body.nobuild #tcBuild,body.nobuild #tcPieces{display:none!important}
.qr{font:12px/1 var(--body);background:none;border:1px solid var(--line);color:var(--dim);padding:6px 8px;cursor:pointer}
.qr:hover{color:var(--fg);border-color:var(--fg)}
.qr:focus-visible{outline:2px solid var(--sun);outline-offset:2px}
#dailyReward b{color:var(--fg);font-weight:500}
@media (max-width:640px){ .qrow{grid-template-columns:auto minmax(0,1fr) auto} .qr{grid-column:2 / -1;justify-self:start} }
@media (max-width:999px){
  #custom{align-items:flex-start;background:linear-gradient(180deg,rgba(6,10,20,0) 0,rgba(6,10,20,0) 30vh,rgba(6,10,20,.9) 42vh)}
  #custom .slab{margin-top:40vh;margin-left:auto;margin-right:auto}
}
@media (max-width:640px){
  .keys{grid-template-columns:minmax(0,1fr)}
  #toasts{top:auto;bottom:calc(96px + env(safe-area-inset-bottom,0px))}
  .stats{grid-template-columns:repeat(2,minmax(0,1fr))}
  .stats div:nth-child(3){padding-left:0;border-left:0}
  .screen{background:rgba(6,10,20,.82)}
  #mini{width:120px;height:120px}
  .slot{width:52px;height:52px}
  .slot .n{font-size:10px}
}
/* ---------- touch controls: left thumb runs, right thumb looks and fires ---------- */
.screen{z-index:10}
#touchUI{position:fixed;inset:0;z-index:5;touch-action:none;-webkit-touch-callout:none;-webkit-tap-highlight-color:transparent}
.tcb{position:absolute;display:grid;place-items:center;align-content:center;gap:3px;width:var(--s,58px);height:var(--s,58px);box-sizing:border-box;border-radius:50%;background:rgba(9,15,28,.48);border:2px solid rgba(255,255,255,.38);color:#fff;font:11px/1 var(--display);letter-spacing:.02em;text-transform:uppercase;text-align:center;text-shadow:0 1px 2px rgba(0,0,0,.6)}
.tcb b{font:13px/1 var(--display);font-weight:400;font-variant-numeric:tabular-nums}
.tcb.on{background:rgba(255,200,61,.88);border-color:var(--sun);color:var(--sun-ink);text-shadow:none}
.tcb.down{background:rgba(255,255,255,.32)}
.tcb.sq{border-radius:10px}
#tcFire{--s:86px;right:calc(22px + env(safe-area-inset-right,0px));bottom:calc(82px + env(safe-area-inset-bottom,0px));background:rgba(130,20,40,.45);border-color:rgba(255,110,125,.85)}
#tcFire.down{background:rgba(255,84,104,.55)}
.ic-fire{width:24px;height:24px;border:3px solid #fff;border-radius:50%;box-sizing:border-box;position:relative}
.ic-fire::after{content:"";position:absolute;left:50%;top:50%;width:6px;height:6px;margin:-3px 0 0 -3px;border-radius:50%;background:#fff}
#tcJump{--s:64px;right:calc(116px + env(safe-area-inset-right,0px));bottom:calc(14px + env(safe-area-inset-bottom,0px))}
#tcAim{--s:56px;right:calc(120px + env(safe-area-inset-right,0px));bottom:calc(98px + env(safe-area-inset-bottom,0px))}
#tcReload{--s:48px;right:calc(40px + env(safe-area-inset-right,0px));bottom:calc(182px + env(safe-area-inset-bottom,0px));font-size:9px}
#tcPing{--s:50px;right:calc(178px + env(safe-area-inset-right,0px));bottom:calc(170px + env(safe-area-inset-bottom,0px));font-size:9px;border-color:rgba(79,180,255,.85);background:rgba(20,60,110,.5)}
#tcBuild{--s:56px;right:calc(106px + env(safe-area-inset-right,0px));bottom:calc(166px + env(safe-area-inset-bottom,0px));font-size:10px}
#tcPause{--s:44px;left:calc(12px + env(safe-area-inset-left,0px));top:calc(10px + env(safe-area-inset-top,0px))}
#tcPause::before,#tcPause::after{content:"";position:absolute;top:14px;width:5px;height:14px;background:#fff;border-radius:1px}
#tcPause::before{left:12px}
#tcPause::after{right:12px}
#tcLight{--s:44px;left:calc(64px + env(safe-area-inset-left,0px));top:calc(10px + env(safe-area-inset-top,0px));font-size:9px}
#tcPieces{position:absolute;left:50%;transform:translateX(-50%);bottom:calc(68px + env(safe-area-inset-bottom,0px));display:flex;gap:6px}
#tcPieces .tcb{position:static;--s:auto;width:auto;height:40px;padding:0 14px;font-size:12px}
#tcStick{position:absolute;left:calc(96px + env(safe-area-inset-left,0px));bottom:calc(96px + env(safe-area-inset-bottom,0px));width:124px;height:124px;margin:0 0 -62px -62px;border-radius:50%;border:2px solid rgba(255,255,255,.3);background:rgba(9,15,28,.22);pointer-events:none;opacity:.55}
#tcStick.act{opacity:1;margin:-62px 0 0 -62px}
#tcStick i{position:absolute;left:50%;top:50%;width:54px;height:54px;margin:-27px 0 0 -27px;border-radius:50%;background:rgba(255,255,255,.55);box-shadow:0 2px 8px rgba(0,0,0,.3)}
#tcTurn{position:absolute;left:50%;top:40%;transform:translateX(-50%);margin:0;background:var(--panel);border:1px solid var(--sun);padding:10px 14px;font-size:14px;text-align:center;width:min(300px,80vw);pointer-events:none}
.tap{background:var(--sun);color:var(--sun-ink);border-color:var(--sun)}
body.touch #hud{z-index:6}
body.touch .slot,body.touch #prompt,body.touch #mini,body.touch #mapWrap{pointer-events:auto}
body.touch #prompt{bottom:calc(66px + env(safe-area-inset-bottom,0px));cursor:pointer}
body.touch #vitals{left:calc(12px + env(safe-area-inset-left,0px));top:calc(62px + env(safe-area-inset-top,0px));bottom:auto;width:min(190px,30vw);gap:4px}
body.touch .bar{height:18px}
body.touch .bar b{font-size:13px;line-height:18px}
body.touch .bar.sh{height:12px}
body.touch .bar.sh b{font-size:10px;line-height:12px}
body.touch #feed{top:calc(118px + env(safe-area-inset-top,0px));max-width:min(300px,36vw)}
body.touch .fi{font-size:11px;padding:3px 8px}
body.touch #trainBox{top:calc(118px + env(safe-area-inset-top,0px));min-width:170px;padding:8px 10px}
body.touch #mini{width:104px;height:104px}
body.touch #stats div{padding:4px 7px}
body.touch #stats b{font-size:14px}
body.touch #stormBox{font-size:12px;padding:6px 10px}
body.touch #right{top:calc(12px + env(safe-area-inset-top,0px));bottom:auto;right:calc(130px + env(safe-area-inset-right,0px))}
body.touch #matsBox,body.touch #buildBar,body.touch #wName{display:none}
body.touch #ammoBox{min-height:0}
body.touch #ammoBox b{font-size:22px}
body.touch #hotbar{bottom:calc(10px + env(safe-area-inset-bottom,0px));gap:4px}
body.touch .slot{width:48px;height:48px;padding:3px 4px 6px}
body.touch .slot .n{font-size:10px}
body.touch .slot.sel{transform:translateY(-4px)}
body.touch .keys{display:none}
@media (prefers-reduced-motion:reduce){
  .cta,.slot,.fi,#stormTint,.bar i,.toast{transition:none}
}
</style>

<div id="game" aria-hidden="true"></div>

<div id="hud" class="hud" hidden>
  <div id="stormTint"></div>
  <div id="vig"></div>
  <div id="scope" hidden></div>
  <div id="cross"><i class="ct"></i><i class="cb"></i><i class="cl"></i><i class="cr"></i><i class="cd"></i></div>
  <div id="hit"><i></i><i></i><i></i><i></i></div>
  <div id="dirs"></div>
  <div id="nums"></div>
  <div id="top"><div id="stormBox"><span class="dot"></span><span id="stormTxt"></span></div><div id="buff" hidden></div><div id="todBox"></div><div id="evBox" hidden></div><div id="fpsBox" hidden></div>
    <div id="tutBox" hidden>
      <p class="te" id="tutStep">Обучение</p>
      <p class="tn" id="tutTitle"></p>
      <p class="td" id="tutHint"></p>
      <span class="prog" id="tutProg" style="--w:0%"></span>
      <p class="td tc" id="tutCount"></p>
    </div></div>
  <div id="corner">
    <canvas id="mini" width="184" height="184"></canvas>
    <div id="stats"><div><b id="aliveTxt">20</b><span>в живых</span></div><div><b id="killsTxt">0</b><span>устранений</span></div></div>
  </div>
  <div id="feed"></div>
  <div id="trainBox" hidden>
    <p class="tt">Полигон</p>
    <dl>
      <div><dt>Урон в секунду</dt><dd id="trDps">0</dd></div>
      <div><dt>Урон всего</dt><dd id="trTot">0</dd></div>
      <div><dt>Точность</dt><dd id="trAcc">—</dd></div>
      <div><dt>В голову</dt><dd id="trHead">0</dd></div>
      <div id="trHRow"><dt>Высота</dt><dd id="trH">0 м</dd></div>
    </dl>
    <p id="trAim" hidden></p>
    <p class="hint2" id="trHint">Esc — настройки полигона</p>
  </div>
  <div id="center"><div id="bigMsg"></div><div id="subMsg"></div></div>
  <div id="prompt" hidden></div>
  <div id="useBar" hidden><span id="useLbl"></span><div class="track"><i id="useFill"></i></div></div>
  <div id="recapPanel" class="recap" hidden><p class="lbl">Как тебя устранили</p><div id="recapBody"></div></div>
  <div id="mateBox" hidden>
    <p class="mn"><b id="mateName"></b><span id="mateSt"></span></p>
    <div class="mbar sh"><i id="mateSh"></i></div>
    <div class="mbar hp"><i id="mateHp"></i></div>
  </div>
  <div id="vitals">
    <div class="bar sh"><i id="shFill"></i><b id="shTxt">0</b></div>
    <div class="bar hp"><i id="hpFill"></i><b id="hpTxt">100</b></div>
  </div>
  <div id="right">
    <div id="buildBar" hidden>
      <div class="bp" id="bp-wall"><kbd>Z</kbd><span>Стена</span></div>
      <div class="bp" id="bp-floor"><kbd>X</kbd><span>Пол</span></div>
      <div class="bp" id="bp-ramp"><kbd>C</kbd><span>Рампа</span></div>
      <div class="bp cost">10 мат.</div>
    </div>
    <div id="matsBox"><span class="plank" aria-hidden="true"></span><b id="matsTxt">0</b><span class="u">материалы</span></div>
    <div id="ammoBox"><b id="ammoTxt"></b><span id="wName"></span></div>
  </div>
  <div id="hotbar"></div>
  <div id="mapWrap" hidden><canvas id="bigmap" width="760" height="760"></canvas><p id="mapHint">M — закрыть карту</p></div>
</div>

<div id="replayUI" hidden>
  <div class="rptop"><span class="rpbadge">Повтор</span><span class="rpwho"><b id="rpName"></b> · <span id="rpW"></span></span></div>
  <div class="rpprog"><i id="rpFill"></i></div>
  <div class="rpslow">замедление</div>
  <button type="button" id="rpSkip">Пропустить</button>
  <p id="rpHint"></p>
</div>

<div id="touchUI" hidden>
  <div id="tcStick"><i></i></div>
  <div class="tcb sq" id="tcPause" data-tc="pause" role="button" aria-label="Пауза"></div>
  <div class="tcb sq" id="tcLight" data-tc="light" role="button" hidden>Фонарь</div>
  <div class="tcb" id="tcFire" data-tc="fire" role="button" aria-label="Огонь"><span class="ic-fire"></span><b id="tcAmmo"></b></div>
  <div class="tcb" id="tcJump" data-tc="jump" role="button">Прыжок</div>
  <div class="tcb" id="tcAim" data-tc="aim" role="button">Прицел</div>
  <div class="tcb" id="tcReload" data-tc="reload" role="button">Перезар.</div>
  <div class="tcb" id="tcBuild" data-tc="build" role="button">Стройка<b id="tcMats">0</b></div>
  <div class="tcb" id="tcPing" data-tc="ping" role="button" hidden>Сюда</div>
  <div id="tcPieces" hidden>
    <div class="tcb sq" data-tc="wall" role="button">Стена</div>
    <div class="tcb sq" data-tc="floor" role="button">Пол</div>
    <div class="tcb sq" data-tc="ramp" role="button">Рампа</div>
  </div>
  <p id="tcTurn" hidden>Поверни телефон горизонтально — так играть удобнее</p>
</div>

<section id="menu" class="screen" aria-label="Главное меню">
  <div class="slab">
    <p class="eyebrow">Королевская битва · стройка · буря</p>
    <h1 class="title">Остров<br>Бури</h1>
    <p class="lead">Прыгай с дирижабля, собирай оружие, строй стены и рампы и останься последним, пока фиолетовая буря сжимает остров.</p>
    <div class="opts">
      <div class="opt">
        <span class="lbl" id="mdLbl">Режим</span>
        <div class="seg" role="radiogroup" aria-labelledby="mdLbl">
          <button type="button" role="radio" id="md0">Соло</button>
          <button type="button" role="radio" id="md1">Дуэт</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="nbLbl">Стройка</span>
        <div class="seg" role="radiogroup" aria-labelledby="nbLbl">
          <button type="button" role="radio" id="nb0">Есть</button>
          <button type="button" role="radio" id="nb1">Без стройки</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="plLbl">Игроков на острове</span>
        <div class="seg" role="radiogroup" aria-labelledby="plLbl">
          <button type="button" role="radio" id="pl10" data-n="10">10</button>
          <button type="button" role="radio" id="pl20" data-n="20">20</button>
          <button type="button" role="radio" id="pl30" data-n="30">30</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="dfLbl">Боты</span>
        <div class="seg" role="radiogroup" aria-labelledby="dfLbl">
          <button type="button" role="radio" id="df0">Новички</button>
          <button type="button" role="radio" id="df1">Бойцы</button>
          <button type="button" role="radio" id="df2">Профи</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="todLbl">Время суток</span>
        <div class="seg" role="radiogroup" aria-labelledby="todLbl">
          <button type="button" role="radio" id="tod0">Сменяется</button>
          <button type="button" role="radio" id="tod1">День</button>
          <button type="button" role="radio" id="tod2">Закат</button>
          <button type="button" role="radio" id="tod3">Ночь</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="wxLbl">Погода</span>
        <div class="seg" role="radiogroup" aria-labelledby="wxLbl">
          <button type="button" role="radio" id="wx0">Меняется</button>
          <button type="button" role="radio" id="wx1">Ясно</button>
          <button type="button" role="radio" id="wx2">Дождь</button>
          <button type="button" role="radio" id="wx3">Гроза</button>
          <button type="button" role="radio" id="wx4">Туман</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="gfxLbl">Графика <b id="gfxNow"></b></span>
        <div class="seg" role="radiogroup" aria-labelledby="gfxLbl">
          <button type="button" role="radio" id="gq0">Авто</button>
          <button type="button" role="radio" id="gq1">Низкая</button>
          <button type="button" role="radio" id="gq2">Средняя</button>
          <button type="button" role="radio" id="gq3">Высокая</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="aimLbl">Помощь в прицеливании <b id="aimNow"></b></span>
        <div class="seg" role="radiogroup" aria-labelledby="aimLbl">
          <button type="button" role="radio" id="aa0">Авто</button>
          <button type="button" role="radio" id="aa1">Выкл</button>
          <button type="button" role="radio" id="aa2">Слабая</button>
          <button type="button" role="radio" id="aa3">Сильная</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="fpsLbl">Счётчик кадров</span>
        <div class="seg" role="radiogroup" aria-labelledby="fpsLbl">
          <button type="button" role="radio" id="fps0">Выкл</button>
          <button type="button" role="radio" id="fps1">Вкл</button>
        </div>
      </div>
      <label class="opt" for="sens"><span class="lbl">Чувствительность обзора <b id="sensVal">1.0</b></span>
        <input id="sens" type="range" min="0.3" max="2.5" step="0.1" value="1"></label>
      <label class="opt" for="musicVol"><span class="lbl">Музыка <b id="musicVal">70%</b></span>
        <input id="musicVol" type="range" min="0" max="100" step="5" value="70"></label>
      <label class="opt" for="sfxVol"><span class="lbl">Звуки <b id="sfxVal">90%</b></span>
        <input id="sfxVol" type="range" min="0" max="100" step="5" value="90"></label>
    </div>
    <div class="cta-row">
      <button id="play" class="cta" type="button">В бой</button>
      <button id="olBtn" class="ghost" type="button">С другом</button>
      <button id="tutBtn" class="ghost" type="button">Обучение</button>
      <button id="train" class="ghost" type="button">Полигон</button>
      <button id="custBtn" class="ghost" type="button">Персонаж</button>
      <button id="profBtn" class="ghost" type="button">Статистика</button>
      <button id="boardBtn" class="ghost" type="button">Рекорды</button>
      <span class="hint" id="touchNote" hidden>Касания: левый палец — бег, правый — обзор и огонь. Поверни телефон горизонтально.</span>
    </div>
    <p class="err" id="loadErr" hidden>Не загрузился 3D-движок. Проверь интернет и обнови страницу.</p>
    <div class="lvlcard" aria-label="Уровень игрока">
      <span class="lvb" id="lvNum">1</span>
      <div class="lvi">
        <p><span class="lbl">Уровень</span> <b id="lvRank">Новичок</b></p>
        <span class="prog" id="lvProg" style="--w:0%"></span>
        <p class="hint" id="lvTxt"></p>
        <p class="cloudst init" id="cloudStatus"></p>
      </div>
    </div>
    <div class="chcard" aria-label="Вызов недели">
      <div class="chi">
        <p class="lbl">Вызов недели</p>
        <p class="chn" id="chName"></p>
        <p class="chd" id="chDesc"></p>
        <p class="hint" id="chStats"></p>
        <p class="hint chrw" id="chReward">Награда за первый сыгранный вызов — узор планера «Вихрь бури»</p>
      </div>
      <button id="chBtn" class="cta sm" type="button">Принять вызов</button>
    </div>
    <div class="daily" aria-label="Задания дня">
      <div class="dhead"><span class="lbl">Задания дня</span><span class="hint" id="dailyTimer"></span></div>
      <div id="dailyList" class="dlist"></div>
      <p class="hint" id="dailyReward"></p>
    </div>
    <div class="keys" aria-label="Управление">
      <div><kbd>W A S D</kbd><span>бег</span></div>
      <div><kbd>Пробел</kbd><span>прыжок, ручник за рулём</span></div>
      <div><kbd>ЛКМ</kbd><span>огонь, кирка, стройка</span></div>
      <div><kbd>ПКМ</kbd><span>прицел</span></div>
      <div><kbd>1–6</kbd><span>слоты (или колесо мыши)</span></div>
      <div><kbd>E</kbd><span>подобрать, сесть в машину</span></div>
      <div><kbd>R</kbd><span>перезарядка</span></div>
      <div><kbd>G</kbd><span>выбросить предмет</span></div>
      <div><kbd>Q</kbd><span>режим стройки вкл/выкл</span></div>
      <div><kbd>Z X C</kbd><span>стена, пол, рампа</span></div>
      <div><kbd>M</kbd><span>карта острова</span></div>
      <div><kbd>F</kbd><span>фонарик (ночью)</span></div>
      <div><kbd>T</kbd><span>напарнику: «сюда» / «за мной»</span></div>
      <div><kbd>Esc</kbd><span>пауза</span></div>
    </div>
  </div>
</section>

<section id="pause" class="screen" aria-label="Пауза" hidden>
  <div class="slab">
    <p class="eyebrow" id="pEyebrow">Пауза</p>
    <h2 class="title2" id="pTitle">Буря подождёт</h2>
    <p class="lead" id="pLead">Матч стоит на месте. Кликни «Продолжить», и мышь снова будет управлять камерой.</p>
    <div id="pQuests" class="daily" hidden>
      <div class="dhead"><span class="lbl">Задания дня</span></div>
      <div id="pQuestList" class="dlist"></div>
    </div>
    <div id="trainOpts" class="topts" hidden>
      <button type="button" class="tbtn" id="tBot" aria-pressed="false">Спарринг-бот</button>
      <button type="button" class="tbtn" id="tAim">Испытание на меткость · 30 с</button>
      <button type="button" class="tbtn" id="tMove" aria-pressed="false">Мишени двигаются</button>
      <button type="button" class="tbtn" id="tGod" aria-pressed="true">Неуязвимость</button>
      <button type="button" class="tbtn" id="tAmmo" aria-pressed="true">Бесконечные патроны</button>
      <button type="button" class="tbtn" id="tClear">Убрать все постройки</button>
      <button type="button" class="tbtn" id="tReset">Сбросить полигон</button>
    </div>
    <div id="tutOpts" class="topts" hidden>
      <button type="button" class="tbtn" id="tutSkip">Пропустить шаг</button>
      <button type="button" class="tbtn" id="tutRestart">Начать обучение заново</button>
      <button type="button" class="tbtn" id="tutFight">Сразу в бой</button>
      <button type="button" class="tbtn" id="tutFree">Свободный полигон</button>
    </div>
    <div class="opts">
      <div class="opt">
        <span class="lbl" id="pgfxLbl">Графика <b id="pgfxNow"></b></span>
        <div class="seg" role="radiogroup" aria-labelledby="pgfxLbl">
          <button type="button" role="radio" id="pgq0">Авто</button>
          <button type="button" role="radio" id="pgq1">Низкая</button>
          <button type="button" role="radio" id="pgq2">Средняя</button>
          <button type="button" role="radio" id="pgq3">Высокая</button>
        </div>
      </div>
      <div class="opt">
        <span class="lbl" id="paimLbl">Помощь в прицеливании <b id="paimNow"></b></span>
        <div class="seg" role="radiogroup" aria-labelledby="paimLbl">
          <button type="button" role="radio" id="paa0">Авто</button>
          <button type="button" role="radio" id="paa1">Выкл</button>
          <button type="button" role="radio" id="paa2">Слабая</button>
          <button type="button" role="radio" id="paa3">Сильная</button>
        </div>
      </div>
      <label class="opt" for="pMusicVol"><span class="lbl">Музыка <b id="pMusicVal">70%</b></span>
        <input id="pMusicVol" type="range" min="0" max="100" step="5" value="70"></label>
      <label class="opt" for="pSfxVol"><span class="lbl">Звуки <b id="pSfxVal">90%</b></span>
        <input id="pSfxVol" type="range" min="0" max="100" step="5" value="90"></label>
    </div>
    <div class="cta-row">
      <button id="resume" class="cta" type="button">Продолжить</button>
      <button id="quit" class="ghost" type="button">Выйти в меню</button>
    </div>
  </div>
</section>

<section id="end" class="screen" aria-label="Итоги матча" hidden>
  <div class="slab">
    <p class="eyebrow" id="endEyebrow">Матч окончен</p>
    <div class="place"><span>#</span><b id="endPlace">1</b></div>
    <h2 class="title2" id="endTitle">Победа!</h2>
    <p class="lead" id="endSub"></p>
    <dl class="stats">
      <div><dt>Устранения</dt><dd id="stK">0</dd></div>
      <div><dt>Урон</dt><dd id="stD">0</dd></div>
      <div><dt>Время</dt><dd id="stT">0:00</dd></div>
      <div><dt id="stPLbl">Игроков</dt><dd id="stP">20</dd></div>
    </dl>
    <div id="endExtra" hidden>
      <p class="lbl" id="endAchLbl">Новые достижения</p>
      <div id="endAchList" class="achmini"></div>
      <p id="endRecords" class="hint"></p>
    </div>
    <div id="endCh" class="daily recap" hidden>
      <div class="dhead"><span class="lbl">Вызов недели</span><b class="xptot" id="endChTot"></b></div>
      <div id="endChBody"></div>
    </div>
    <div id="endRecap" class="daily recap" hidden>
      <div class="dhead"><span class="lbl">Как тебя устранили</span></div>
      <div id="endRecapBody"></div>
    </div>
    <div id="endXp" class="daily" hidden>
      <div class="dhead"><span class="lbl">Опыт за матч</span><b class="xptot" id="endXpTot">+0</b></div>
      <div id="endXpList" class="xplist"></div>
      <div class="lvrow"><span class="lvb sm" id="endLv">1</span><span class="prog" id="endLvProg" style="--w:0%"></span></div>
      <p class="hint" id="endLvTxt"></p>
    </div>
    <div id="endQuests" class="daily" hidden>
      <div class="dhead"><span class="lbl">Задания дня</span><span class="hint" id="endQTotal"></span></div>
      <div id="endQuestList" class="dlist"></div>
    </div>
    <p class="hint" id="endBoardHint" hidden>Хочешь сравниться с другими игроками? Добавь себя в «Рекорды» в меню.</p>
    <div class="cta-row">
      <button id="again" class="cta" type="button">Ещё раз</button>
      <button id="toMenu" class="ghost" type="button">В меню</button>
      <button id="endProf" class="ghost" type="button">Статистика</button>
      <button id="endReplay" class="ghost" type="button" hidden>Смотреть повтор</button>
    </div>
  </div>
</section>

<section id="profile" class="screen" aria-label="Статистика и достижения" hidden>
  <div class="slab wide">
    <p class="eyebrow">Профиль игрока</p>
    <h2 class="title2">Твой остров</h2>
    <div class="tabs" role="tablist">
      <button type="button" role="tab" id="tabStats" aria-selected="true">Статистика</button>
      <button type="button" role="tab" id="tabAch" aria-selected="false">Достижения <b id="achCount">0/24</b></button>
      <button type="button" role="tab" id="tabHist" aria-selected="false">История матчей</button>
    </div>
    <div id="panStats" class="pan">
      <div id="statGrid"></div>
      <div class="opt"><span class="lbl">Устранения по оружию</span><div id="weapBars"></div></div>
    </div>
    <div id="panAch" class="pan" hidden><div id="achGrid"></div></div>
    <div id="panHist" class="pan" hidden>
      <div class="histwrap"><table class="hist"><thead><tr><th>Когда</th><th>Место</th><th>Устранения</th><th>Урон</th><th>Время</th><th>Боты</th></tr></thead><tbody id="histBody"></tbody></table></div>
    </div>
    <p class="hint">Статистика хранится только в этом браузере.</p>
    <div class="cta-row">
      <button id="profBack" class="cta" type="button">Назад</button>
      <button id="profReset" class="ghost danger" type="button">Сбросить статистику</button>
    </div>
  </div>
</section>
<section id="cloudPick" class="screen" aria-label="Выбор прогресса" hidden>
  <div class="slab">
    <p class="eyebrow">Облачное сохранение</p>
    <h2 class="title2">Какой прогресс оставить?</h2>
    <p class="lead">В облаке лежит прогресс с другого устройства, а в этом браузере — свой. Объединить их нельзя: выбери один, второй заменится.</p>
    <div class="cpgrid">
      <div class="cpcard"><p class="lbl">В облаке</p><p class="cpv" id="cpCloud"></p><button id="cpTakeCloud" class="cta sm" type="button">Взять из облака</button></div>
      <div class="cpcard"><p class="lbl">В этом браузере</p><p class="cpv" id="cpLocal"></p><button id="cpKeepLocal" class="ghost" type="button">Оставить этот</button></div>
    </div>
  </div>
</section>
<section id="online" class="screen" aria-label="Игра с другом" hidden>
  <div class="slab">
    <p class="eyebrow">Онлайн на двоих</p>
    <h2 class="title2">Игра с другом</h2>
    <p class="lead">Вместе против ботов или друг против друга в дуэли. Режим выбирает и матч начинает тот, кто позвал друга.</p>
    <div id="olStart" class="olbox">
      <div id="olClaude" class="olsec">
        <p class="lbl" id="olClaudeLbl">Если у вас обоих есть аккаунт Claude — комната по коду</p>
        <div class="cta-row"><button id="olCreate" class="cta sm" type="button">Создать комнату</button></div>
        <div class="oljoin">
          <label class="opt" for="olCode"><span class="lbl">Код от друга</span>
            <input id="olCode" type="text" maxlength="20" autocomplete="off" spellcheck="false" placeholder="например, veter-42"></label>
          <button id="olJoin" class="ghost" type="button">Войти</button>
        </div>
      </div>
      <p class="hint" id="olNone" hidden>Здесь онлайн недоступен: комнаты Claude работают только у тех, кто вошёл в claude.ai и приглашён в игру. Без аккаунта можно играть на отдельном сайте игры с собственным сервером — попроси у друга ссылку на него.</p>
      <div id="olDirectStart" class="olsec">
        <p class="lbl">Друг без Claude — напрямую, по коду приглашения</p>
        <p class="hint">Друг открывает игру по обычной ссылке, аккаунт не нужен. Вы обмениваетесь двумя кодами в любом мессенджере.</p>
        <div class="cta-row">
          <button id="dcHost" class="ghost" type="button">Пригласить кодом</button>
          <button id="dcGuest" class="ghost" type="button">У меня есть код приглашения</button>
        </div>
      </div>
    </div>
    <div id="olDirect" class="olbox" hidden>
      <p class="lbl" id="dcTitle">Прямое подключение</p>
      <p class="dcstep" id="dcStep"></p>
      <div id="dcOutWrap" class="dcbox">
        <textarea id="dcOut" readonly rows="4" spellcheck="false" aria-label="Код для друга"></textarea>
        <div class="cta-row"><button id="dcCopy" class="cta sm" type="button">Скопировать код</button><span class="hint" id="dcCopied"></span></div>
      </div>
      <div id="dcInWrap" class="dcbox">
        <label class="opt" for="dcIn"><span class="lbl" id="dcInLbl">Код от друга</span>
          <textarea id="dcIn" rows="3" spellcheck="false" autocomplete="off" placeholder="Вставь сюда код из сообщения друга"></textarea></label>
        <div class="cta-row"><button id="dcGo" class="cta sm" type="button">Подключить</button></div>
      </div>
      <div class="cta-row"><button id="dcCancel" class="ghost" type="button">Отмена</button></div>
    </div>
    <div id="olRoom" class="olbox" hidden>
      <p class="lbl" id="olCodeLbl">Код комнаты — продиктуй его другу</p>
      <p class="olcode" id="olCodeTxt"></p>
      <ul class="olppl" id="olPeople"></ul>
      <div class="opts" id="olOpts">
        <div class="opt">
          <span class="lbl" id="olModeLbl">Режим</span>
          <div class="seg" role="radiogroup" aria-labelledby="olModeLbl">
            <button type="button" role="radio" id="olm0">Вместе против ботов</button>
            <button type="button" role="radio" id="olm1">Дуэль 1 на 1</button>
          </div>
        </div>
        <div class="opt" id="olBotsOpt">
          <span class="lbl" id="olBotsLbl">Боты в дуэли</span>
          <div class="seg" role="radiogroup" aria-labelledby="olBotsLbl">
            <button type="button" role="radio" id="olb1">Есть</button>
            <button type="button" role="radio" id="olb0">Без ботов</button>
          </div>
        </div>
      </div>
      <p class="hint" id="olCfg"></p>
      <div class="cta-row">
        <button id="olGo" class="cta sm" type="button" disabled>Начать матч</button>
        <button id="olLeave" class="ghost" type="button">Выйти из комнаты</button>
      </div>
    </div>
    <p class="hint" id="olMsg" role="status"></p>
    <p class="hint" id="olFoot">Комната по коду работает, когда оба вошли в claude.ai и друг приглашён в игру через «Поделиться». Прямое подключение работает у всех: игра идёт напрямую между вашими браузерами. В редких сетях (часть мобильного интернета, рабочие сети) прямую связь не пускают — тогда попробуйте другую сеть.</p>
    <div class="cta-row"><button id="olBack" class="ghost" type="button">Назад</button></div>
  </div>
</section>
<section id="board" class="screen" aria-label="Таблица рекордов" hidden>
  <div class="slab wide">
    <p class="eyebrow">Все, кто играет по этой ссылке</p>
    <h2 class="title2">Рекорды острова</h2>
    <div class="tabs" role="tablist">
      <button type="button" role="tab" id="bdAll" aria-selected="true">За всё время</button>
      <button type="button" role="tab" id="bdWeek" aria-selected="false">За неделю</button>
      <button type="button" role="tab" id="bdCh" aria-selected="false">Вызов недели</button>
    </div>
    <p class="hint" id="bdChInfo" hidden></p>
    <div class="opt" id="bdSortRow">
      <span class="lbl" id="bdSortLbl">Порядок</span>
      <div class="seg sm" role="radiogroup" aria-labelledby="bdSortLbl">
        <button type="button" role="radio" id="bsXp">По опыту</button>
        <button type="button" role="radio" id="bsWins">По победам</button>
        <button type="button" role="radio" id="bsKills">По устранениям</button>
      </div>
    </div>
    <div id="bdJoin" class="bdjoin"></div>
    <div class="histwrap"><table class="hist board"><thead><tr><th>#</th><th>Игрок</th><th>Ур.</th><th id="bdH1">Победы</th><th id="bdH2">Устранения</th><th id="bdH3">Матчи</th><th id="bdXpHead">Опыт</th></tr></thead><tbody id="bdBody"></tbody></table></div>
    <p class="hint" id="bdNote"></p>
    <div class="cta-row">
      <button id="bdBack" class="cta" type="button">Назад</button>
    </div>
  </div>
</section>
<section id="custom" class="screen" aria-label="Настройка персонажа" hidden>
  <div class="slab">
    <p class="eyebrow">Гардероб</p>
    <h2 class="title2">Твой герой</h2>
    <div class="cname">
      <label class="opt" for="cName"><span class="lbl">Имя в ленте боя</span>
        <input id="cName" type="text" maxlength="16" autocomplete="off" spellcheck="false" placeholder="Ты"></label>
      <div class="opt">
        <span class="lbl" id="cPoseLbl">Показать</span>
        <div class="seg sm" role="radiogroup" aria-labelledby="cPoseLbl">
          <button type="button" role="radio" id="cPose0">С киркой</button>
          <button type="button" role="radio" id="cPose1">В полёте</button>
        </div>
      </div>
    </div>
    <div class="tabs" role="tablist">
      <button type="button" role="tab" id="cTabLook" aria-selected="true">Внешность</button>
      <button type="button" role="tab" id="cTabGear" aria-selected="false">Снаряжение</button>
    </div>
    <div id="cPanLook" class="cpan"></div>
    <div id="cPanGear" class="cpan" hidden></div>
    <p class="hint" id="cHint"></p>
    <div class="cta-row">
      <button id="cDone" class="cta" type="button">Готово</button>
      <button id="cRand" class="ghost" type="button">Случайно</button>
      <button id="cReset" class="ghost" type="button">По умолчанию</button>
    </div>
  </div>
</section>
<div id="toasts" aria-live="polite"></div>

<script src="https://cdnjs.cloudflare.com/ajax/libs/three.js/r128/three.min.js"></script>
<script>
(function(){
'use strict';

function boot(saved){
saved = saved || {};
const $ = (id) => document.getElementById(id);
const THREE = window.THREE;
if (!THREE) { $('loadErr').hidden = false; $('play').disabled = true; return; }

/* =================== settings =================== */
const settings = { sens: 1, players: 20, music: 0.7, sfx: 0.9, diff: 1, tod: 0, weather: 0, gfx: 0, fps: false, gfxAuto: -1, aim: 0, duo: false, noBuild: false, olMode: 0, olBots: true };
try {
  const s = JSON.parse(localStorage.getItem('ostrov-buri') || '{}');
  settings.duo = s.duo === true; settings.noBuild = s.noBuild === true;
  if ([0, 1].includes(s.olMode)) settings.olMode = s.olMode;   // online: 0 together against bots, 1 a duel
  settings.olBots = s.olBots !== false;
  if ([0, 1, 2, 3].includes(s.aim)) settings.aim = s.aim;
  if (s.sens) settings.sens = +s.sens; if (s.players) settings.players = +s.players;
  if ([0, 1, 2, 3].includes(s.gfx)) settings.gfx = s.gfx;
  if ([0, 1, 2].includes(s.gfxAuto)) settings.gfxAuto = s.gfxAuto;
  settings.fps = s.fps === true;
  if ([0, 1, 2].includes(s.diff)) settings.diff = s.diff;
  if ([0, 1, 2, 3].includes(s.tod)) settings.tod = s.tod;
  if ([0, 1, 2, 3, 4].includes(s.weather)) settings.weather = s.weather;
  if (s.music !== undefined) settings.music = clampVol(s.music); if (s.sfx !== undefined) settings.sfx = clampVol(s.sfx);
} catch (e) {}
function clampVol(v){ v = +v; return isFinite(v) ? Math.min(1, Math.max(0, v)) : 0.8; }
if (saved.sens) settings.sens = saved.sens;
if (saved.players) settings.players = saved.players;
if (saved.music !== undefined) settings.music = clampVol(saved.music);
if (saved.sfx !== undefined) settings.sfx = clampVol(saved.sfx);
if ([0, 1, 2].includes(saved.diff)) settings.diff = saved.diff;
if ([0, 1, 2, 3].includes(saved.tod)) settings.tod = saved.tod;
if ([0, 1, 2, 3, 4].includes(saved.weather)) settings.weather = saved.weather;
if ([0, 1, 2, 3].includes(saved.gfx)) settings.gfx = saved.gfx;
if (typeof saved.fps === 'boolean') settings.fps = saved.fps;
if ([0, 1, 2, 3].includes(saved.aim)) settings.aim = saved.aim;
if (typeof saved.duo === 'boolean') settings.duo = saved.duo;
if (typeof saved.noBuild === 'boolean') settings.noBuild = saved.noBuild;
var chBackup = null;   // the player's own choices while a weekly challenge temporarily overrides them
// online duo ("Дуэт с другом"); the functions live in the online section near the end
var net = { on: false, host: false, applying: false, seeding: false, room: null, api: null, code: '', peer: null, fp: null, lastP: null, skipMid: null,
  cfg: null, mid: '', out: [], seq: 0, inSeq: 0, pn: 0, pk: new Map(), byNid: [], remote: null, shots: [], shotSeq: 0, fSeq: 0, swing: 0,
  sendAt: 0, rxAt: 0, stale: false, connected: false, unsub: null, busy: false, msg: '', bad: false, cut: 0, duel: false, direct: false, dc: null, apiOk: undefined };
function saveSettings(){ try { localStorage.setItem('ostrov-buri', JSON.stringify(chBackup ? Object.assign({}, settings, chBackup) : settings)); } catch (e) {} }
const hot = window.claude && window.claude.hot;
try { if (hot && hot.snapshot) hot.snapshot(() => ({ sens: settings.sens, players: settings.players, music: settings.music, sfx: settings.sfx, diff: settings.diff, tod: settings.tod, weather: settings.weather, gfx: settings.gfx, fps: settings.fps, aim: settings.aim, duo: settings.duo, noBuild: settings.noBuild })); } catch (e) {}

/* =================== helpers =================== */
const PI = Math.PI, TAU = PI * 2;
const V3 = THREE.Vector3;
function mulberry32(a){ return function(){ a |= 0; a = a + 0x6D2B79F5 | 0; let t = Math.imul(a ^ a >>> 15, 1 | a); t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t; return ((t ^ t >>> 14) >>> 0) / 4294967296; }; }
const R = mulberry32(51723);
const srand = (a, b) => a + (b - a) * R();
const rand = (a, b) => a + (b - a) * Math.random();
const clamp = (v, a, b) => v < a ? a : (v > b ? b : v);
const lerp = (a, b, t) => a + (b - a) * t;
const pickR = (arr) => arr[Math.floor(R() * arr.length)];
const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];
function angDiff(a, b){ let d = (b - a) % TAU; if (d > PI) d -= TAU; if (d < -PI) d += TAU; return d; }
function lerpAngle(a, b, t){ return a + angDiff(a, b) * clamp(t, 0, 1); }
function dxz(ax, az, bx, bz){ const x = ax - bx, z = az - bz; return Math.sqrt(x * x + z * z); }
function weighted(list){ let s = 0; for (const x of list) s += x[1]; let r = Math.random() * s; for (const x of list){ r -= x[1]; if (r <= 0) return x[0]; } return list[0][0]; }
function esc(s){ return String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c]); }
function fmtTime(s){ s = Math.max(0, Math.ceil(s)); return Math.floor(s / 60) + ':' + String(s % 60).padStart(2, '0'); }
function hash2(x, z){ const s = Math.sin(x * 127.1 + z * 311.7) * 43758.5453; return s - Math.floor(s); }
function vnoise(x, z){ const ix = Math.floor(x), iz = Math.floor(z), fx = x - ix, fz = z - iz; const a = hash2(ix, iz), b = hash2(ix + 1, iz), c = hash2(ix, iz + 1), d = hash2(ix + 1, iz + 1); const ux = fx * fx * (3 - 2 * fx), uz = fz * fz * (3 - 2 * fz); return lerp(lerp(a, b, ux), lerp(c, d, ux), uz); }
function distSeg(px, pz, s){ const vx = s[2] - s[0], vz = s[3] - s[1]; const l2 = vx * vx + vz * vz; let t = l2 ? ((px - s[0]) * vx + (pz - s[1]) * vz) / l2 : 0; t = clamp(t, 0, 1); return dxz(px, pz, s[0] + vx * t, s[1] + vz * t); }

/* =================== renderer =================== */
let renderer;
try { renderer = new THREE.WebGLRenderer({ antialias: true, powerPreference: 'high-performance' }); }
catch (e) { $('loadErr').textContent = 'Браузер не смог включить WebGL. Включи аппаратное ускорение или открой игру в другом браузере.'; $('loadErr').hidden = false; $('play').disabled = true; return; }
renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 1.5));
renderer.setSize(window.innerWidth, window.innerHeight);
renderer.shadowMap.enabled = true;
renderer.shadowMap.type = THREE.PCFSoftShadowMap;
const canvas = renderer.domElement;
$('game').appendChild(canvas);

const scene = new THREE.Scene();
const SKY = new THREE.Color(0x9fd6ff), STORM_FOG = new THREE.Color(0x7a3fd0);
scene.background = SKY.clone();
scene.fog = new THREE.Fog(0x9fd6ff, 170, 640);
const camera = new THREE.PerspectiveCamera(75, window.innerWidth / window.innerHeight, 0.1, 1500);
camera.rotation.order = 'YXZ';

const hemi = new THREE.HemisphereLight(0xe8f4ff, 0x6b8a45, 0.8);
scene.add(hemi);
const sun = new THREE.DirectionalLight(0xfff0d0, 0.85);
sun.castShadow = true;
sun.shadow.mapSize.set(2048, 2048);
sun.shadow.camera.left = -80; sun.shadow.camera.right = 80; sun.shadow.camera.top = 80; sun.shadow.camera.bottom = -80;
sun.shadow.camera.near = 10; sun.shadow.camera.far = 420;
sun.shadow.camera.updateProjectionMatrix();
sun.shadow.bias = -0.0006;
scene.add(sun); scene.add(sun.target);
const lightDir = new V3(70, 140, 45).normalize();

/* =================== graphics quality =================== */
// Three levels trade sharpness, shadows, view distance and rain density for frame rate.
// "Авто" starts from the device type (or what worked last time) and steps down when a match runs slow.
const GFX = [
  { n: 'Низкая', pr: 0.75, fixed: true, shadow: 0, soft: false, view: 0.6, rain: 0.35 },
  { n: 'Средняя', pr: 1, shadow: 1024, soft: false, view: 0.8, rain: 0.65 },
  { n: 'Высокая', pr: 1.5, shadow: 2048, soft: true, view: 1, rain: 1 },
];
let gfxLevel = 2, gfxQ = GFX[2];
function autoStartLevel(){
  if (settings.gfxAuto >= 0) return settings.gfxAuto;
  let lvl = 2;
  try { if (window.matchMedia('(hover: none) and (pointer: coarse)').matches) lvl = 1; } catch (e) {}
  if ((navigator.hardwareConcurrency || 8) <= 4) lvl = Math.min(lvl, 1);
  return lvl;
}
function applyGfx(level){
  level = clamp(level | 0, 0, 2); gfxLevel = level; const Q = gfxQ = GFX[level];
  renderer.setPixelRatio(Q.fixed ? Q.pr : Math.min(window.devicePixelRatio || 1, Q.pr));
  const want = Q.shadow > 0, type = Q.soft ? THREE.PCFSoftShadowMap : THREE.PCFShadowMap;
  let recompile = false;
  if (sun.castShadow !== want || renderer.shadowMap.enabled !== want){ sun.castShadow = want; renderer.shadowMap.enabled = want; recompile = true; }
  if (renderer.shadowMap.type !== type){ renderer.shadowMap.type = type; recompile = true; }
  if (want && sun.shadow.mapSize.x !== Q.shadow){ sun.shadow.mapSize.set(Q.shadow, Q.shadow); if (sun.shadow.map){ sun.shadow.map.dispose(); sun.shadow.map = null; } }
  // shader variants depend on the shadow setup, so every material rebuilds once
  if (recompile) scene.traverse(o => { const m = o.material; if (!m) return; if (Array.isArray(m)) m.forEach(x => { x.needsUpdate = true; }); else m.needsUpdate = true; });
}
const gfxWanted = () => settings.gfx ? settings.gfx - 1 : autoStartLevel();
applyGfx(gfxWanted());
function updateSun(x, y, z){ sun.position.set(x + lightDir.x * 170, y + lightDir.y * 170, z + lightDir.z * 170); sun.target.position.set(x, y, z); sun.target.updateMatrixWorld(); }

/* =================== time of day =================== */
// t in [0, 1): 0 midnight, 0.25 sunrise, 0.5 noon, 0.75 sunset. One full day lasts DAY_LEN seconds in "cycle" mode.
const DAY_LEN = 480, TOD_PRESETS = [null, 0.45, 0.735, 0.97];
const tod = { t: 0.42, lastNight: 0 };
const skyNow = { fog: new THREE.Color(0x9fd6ff), day: 1, night: 0, dusk: 0, sunEl: 1 };
let waterMat = null, cloudMat = null, capeBeamMat = null;
const skyUni = {
  top: { value: new THREE.Color(0x4f9fff) }, horizon: { value: new THREE.Color(0xb8e2ff) }, bottom: { value: new THREE.Color(0x1b3346) },
  sunDir: { value: new V3(0, 1, 0) }, sunCol: { value: new THREE.Color(0xfff0d0) }, sunVis: { value: 1 },
  moonDir: { value: new V3(0, -1, 0) }, moonVis: { value: 0 }, stormCol: { value: new THREE.Color(0x5b2a9a) }, stormMix: { value: 0 },
  fogCol: { value: new THREE.Color(0xb0b8c0) }, fogMix: { value: 0 }, flash: { value: 0 },
};
const skyDome = new THREE.Mesh(new THREE.SphereGeometry(1000, 32, 16), new THREE.ShaderMaterial({
  uniforms: skyUni, side: THREE.BackSide, depthWrite: false,
  vertexShader: 'varying vec3 vDir; void main(){ vDir = position; gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0); }',
  fragmentShader: [
    'uniform vec3 top; uniform vec3 horizon; uniform vec3 bottom; uniform vec3 sunDir; uniform vec3 sunCol; uniform float sunVis;',
    'uniform vec3 moonDir; uniform float moonVis; uniform vec3 stormCol; uniform float stormMix; varying vec3 vDir;',
    'uniform vec3 fogCol; uniform float fogMix; uniform float flash;',
    'void main(){',
    '  vec3 d = normalize(vDir); float h = d.y;',
    '  vec3 c = mix(horizon, top, smoothstep(0.0, 0.55, h));',
    '  c = mix(c, bottom, smoothstep(0.0, -0.25, h));',
    '  float s = max(dot(d, sunDir), 0.0);',
    '  c += sunCol * (smoothstep(0.9990, 0.9995, s) * 1.6 + pow(s, 14.0) * 0.35 + pow(s, 3.0) * 0.08) * sunVis;',
    '  float m = max(dot(d, moonDir), 0.0);',
    '  c += vec3(0.86, 0.9, 1.0) * (smoothstep(0.99955, 0.99975, m) * 1.1 + pow(m, 80.0) * 0.1) * moonVis;',
    '  c = mix(c, fogCol, fogMix);',
    '  c += vec3(0.75, 0.8, 1.0) * flash;',
    '  c = mix(c, stormCol, stormMix * 0.8);',
    '  gl_FragColor = vec4(c, 1.0);',
    '}',
  ].join('\n'),
}));
skyDome.renderOrder = -10; skyDome.frustumCulled = false; scene.add(skyDome);
const stars = (function(){
  const N = 1400, pos = new Float32Array(N * 3);
  for (let i = 0; i < N; i++){ const u = 0.04 + Math.random() * 0.96, a = Math.random() * TAU, q = Math.sqrt(1 - u * u); pos[i * 3] = Math.cos(a) * q * 950; pos[i * 3 + 1] = u * 950; pos[i * 3 + 2] = Math.sin(a) * q * 950; }
  const g = new THREE.BufferGeometry(); g.setAttribute('position', new THREE.BufferAttribute(pos, 3));
  const p = new THREE.Points(g, new THREE.PointsMaterial({ color: 0xffffff, size: 1.8, sizeAttenuation: false, transparent: true, opacity: 0, depthWrite: false, fog: false }));
  p.renderOrder = -9; p.frustumCulled = false; scene.add(p);
  return p;
})();
// lit windows: one shared warm material, faded in at night
const nightGlow = new THREE.Group(); scene.add(nightGlow);
const glowMat = new THREE.MeshBasicMaterial({ color: 0xffd27a, transparent: true, opacity: 0, side: THREE.DoubleSide, depthWrite: false });
const glowGeo = new THREE.PlaneGeometry(1, 1);
// fake light cones: bots' flashlights and car headlights
const beamMat = new THREE.MeshBasicMaterial({ color: 0xfff0c8, transparent: true, opacity: 0.07, depthWrite: false, blending: THREE.AdditiveBlending, side: THREE.DoubleSide });
const torchGeo = new THREE.ConeGeometry(2.2, 16, 14, 1, true); torchGeo.translate(0, -8, 0); torchGeo.rotateX(PI / 2);
const headGeo = new THREE.ConeGeometry(3.6, 24, 16, 1, true); headGeo.translate(0, -12, 0); headGeo.rotateX(PI / 2);
// the player's real flashlight, plus two short-lived point lights for muzzle flashes and explosions at night
const flashLight = new THREE.SpotLight(0xfff2d8, 0, 48, 0.42, 0.55, 1.2);
scene.add(flashLight); scene.add(flashLight.target);
const flashLights = [];
for (let i = 0; i < 2; i++){ const l = new THREE.PointLight(0xffb060, 0, 14, 2); scene.add(l); flashLights.push({ l, t: 0, dur: 0.06, peak: 0 }); }
const previewLight = new THREE.PointLight(0xfff2e0, 0, 28, 1.5); scene.add(previewLight); // key light for the wardrobe figure
let lfI = 0;
const _lf = new V3();
function lightFlash(x, y, z, peak, dist, dur){
  if (skyNow.night < 0.15 || _lf.set(x, y, z).distanceTo(camera.position) > 90) return;
  const f = flashLights[lfI++ % flashLights.length];
  f.l.position.set(x, y, z); f.l.distance = dist; f.peak = peak * skyNow.night; f.t = dur; f.dur = dur;
}
function updateLightFlashes(dt){ for (const f of flashLights){ if (f.t > 0){ f.t -= dt; f.l.intensity = f.peak * Math.max(0, f.t / f.dur); } else f.l.intensity = 0; } }
const SKYC = {
  dayTop: new THREE.Color(0x4f9fff), dayHor: new THREE.Color(0xb8e2ff), nightTop: new THREE.Color(0x040915), nightHor: new THREE.Color(0x16243f),
  duskTop: new THREE.Color(0x34457e), duskHor: new THREE.Color(0xff8f5a), sunHigh: new THREE.Color(0xfff0d0), sunLow: new THREE.Color(0xff9a50), moon: new THREE.Color(0xa6bcff),
  hemiDay: new THREE.Color(0xe8f4ff), hemiNight: new THREE.Color(0x7088cc), hemiDusk: new THREE.Color(0xffc2a0), groundDay: new THREE.Color(0x6b8a45), groundNight: new THREE.Color(0x1c2534),
  cloudDay: new THREE.Color(0xffffff), cloudNight: new THREE.Color(0x2b3552), cloudDusk: new THREE.Color(0xffb08a), waterDay: new THREE.Color(0x2a8fd6), waterNight: new THREE.Color(0x0c2442),
};
const _sd = new V3();
function smooth(a, b, x){ const t = clamp((x - a) / (b - a), 0, 1); return t * t * (3 - 2 * t); }
function updateSky(){
  const th = (tod.t - 0.25) * TAU;
  _sd.set(Math.cos(th), Math.sin(th) * 0.92, 0.38).normalize();
  const el = _sd.y;
  const day = smooth(-0.1, 0.25, el), night = 1 - smooth(-0.22, 0.02, el), dusk = clamp(1 - Math.abs(el) / 0.28, 0, 1);
  skyNow.day = day; skyNow.night = night; skyNow.dusk = dusk; skyNow.sunEl = el;
  skyUni.top.value.copy(SKYC.nightTop).lerp(SKYC.dayTop, day).lerp(SKYC.duskTop, dusk * 0.35);
  skyUni.horizon.value.copy(SKYC.nightHor).lerp(SKYC.dayHor, day).lerp(SKYC.duskHor, dusk * 0.75);
  skyUni.bottom.value.copy(skyUni.horizon.value).multiplyScalar(0.55);
  skyUni.sunDir.value.copy(_sd); skyUni.sunVis.value = smooth(-0.06, 0.04, el);
  skyUni.sunCol.value.copy(SKYC.sunLow).lerp(SKYC.sunHigh, smooth(0, 0.4, el));
  skyUni.moonDir.value.set(-_sd.x, -_sd.y, _sd.z).normalize(); skyUni.moonVis.value = smooth(0, 0.15, -el);
  stars.material.opacity = night * 0.85;
  // one shadow-casting light: the sun by day, the moon by night
  if (el > -0.04){ lightDir.copy(_sd); sun.color.copy(skyUni.sunCol.value); sun.intensity = 0.85 * smooth(-0.04, 0.22, el); }
  else { lightDir.copy(skyUni.moonDir.value); sun.color.copy(SKYC.moon); sun.intensity = 0.34 * smooth(0, 0.25, -el); }
  if (lightDir.y < 0.25){ lightDir.y = 0.25; lightDir.normalize(); }
  hemi.color.copy(SKYC.hemiNight).lerp(SKYC.hemiDay, day).lerp(SKYC.hemiDusk, dusk * 0.4);
  hemi.groundColor.copy(SKYC.groundNight).lerp(SKYC.groundDay, day);
  hemi.intensity = lerp(0.52, 0.8, day);
  if (cloudMat) cloudMat.color.copy(SKYC.cloudNight).lerp(SKYC.cloudDay, day).lerp(SKYC.cloudDusk, dusk * 0.5);
  if (waterMat) waterMat.color.copy(SKYC.waterNight).lerp(SKYC.waterDay, day);
  skyNow.fog.copy(skyUni.horizon.value).multiplyScalar(0.92);
  glowMat.opacity = night * 0.75; nightGlow.visible = night > 0.05;
  if (capeBeamMat) capeBeamMat.opacity = 0.08 + 0.2 * night;
  // weather: overcast greys the sky and hides the sun; rain and fog pull everything toward a grey mist
  const Wc = WX.cur, oc = Math.max(Wc.cloud * 0.6, Wc.rain, Wc.fog * 0.7);
  grayish(skyUni.top.value, oc * 0.8); grayish(skyUni.horizon.value, oc * 0.7);
  skyUni.top.value.multiplyScalar(1 - 0.35 * oc);
  skyUni.sunVis.value *= 1 - 0.9 * oc; skyUni.moonVis.value *= 1 - 0.85 * oc; stars.material.opacity *= 1 - oc;
  sun.intensity *= 1 - 0.6 * oc;
  grayish(hemi.color, oc * 0.6); hemi.intensity *= 1 - 0.12 * oc;
  if (cloudMat){ grayish(cloudMat.color, oc * 0.7); cloudMat.color.multiplyScalar(1 - 0.45 * oc); }
  if (waterMat) waterMat.color.multiplyScalar(1 - 0.35 * oc);
  _mist.setRGB(0.7, 0.73, 0.76).multiplyScalar(lerp(0.2, 1, day));
  const fm = clamp(Wc.fog * 0.85 + Wc.rain * 0.35, 0, 0.95);
  skyNow.fog.lerp(_mist, fm);
  skyUni.fogCol.value.copy(skyNow.fog); skyUni.fogMix.value = fm;
  // lightning lights up the sky and the ground for a split second
  const fl = WX.flashVis;
  skyUni.flash.value = fl * 0.7; hemi.intensity += fl * 1.3; skyNow.fog.lerp(_white, fl * 0.35);
  // how far anyone can see: bots use this too
  skyNow.visMul = lerp(1, 0.4, Wc.fog) * lerp(1, 0.75, Wc.rain);
}
function grayish(c, k){ const l = c.r * 0.3 + c.g * 0.59 + c.b * 0.11; c.r = lerp(c.r, l, k); c.g = lerp(c.g, l, k); c.b = lerp(c.b, l * 1.05, k); }
function updateFlashlight(){
  const p = player, on = !!(p && p.alive && p.flash && game.state === 'play' && p.mode !== 'bus');
  flashLight.intensity = on ? 2.4 : 0;
  if (on){
    flashLight.position.set(p.pos.x + Math.cos(p.yaw) * 0.35, p.pos.y + 1.6, p.pos.z - Math.sin(p.yaw) * 0.35);
    flashLight.target.position.copy(flashLight.position).addScaledVector(camDir, 12); flashLight.target.updateMatrixWorld();
  }
}
function todClock(){ const h = (tod.t * 24 + 24) % 24; return String(Math.floor(h)).padStart(2, '0') + ':' + String(Math.floor((h % 1) * 60)).padStart(2, '0'); }

/* =================== weather =================== */
// Each type is a target mix of rain, fog, cloud cover and thunder; the current mix drifts toward it over ~20 s.
const WTYPES = {
  clear:  { rain: 0, fog: 0, cloud: 0.15, thunder: 0, name: 'Ясно' },
  cloudy: { rain: 0, fog: 0.12, cloud: 0.75, thunder: 0, name: 'Облачно' },
  rain:   { rain: 0.75, fog: 0.3, cloud: 1, thunder: 0, name: 'Дождь' },
  storm:  { rain: 1, fog: 0.4, cloud: 1, thunder: 1, name: 'Гроза' },
  fog:    { rain: 0, fog: 1, cloud: 0.5, thunder: 0, name: 'Туман' },
};
const WEATHER_SET = [null, 'clear', 'rain', 'storm', 'fog'];
const WX = { type: 'clear', cur: { rain: 0, fog: 0, cloud: 0.15, thunder: 0 }, target: { rain: 0, fog: 0, cloud: 0.15, thunder: 0 }, nextT: 100, flash: 0, flashVis: 0, boltT: 6, covered: false, coverT: 0 };
const _mist = new THREE.Color(), _white = new THREE.Color(1, 1, 1);
const WX_MSG = {
  clear: ['Небо проясняется', ''], cloudy: ['Набежали облака', ''],
  rain: ['Начинается дождь', 'Дождь глушит шаги и выстрелы, видно хуже'],
  storm: ['Надвигается гроза', 'Ливень и молнии: враги хуже видят и слышат'],
  fog: ['Опускается туман', 'Враги заметят тебя только вблизи, и ты их тоже'],
};
function setWeather(type, announce, instant){
  WX.type = type; const W = WTYPES[type];
  for (const k in WX.target){ WX.target[k] = W[k]; if (instant) WX.cur[k] = W[k]; }
  WX.nextT = rand(70, 140);
  if (announce){ const m = WX_MSG[type]; centerMsg(m[0], m[1], 3); }
}
function pickWeather(first){
  const opts = first ? [['clear', 45], ['cloudy', 30], ['rain', 12], ['fog', 8], ['storm', 5]] : [['clear', 25], ['cloudy', 25], ['rain', 22], ['fog', 16], ['storm', 12]];
  let t, guard = 0; do { t = weighted(opts); } while (!first && t === WX.type && ++guard < 10);
  return t;
}
function resetWeather(){ setWeather(WEATHER_SET[settings.weather] || pickWeather(true), false, true); WX.flash = 0; }
function updateWeather(dt){
  const C = WX.cur, T = WX.target, k = 1 - Math.exp(-dt / 7);
  for (const key in C) C[key] += (T[key] - C[key]) * k;
  const fixed = WEATHER_SET[settings.weather];
  if (fixed && WX.type !== fixed) setWeather(fixed, false, false);
  if (!fixed && game.state === 'play' && !game.paused && !training.on && !netGuest()){ WX.nextT -= dt; if (WX.nextT <= 0) setWeather(pickWeather(false), true, false); }
  if (C.thunder > 0.5 && !game.paused){
    WX.boltT -= dt;
    if (WX.boltT <= 0){ WX.boltT = rand(6, 15); WX.flash = 1; setTimeout(() => sfxThunder(rand(0.5, 1)), rand(400, 2200)); }
  }
  WX.flash = Math.max(0, WX.flash - dt * 3.2);
  WX.flashVis = WX.flash > 0 ? (Math.sin(WX.flash * 26) > -0.2 ? WX.flash : WX.flash * 0.2) : 0;
  // "covered" = something solid overhead, like a roof: hides most of the rain and muffles it
  WX.coverT -= dt;
  if (WX.coverT <= 0){ WX.coverT = 0.25; const cp = camera.position; WX.covered = !!rayWorld(cp.x, cp.y, cp.z, 0, 1, 0, 14).c; }
}
// rain: 2600 streaks in a 50 x 36 x 50 m box around the camera, anchored to the world so they don't swim when you turn
const RAIN_N = 2600, RAIN_BOX = 50, RAIN_H = 36;
const rainSeed = new Float32Array(RAIN_N * 3);
for (let i = 0; i < RAIN_N; i++){ rainSeed[i * 3] = Math.random() * RAIN_BOX; rainSeed[i * 3 + 1] = Math.random() * RAIN_H; rainSeed[i * 3 + 2] = Math.random() * RAIN_BOX; }
const rainGeo = new THREE.BufferGeometry(); rainGeo.setAttribute('position', new THREE.BufferAttribute(new Float32Array(RAIN_N * 6), 3));
const rainMat = new THREE.LineBasicMaterial({ color: 0xb8c8da, transparent: true, opacity: 0.5, depthWrite: false });
const rainMesh = new THREE.LineSegments(rainGeo, rainMat); rainMesh.frustumCulled = false; rainMesh.visible = false; scene.add(rainMesh);
let rainClock = 0;
const wrapM = (v, m) => ((v % m) + m) % m;
function updateRain(dt){
  const k = WX.cur.rain;
  rainMesh.visible = k > 0.03;
  if (!rainMesh.visible) return;
  rainClock += dt;
  const n = Math.floor(RAIN_N * Math.min(1, k * 1.1) * gfxQ.rain), pos = rainGeo.attributes.position.array;
  const cx = camera.position.x, cy = camera.position.y, cz = camera.position.z;
  const fall = 24 + 6 * k, wind = 2 + 4 * WX.cur.thunder, len = 0.7 + 0.5 * k;
  for (let i = 0; i < n; i++){
    const s = i * 3, o = i * 6;
    const x = cx + wrapM(rainSeed[s] + rainClock * wind - cx, RAIN_BOX) - RAIN_BOX / 2;
    const z = cz + wrapM(rainSeed[s + 2] - cz, RAIN_BOX) - RAIN_BOX / 2;
    const y = cy - 14 + wrapM(rainSeed[s + 1] - rainClock * fall, RAIN_H);
    pos[o] = x; pos[o + 1] = y; pos[o + 2] = z; pos[o + 3] = x - wind * 0.035; pos[o + 4] = y + len; pos[o + 5] = z;
  }
  rainGeo.setDrawRange(0, n * 2); rainGeo.attributes.position.needsUpdate = true;
  rainMat.opacity = (0.28 + 0.3 * k) * (WX.covered ? 0.35 : 1) * lerp(0.6, 1, skyNow.day);
  if (!WX.covered && game.state !== 'menu'){
    const m = Math.floor(k * 3 + Math.random());
    for (let j = 0; j < m; j++){ const a = Math.random() * TAU, r = 2 + Math.random() * 14, sx = cx + Math.cos(a) * r, sz = cz + Math.sin(a) * r; burst(sx, terrainH(sx, sz) + 0.05, sz, 0xd6e0ea, 2, 1.1, 0.05, 0.22, 9); }
  }
}

const _mc = {};
function lam(c){ return _mc['l' + c] || (_mc['l' + c] = new THREE.MeshLambertMaterial({ color: c })); }
function flat(c){ return _mc['f' + c] || (_mc['f' + c] = new THREE.MeshPhongMaterial({ color: c, flatShading: true, shininess: 4 })); }
function basic(c, op, add){ const k = 'b' + c + ':' + op + ':' + (add ? 1 : 0); return _mc[k] || (_mc[k] = new THREE.MeshBasicMaterial({ color: c, transparent: op < 1, opacity: op, depthWrite: op >= 1, blending: add ? THREE.AdditiveBlending : THREE.NormalBlending })); }

/* =================== terrain =================== */
const ISLAND_R = 236;
const HILLS = [
  { x: 60, z: -55, a: 13, s: 28 }, { x: -95, z: -25, a: 17, s: 26 }, { x: 200, z: 45, a: 9, s: 22 },
  { x: -25, z: 175, a: 11, s: 28 }, { x: -120, z: -185, a: 12, s: 26 }, { x: 75, z: -185, a: 15, s: 24 },
  { x: -205, z: 15, a: 8, s: 20 }, { x: 60, z: 95, a: 9, s: 20 },
];
// Маячный мыс: the coastal hill at (75, -185) gets a flat top for the lighthouse and the keeper's house
const CAPE = { lx: 78, lz: -188 };
const PADS = [{ x: 75, z: -183, r: 17, blend: 18, h: 14.5 }];
const OPEN_ZONES = [[107, -235, 133, -196]];
function edgeR(x, z){ const a = Math.atan2(z, x); return ISLAND_R + 10 * Math.sin(a * 3 + 0.6) + 6 * Math.sin(a * 7 + 2.1); }
function terrainH(x, z){
  let h = 0;
  for (let i = 0; i < HILLS.length; i++){ const k = HILLS[i]; const dx = x - k.x, dz = z - k.z; const d2 = dx * dx + dz * dz, s2 = k.s * k.s; if (d2 < s2 * 9) h += k.a * Math.exp(-d2 / s2); }
  const r = Math.sqrt(x * x + z * z);
  const e = edgeR(x, z) - 6;
  if (r > e){ const t = Math.min(1, (r - e) / 34); h -= t * t * (3 - 2 * t) * 7; }
  // flattened pads (the lighthouse plateau), blended smoothly into the surrounding ground
  for (let i = 0; i < PADS.length; i++){
    const pd = PADS[i], dx = x - pd.x, dz = z - pd.z, d = Math.sqrt(dx * dx + dz * dz);
    if (d < pd.r + pd.blend){ const t = d <= pd.r ? 0 : (d - pd.r) / pd.blend; h = lerp(pd.h, h, t * t * (3 - 2 * t)); }
  }
  return h;
}
// places where walking out over the water is allowed (the pier)
function inOpenZone(x, z){ for (const o of OPEN_ZONES) if (x > o[0] && x < o[2] && z > o[1] && z < o[3]) return true; return false; }
const POIS = [
  { name: 'Площадь Ветров', x: 0, z: 30, r: 42, kind: 'town', n: 8, mill: true },
  { name: 'Тихая Гавань', x: 128, z: 122, r: 36, kind: 'town', n: 7 },
  { name: 'Ржавый Завод', x: -142, z: 100, r: 38, kind: 'factory' },
  { name: 'Сосновка', x: -50, z: -140, r: 34, kind: 'town', n: 6 },
  { name: 'Старая Ферма', x: 165, z: -72, r: 32, kind: 'farm' },
  { name: 'Каменный Форт', x: -170, z: -78, r: 30, kind: 'fort' },
  { name: 'Маячный мыс', x: 92, z: -192, r: 40, kind: 'cape' },
];
const ROADS = POIS.slice(1).map(p => [POIS[0].x, POIS[0].z, p.x, p.z]);
ROADS.push([128, 122, 165, -72], [-142, 100, -170, -78], [165, -72, 121, -182]);

(function buildTerrain(){
  const S = 640, N = 200;
  const g = new THREE.PlaneGeometry(S, S, N, N); g.rotateX(-PI / 2);
  const pos = g.attributes.position; const col = new Float32Array(pos.count * 3); const c = new THREE.Color();
  for (let i = 0; i < pos.count; i++){
    const x = pos.getX(i), z = pos.getZ(i); const h = terrainH(x, z); pos.setY(i, h);
    const r = Math.sqrt(x * x + z * z), e = edgeR(x, z);
    const n = vnoise(x * 0.035, z * 0.035), n2 = vnoise(x * 0.12 + 40, z * 0.12 - 17);
    if (h < -0.9) c.setRGB(0.78, 0.70, 0.5);
    else if (r > e - 9) c.setRGB(0.93, 0.86, 0.62);
    else {
      c.setRGB(0.33 + 0.1 * n + 0.05 * n2, 0.6 + 0.1 * n2, 0.24 + 0.05 * n);
      if (h > 7){ const t = Math.min(1, (h - 7) / 8); c.r = lerp(c.r, 0.56, t * 0.5); c.g = lerp(c.g, 0.6, t * 0.35); c.b = lerp(c.b, 0.36, t * 0.5); }
      let rd = 99; for (const s of ROADS){ const d = distSeg(x, z, s); if (d < rd) rd = d; }
      if (rd < 3.6){ const t = 1 - rd / 3.6; c.r = lerp(c.r, 0.74, t); c.g = lerp(c.g, 0.64, t); c.b = lerp(c.b, 0.45, t); }
      for (const p of POIS){ const d = dxz(x, z, p.x, p.z); if (d < p.r + 6){ const t = clamp((p.r + 6 - d) / 10, 0, 1) * 0.5; c.r = lerp(c.r, 0.66, t); c.g = lerp(c.g, 0.63, t); c.b = lerp(c.b, 0.5, t); } }
      for (const pd of PADS){ const d = dxz(x, z, pd.x, pd.z); if (d < pd.r + pd.blend){ const t = d < pd.r ? 0.55 : clamp(1 - (d - pd.r) / pd.blend, 0, 1) * 0.7 * (0.6 + 0.4 * n2); c.r = lerp(c.r, 0.6, t); c.g = lerp(c.g, 0.6, t); c.b = lerp(c.b, 0.55, t); } }
    }
    col[i * 3] = c.r; col[i * 3 + 1] = c.g; col[i * 3 + 2] = c.b;
  }
  g.setAttribute('color', new THREE.BufferAttribute(col, 3));
  g.computeVertexNormals();
  const m = new THREE.Mesh(g, new THREE.MeshLambertMaterial({ vertexColors: true }));
  m.receiveShadow = true; scene.add(m);
  const water = new THREE.Mesh(new THREE.PlaneGeometry(4000, 4000), new THREE.MeshPhongMaterial({ color: 0x2a8fd6, transparent: true, opacity: 0.86, shininess: 90, specular: 0x9fd0ff }));
  water.rotation.x = -PI / 2; water.position.y = -1.3; scene.add(water);
  waterMat = water.material;
})();

const clouds = [];
(function makeClouds(){
  const geo = new THREE.IcosahedronGeometry(1, 0);
  cloudMat = new THREE.MeshPhongMaterial({ color: 0xffffff, flatShading: true, shininess: 4 }); const m = cloudMat;
  for (let i = 0; i < 22; i++){
    const g = new THREE.Group();
    const n = 3 + Math.floor(R() * 3);
    for (let k = 0; k < n; k++){ const s = new THREE.Mesh(geo, m); s.scale.set(srand(9, 16), srand(4, 7), srand(7, 12)); s.position.set(k * srand(8, 12) - n * 5, srand(-1, 2), srand(-4, 4)); g.add(s); }
    g.position.set(srand(-420, 420), srand(150, 200), srand(-420, 420));
    g.userData.v = srand(1.5, 4);
    scene.add(g); clouds.push(g);
  }
})();

/* =================== colliders =================== */
const CELL = 8; const grid = new Map(); let _stamp = 1;
const gk = (ix, iz) => (ix + 512) * 1024 + (iz + 512);
function addCollider(c){
  c.cells = []; c.dead = false;
  const ix0 = Math.floor(c.minX / CELL), ix1 = Math.floor(c.maxX / CELL), iz0 = Math.floor(c.minZ / CELL), iz1 = Math.floor(c.maxZ / CELL);
  for (let ix = ix0; ix <= ix1; ix++) for (let iz = iz0; iz <= iz1; iz++){ const k = gk(ix, iz); let a = grid.get(k); if (!a){ a = []; grid.set(k, a); } a.push(c); c.cells.push(a); }
  return c;
}
function removeCollider(c){ if (!c.cells) return; for (const a of c.cells){ const i = a.indexOf(c); if (i >= 0) a.splice(i, 1); } c.cells = null; c.dead = true; }
function queryArea(x0, x1, z0, z1, out){
  out.length = 0; const s = ++_stamp;
  const ix0 = Math.floor(x0 / CELL), ix1 = Math.floor(x1 / CELL), iz0 = Math.floor(z0 / CELL), iz1 = Math.floor(z1 / CELL);
  for (let ix = ix0; ix <= ix1; ix++) for (let iz = iz0; iz <= iz1; iz++){
    const a = grid.get(gk(ix, iz)); if (!a) continue;
    for (let i = 0; i < a.length; i++){ const c = a[i]; if (c._s !== s){ c._s = s; out.push(c); } }
  }
  return out;
}
function rayAABB(ox, oy, oz, dx, dy, dz, b, maxT){
  let t0 = 0, t1 = maxT;
  if (dx !== 0){ let a = (b.minX - ox) / dx, c = (b.maxX - ox) / dx; if (a > c){ const s = a; a = c; c = s; } if (a > t0) t0 = a; if (c < t1) t1 = c; if (t0 > t1) return -1; } else if (ox < b.minX || ox > b.maxX) return -1;
  if (dy !== 0){ let a = (b.minY - oy) / dy, c = (b.maxY - oy) / dy; if (a > c){ const s = a; a = c; c = s; } if (a > t0) t0 = a; if (c < t1) t1 = c; if (t0 > t1) return -1; } else if (oy < b.minY || oy > b.maxY) return -1;
  if (dz !== 0){ let a = (b.minZ - oz) / dz, c = (b.maxZ - oz) / dz; if (a > c){ const s = a; a = c; c = s; } if (a > t0) t0 = a; if (c < t1) t1 = c; if (t0 > t1) return -1; } else if (oz < b.minZ || oz > b.maxZ) return -1;
  return t0 > 0 ? t0 : -1;
}
function rampH(c, x, z){ const s = (x - c.sx) * c.ux + (z - c.sz) * c.uz; return c.base + clamp(s, 0, 4); }
function rayRamp(ox, oy, oz, dx, dy, dz, c, maxT){
  const den = dy - dx * c.ux - dz * c.uz;
  if (Math.abs(den) < 1e-6) return -1;
  const t = (c.base + (ox - c.sx) * c.ux + (oz - c.sz) * c.uz - oy) / den;
  if (t <= 0 || t > maxT) return -1;
  const x = ox + dx * t, z = oz + dz * t;
  if (x < c.minX - 0.05 || x > c.maxX + 0.05 || z < c.minZ - 0.05 || z > c.maxZ + 0.05) return -1;
  return t;
}
const RW = { t: 0, c: null };
function rayWorld(ox, oy, oz, dx, dy, dz, maxT){
  const s = ++_stamp;
  let best = maxT, bc = null;
  let ix = Math.floor(ox / CELL), iz = Math.floor(oz / CELL);
  const stepX = dx > 0 ? 1 : -1, stepZ = dz > 0 ? 1 : -1;
  const tdx = dx !== 0 ? Math.abs(CELL / dx) : Infinity, tdz = dz !== 0 ? Math.abs(CELL / dz) : Infinity;
  let tmx = dx > 0 ? ((ix + 1) * CELL - ox) / dx : (dx < 0 ? (ix * CELL - ox) / dx : Infinity);
  let tmz = dz > 0 ? ((iz + 1) * CELL - oz) / dz : (dz < 0 ? (iz * CELL - oz) / dz : Infinity);
  for (let n = 0; n < 400; n++){
    const a = grid.get(gk(ix, iz));
    if (a){
      for (let i = 0; i < a.length; i++){
        const c = a[i]; if (c._s === s) continue; c._s = s;
        if (c.kind === 'veh') continue;
        const t = c.ramp ? rayRamp(ox, oy, oz, dx, dy, dz, c, best) : rayAABB(ox, oy, oz, dx, dy, dz, c, best);
        if (t >= 0 && t < best){ best = t; bc = c; }
      }
    }
    let tc;
    if (tmx < tmz){ tc = tmx; tmx += tdx; ix += stepX; } else { tc = tmz; tmz += tdz; iz += stepZ; }
    if (tc > best) break;
  }
  RW.t = best; RW.c = bc; return RW;
}
function rayTerrain(ox, oy, oz, dx, dy, dz, maxT, step){
  step = step || 1;
  if (oy > 22 && dy >= 0) return Infinity;
  if (oy - terrainH(ox, oz) < 0) return Infinity;
  let prev = 0;
  for (let t = step; ; t += step){
    const tt = Math.min(t, maxT);
    const y = oy + dy * tt;
    if (y > 22 && dy >= 0) return Infinity;
    if (y - terrainH(ox + dx * tt, oz + dz * tt) < 0){
      let a = prev, b = tt;
      for (let i = 0; i < 6; i++){ const m = (a + b) / 2; if (oy + dy * m - terrainH(ox + dx * m, oz + dz * m) < 0) b = m; else a = m; }
      return b;
    }
    prev = tt;
    if (tt >= maxT) return Infinity;
  }
}

/* =================== world: buildings =================== */
const lootSpots = [], houseRects = [], windmills = [];
// enclosures bots can walk into, with door waypoints (inner point, outer point, outward normal)
const structs = [];
function doorPts(s, cx, cz, w, d, c, inset){
  inset = inset || 1.3;
  if (s === 0) return { ix: cx + c, iz: cz - d / 2 + inset, ox: cx + c, oz: cz - d / 2 - 1.6, nx: 0, nz: -1 };
  if (s === 2) return { ix: cx + c, iz: cz + d / 2 - inset, ox: cx + c, oz: cz + d / 2 + 1.6, nx: 0, nz: 1 };
  if (s === 1) return { ix: cx + w / 2 - inset, iz: cz + c, ox: cx + w / 2 + 1.6, oz: cz + c, nx: 1, nz: 0 };
  return { ix: cx - w / 2 + inset, iz: cz + c, ox: cx - w / 2 - 1.6, oz: cz + c, nx: -1, nz: 0 };
}
function addStruct(cx, cz, w, d, doors){ structs.push({ x0: cx - w / 2, z0: cz - d / 2, x1: cx + w / 2, z1: cz + d / 2, area: w * d, doors }); }
function addBox(x0, x1, y0, y1, z0, z1, mat, kind){
  const m = new THREE.Mesh(new THREE.BoxGeometry(x1 - x0, y1 - y0, z1 - z0), mat);
  m.position.set((x0 + x1) / 2, (y0 + y1) / 2, (z0 + z1) / 2);
  m.castShadow = true; m.receiveShadow = true; m.matrixAutoUpdate = false; m.updateMatrix();
  m.userData.batch = true; scene.add(m);
  addCollider({ minX: x0, maxX: x1, minY: y0, maxY: y1, minZ: z0, maxZ: z1, kind: kind || 'static' });
  return m;
}
// Glues the static wall/floor boxes into one mesh per 64 m cell and material: thousands of draw calls become ~100.
// Each chunk is also hidden once it lies wholly beyond the fog.
const staticChunks = [];
function batchStatic(){
  const CB = 64, groups = new Map();
  for (const m of scene.children){
    if (!m.isMesh || !m.userData.batch) continue;
    const key = Math.floor(m.position.x / CB) + ',' + Math.floor(m.position.z / CB) + ',' + m.material.uuid;
    let g = groups.get(key); if (!g){ g = { mat: m.material, list: [] }; groups.set(key, g); }
    g.list.push(m);
  }
  const v = new V3(), nm = new THREE.Matrix3();
  for (const g of groups.values()){
    let nv = 0, ni = 0;
    for (const m of g.list){ nv += m.geometry.attributes.position.count; ni += m.geometry.index.count; }
    const pos = new Float32Array(nv * 3), nor = new Float32Array(nv * 3), uv = new Float32Array(nv * 2), idx = nv > 65535 ? new Uint32Array(ni) : new Uint16Array(ni);
    let vo = 0, io = 0;
    for (const m of g.list){
      const geo = m.geometry, P = geo.attributes.position, N = geo.attributes.normal, U = geo.attributes.uv, I = geo.index;
      nm.getNormalMatrix(m.matrix);
      for (let i = 0; i < P.count; i++){
        v.fromBufferAttribute(P, i).applyMatrix4(m.matrix); pos[(vo + i) * 3] = v.x; pos[(vo + i) * 3 + 1] = v.y; pos[(vo + i) * 3 + 2] = v.z;
        v.fromBufferAttribute(N, i).applyMatrix3(nm).normalize(); nor[(vo + i) * 3] = v.x; nor[(vo + i) * 3 + 1] = v.y; nor[(vo + i) * 3 + 2] = v.z;
        if (U){ uv[(vo + i) * 2] = U.getX(i); uv[(vo + i) * 2 + 1] = U.getY(i); }
      }
      for (let i = 0; i < I.count; i++) idx[io + i] = I.getX(i) + vo;
      vo += P.count; io += I.count;
      geo.dispose();
    }
    for (const m of g.list) scene.remove(m);
    const bg = new THREE.BufferGeometry();
    bg.setAttribute('position', new THREE.BufferAttribute(pos, 3)); bg.setAttribute('normal', new THREE.BufferAttribute(nor, 3)); bg.setAttribute('uv', new THREE.BufferAttribute(uv, 2));
    bg.setIndex(new THREE.BufferAttribute(idx, 1)); bg.computeBoundingSphere();
    const mesh = new THREE.Mesh(bg, g.mat); mesh.castShadow = mesh.receiveShadow = true; mesh.matrixAutoUpdate = false;
    scene.add(mesh); staticChunks.push(mesh);
  }
}
function cullChunks(){
  const far = scene.fog.far, cp = camera.position;
  for (const m of staticChunks){ const s = m.geometry.boundingSphere; m.visible = cp.distanceTo(s.center) - s.radius < far; }
}
function wallWithOpening(s, cx, cz, w, d, len, fy, H, T, op, mat){
  const segs = [];
  if (!op) segs.push([-len / 2, len / 2, 0, H]);
  else { const a = op.c - op.w / 2, b = op.c + op.w / 2; segs.push([-len / 2, a, 0, H], [b, len / 2, 0, H]); if (op.y0 > 0) segs.push([a, b, 0, op.y0]); segs.push([a, b, op.y1, H]); }
  for (const [u0, u1, y0, y1] of segs){
    if (u1 - u0 < 0.05 || y1 - y0 < 0.05) continue;
    if (s === 0 || s === 2){ const zc = s === 0 ? cz - d / 2 + T / 2 : cz + d / 2 - T / 2; addBox(cx + u0, cx + u1, fy + y0, fy + y1, zc - T / 2, zc + T / 2, mat); }
    else { const xc = s === 1 ? cx + w / 2 - T / 2 : cx - w / 2 + T / 2; addBox(xc - T / 2, xc + T / 2, fy + y0, fy + y1, cz + u0, cz + u1, mat); }
  }
}
const WALL_COLS = [0xf2e3c6, 0xe9d3b0, 0xcfe3ef, 0xf4d9d0, 0xdfe8c8, 0xe8e0f2, 0xf6efe0];
const ROOF_COLS = [0xb5533c, 0x3e6e8e, 0x6c5a8e, 0x4f7a4a, 0x8e5a3a, 0x2f4858];
function doorToward(x, z, tx, tz){ const dx = tx - x, dz = tz - z; if (Math.abs(dx) > Math.abs(dz)) return dx > 0 ? 1 : 3; return dz > 0 ? 2 : 0; }
function makeHouse(cx, cz, w, d, door, o){
  o = o || {};
  const H = o.H || 4, T = 0.3;
  const by = terrainH(cx, cz);
  const wm = lam(o.wall || pickR(WALL_COLS)), rm = lam(o.roof || pickR(ROOF_COLS));
  const x0 = cx - w / 2, x1 = cx + w / 2, z0 = cz - d / 2, z1 = cz + d / 2;
  addBox(x0 - 0.25, x1 + 0.25, by - 1.2, by + 0.15, z0 - 0.25, z1 + 0.25, lam(0x9c9488));
  const fy = by + 0.15;
  for (let s = 0; s < 4; s++){
    const len = (s % 2 === 0) ? w : d;
    let op = null;
    if (s === door){ op = { c: srand(-len * 0.15, len * 0.15), w: 1.9, y0: 0, y1: Math.min(2.9, H - 0.6) }; addStruct(cx, cz, w, d, [doorPts(s, cx, cz, w, d, op.c)]); }
    else if (R() < 0.75) op = { c: srand(-len * 0.2, len * 0.2), w: 1.6, y0: 1.1, y1: 2.4 };
    wallWithOpening(s, cx, cz, w, d, len, fy, H, T, op, wm);
    if (op && op.y0 > 0 && hash2(cx * 1.3 + s, cz * 0.7) > 0.35) addWindowGlow(s, cx, cz, w, d, op, fy, T);
  }
  addBox(x0 - 0.35, x1 + 0.35, fy + H, fy + H + 0.35, z0 - 0.35, z1 + 0.35, rm);
  const rt = fy + H + 0.35;
  addBox(x0 - 0.35, x1 + 0.35, rt, rt + 0.45, z0 - 0.35, z0 - 0.05, rm);
  addBox(x0 - 0.35, x1 + 0.35, rt, rt + 0.45, z1 + 0.05, z1 + 0.35, rm);
  if (R() < 0.5) addBox(x0 + 1, x0 + 1.9, rt, rt + 1.7, z0 + 1, z0 + 1.9, lam(0x8a5a48));
  houseRects.push([x0, z0, x1, z1]);
  const n = 1 + (R() < 0.65 ? 1 : 0) + (R() < 0.25 ? 1 : 0);
  for (let i = 0; i < n; i++) lootSpots.push({ x: srand(x0 + 1.3, x1 - 1.3), y: fy, z: srand(z0 + 1.3, z1 - 1.3) });
  if (R() < 0.35) lootSpots.push({ x: srand(x0 + 1.5, x1 - 1.5), y: rt, z: srand(z0 + 1.5, z1 - 1.5) });
}
// a warm pane in a window opening, visible only at night
function addWindowGlow(s, cx, cz, w, d, op, fy, T){
  const m = new THREE.Mesh(glowGeo, glowMat); m.scale.set(op.w, op.y1 - op.y0, 1);
  const y = fy + (op.y0 + op.y1) / 2;
  if (s === 0 || s === 2) m.position.set(cx + op.c, y, s === 0 ? cz - d / 2 + T / 2 : cz + d / 2 - T / 2);
  else { m.position.set(s === 1 ? cx + w / 2 - T / 2 : cx - w / 2 + T / 2, y, cz + op.c); m.rotation.y = PI / 2; }
  nightGlow.add(m);
}
function makeWindmill(x, z){
  const by = terrainH(x, z);
  const tower = new THREE.Mesh(new THREE.CylinderGeometry(1.7, 2.7, 13, 8), flat(0xefe6d2));
  tower.position.set(x, by + 6.5, z); tower.castShadow = tower.receiveShadow = true; scene.add(tower);
  const roof = new THREE.Mesh(new THREE.ConeGeometry(2.4, 3, 8), flat(0xb5533c));
  roof.position.set(x, by + 14.5, z); roof.castShadow = true; scene.add(roof);
  addCollider({ minX: x - 2.1, maxX: x + 2.1, minY: by - 1, maxY: by + 13, minZ: z - 2.1, maxZ: z + 2.1, kind: 'static' });
  houseRects.push([x - 2.5, z - 2.5, x + 2.5, z + 2.5]);
  const blades = new THREE.Group(); blades.position.set(x, by + 11.5, z + 2.5);
  const bg = new THREE.BoxGeometry(0.7, 7.5, 0.12), bm = flat(0x6d4c35), sm = flat(0xf8f4ea);
  for (let i = 0; i < 4; i++){
    const arm = new THREE.Group(); arm.rotation.z = i * PI / 2;
    const b = new THREE.Mesh(bg, bm); b.position.y = 3.75; arm.add(b);
    const sail = new THREE.Mesh(new THREE.BoxGeometry(1.5, 5.6, 0.05), sm); sail.position.set(1.05, 4.3, 0.06); arm.add(sail);
    b.castShadow = sail.castShadow = true;
    blades.add(arm);
  }
  scene.add(blades); windmills.push(blades);
}
function nearRoad(x, z, m){ for (const s of ROADS) if (distSeg(x, z, s) < m) return true; return false; }
function genTown(p){
  const placed = [];
  if (p.mill){ makeWindmill(p.x, p.z); placed.push({ x: p.x, z: p.z, r: 7 }); }
  let tries = 0, made = 0;
  while (made < p.n && tries < 600){
    tries++;
    const a = R() * TAU, dist = srand(p.mill ? 15 : 3, p.r);
    const x = p.x + Math.cos(a) * dist, z = p.z + Math.sin(a) * dist;
    const w = pickR([8, 9, 10, 12]), d = pickR([8, 9, 10]);
    const rad = Math.hypot(w, d) / 2 + 3;
    if (placed.some(q => Math.hypot(q.x - x, q.z - z) < q.r + rad)) continue;
    if (nearRoad(x, z, Math.max(w, d) / 2 + 2.5)) continue;
    makeHouse(x, z, w, d, doorToward(x, z, p.x, p.z));
    placed.push({ x, z, r: rad }); made++;
  }
  for (let i = 0; i < 3; i++){ const a = R() * TAU, dd = srand(6, p.r); const x = p.x + Math.cos(a) * dd, z = p.z + Math.sin(a) * dd; if (!insideHouse(x, z, 1)) lootSpots.push({ x, y: terrainH(x, z), z }); }
}
function insideHouse(x, z, m){ for (const h of houseRects) if (x > h[0] - m && x < h[2] + m && z > h[1] - m && z < h[3] + m) return true; return false; }
function genFactory(p){
  const by = terrainH(p.x, p.z);
  const W = 26, D = 16, H = 8, T = 0.4;
  const x0 = p.x - W / 2, x1 = p.x + W / 2, z0 = p.z - D / 2, z1 = p.z + D / 2;
  addBox(x0 - 0.4, x1 + 0.4, by - 1.2, by + 0.15, z0 - 0.4, z1 + 0.4, lam(0x7d7a73));
  const fy = by + 0.15, wm = lam(0x9aa5ae), rust = lam(0xa4532f);
  wallWithOpening(0, p.x, p.z, W, D, W, fy, H, T, { c: -6, w: 2.2, y0: 0, y1: 3 }, wm);
  wallWithOpening(2, p.x, p.z, W, D, W, fy, H, T, { c: 3, w: 6, y0: 0, y1: 5.6 }, wm);
  wallWithOpening(1, p.x, p.z, W, D, D, fy, H, T, { c: 0, w: 5, y0: 5, y1: 6.6 }, wm);
  wallWithOpening(3, p.x, p.z, W, D, D, fy, H, T, { c: 0, w: 5, y0: 5, y1: 6.6 }, wm);
  addBox(x0 - 0.5, x1 + 0.5, fy + H, fy + H + 0.45, z0 - 0.5, z1 + 0.5, rust);
  addBox(x0 + 0.4, x0 + 8, fy + 3.6, fy + 3.9, z0 + 0.4, z1 - 0.4, lam(0x5f6670));
  addBox(x1 - 3.2, x1 - 1.2, fy + H + 0.45, fy + H + 13, z0 + 1.2, z0 + 3.2, lam(0x8c4a3c));
  houseRects.push([x0, z0, x1, z1]);
  addStruct(p.x, p.z, W, D, [doorPts(0, p.x, p.z, W, D, -6), doorPts(2, p.x, p.z, W, D, 3)]);
  lootSpots.push({ x: p.x + 4, y: fy, z: p.z }, { x: p.x + 9, y: fy, z: p.z + 4 }, { x: p.x - 2, y: fy, z: p.z - 4 }, { x: x0 + 4, y: fy + 3.9, z: p.z });
  const placed = [[x0 - 3, z0 - 3, x1 + 3, z1 + 3]];
  const CC = [0xc0392b, 0x2e86c1, 0x27ae60, 0xe67e22, 0x7d3c98, 0x16a085];
  let made = 0, tries = 0;
  while (made < 9 && tries < 300){
    tries++;
    const a = R() * TAU, d = srand(17, p.r); const cx = p.x + Math.cos(a) * d, cz = p.z + Math.sin(a) * d;
    const alongX = R() < 0.5; const hx = alongX ? 3.05 : 1.25, hz = alongX ? 1.25 : 3.05;
    const rect = [cx - hx - 1.2, cz - hz - 1.2, cx + hx + 1.2, cz + hz + 1.2];
    if (placed.some(q => rect[0] < q[2] && rect[2] > q[0] && rect[1] < q[3] && rect[3] > q[1])) continue;
    if (nearRoad(cx, cz, 4.5)) continue;
    placed.push(rect); made++;
    const cy = terrainH(cx, cz) - 0.1;
    addBox(cx - hx, cx + hx, cy, cy + 2.6, cz - hz, cz + hz, lam(pickR(CC)));
    houseRects.push([cx - hx, cz - hz, cx + hx, cz + hz]);
    if (R() < 0.35){ addBox(cx - hx, cx + hx, cy + 2.6, cy + 5.2, cz - hz, cz + hz, lam(pickR(CC))); lootSpots.push({ x: cx, y: cy + 5.2, z: cz }); }
    else if (R() < 0.6){ const lx = cx + (alongX ? 0 : hx + 1.2), lz = cz + (alongX ? hz + 1.2 : 0); lootSpots.push({ x: lx, y: terrainH(lx, lz), z: lz }); }
  }
}
function genFarm(p){
  makeHouse(p.x - 6, p.z, 14, 10, 2, { H: 6, wall: 0xa63d32, roof: 0x4a2b22 });
  makeHouse(p.x + 13, p.z + 11, 9, 8, 3);
  makeHouse(p.x + 12, p.z - 13, 8, 8, 3);
  const sx = p.x - 6, sz = p.z - 15, sy = terrainH(sx, sz);
  const silo = new THREE.Mesh(new THREE.CylinderGeometry(2.6, 2.6, 13, 12), flat(0xc9ccd1));
  silo.position.set(sx, sy + 6.5, sz); silo.castShadow = silo.receiveShadow = true; scene.add(silo);
  const cap = new THREE.Mesh(new THREE.SphereGeometry(2.6, 12, 6, 0, TAU, 0, PI / 2), flat(0x9aa0a8));
  cap.position.set(sx, sy + 13, sz); cap.castShadow = true; scene.add(cap);
  addCollider({ minX: sx - 2.3, maxX: sx + 2.3, minY: sy - 1, maxY: sy + 13, minZ: sz - 2.3, maxZ: sz + 2.3, kind: 'static' });
  houseRects.push([sx - 2.6, sz - 2.6, sx + 2.6, sz + 2.6]);
  for (let i = 0; i < 7; i++){
    const hx = p.x + srand(-24, -2), hz = p.z + srand(12, 26), hy = terrainH(hx, hz);
    addBox(hx - 1, hx + 1, hy - 0.1, hy + 1.3, hz - 0.7, hz + 0.7, lam(0xe3c065));
    if (i < 2) lootSpots.push({ x: hx, y: hy + 1.3, z: hz });
  }
}
function genFort(p){
  const by = terrainH(p.x, p.z);
  const S = 28, T = 1.0, H = 3.6, m = flat(0x8d8a83);
  for (let s = 0; s < 4; s++){
    const op = (s === 0 || s === 2) ? { c: 0, w: 4.5, y0: 0, y1: H } : (s === 1 ? { c: 0, w: 3, y0: 0, y1: H } : null);
    wallWithOpening(s, p.x, p.z, S, S, S, by - 0.5, H + 0.5, T, op, m);
  }
  for (const sx of [-1, 1]) for (const sz of [-1, 1]){
    const cx = p.x + sx * S / 2, cz = p.z + sz * S / 2;
    addBox(cx - 2.5, cx + 2.5, by - 0.5, by + 7, cz - 2.5, cz + 2.5, m);
    lootSpots.push({ x: cx, y: by + 7, z: cz });
  }
  houseRects.push([p.x - S / 2, p.z - S / 2, p.x - S / 2 + 1, p.z + S / 2], [p.x + S / 2 - 1, p.z - S / 2, p.x + S / 2, p.z + S / 2], [p.x - S / 2, p.z - S / 2, p.x + S / 2, p.z - S / 2 + 1], [p.x - S / 2, p.z + S / 2 - 1, p.x + S / 2, p.z + S / 2]);
  addStruct(p.x, p.z, S, S, [doorPts(0, p.x, p.z, S, S, 0, 2), doorPts(2, p.x, p.z, S, S, 0, 2), doorPts(1, p.x, p.z, S, S, 0, 2)]);
  makeHouse(p.x, p.z, 10, 10, 2, { H: 5, wall: 0xa9a49a, roof: 0x5c5f66 });
  lootSpots.push({ x: p.x - 9, y: by, z: p.z + 9 }, { x: p.x + 9, y: by, z: p.z - 9 });
}
// a floor slab with one rectangular hole cut out of it (for stairwells)
function slabWithHole(x0, z0, x1, z1, y0, y1, hole, mat){
  if (!hole){ addBox(x0, x1, y0, y1, z0, z1, mat); return; }
  const [hx0, hz0, hx1, hz1] = hole;
  if (hz0 > z0 + 0.01) addBox(x0, x1, y0, y1, z0, hz0, mat);
  if (hz1 < z1 - 0.01) addBox(x0, x1, y0, y1, hz1, z1, mat);
  if (hx0 > x0 + 0.01) addBox(x0, hx0, y0, y1, hz0, hz1, mat);
  if (hx1 < x1 - 0.01) addBox(hx1, x1, y0, y1, hz0, hz1, mat);
}
// a permanent 45-degree stair ramp: 4 m run along (ux, uz), rising 4 m from its start edge
function staticRamp(x0, z0, x1, z1, base, ux, uz, mat){
  const sx = ux > 0 ? x0 : x1, sz = uz > 0 ? z0 : z1;
  addCollider({ minX: x0, maxX: x1, minZ: z0, maxZ: z1, minY: base, maxY: base + 4, ramp: true, ux, uz, sx, sz, base, kind: 'static' });
  const w = ux !== 0 ? (z1 - z0) : (x1 - x0);
  const g = new THREE.Group(); g.position.set((x0 + x1) / 2, base + 2, (z0 + z1) / 2); g.rotation.y = dirYaw(ux, uz);
  const m = new THREE.Mesh(new THREE.BoxGeometry(w, 0.22, 4 * Math.SQRT2), mat); m.rotation.x = PI / 4; m.position.y = -0.14; m.castShadow = m.receiveShadow = true; g.add(m);
  scene.add(g);
}
function makeBoat(x, z, col){
  const hull = lam(col), deck = lam(0xb98c5a), dark = lam(0x2b2f36);
  addBox(x - 1.1, x + 1.1, -1.8, -0.75, z - 3, z + 3, hull);
  addBox(x - 0.7, x + 0.7, -1.8, -0.9, z - 3.6, z - 3, hull);
  addBox(x - 1.0, x + 1.0, -0.78, -0.72, z - 2.8, z + 2.8, deck);
  addBox(x - 0.7, x + 0.7, -0.72, 0.45, z + 0.6, z + 2.4, lam(0xf2f0ea));
  addBox(x - 0.72, x + 0.72, 0.45, 0.55, z + 0.5, z + 2.5, dark);
  const mast = new THREE.Mesh(new THREE.BoxGeometry(0.1, 4, 0.1), dark); mast.position.set(x, 1.2, z - 1); scene.add(mast);
}
const spinY = [];
function genCape(p){
  // ---- lighthouse: 5 floors of 4 m joined by a spiral of ramp flights, a balcony and a lantern on top
  const TX = CAPE.lx, TZ = CAPE.lz, S = 6, T = 0.4, by = terrainH(TX, TZ), fy = by + 0.15;
  const x0 = TX - S / 2, x1 = TX + S / 2, z0 = TZ - S / 2, z1 = TZ + S / 2;
  const white = lam(0xf2f0ea), red = lam(0xc0392b), stone = flat(0x8d8a83), plank = lam(0x9c7a52);
  addBox(x0 - 0.6, x1 + 0.6, by - 3, fy, z0 - 0.6, z1 + 0.6, stone);
  for (let L = 0; L < 5; L++){
    for (let s = 0; s < 4; s++){
      const op = (L === 0 && s === 2) ? { c: 0, w: 1.9, y0: 0, y1: 2.9 } : { c: (s % 2 ? -1 : 1) * 0.8, w: 0.9, y0: 1.5, y1: 2.6 };
      wallWithOpening(s, TX, TZ, S, S, S, fy + L * 4, 4, T, op, L % 2 ? red : white);
    }
  }
  const ix0 = x0 + T, ix1 = x1 - T, iz0 = z0 + T, iz1 = z1 - T;
  const flights = [
    { r: [ix0, iz1 - 4, ix0 + 2, iz1], u: [0, -1] },
    { r: [ix0, iz0, ix0 + 4, iz0 + 2], u: [1, 0] },
    { r: [ix1 - 2, iz0, ix1, iz0 + 4], u: [0, 1] },
    { r: [ix1 - 4, iz1 - 2, ix1, iz1], u: [-1, 0] },
    { r: [ix0, iz1 - 4, ix0 + 2, iz1], u: [0, -1] },
  ];
  const holeOf = (f) => { const [a, b, c, d] = f.r, [ux, uz] = f.u; if (ux > 0) return [c - 2.5, b, c, d]; if (ux < 0) return [a, b, a + 2.5, d]; if (uz > 0) return [a, d - 2.5, c, d]; return [a, b, c, b + 2.5]; };
  flights.forEach((f, L) => staticRamp(f.r[0], f.r[1], f.r[2], f.r[3], fy + L * 4, f.u[0], f.u[1], plank));
  for (let L = 1; L <= 4; L++){
    slabWithHole(ix0, iz0, ix1, iz1, fy + L * 4 - 0.3, fy + L * 4, holeOf(flights[L - 1]), plank);
    lootSpots.push({ x: TX, y: fy + L * 4, z: TZ, tier: 1 });
  }
  const top = fy + 20;
  slabWithHole(x0 - 1.2, z0 - 1.2, x1 + 1.2, z1 + 1.2, top - 0.3, top, holeOf(flights[4]), stone);
  addBox(x0 - 1.2, x1 + 1.2, top, top + 1, z0 - 1.2, z0 - 1.05, lam(0x2b2f36)); addBox(x0 - 1.2, x1 + 1.2, top, top + 1, z1 + 1.05, z1 + 1.2, lam(0x2b2f36));
  addBox(x0 - 1.2, x0 - 1.05, top, top + 1, z0 - 1.05, z1 + 1.05, lam(0x2b2f36)); addBox(x1 + 1.05, x1 + 1.2, top, top + 1, z0 - 1.05, z1 + 1.05, lam(0x2b2f36));
  lootSpots.push({ x: x1 + 0.6, y: top, z: TZ, tier: 2 }, { x: TX, y: top, z: z0 - 0.6, tier: 2 });
  // lantern room off to one side of the stair hole, with a slowly sweeping beam
  const LX = TX + 1.4, LZ = TZ - 0.4;
  const lantern = new THREE.Mesh(new THREE.CylinderGeometry(1.2, 1.2, 2.4, 12), new THREE.MeshLambertMaterial({ color: 0x9fd3ff, transparent: true, opacity: 0.45 })); lantern.position.set(LX, top + 1.2, LZ); scene.add(lantern);
  const lamp = new THREE.Mesh(new THREE.SphereGeometry(0.55, 12, 8), basic(0xfff1a8, 1)); lamp.position.set(LX, top + 1.2, LZ); scene.add(lamp);
  const dome = new THREE.Mesh(new THREE.SphereGeometry(1.35, 12, 6, 0, TAU, 0, PI / 2), flat(0xc0392b)); dome.position.set(LX, top + 2.4, LZ); dome.castShadow = true; scene.add(dome);
  addCollider({ minX: LX - 1.2, maxX: LX + 1.2, minZ: LZ - 1.2, maxZ: LZ + 1.2, minY: top, maxY: top + 3.7, kind: 'static' });
  const beam = new THREE.Group(); beam.position.set(LX, top + 1.2, LZ);
  const bm = new THREE.MeshBasicMaterial({ color: 0xfff1a8, transparent: true, opacity: 0.1, depthWrite: false, blending: THREE.AdditiveBlending, side: THREE.DoubleSide });
  for (const sgn of [1, -1]){ const c = new THREE.Mesh(new THREE.ConeGeometry(3, 34, 16, 1, true), bm); c.rotation.z = sgn * PI / 2; c.position.x = sgn * 17; beam.add(c); }
  capeBeamMat = bm;
  scene.add(beam); spinY.push(beam);
  houseRects.push([x0, z0, x1, z1]);
  addStruct(TX, TZ, S, S, [doorPts(2, TX, TZ, S, S, 0)]);
  // ---- keeper's house on the plateau
  makeHouse(70, -176, 8, 7, 2, { wall: 0xe8e2d0, roof: 0x2f4858 });
  // ---- boathouse and pier below the cliff
  makeHouse(121, -190, 9, 7, 0, { wall: 0xcfe3ef, roof: 0x3e6e8e });
  const deck = lam(0x8a6a48), post = lam(0x5b4636);
  addBox(118.5, 121.5, 0.3, 0.62, -229, -199.5, deck);
  addBox(111, 129, 0.3, 0.62, -229, -226, deck);
  for (let z = -201; z >= -229; z -= 4) for (const x of [118.7, 121.3]) addBox(x - 0.15, x + 0.15, -6, 0.3, z - 0.15, z + 0.15, post);
  for (const x of [111.5, 128.5]) addBox(x - 0.15, x + 0.15, -6, 0.3, -227.6, -227.3, post);
  houseRects.push([118.5, -229, 121.5, -199.5], [111, -229, 129, -226]);
  makeBoat(124.7, -214, 0xffffff); makeBoat(115.3, -219, 0x2e86c1);
  for (const [bx, bz] of [[119.0, -204], [121.0, -212], [126.5, -228.2]]){ const h = 0.62; addBox(bx - 0.4, bx + 0.4, h, h + 0.9, bz - 0.4, bz + 0.4, lam(0x7a5230)); }
  for (const z of [-206, -218]){ const lp = new THREE.Mesh(new THREE.BoxGeometry(0.12, 3, 0.12), post); lp.position.set(121.3, 2.1, z); scene.add(lp); const lt = new THREE.Mesh(new THREE.BoxGeometry(0.4, 0.3, 0.4), basic(0xffe9a0, 1)); lt.position.set(121.3, 3.65, z); scene.add(lt); }
  lootSpots.push({ x: 113, y: 0.62, z: -227.5 }, { x: 125, y: 0.62, z: -227.5 }, { x: 120, y: 0.62, z: -216 });
}
for (const p of POIS){ if (p.kind === 'town') genTown(p); else if (p.kind === 'factory') genFactory(p); else if (p.kind === 'farm') genFarm(p); else if (p.kind === 'cape') genCape(p); else genFort(p); }
batchStatic();

/* =================== world: nature =================== */
function blockedForNature(x, z, m){
  for (const p of POIS) if (dxz(x, z, p.x, p.z) < p.r + m) return true;
  if (nearRoad(x, z, 4.5)) return true;
  return false;
}
const trees = [], rocks = [];
const _o = new THREE.Object3D();
function setIM(im, idx, x, y, z, sx, sy, sz, ry){ _o.position.set(x, y, z); _o.rotation.set(0, ry || 0, 0); _o.scale.set(sx, sy, sz); _o.updateMatrix(); im.setMatrixAt(idx, _o.matrix); }
let trunkIM, pineAIM, pineBIM, leafIM, rockIM, bushIM;
(function genNature(){
  const pts = []; let tries = 0;
  while (pts.length < 300 && tries < 8000){
    tries++;
    const a = R() * TAU, rr = Math.sqrt(R()) * 228; const x = Math.cos(a) * rr, z = Math.sin(a) * rr;
    if (rr > edgeR(x, z) - 15) continue;
    if (blockedForNature(x, z, 4)) continue;
    let ok = true; for (const t of pts) if ((t.x - x) * (t.x - x) + (t.z - z) * (t.z - z) < 20){ ok = false; break; }
    if (!ok) continue;
    pts.push({ x, z });
  }
  let nP = 0, nL = 0;
  for (const q of pts){
    const pine = R() < 0.6, s = srand(0.8, 1.3);
    const t = { x: q.x, z: q.z, y: terrainH(q.x, q.z) - 0.1, s, pine, ry: R() * TAU, hp: 100, alive: true, cols: [], ti: trees.length, fi: pine ? nP++ : nL++ };
    t.h = pine ? 2.2 * s : 3.4 * s;
    trees.push(t);
  }
  const trunkGeo = new THREE.CylinderGeometry(0.28, 0.42, 1, 6); trunkGeo.translate(0, 0.5, 0);
  const pineGeo = new THREE.ConeGeometry(1, 1, 7); pineGeo.translate(0, 0.5, 0);
  const leafGeo = new THREE.IcosahedronGeometry(1, 0);
  trunkIM = new THREE.InstancedMesh(trunkGeo, lam(0x7a5230), trees.length);
  pineAIM = new THREE.InstancedMesh(pineGeo, flat(0x2f7d3a), Math.max(1, nP));
  pineBIM = new THREE.InstancedMesh(pineGeo, flat(0x3b8f45), Math.max(1, nP));
  leafIM = new THREE.InstancedMesh(leafGeo, flat(0x58a83c), Math.max(1, nL));
  for (const im of [trunkIM, pineAIM, pineBIM, leafIM]){ im.castShadow = true; im.receiveShadow = true; im.frustumCulled = false; scene.add(im); }
  for (const t of trees){
    const s = t.s;
    t.cols.push({ minX: t.x - 0.45 * s, maxX: t.x + 0.45 * s, minZ: t.z - 0.45 * s, maxZ: t.z + 0.45 * s, minY: t.y - 0.5, maxY: t.y + (t.pine ? 6.5 : 4.2) * s, kind: 'tree', ref: t });
    if (t.pine) t.cols.push({ minX: t.x - 1.5 * s, maxX: t.x + 1.5 * s, minZ: t.z - 1.5 * s, maxZ: t.z + 1.5 * s, minY: t.y + 1.7 * s, maxY: t.y + 4.6 * s, kind: 'tree', ref: t });
    else t.cols.push({ minX: t.x - 1.9 * s, maxX: t.x + 1.9 * s, minZ: t.z - 1.9 * s, maxZ: t.z + 1.9 * s, minY: t.y + 2.4 * s, maxY: t.y + 5.6 * s, kind: 'tree', ref: t });
    for (const c of t.cols) addCollider(c);
    applyTree(t, true);
  }
  // rocks
  // big boulders on the seaward slope of the cape, then random rocks elsewhere
  const rp = [{ x: 60, z: -206, big: 1 }, { x: 79, z: -212, big: 1 }, { x: 97, z: -206, big: 1 }, { x: 51, z: -192, big: 1 }, { x: 68, z: -214, big: 1 }, { x: 104, z: -214, big: 1 }]; tries = 0;
  while (rp.length < 76 && tries < 4000){
    tries++;
    const a = R() * TAU, rr = Math.sqrt(R()) * 228; const x = Math.cos(a) * rr, z = Math.sin(a) * rr;
    if (rr > edgeR(x, z) - 12 || blockedForNature(x, z, 3)) continue;
    if (trees.some(t => dxz(t.x, t.z, x, z) < 4)) continue;
    rp.push({ x, z });
  }
  rockIM = new THREE.InstancedMesh(new THREE.IcosahedronGeometry(1, 0), flat(0x9a9a92), Math.max(1, rp.length));
  rockIM.castShadow = rockIM.receiveShadow = true; rockIM.frustumCulled = false; scene.add(rockIM);
  rp.forEach((q, i) => {
    const big = q.big ? 1.7 : 1;
    const sx = srand(1.2, 2.6) * big, sy = srand(0.8, 1.8) * big, sz = srand(1.2, 2.6) * big;
    const y = terrainH(q.x, q.z) - 0.2 * sy;
    const r = { x: q.x, z: q.z, y, sx, sy, sz, ry: R() * TAU, hp: 150, alive: true, idx: i };
    r.col = { minX: q.x - 0.85 * sx, maxX: q.x + 0.85 * sx, minZ: q.z - 0.85 * sz, maxZ: q.z + 0.85 * sz, minY: y - 0.5, maxY: y + 0.8 * sy, kind: 'rock', ref: r };
    addCollider(r.col); rocks.push(r); applyRock(r, true);
  });
  // bushes (decoration)
  const bp = []; tries = 0;
  while (bp.length < 150 && tries < 4000){
    tries++;
    const a = R() * TAU, rr = Math.sqrt(R()) * 228; const x = Math.cos(a) * rr, z = Math.sin(a) * rr;
    if (rr > edgeR(x, z) - 12 || insideHouse(x, z, 1.5) || nearRoad(x, z, 3)) continue;
    bp.push({ x, z });
  }
  bushIM = new THREE.InstancedMesh(new THREE.IcosahedronGeometry(1, 1), flat(0x3f8f35), Math.max(1, bp.length));
  bushIM.castShadow = true; bushIM.frustumCulled = false; scene.add(bushIM);
  bp.forEach((q, i) => { const s = srand(0.7, 1.3); setIM(bushIM, i, q.x, terrainH(q.x, q.z) + 0.25 * s, q.z, s * 1.2, s * 0.9, s * 1.2, 0); });
  bushIM.instanceMatrix.needsUpdate = true;
})();
function applyTree(t, vis){
  const s = vis ? t.s : 0;
  const z = vis ? 1 : 0.00001;
  setIM(trunkIM, t.ti, t.x, t.y, t.z, (s || 0.0001) * z, (t.h) * z, (s || 0.0001) * z, t.ry);
  if (t.pine){
    setIM(pineAIM, t.fi, t.x, t.y + 1.5 * t.s, t.z, 2.5 * t.s * z, 4.4 * t.s * z, 2.5 * t.s * z, t.ry);
    setIM(pineBIM, t.fi, t.x, t.y + 3.9 * t.s, t.z, 1.8 * t.s * z, 3.4 * t.s * z, 1.8 * t.s * z, t.ry);
    pineAIM.instanceMatrix.needsUpdate = true; pineBIM.instanceMatrix.needsUpdate = true;
  } else {
    setIM(leafIM, t.fi, t.x, t.y + 3.7 * t.s, t.z, 2.5 * t.s * z, 2.2 * t.s * z, 2.5 * t.s * z, t.ry);
    leafIM.instanceMatrix.needsUpdate = true;
  }
  trunkIM.instanceMatrix.needsUpdate = true;
}
function applyRock(r, vis){ const z = vis ? 1 : 0.00001; setIM(rockIM, r.idx, r.x, r.y, r.z, r.sx * z, r.sy * z, r.sz * z, r.ry); rockIM.instanceMatrix.needsUpdate = true; }
function restoreNature(){
  for (const t of trees){ if (!t.alive){ t.alive = true; for (const c of t.cols) addCollider(c); applyTree(t, true); } t.hp = 100; }
  for (const r of rocks){ if (!r.alive){ r.alive = true; addCollider(r.col); applyRock(r, true); } r.hp = 150; }
}
// outdoor loot
(function(){
  let tries = 0, n = 0;
  while (n < 28 && tries < 2000){
    tries++;
    const a = R() * TAU, rr = Math.sqrt(R()) * 220; const x = Math.cos(a) * rr, z = Math.sin(a) * rr;
    if (rr > edgeR(x, z) - 14 || insideHouse(x, z, 1.5)) continue;
    lootSpots.push({ x, y: terrainH(x, z), z }); n++;
  }
})();

/* =================== minimap base =================== */
const MAPW = 560, MAPPX = 720;
const mapBase = document.createElement('canvas'); mapBase.width = mapBase.height = MAPPX;
(function buildMapBase(){
  const N = 320, img = new ImageData(N, N), d = img.data;
  for (let j = 0; j < N; j++) for (let i = 0; i < N; i++){
    const x = (i + 0.5) / N * MAPW - MAPW / 2, z = (j + 0.5) / N * MAPW - MAPW / 2;
    const h = terrainH(x, z); let r, g, b;
    if (h < -1.3){ const t = clamp((-h - 1.3) / 4, 0, 1); r = 56 - 16 * t; g = 140 - 26 * t; b = 205 - 20 * t; }
    else if (Math.hypot(x, z) > edgeR(x, z) - 10){ r = 236; g = 220; b = 160; }
    else { const k = clamp(h / 16, 0, 1); r = 96 + 50 * k; g = 168 - 6 * k; b = 78 + 18 * k; }
    const o = (j * N + i) * 4; d[o] = r; d[o + 1] = g; d[o + 2] = b; d[o + 3] = 255;
  }
  const tmp = document.createElement('canvas'); tmp.width = tmp.height = N; tmp.getContext('2d').putImageData(img, 0, 0);
  const g = mapBase.getContext('2d'); g.imageSmoothingEnabled = true; g.drawImage(tmp, 0, 0, MAPPX, MAPPX);
  const s = MAPPX / MAPW; g.save(); g.scale(s, s); g.translate(MAPW / 2, MAPW / 2);
  g.strokeStyle = 'rgba(226,204,152,0.95)'; g.lineWidth = 3.2; g.lineCap = 'round';
  for (const r of ROADS){ g.beginPath(); g.moveTo(r[0], r[1]); g.lineTo(r[2], r[3]); g.stroke(); }
  g.fillStyle = 'rgba(66,58,58,0.85)';
  for (const h of houseRects) g.fillRect(h[0], h[1], h[2] - h[0], h[3] - h[1]);
  g.restore();
})();

/* =================== items =================== */
const WEAP = {
  // Balanced against a 200-point target (100 HP + 100 shield), rare rarity, standing still, aimed at the chest.
  // Seconds to deal 200 at 5 / 15 / 30 / 60 / 120 m:
  //   ПП 0.9/0.9/1.6/–/–    винтовка 1.15 up to 60 m, 2.3 at 120    пулемёт 1.1/1.1/1.2/2.5/–    пистолет 1.4 up to 30 m
  //   дробовик: 2 shells within 10 m    обрез: both shells kill only within ~5 m    снайперка: 2 body shots (2.8 s) or one headshot
  // move = run-speed multiplier while holding it; equip = seconds to pull it out.
  pistol:  { name: 'Пистолет', short: 'Пистолет', role: 'на все случаи, но слабый', dmg: 23, rate: 5, mag: 16, reload: 1.4, spread: 0.024, aim: 0.012, range: 120, auto: true, pel: 1, len: 0.38, hs: 2, fall: [30, 0.55], move: 1.05, equip: 0.2 },
  smg:     { name: 'Пистолет-пулемёт', short: 'ПП', role: 'ближний бой', dmg: 16, rate: 11, mag: 30, reload: 2.1, spread: 0.045, aim: 0.03, range: 70, auto: true, pel: 1, len: 0.55, hs: 1.5, fall: [18, 0.45], move: 1.05, equip: 0.25 },
  ar:      { name: 'Штурмовая винтовка', short: 'Винтовка', role: 'средняя и дальняя дистанция', dmg: 27, rate: 5.2, mag: 30, reload: 2.3, spread: 0.032, aim: 0.009, range: 260, auto: true, pel: 1, len: 0.85, hs: 1.6, fall: [50, 0.6], move: 1, equip: 0.3 },
  shotgun: { name: 'Дробовик', short: 'Дробовик', role: 'вплотную, до 10 м', dmg: 11, rate: 1.0, mag: 5, reload: 4.0, spread: 0.075, aim: 0.055, range: 45, auto: true, pel: 10, len: 0.75, hs: 1.6, fall: [10, 0.3], move: 1, equip: 0.3 },
  sniper:  { name: 'Снайперская винтовка', short: 'Снайперка', role: 'дальний бой', dmg: 100, rate: 1.5, mag: 1, reload: 2.4, spread: 0.08, aim: 0.0, range: 500, auto: true, pel: 1, len: 1.15, hs: 2.5, scope: true, move: 0.95, equip: 0.5 },
  lmg:     { name: 'Ручной пулемёт', short: 'Пулемёт', role: 'подавление на средней дистанции', dmg: 21, rate: 7.5, mag: 60, reload: 4.5, spread: 0.05, aim: 0.022, range: 200, auto: true, pel: 1, len: 1.05, hs: 1.5, fall: [45, 0.6], thick: 1.5, move: 0.9, equip: 0.55 },
  dbl:     { name: 'Обрез', short: 'Обрез', role: 'в упор, два выстрела', dmg: 9, rate: 2.5, mag: 2, reload: 2.8, spread: 0.12, aim: 0.11, range: 25, auto: true, pel: 12, len: 0.55, hs: 1.5, fall: [4, 0.15], thick: 1.3, move: 1.05, equip: 0.25 },
  crossbow:{ name: 'Арбалет', short: 'Арбалет', role: 'бесшумный, средняя дистанция', dmg: 75, rate: 2.0, mag: 1, reload: 1.5, spread: 0.03, aim: 0.0, range: 250, auto: true, pel: 1, len: 0.8, hs: 2, proj: 'bolt', thick: 1.2, move: 1, equip: 0.35 },
  rocket:  { name: 'Ракетница', short: 'Ракетница', role: 'против построек и машин', dmg: 105, rate: 2.0, mag: 1, reload: 2.8, spread: 0.012, aim: 0.0, range: 300, auto: true, pel: 1, len: 1.0, hs: 1, proj: 'rocket', thick: 2.2, move: 0.9, equip: 0.6 },
};
// consumables: hp/sh restored up to a cap; energy also gives a speed boost
const CONS = {
  med:        { name: 'Аптечка', short: 'Аптечка', time: 4, hp: 50, max: 3, color: '#ff6b6b' },
  shield:     { name: 'Зелье щита', short: 'Щит', time: 3, sh: 50, max: 2, color: '#4fb4ff' },
  bandage:    { name: 'Бинты', short: 'Бинты', time: 2, hp: 15, hpCap: 75, max: 10, color: '#ffb3b3' },
  minishield: { name: 'Мини-щит', short: 'Мини-щит', time: 1.5, sh: 25, shCap: 50, max: 6, color: '#9fd8ff' },
  energy:     { name: 'Энергетик', short: 'Энергетик', time: 1.2, sh: 20, speed: 12, max: 2, color: '#ffd84a' },
};
// throwables and gadgets: n is the stack size (charges for the hook)
const THROW = {
  grenade: { name: 'Граната', short: 'Граната', max: 6, color: '#8fbf5a' },
  smoke:   { name: 'Дымовая шашка', short: 'Дым', max: 4, color: '#c3cad3' },
  hook:    { name: 'Крюк-кошка', short: 'Крюк', max: 6, color: '#e0a458' },
  jump:    { name: 'Батут', short: 'Батут', max: 4, color: '#7cff6b' },
  dome:    { name: 'Купол-щит', short: 'Купол', max: 2, color: '#7fe0ff' },
  decoy:   { name: 'Приманка', short: 'Приманка', max: 3, color: '#ff9a4a' },
  sensor:  { name: 'Сенсор', short: 'Сенсор', max: 3, color: '#ff5468' },
};
// what each gadget does, in a few words (prompts and the hotbar caption)
const GADGETS = {
  jump: { desc: 'подбрасывает высоко вверх, дальше планер' },
  dome: { desc: 'купол на 8 с, пули его не пробивают' },
  decoy: { desc: 'твоя копия бежит вперёд и отвлекает врагов' },
  sensor: { desc: '10 с соперники рядом видны на карте' },
};
const stackMax = (it) => it.t === 'c' ? CONS[it.kind].max : (it.t === 't' ? THROW[it.kind].max : 1);
const RAR = [
  { n: 'Обычное', c: '#b9c0c9', h: 0xb9c0c9 }, { n: 'Необычное', c: '#5ee06a', h: 0x5ee06a }, { n: 'Редкое', c: '#4fb0ff', h: 0x4fb0ff },
  { n: 'Эпическое', c: '#c77dff', h: 0xc77dff }, { n: 'Легендарное', c: '#ffb938', h: 0xffb938 },
];
const newWeapon = (kind, r) => ({ t: 'w', kind, rarity: r, mag: WEAP[kind].mag });
const newCons = (kind, n) => ({ t: 'c', kind, n: n || 1 });
const newThrow = (kind, n) => ({ t: 't', kind, n: n || 1 });
const randomRarity = () => weighted([[0, 40], [1, 30], [2, 18], [3, 9], [4, 3]]);
function rarityFor(kind, boost){
  let r = randomRarity() + (boost || 0);
  if (kind === 'rocket') r = Math.max(r, 3);
  if (kind === 'lmg') r = Math.max(r, 1);
  return Math.min(4, r);
}
const WEAPON_POOL = [['ar', 22], ['shotgun', 20], ['smg', 15], ['pistol', 16], ['sniper', 6], ['lmg', 8], ['dbl', 9], ['crossbow', 7], ['rocket', 2.5]];
function randomWeapon(boost){
  // a weekly challenge may allow only some weapons
  const only = game.challenge && game.mode === 'br' && game.challenge.weapons;
  const pool = only ? WEAPON_POOL.filter(e => only.includes(e[0])) : WEAPON_POOL;
  const k = weighted(pool.length ? pool : WEAPON_POOL); return newWeapon(k, rarityFor(k, boost));
}
function randomSupply(){
  const nb = settings.noBuild && game.mode === 'br';   // no-build matches: more shields, grappling hooks and launch pads
  const boom = game.mode === 'br' && game.challenge && game.challenge.id === 'boom';   // the "explosive day" challenge: grenades everywhere
  if (boom && Math.random() < 0.5) return newThrow('grenade', 3);
  if (Math.random() < 0.65){ const k = weighted(nb ? [['bandage', 24], ['minishield', 32], ['shield', 24], ['med', 12], ['energy', 8]] : [['bandage', 30], ['minishield', 25], ['shield', 15], ['med', 15], ['energy', 15]]); return newCons(k, { bandage: 5, minishield: 3 }[k] || 1); }
  const k = weighted(nb ? [['grenade', 30], ['smoke', 17], ['hook', 22], ['jump', 13], ['dome', 8], ['decoy', 5], ['sensor', 5]]
                        : [['grenade', 40], ['smoke', 22], ['hook', 14], ['jump', 8], ['dome', 6], ['decoy', 5], ['sensor', 5]]);
  return newThrow(k, { grenade: 3, smoke: 2, hook: 3, jump: 2, dome: 1, decoy: 2, sensor: 2 }[k]);
}
function randomLoot(){ return Math.random() < 0.58 ? randomWeapon(0) : randomSupply(); }
function itemLabel(it){
  if (it.t === 'w') return WEAP[it.kind].name;
  if (it.t === 'c') return CONS[it.kind].name + (it.n > 1 ? ' ×' + it.n : '');
  if (it.t === 't') return THROW[it.kind].name + (it.n > 1 ? ' ×' + it.n : '');
  return 'Материалы ×' + it.n;
}
function itemColor(it){ return it.t === 'w' ? RAR[it.rarity].c : it.t === 'c' ? CONS[it.kind].color : it.t === 't' ? THROW[it.kind].color : '#d19a55'; }

/* =================== pickups =================== */
const pickups = [];
const pkGeo = {
  gun: new THREE.BoxGeometry(0.16, 0.2, 1), stripe: new THREE.BoxGeometry(0.18, 0.07, 0.5), grip: new THREE.BoxGeometry(0.12, 0.26, 0.14),
  beam: new THREE.CylinderGeometry(0.05, 0.05, 3.4, 6, 1, true), ring: new THREE.RingGeometry(0.45, 0.62, 20),
  med: new THREE.BoxGeometry(0.55, 0.34, 0.42), crossA: new THREE.BoxGeometry(0.36, 0.06, 0.1), crossB: new THREE.BoxGeometry(0.1, 0.06, 0.3),
  shield: new THREE.CylinderGeometry(0.15, 0.2, 0.5, 10), shieldCap: new THREE.CylinderGeometry(0.07, 0.07, 0.14, 8),
  plank: new THREE.BoxGeometry(0.95, 0.12, 0.3),
  roll: new THREE.CylinderGeometry(0.16, 0.16, 0.22, 10), can: new THREE.CylinderGeometry(0.12, 0.12, 0.34, 10), band: new THREE.CylinderGeometry(0.125, 0.125, 0.08, 10),
  nade: new THREE.IcosahedronGeometry(0.16, 1), nadeTop: new THREE.BoxGeometry(0.08, 0.1, 0.08), smokeCan: new THREE.CylinderGeometry(0.11, 0.11, 0.36, 10),
  coil: new THREE.TorusGeometry(0.2, 0.05, 6, 14), hookHead: new THREE.BoxGeometry(0.06, 0.32, 0.22),
};
pkGeo.ring.rotateX(-PI / 2);
function spawnPickup(item, x, y, z){
  const g = new THREE.Group();
  let col = 0xffffff;
  if (item.t === 'w'){
    const W = WEAP[item.kind]; col = RAR[item.rarity].h;
    const th = W.thick || 1;
    const body = new THREE.Mesh(pkGeo.gun, lam(item.kind === 'rocket' ? 0x4b5a3c : 0x2b2f36)); body.scale.set(th, th, 0.5 + W.len); g.add(body);
    const st = new THREE.Mesh(pkGeo.stripe, lam(col)); st.position.y = 0.11 * th; g.add(st);
    const grip = new THREE.Mesh(pkGeo.grip, lam(0x2b2f36)); grip.position.set(0, -0.18 * th, 0.12); g.add(grip);
    if (item.kind === 'crossbow'){ const bow = new THREE.Mesh(pkGeo.stripe, lam(0x6b4423)); bow.scale.set(5, 0.6, 0.3); bow.position.set(0, 0.02, -0.45); g.add(bow); }
  } else if (item.t === 'c'){
    col = parseInt(CONS[item.kind].color.slice(1), 16);
    if (item.kind === 'med'){
      g.add(new THREE.Mesh(pkGeo.med, lam(0xf5f5f5)));
      const a = new THREE.Mesh(pkGeo.crossA, lam(0xe53935)); a.position.y = 0.18; g.add(a);
      const b = new THREE.Mesh(pkGeo.crossB, lam(0xe53935)); b.position.y = 0.18; g.add(b);
    } else if (item.kind === 'shield' || item.kind === 'minishield'){
      const s = item.kind === 'shield' ? 1 : 0.7;
      const b = new THREE.Mesh(pkGeo.shield, new THREE.MeshLambertMaterial({ color: 0x4fb4ff, emissive: 0x1a4a88, transparent: true, opacity: 0.9 })); b.scale.setScalar(s); g.add(b);
      const c = new THREE.Mesh(pkGeo.shieldCap, lam(0xe0e6ef)); c.position.y = 0.3 * s; c.scale.setScalar(s); g.add(c);
    } else if (item.kind === 'bandage'){
      for (let i = 0; i < 2; i++){ const r = new THREE.Mesh(pkGeo.roll, lam(0xf3efe6)); r.rotation.z = PI / 2; r.position.set(0, -0.08 + i * 0.2, 0); g.add(r); }
      const x = new THREE.Mesh(pkGeo.crossA, lam(0xe53935)); x.scale.set(0.5, 1, 1); x.position.set(0, 0.12, 0.17); g.add(x);
    } else {
      g.add(new THREE.Mesh(pkGeo.can, lam(0xffd84a)));
      g.add(new THREE.Mesh(pkGeo.band, lam(0x1d2128)));
    }
  } else if (item.t === 't'){
    col = parseInt(THROW[item.kind].color.slice(1), 16);
    if (item.kind === 'grenade'){
      for (let i = 0; i < Math.min(3, item.n); i++){ const n = new THREE.Mesh(pkGeo.nade, lam(0x4f6b3a)); n.position.set((i - 1) * 0.3, 0, 0); g.add(n); const t = new THREE.Mesh(pkGeo.nadeTop, lam(0x9aa3ad)); t.position.set((i - 1) * 0.3, 0.17, 0); g.add(t); }
    } else if (item.kind === 'smoke'){
      for (let i = 0; i < Math.min(2, item.n); i++){ const c = new THREE.Mesh(pkGeo.smokeCan, lam(0x8b939c)); c.position.x = (i - 0.5) * 0.26; g.add(c); const b = new THREE.Mesh(pkGeo.band, lam(0xd8dde3)); b.position.x = (i - 0.5) * 0.26; g.add(b); }
    } else if (GADGETS[item.kind]) g.add(gadgetMini(item.kind, 1));
    else {
      const c = new THREE.Mesh(pkGeo.coil, lam(0x8a5a2e)); c.rotation.x = PI / 2; g.add(c);
      const h = new THREE.Mesh(pkGeo.hookHead, lam(0x9aa3ad)); h.position.set(0.25, 0.05, 0); g.add(h);
    }
  } else {
    col = 0xd19a55;
    for (let i = 0; i < 3; i++){ const p = new THREE.Mesh(pkGeo.plank, lam(0xc8904c)); p.position.set(0, -0.12 + i * 0.13, 0); p.rotation.y = i * 0.5; g.add(p); }
  }
  const beam = new THREE.Mesh(pkGeo.beam, basic(col, 0.32, true)); beam.position.y = 1.4; g.add(beam);
  const ring = new THREE.Mesh(pkGeo.ring, basic(col, 0.5, true)); ring.position.y = -0.4; g.add(ring);
  scene.add(g);
  const sup = supportHeight(x, z, y + 0.5);
  const pk = { item, pos: new V3(x, y, z), g, alive: true, ph: Math.random() * TAU, vy: 0, fall: y > sup + 0.05 };
  if (!pk.fall) pk.pos.y = Math.max(y, sup);
  g.position.set(x, pk.pos.y + 0.45, z);
  pickups.push(pk);
  // online: the island's own loot gets the same ids on both sides; anything dropped later is announced to the friend
  if (net.on){
    if (net.seeding) pk.nid = 's' + (net.pn++);
    else if (!net.applying){ pk.nid = (net.host ? 'h' : 'g') + (net.pn++); netEv('p+', [pk.nid, JSON.parse(JSON.stringify(item)), r3(x), r3(y), r3(z)]); }
    if (pk.nid) net.pk.set(pk.nid, pk);
  }
  return pk;
}
function removePickup(pk){
  if (!pk.alive) return; pk.alive = false; scene.remove(pk.g);
  if (net.on && pk.nid){ net.pk.delete(pk.nid); if (!net.applying) netEv('p-', [pk.nid]); }
}
function spawnLoot(){
  // ~18 outdoor spots get a supply crate instead of floor loot
  const outdoor = lootSpots.filter(s => !structsAt(s.x, s.z, _sa).length && Math.abs(s.y - terrainH(s.x, s.z)) < 0.6).sort(() => Math.random() - 0.5);
  const crateSpots = new Set(outdoor.slice(0, 18));
  for (const s of crateSpots) makeCrate(s.x, s.y, s.z, 'box');
  for (const s of lootSpots){ if (crateSpots.has(s)) continue; if (s.tier || Math.random() < 0.82) spawnPickup(s.tier && Math.random() < 0.8 ? randomWeapon(s.tier) : randomLoot(), s.x + rand(-0.3, 0.3), s.y, s.z + rand(-0.3, 0.3)); }
}
/* =================== no-build matches =================== */
// "Без стройки": nobody can build; in exchange the island gets sandbag barricades and concrete blocks,
// shields refill on their own up to 50, supplies lean to shields and grappling hooks, and every car spot is filled.
function noBuild(){ return settings.noBuild && game.mode === 'br'; }
const cover = { objs: [], cols: [] };
const sandMat = lam(0xc9b27c), sandTop = lam(0xb59c64), concMat = lam(0x9aa0a6), concDark = lam(0x7d848b);
const coverGeo = { box: new THREE.BoxGeometry(1, 1, 1) };
function coverBox(x0, x1, y0, y1, z0, z1, mat){
  const m = new THREE.Mesh(coverGeo.box, mat); m.scale.set(x1 - x0, y1 - y0, z1 - z0); m.position.set((x0 + x1) / 2, (y0 + y1) / 2, (z0 + z1) / 2);
  m.castShadow = m.receiveShadow = true; scene.add(m); cover.objs.push(m);
}
function spawnCover(){
  clearCover();
  let made = 0, tries = 0;
  while (made < 70 && tries++ < 900){
    const a = Math.random() * TAU, r = Math.sqrt(Math.random()) * 215, x = Math.cos(a) * r, z = Math.sin(a) * r;
    if (Math.hypot(x, z) > edgeR(x, z) - 18 || insideHouse(x, z, 4) || inOpenZone(x, z)) continue;
    if (trees.some(t => t.alive && dxz(t.x, t.z, x, z) < 4) || rocks.some(k => k.alive && dxz(k.x, k.z, x, z) < 4)) continue;
    if (cover.cols.some(c => dxz((c.minX + c.maxX) / 2, (c.minZ + c.maxZ) / 2, x, z) < 12)) continue;
    const h0 = terrainH(x, z), alongX = Math.random() < 0.5;
    // keep to fairly flat ground so the block sits on it
    if (Math.abs(terrainH(x + 2, z) - h0) > 0.9 || Math.abs(terrainH(x, z + 2) - h0) > 0.9 || h0 < 0.4) continue;
    const y0 = h0 - 0.3;
    if (Math.random() < 0.7){
      // sandbag wall: chest high, you can peek and shoot over it
      const L = rand(3, 4.2), T = 0.85, H = 1.35;
      const [x0, x1, z0, z1] = alongX ? [x - L / 2, x + L / 2, z - T / 2, z + T / 2] : [x - T / 2, x + T / 2, z - L / 2, z + L / 2];
      coverBox(x0, x1, y0, y0 + H, z0, z1, sandMat); coverBox(x0 + 0.08, x1 - 0.08, y0 + H, y0 + H + 0.18, z0 + 0.08, z1 - 0.08, sandTop);
      cover.cols.push(addCollider({ minX: x0, maxX: x1, minY: y0, maxY: y0 + H + 0.18, minZ: z0, maxZ: z1, kind: 'static' }));
    } else {
      // concrete block: full cover
      const S = rand(2.2, 2.8), H = 2.5;
      coverBox(x - S / 2, x + S / 2, y0, y0 + H, z - S / 2, z + S / 2, concMat); coverBox(x - S / 2 - 0.05, x + S / 2 + 0.05, y0, y0 + 0.4, z - S / 2 - 0.05, z + S / 2 + 0.05, concDark);
      cover.cols.push(addCollider({ minX: x - S / 2, maxX: x + S / 2, minY: y0, maxY: y0 + H, minZ: z - S / 2, maxZ: z + S / 2, kind: 'static' }));
    }
    made++;
  }
  return made;
}
function clearCover(){ for (const o of cover.objs) scene.remove(o); for (const c of cover.cols) removeCollider(c); cover.objs = []; cover.cols = []; }
// shields refill by themselves after a few quiet seconds (up to 50)
function noBuildTick(dt){
  if (!noBuild()) return;
  for (const c of CHARS){
    if (!c.alive || c.mode === 'bus' || c.mode === 'down' || c.sh >= 50) continue;
    if (game.time - (c.hurtAt || 0) < 5) continue;
    c.sh = Math.min(50, c.sh + 5 * dt);
  }
}

function updatePickups(dt){
  const cx = camera.position.x, cz = camera.position.z;
  for (let i = pickups.length - 1; i >= 0; i--){
    const pk = pickups[i];
    if (!pk.alive){ pickups.splice(i, 1); continue; }
    if (pk.fall){
      pk.vy -= GRAV * dt; pk.pos.y += pk.vy * dt;
      const s = supportHeight(pk.pos.x, pk.pos.z, pk.pos.y + 0.6);
      if (pk.pos.y <= s){ pk.pos.y = s; pk.fall = false; pk.vy = 0; }
    }
    const d2 = (pk.pos.x - cx) * (pk.pos.x - cx) + (pk.pos.z - cz) * (pk.pos.z - cz);
    const vis = d2 < 150 * 150; pk.g.visible = vis;
    if (vis){ pk.ph += dt * 2.2; pk.g.position.set(pk.pos.x, pk.pos.y + 0.5 + Math.sin(pk.ph) * 0.08, pk.pos.z); pk.g.rotation.y += dt * 1.3; }
  }
}

/* =================== characters =================== */
const GRAV = 27, JUMP_V = 9.2, RUN = 7.2, AIM_RUN = 4.6, STEP_H = 0.6, PR = 0.38, PH = 1.9;
const G = 4, BUILD_COST = 10, MAX_MATS = 999;
const charGeo = {
  leg: new THREE.BoxGeometry(0.26, 0.85, 0.3), torso: new THREE.BoxGeometry(0.7, 0.72, 0.4), head: new THREE.BoxGeometry(0.44, 0.44, 0.44),
  arm: new THREE.BoxGeometry(0.2, 0.68, 0.22), hand: new THREE.BoxGeometry(0.2, 0.14, 0.22), shoe: new THREE.BoxGeometry(0.28, 0.14, 0.38),
  eye: new THREE.BoxGeometry(0.07, 0.09, 0.02), pack: new THREE.BoxGeometry(0.46, 0.5, 0.2), belt: new THREE.BoxGeometry(0.72, 0.1, 0.42),
  cap: new THREE.BoxGeometry(0.48, 0.14, 0.48), brim: new THREE.BoxGeometry(0.44, 0.05, 0.24), beanie: new THREE.BoxGeometry(0.47, 0.22, 0.47),
  helm: new THREE.BoxGeometry(0.53, 0.26, 0.53), gun: new THREE.BoxGeometry(0.11, 1, 0.15), stripe: new THREE.BoxGeometry(0.125, 0.3, 0.05),
  handle: new THREE.BoxGeometry(0.06, 0.06, 1.0), phead: new THREE.BoxGeometry(0.09, 0.62, 0.12),
  wing: new THREE.BoxGeometry(2.8, 0.07, 1.1), string: new THREE.BoxGeometry(0.02, 1.1, 0.02),
  gstripe: new THREE.BoxGeometry(2.81, 0.08, 0.16), gtrim: new THREE.BoxGeometry(2.83, 0.09, 0.07),
  pbrim: new THREE.CylinderGeometry(0.42, 0.42, 0.04, 16), ptop: new THREE.CylinderGeometry(0.24, 0.255, 0.17, 14),
  band: new THREE.BoxGeometry(0.47, 0.09, 0.47), tail: new THREE.BoxGeometry(0.07, 0.2, 0.04),
  hpBand: new THREE.BoxGeometry(0.54, 0.06, 0.1), hpCup: new THREE.BoxGeometry(0.09, 0.2, 0.2),
  crown: new THREE.BoxGeometry(0.5, 0.11, 0.5), spike: new THREE.BoxGeometry(0.09, 0.15, 0.09), gem: new THREE.BoxGeometry(0.1, 0.1, 0.03),
  bigpack: new THREE.BoxGeometry(0.52, 0.66, 0.28), roll: new THREE.CylinderGeometry(0.11, 0.11, 0.6, 10),
  antenna: new THREE.BoxGeometry(0.03, 0.72, 0.03), tip: new THREE.BoxGeometry(0.08, 0.08, 0.08),
  chead: new THREE.BoxGeometry(0.12, 0.74, 0.16),
  bandana: new THREE.BoxGeometry(0.48, 0.16, 0.48), crownC: new THREE.CylinderGeometry(0.28, 0.25, 0.15, 14), capBand: new THREE.BoxGeometry(0.47, 0.07, 0.47),
  visor: new THREE.BoxGeometry(0.4, 0.04, 0.2), tank: new THREE.CylinderGeometry(0.12, 0.12, 0.62, 10), nozzle: new THREE.CylinderGeometry(0.06, 0.09, 0.12, 8),
  tile: new THREE.BoxGeometry(0.466, 0.08, 0.55), star: new THREE.BoxGeometry(0.15, 0.085, 0.15),
  ushTop: new THREE.BoxGeometry(0.5, 0.17, 0.5), ushFlap: new THREE.BoxGeometry(0.08, 0.26, 0.3), ushFront: new THREE.BoxGeometry(0.52, 0.1, 0.07),
  topBrim: new THREE.CylinderGeometry(0.37, 0.37, 0.04, 16), topCrown: new THREE.CylinderGeometry(0.22, 0.23, 0.44, 14), topBand: new THREE.CylinderGeometry(0.235, 0.235, 0.08, 14),
  halo: new THREE.TorusGeometry(0.23, 0.035, 8, 24), wingPanel: new THREE.BoxGeometry(0.72, 0.42, 0.05),
  hammer: new THREE.BoxGeometry(0.24, 0.26, 0.44), zig: new THREE.BoxGeometry(0.52, 0.085, 0.09), rband: new THREE.BoxGeometry(2.81, 0.08, 0.2),
};
const SHIRTS = [0xe63946, 0x3a86ff, 0x2ec4b6, 0x8338ec, 0xffbe0b, 0x06d6a0, 0xfb5607, 0xff70a6, 0x495867, 0xf1faee, 0x6a994e, 0x9d4edd];
const PANTS = [0x1d3557, 0x2b2d42, 0x6c757d, 0x5e3023, 0x14213d, 0x3d405b, 0x283618];
const SKINS = [0xf9d5b5, 0xf1c27d, 0xe0ac69, 0xc68642, 0x8d5524, 0x5c3a21];
const ACCS = [0x111827, 0xf59e0b, 0x10b981, 0xef4444, 0x3b82f6, 0xe5e7eb, 0xa855f7];
const GLIDERS = [0x16c6b4, 0xff7a1a, 0xe63946, 0x3a86ff, 0xffbe0b, 0x8338ec, 0xff70a6, 0x06d6a0, 0xf1faee, 0x111827];
// cosmetic catalogue; `lock` names the achievement that unlocks the option, `q` the number of daily quests completed
const COSM = {
  hat: [{ n: 'Причёска' }, { n: 'Кепка' }, { n: 'Шапка' }, { n: 'Шлем' }, { n: 'Панама' }, { n: 'Повязка' }, { n: 'Наушники' }, { n: 'Корона', lock: 'win1' }, { n: 'Бандана', q: 2 }, { n: 'Фуражка', q: 12 },
    { n: 'Ушанка', lvl: 3 }, { n: 'Цилиндр', lvl: 8 }, { n: 'Нимб', lvl: 25 }],
  pack: [{ n: 'Рюкзак' }, { n: 'Без рюкзака' }, { n: 'Походный' }, { n: 'С антенной' }, { n: 'Баллоны', q: 6 }, { n: 'Крылья', lvl: 15 }],
  gpat: [{ n: 'Однотонный' }, { n: 'Полосы' }, { n: 'Золотой', lock: 'airdrop' }, { n: 'Шахматы', q: 4 }, { n: 'Звёзды', q: 15 }, { n: 'Молнии', lvl: 5 }, { n: 'Радуга', lvl: 20 }, { n: 'Вихрь бури', lock: 'weekly' }],
  pick: [{ n: 'Стальная' }, { n: 'Золотая', lock: 'k10' }, { n: 'Кристальная', lock: 'pro' }, { n: 'Огненная', q: 9 }, { n: 'Молот', lvl: 10 }],
};
const DEFAULT_LOOK = { skin: 0xf1c27d, shirt: 0xff7a1a, pants: 0x23324a, acc: 0x16c6b4, hat: 1, pack: 0, glider: 0x16c6b4, gpat: 0, pick: 0 };
const randomLook = () => ({ skin: pick(SKINS), shirt: pick(SHIRTS), pants: pick(PANTS), acc: pick(ACCS), hat: Math.floor(Math.random() * 7), pack: pick([0, 0, 0, 1, 2, 3]), glider: Math.random() < 0.5 ? null : pick(GLIDERS), gpat: Math.random() < 0.35 ? 1 : 0, pick: 0 });
const GOLD = new THREE.MeshPhongMaterial({ color: 0xffc83d, specular: 0xfff2c0, shininess: 70, emissive: 0x3a2600 });
const CRYSTAL = new THREE.MeshPhongMaterial({ color: 0x8fe9ff, specular: 0xffffff, shininess: 100, emissive: 0x1d6f8c, transparent: true, opacity: 0.88 });
const TIPRED = new THREE.MeshBasicMaterial({ color: 0xff3b3b });
const FIRE = new THREE.MeshPhongMaterial({ color: 0xff7a1a, emissive: 0xc23a00, shininess: 40 });
const lumOf = (c) => (((c >> 16) & 255) * 0.299 + ((c >> 8) & 255) * 0.587 + (c & 255) * 0.114) / 255;
function makeCharMesh(look){
  const gcol = look.glider == null ? look.acc : look.glider;
  const M = { skin: new THREE.MeshLambertMaterial({ color: look.skin }), shirt: new THREE.MeshLambertMaterial({ color: look.shirt }), pants: new THREE.MeshLambertMaterial({ color: look.pants }), acc: new THREE.MeshLambertMaterial({ color: look.acc }),
    glider: new THREE.MeshLambertMaterial({ color: gcol }), gs: new THREE.MeshLambertMaterial({ color: lumOf(gcol) > 0.72 ? 0x1d2128 : 0xf4f6fa }) };
  const dark = lam(0x1d2128), eye = lam(0x111111);
  const root = new THREE.Group(); root.rotation.order = 'YXZ';
  const mk = (geo, mat, x, y, z, parent) => { const m = new THREE.Mesh(geo, mat); m.position.set(x, y, z); m.castShadow = true; (parent || root).add(m); return m; };
  const legL = new THREE.Group(); legL.position.set(-0.17, 0.86, 0); root.add(legL); mk(charGeo.leg, M.pants, 0, -0.43, 0, legL); mk(charGeo.shoe, dark, 0, -0.79, -0.04, legL);
  const legR = new THREE.Group(); legR.position.set(0.17, 0.86, 0); root.add(legR); mk(charGeo.leg, M.pants, 0, -0.43, 0, legR); mk(charGeo.shoe, dark, 0, -0.79, -0.04, legR);
  mk(charGeo.torso, M.shirt, 0, 1.21, 0);
  mk(charGeo.belt, M.acc, 0, 0.9, 0);
  const pk = look.pack | 0;
  if (pk === 0) mk(charGeo.pack, M.acc, 0, 1.25, 0.3);
  else if (pk === 2){ mk(charGeo.bigpack, M.acc, 0, 1.22, 0.34); const r = mk(charGeo.roll, lam(0x8a6a45), 0, 1.62, 0.37); r.rotation.z = PI / 2; }
  else if (pk === 3){ mk(charGeo.pack, M.acc, 0, 1.25, 0.3); mk(charGeo.antenna, dark, 0.15, 1.72, 0.34); mk(charGeo.tip, TIPRED, 0.15, 2.1, 0.34); }
  else if (pk === 5){
    const feather = lam(0xf4f6fa); mk(charGeo.pack, M.acc, 0, 1.3, 0.27).scale.set(0.6, 0.6, 0.8);
    for (const s of [-1, 1]){ const w = mk(charGeo.wingPanel, feather, s * 0.44, 1.55, 0.36); w.rotation.set(0, s * 0.35, s * 0.3); const w2 = mk(charGeo.wingPanel, feather, s * 0.58, 1.3, 0.4); w2.scale.set(0.8, 0.7, 1); w2.rotation.set(0, s * 0.35, s * -0.1); }
  }
  else if (pk === 4){ for (const sx of [-0.13, 0.13]){ mk(charGeo.tank, lam(0xb9c0c9), sx, 1.27, 0.33); mk(charGeo.nozzle, M.acc, sx, 0.9, 0.33); } mk(charGeo.belt, M.acc, 0, 1.4, 0.24).scale.set(0.55, 1, 0.2); }
  mk(charGeo.head, M.skin, 0, 1.79, 0);
  mk(charGeo.eye, eye, -0.1, 1.83, -0.225); mk(charGeo.eye, eye, 0.1, 1.83, -0.225);
  const hat = look.hat | 0;
  if (hat === 1){ mk(charGeo.cap, M.acc, 0, 2.06, 0); mk(charGeo.brim, M.acc, 0, 2.0, -0.32); }
  else if (hat === 2) mk(charGeo.beanie, M.acc, 0, 2.08, 0);
  else if (hat === 3) mk(charGeo.helm, dark, 0, 2.0, 0);
  else if (hat === 4){ mk(charGeo.pbrim, M.acc, 0, 2.03, 0); mk(charGeo.ptop, M.acc, 0, 2.12, 0); }
  else if (hat === 8){ mk(charGeo.bandana, M.acc, 0, 2.04, 0); const t1 = mk(charGeo.tail, M.acc, 0.05, 1.9, 0.25); t1.rotation.z = 0.45; const t2 = mk(charGeo.tail, M.acc, -0.05, 1.9, 0.25); t2.rotation.z = -0.45; }
  else if (hat === 9){ mk(charGeo.capBand, dark, 0, 2.04, 0); mk(charGeo.crownC, lam(0xf4f6fa), 0, 2.13, 0); mk(charGeo.visor, dark, 0, 2.02, -0.3); mk(charGeo.gem, GOLD, 0, 2.1, -0.27); }
  else if (hat === 10){ const fur = lam(0xe8dcc4); mk(charGeo.ushTop, M.acc, 0, 2.07, 0); mk(charGeo.ushFlap, fur, -0.26, 1.86, 0.02); mk(charGeo.ushFlap, fur, 0.26, 1.86, 0.02); mk(charGeo.ushFront, fur, 0, 2.02, -0.25); }
  else if (hat === 11){ mk(charGeo.topBrim, dark, 0, 2.03, 0); mk(charGeo.topCrown, dark, 0, 2.27, 0); mk(charGeo.topBand, M.acc, 0, 2.1, 0); }
  else {
    mk(charGeo.cap, dark, 0, 2.05, 0.02);
    if (hat === 5){ mk(charGeo.band, M.acc, 0, 1.95, 0); const t1 = mk(charGeo.tail, M.acc, 0.05, 1.86, 0.25); t1.rotation.z = 0.5; const t2 = mk(charGeo.tail, M.acc, -0.04, 1.85, 0.25); t2.rotation.z = -0.35; }
    else if (hat === 6){ mk(charGeo.hpBand, dark, 0, 2.13, 0); mk(charGeo.hpCup, M.acc, -0.25, 1.82, 0); mk(charGeo.hpCup, M.acc, 0.25, 1.82, 0); mk(charGeo.antenna, dark, -0.25, 1.98, 0).scale.y = 0.35; mk(charGeo.antenna, dark, 0.25, 1.98, 0).scale.y = 0.35; }
    else if (hat === 7){ mk(charGeo.crown, GOLD, 0, 2.08, 0); for (const sx of [-0.2, 0.2]) for (const sz of [-0.2, 0.2]) mk(charGeo.spike, GOLD, sx, 2.2, sz); mk(charGeo.spike, GOLD, 0, 2.21, -0.2); mk(charGeo.gem, CRYSTAL, 0, 2.08, -0.26); }
    else if (hat === 12){ const h = mk(charGeo.halo, GOLD, 0, 2.38, 0); h.rotation.x = PI / 2; h.castShadow = false; }
  }
  const armL = new THREE.Group(); armL.position.set(-0.46, 1.52, 0); root.add(armL); mk(charGeo.arm, M.shirt, 0, -0.32, 0, armL); mk(charGeo.hand, M.skin, 0, -0.7, 0, armL);
  const armR = new THREE.Group(); armR.position.set(0.46, 1.52, 0); root.add(armR); mk(charGeo.arm, M.shirt, 0, -0.32, 0, armR); mk(charGeo.hand, M.skin, 0, -0.7, 0, armR);
  const gun = new THREE.Group(); gun.position.set(0, -0.72, 0); armR.add(gun);
  const gunBody = mk(charGeo.gun, dark, 0, -0.3, 0, gun);
  const gunStripe = mk(charGeo.stripe, lam(0xb9c0c9), 0, -0.3, -0.09, gun);
  const muzzle = new THREE.Object3D(); gun.add(muzzle);
  const pickG = new THREE.Group(); pickG.position.set(0, -0.72, 0); armR.add(pickG);
  const pkx = look.pick | 0;
  if (pkx === 1){ mk(charGeo.handle, lam(0x2a1d14), 0, 0, -0.4, pickG); mk(charGeo.phead, GOLD, 0, 0, -0.88, pickG); }
  else if (pkx === 2){ mk(charGeo.handle, lam(0x3b2f5c), 0, 0, -0.4, pickG); mk(charGeo.chead, CRYSTAL, 0, 0, -0.9, pickG); }
  else if (pkx === 3){ mk(charGeo.handle, lam(0x2a1d14), 0, 0, -0.4, pickG); mk(charGeo.phead, FIRE, 0, 0, -0.88, pickG); }
  else if (pkx === 4){ mk(charGeo.handle, lam(0x3a2a1a), 0, 0, -0.4, pickG); mk(charGeo.hammer, lam(0x55606e), 0, 0, -0.9, pickG); mk(charGeo.gem, GOLD, 0, 0.131, -0.9, pickG).scale.set(2, 1, 3); }
  else { mk(charGeo.handle, lam(0x6b4423), 0, 0, -0.4, pickG); mk(charGeo.phead, lam(0x9fb3c8), 0, 0, -0.88, pickG); }
  const glider = new THREE.Group(); glider.position.y = 3.0; root.add(glider);
  const gp = look.gpat | 0;
  mk(charGeo.wing, gp === 2 ? GOLD : M.glider, 0, 0, 0, glider); mk(charGeo.string, dark, -1.2, -0.55, 0, glider); mk(charGeo.string, dark, 1.2, -0.55, 0, glider);
  if (gp === 1){ mk(charGeo.gstripe, M.gs, 0, 0, -0.25, glider); mk(charGeo.gstripe, M.gs, 0, 0, 0.25, glider); }
  else if (gp === 2){ mk(charGeo.gtrim, dark, 0, 0, -0.52, glider); mk(charGeo.gtrim, dark, 0, 0, 0.52, glider); }
  else if (gp === 3){ for (let i = 0; i < 6; i++) for (let r = 0; r < 2; r++) if ((i + r) % 2 === 0) mk(charGeo.tile, M.gs, -1.167 + i * 0.4667, 0, r ? 0.275 : -0.275, glider); }
  else if (gp === 5){ const bolt = lam(0xffd23f); for (let i = 0; i < 6; i++) for (const zz of [-0.28, 0.28]){ const s = mk(charGeo.zig, bolt, -1.17 + i * 0.468, 0, zz, glider); s.rotation.y = i % 2 ? 0.55 : -0.55; } }
  else if (gp === 6){ [0xe63946, 0xff9f1c, 0xffd23f, 0x2ec4b6, 0x3a86ff].forEach((c, i) => mk(charGeo.rband, lam(c), 0, 0, -0.44 + i * 0.22, glider)); }
  else if (gp === 7){
    // storm swirl: purple wing with slanted violet bands and a gold edge
    const deep = lam(0x5b21b6), light = lam(0xb36bff);
    mk(charGeo.wing, deep, 0, -0.002, 0, glider).scale.set(1.001, 1.1, 1.001);
    for (let i = 0; i < 6; i++){ const s = mk(charGeo.zig, light, -1.2 + i * 0.48, 0, 0, glider); s.scale.set(1, 1, 9); s.rotation.y = 0.5; }
    mk(charGeo.gtrim, GOLD, 0, 0, -0.52, glider); mk(charGeo.gtrim, GOLD, 0, 0, 0.52, glider);
  }
  else if (gp === 4){ for (const [sx, sz] of [[-1.15, -0.3], [-0.7, 0.25], [-0.25, -0.2], [0.2, 0.3], [0.65, -0.25], [1.1, 0.2], [-0.95, 0.35], [0.45, 0.02], [1.2, -0.38]]){ const s = mk(charGeo.star, GOLD, sx, 0, sz, glider); s.rotation.y = PI / 4; } }
  glider.visible = false;
  const beamPiv = new THREE.Group(); beamPiv.position.set(0, 1.72, -0.25); root.add(beamPiv);
  const beam = new THREE.Mesh(torchGeo, beamMat); beam.visible = false; beamPiv.add(beam);
  scene.add(root);
  return { root, legL, legR, armL, armR, gun, gunBody, gunStripe, muzzle, pick: pickG, glider, M, beamPiv, beam };
}
class Char {
  constructor(isPlayer, name, look){
    this.isPlayer = isPlayer; this.name = name;
    this.pos = new V3(); this.vel = new V3();
    this.yaw = 0; this.pitch = 0;
    this.hp = 100; this.sh = 0; this.alive = true;
    this.mode = 'bus'; this.onGround = false;
    this.inv = [null, null, null, null, null]; this.slot = 0;
    this.mats = isPlayer ? 60 : 30; this.kills = 0; this.dmgDealt = 0;
    this.fireCd = 0; this.equipT = 0; this.reloadT = 0; this.reloadTotal = 1; this.useT = 0; this.useTotal = 1;
    this.speedT = 0; this.grap = null;
    this.swingAnim = 0; this.swingCd = 0; this.bloom = 0; this.recoil = 0; this.walkPh = 0; this.hurtT = 0; this.aiming = false;
    this.m = makeCharMesh(look);
    this.m.root.visible = false;
    refreshTool(this);
  }
  get item(){ return this.slot === 0 ? null : this.inv[this.slot - 1]; }
}
function refreshTool(ch){
  const m = ch.m, it = ch.item;
  m.pick.visible = ch.slot === 0;
  m.gun.visible = !!(it && it.t === 'w');
  if (it && it.t === 'w'){
    const W = WEAP[it.kind];
    const th = W.thick || 1;
    m.gunBody.scale.set(th, W.len, th); m.gunBody.position.y = -W.len / 2 + 0.08;
    m.gunStripe.position.y = -W.len * 0.5; m.gunStripe.material = lam(RAR[it.rarity].h);
    m.muzzle.position.set(0, -W.len + 0.06, 0);
  }
}
function setSlot(ch, s){
  if (ch.slot === s) return;
  ch.slot = s; ch.reloadT = 0; ch.useT = 0; ch.swingAnim = 0;
  const nw = ch.item; ch.equipT = nw && nw.t === 'w' ? (WEAP[nw.kind].equip || 0.25) : 0.2;
  refreshTool(ch);
  if (ch.isPlayer) sfxEquip(ch.item);
}
const _mz = new V3();
function muzzleWorld(ch){
  if (ch.m.gun.visible && ch.m.root.visible){ ch.m.muzzle.getWorldPosition(_mz); return _mz; }
  _mz.set(ch.pos.x, ch.pos.y + 1.45, ch.pos.z); return _mz;
}
function animChar(ch, dt){
  const m = ch.m;
  m.root.position.copy(ch.pos);
  if (ch.mode === 'drive' && ch.vehicle){
    const v = ch.vehicle, s = v.steer * 0.25;
    m.root.rotation.set(v.pitch, v.yaw, v.roll);
    m.legL.rotation.set(PI / 2 - 0.15, 0, 0.12); m.legR.rotation.set(PI / 2 - 0.15, 0, -0.12);
    m.armL.rotation.set(1.15, 0, 0.35 + s); m.armR.rotation.set(1.15, 0, -0.35 + s);
    m.gun.visible = false; m.pick.visible = false; m.glider.visible = false; m.beam.visible = false;
    if (ch.hurtT > 0) ch.hurtT -= dt;
    return;
  }
  if (ch.mode === 'down'){
    // wounded: lying forward and crawling
    const sp = Math.hypot(ch.vel.x, ch.vel.z); ch.walkPh += sp * dt * 3;
    const s = Math.sin(ch.walkPh) * 0.5 * Math.min(1, sp);
    m.root.rotation.set(-1.25, ch.yaw, 0); m.root.position.y += 0.38;
    m.armL.rotation.set(PI * 0.85 + s, 0, 0.2); m.armR.rotation.set(PI * 0.85 - s, 0, -0.2);
    m.legL.rotation.x = s * 0.6; m.legR.rotation.x = -s * 0.6;
    m.gun.visible = false; m.pick.visible = false; m.glider.visible = false; m.beam.visible = false;
    const emD = ch.hurtT > 0 ? 0x772222 : 0x220000;
    if (ch._em !== emD){ ch._em = emD; m.M.shirt.emissive.setHex(emD); m.M.pants.emissive.setHex(emD); m.M.skin.emissive.setHex(emD); }
    if (ch.hurtT > 0) ch.hurtT -= dt;
    return;
  }
  m.root.rotation.y = ch.yaw; m.root.rotation.z = 0;
  // bots carry flashlights at night (you can see them coming; they see you if yours is on)
  m.beam.visible = !ch.isPlayer && !ch.dummy && !ch.popup && ch.mode === 'walk' && skyNow.night > 0.4;
  if (m.beam.visible) m.beamPiv.rotation.x = ch.pitch;
  const sp = Math.hypot(ch.vel.x, ch.vel.z);
  let legSw = 0;
  if (ch.onGround){ ch.walkPh += sp * dt * 1.7; legSw = Math.sin(ch.walkPh) * Math.min(1, sp / 5) * 0.75; }
  else if (ch.mode === 'walk') legSw = 0.35;
  m.root.rotation.x = ch.mode === 'sky' ? -0.9 : 0;
  m.legL.rotation.x = legSw; m.legR.rotation.x = -legSw;
  const it = ch.item;
  const hideTools = (ch.isPlayer && buildMode) || ch.mode === 'sky' || ch.mode === 'glide';
  m.gun.visible = !hideTools && !!(it && it.t === 'w');
  m.pick.visible = !hideTools && ch.slot === 0;
  if (ch.mode === 'glide'){ m.armL.rotation.set(PI * 0.95, 0, 0.25); m.armR.rotation.set(PI * 0.95, 0, -0.25); }
  else if (ch.mode === 'sky'){ m.armL.rotation.set(0, 0, -1.3); m.armR.rotation.set(0, 0, 1.3); }
  else if (m.gun.visible){ const a = PI / 2 + ch.pitch + ch.recoil; m.armR.rotation.set(a, 0, 0); m.armL.rotation.set(a, 0, 0.55); }
  else if (ch.slot === 0 && ch.swingAnim > 0){ const t = 1 - ch.swingAnim / 0.45; m.armR.rotation.set(t < 0.35 ? lerp(0.6, 2.7, t / 0.35) : lerp(2.7, 0.3, (t - 0.35) / 0.65), 0, 0); m.armL.rotation.set(-legSw * 0.8, 0, 0.1); }
  else { m.armR.rotation.set(-legSw * 0.8 + (ch.slot === 0 ? 0.35 : 0), 0, -0.08); m.armL.rotation.set(legSw * 0.8, 0, 0.08); }
  m.glider.visible = ch.mode === 'glide';
  const em = ch.hurtT > 0 ? 0x772222 : 0x000000;
  if (ch._em !== em){ ch._em = em; m.M.shirt.emissive.setHex(em); m.M.pants.emissive.setHex(em); m.M.skin.emissive.setHex(em); }
  if (ch.hurtT > 0) ch.hurtT -= dt;
}

/* =================== physics =================== */
const _qa = [], _qb = [];
function overlapsXZ(c, x, z, r){ return x + r > c.minX && x - r < c.maxX && z + r > c.minZ && z - r < c.maxZ; }
function blockedMove(ox, oz, nx, nz, y){
  const list = queryArea(nx - PR, nx + PR, nz - PR, nz + PR, _qa);
  for (let i = 0; i < list.length; i++){
    const c = list[i]; if (c.ramp) continue;
    if (c.maxY <= y + STEP_H || c.minY >= y + PH) continue;
    if (!overlapsXZ(c, nx, nz, PR)) continue;
    if (overlapsXZ(c, ox, oz, PR)) continue;
    return true;
  }
  return false;
}
let SUPK = 'terrain';
function supportHeight(x, z, maxY){
  let h = terrainH(x, z), k = 'terrain';
  const list = queryArea(x - PR, x + PR, z - PR, z + PR, _qb);
  for (let i = 0; i < list.length; i++){
    const c = list[i];
    if (c.ramp){
      // ramps can be stepped onto from the side up to ~1.1 m (step height + 0.5)
      if (x >= c.minX - 0.15 && x <= c.maxX + 0.15 && z >= c.minZ - 0.15 && z <= c.maxZ + 0.15){ const rh = rampH(c, x, z); if (rh <= maxY + 0.5 && rh > h){ h = rh; k = 'wood'; } }
      continue;
    }
    if (c.maxY <= maxY && c.maxY > h && overlapsXZ(c, x, z, PR * 0.85)){ h = c.maxY; k = (c.kind === 'build' || c.kind === 'tree') ? 'wood' : 'stone'; }
  }
  SUPK = k;
  return h;
}
function ceilingAt(x, z, fromY){
  let h = Infinity;
  const list = queryArea(x - PR, x + PR, z - PR, z + PR, _qb);
  for (let i = 0; i < list.length; i++){ const c = list[i]; if (c.ramp) continue; if (c.minY >= fromY - 0.05 && c.minY < h && overlapsXZ(c, x, z, PR * 0.85)) h = c.minY; }
  return h;
}
function physics(ch, dt){
  const p = ch.pos;
  const nx = p.x + ch.vel.x * dt;
  if (blockedMove(p.x, p.z, nx, p.z, p.y)) ch.vel.x = 0; else p.x = nx;
  const nz = p.z + ch.vel.z * dt;
  if (blockedMove(p.x, p.z, p.x, nz, p.y)) ch.vel.z = 0; else p.z = nz;
  const r = Math.hypot(p.x, p.z), lim = edgeR(p.x, p.z) + 6;
  if (r > lim && !inOpenZone(p.x, p.z)){ p.x *= lim / r; p.z *= lim / r; }
  const prevY = p.y;
  if (ch.mode === 'sky') ch.vel.y = lerp(ch.vel.y, -34, 1 - Math.exp(-3 * dt));
  else if (ch.mode === 'glide') ch.vel.y = lerp(ch.vel.y, -7, 1 - Math.exp(-4 * dt));
  else ch.vel.y -= GRAV * dt;
  let ny = p.y + ch.vel.y * dt;
  const sup = supportHeight(p.x, p.z, prevY + STEP_H);
  const supK = SUPK, fallV = ch.vel.y;
  let grounded = false;
  if (ny <= sup){ ny = sup; if (ch.vel.y < 0) ch.vel.y = 0; grounded = true; }
  else if (ch.onGround && ch.vel.y <= 0 && prevY - sup < STEP_H){ ny = sup; ch.vel.y = 0; grounded = true; }
  if (ch.vel.y > 0){ const ceil = ceilingAt(p.x, p.z, prevY + PH); if (ny + PH > ceil){ ny = ceil - PH; ch.vel.y = 0; } }
  p.y = ny;
  if (grounded){
    ch.surf = supK === 'terrain' ? (Math.hypot(p.x, p.z) > edgeR(p.x, p.z) - 9 ? 'sand' : 'grass') : supK;
    if (!ch.onGround && fallV < -5) sfxLand(ch, -fallV);
  }
  if (grounded && (ch.mode === 'sky' || ch.mode === 'glide')){ ch.mode = 'walk'; if (ch.isPlayer) burst(p.x, p.y + 0.1, p.z, 0xd9c79a, 10, 4, 0.18, 0.6, 6); }
  ch.onGround = grounded;
  if (ch.mode === 'sky' && p.y - terrainH(p.x, p.z) < 48){ ch.mode = 'glide'; if (ch.isPlayer) sfxGlider(); }
}

/* =================== building =================== */
const builds = new Map();
const plankTex = (function(){
  const c = document.createElement('canvas'); c.width = c.height = 128; const g = c.getContext('2d');
  g.fillStyle = '#c99a5b'; g.fillRect(0, 0, 128, 128);
  for (let i = 0; i < 4; i++){ g.fillStyle = i % 2 ? '#c08f50' : '#d4a868'; g.fillRect(0, i * 32, 128, 32); g.fillStyle = '#8a5f2e'; g.fillRect(0, i * 32, 128, 3); }
  for (let k = 0; k < 70; k++){ g.fillStyle = 'rgba(110,70,35,0.22)'; g.fillRect(Math.random() * 128, Math.random() * 128, 14 + Math.random() * 30, 1); }
  g.fillStyle = '#5b3a1c'; for (let i = 0; i < 4; i++){ g.fillRect(10, i * 32 + 14, 3, 3); g.fillRect(115, i * 32 + 14, 3, 3); }
  g.strokeStyle = '#7a5228'; g.lineWidth = 6; g.strokeRect(3, 3, 122, 122);
  return new THREE.CanvasTexture(c);
})();
const geoWallX = new THREE.BoxGeometry(0.25, G, G), geoWallZ = new THREE.BoxGeometry(G, G, 0.25), geoFloor = new THREE.BoxGeometry(G, 0.25, G), geoRamp = new THREE.BoxGeometry(G, 0.22, G * Math.SQRT2);
const BHP = { wall: 150, floor: 140, ramp: 140 };
function dirYaw(ux, uz){ if (uz < 0) return 0; if (uz > 0) return PI; if (ux < 0) return PI / 2; return -PI / 2; }
function mkRamp(cx, cz, L, ux, uz){ return { type: 'ramp', key: 'r:' + cx + ':' + cz + ':' + L, cx, cz, L, ux, uz }; }
function rampUnder(ch){
  const x = ch.pos.x, z = ch.pos.z;
  const list = queryArea(x - 0.1, x + 0.1, z - 0.1, z + 0.1, _qa);
  for (const c of list){ if (!c.ramp) continue; if (x < c.minX || x > c.maxX || z < c.minZ || z > c.maxZ) continue; if (Math.abs(rampH(c, x, z) - ch.pos.y) < 0.7) return c; }
  return null;
}
function buildTarget(ch, type){
  const fx = -Math.sin(ch.yaw), fz = -Math.cos(ch.yaw);
  const p = ch.pos;
  const cx = Math.floor(p.x / G), cz = Math.floor(p.z / G);
  const L = Math.floor((p.y + 0.3) / G);
  let dx = 0, dz = 0; if (Math.abs(fx) > Math.abs(fz)) dx = Math.sign(fx); else dz = Math.sign(fz);
  if (type === 'wall'){
    const lv = L + (ch.pitch > 0.75 ? 1 : 0);
    if (dx !== 0){ const e = dx > 0 ? cx + 1 : cx; return { type, key: 'wx:' + e + ':' + cz + ':' + lv, axis: 'x', e, c: cz, L: lv }; }
    const e = dz > 0 ? cz + 1 : cz; return { type, key: 'wz:' + cx + ':' + e + ':' + lv, axis: 'z', e, c: cx, L: lv };
  }
  if (type === 'floor'){
    let tx = cx + dx, tz = cz + dz, lv = L;
    if (ch.pitch < -0.75){ tx = cx; tz = cz; }
    else if (ch.pitch > 0.75){ tx = cx; tz = cz; lv = L + 1; }
    return { type, key: 'f:' + tx + ':' + tz + ':' + lv, cx: tx, cz: tz, L: lv };
  }
  const r = rampUnder(ch);
  if (r && r.ux === dx && r.uz === dz) return mkRamp(r.cx + dx, r.cz + dz, r.L + 1, dx, dz);
  if (ch.pitch < -0.75) return mkRamp(cx, cz, L, dx, dz);
  return mkRamp(cx + dx, cz + dz, L, dx, dz);
}
function positionPiece(o, t){
  if (t.type === 'wall'){ if (t.axis === 'x') o.position.set(t.e * G, t.L * G + G / 2, t.c * G + G / 2); else o.position.set(t.c * G + G / 2, t.L * G + G / 2, t.e * G); }
  else if (t.type === 'floor') o.position.set(t.cx * G + G / 2, t.L * G - 0.125, t.cz * G + G / 2);
  else { o.position.set(t.cx * G + G / 2, t.L * G + G / 2, t.cz * G + G / 2); o.rotation.y = dirYaw(t.ux, t.uz); }
}
function makeRampObj(mat){ const g = new THREE.Group(); const inner = new THREE.Mesh(geoRamp, mat); inner.rotation.x = PI / 4; inner.position.y = -0.14; inner.castShadow = inner.receiveShadow = true; g.add(inner); return g; }
const ghostMat = new THREE.MeshBasicMaterial({ color: 0x6cc6ff, transparent: true, opacity: 0.4, depthWrite: false });
const ghost = { wallx: new THREE.Mesh(geoWallX, ghostMat), wallz: new THREE.Mesh(geoWallZ, ghostMat), floor: new THREE.Mesh(geoFloor, ghostMat), ramp: makeRampObj(ghostMat) };
ghost.ramp.children[0].castShadow = false;
for (const k in ghost){ ghost[k].visible = false; scene.add(ghost[k]); }
function showGhost(t){
  for (const k in ghost) ghost[k].visible = false;
  if (!t) return;
  const o = t.type === 'wall' ? (t.axis === 'x' ? ghost.wallx : ghost.wallz) : ghost[t.type];
  positionPiece(o, t); o.visible = true;
  ghostMat.color.setHex(player.mats >= BUILD_COST && !builds.has(t.key) ? 0x6cc6ff : 0xff5468);
}
function placeBuild(ch, t){
  if (!t || ch.mats < BUILD_COST || builds.has(t.key) || noBuild()) return false;
  ch.mats -= BUILD_COST;
  if (ch.isPlayer){ if (t.type === 'wall') ch.builtW = (ch.builtW || 0) + 1; else if (t.type === 'ramp') ch.builtR = (ch.builtR || 0) + 1; }
  const mat = new THREE.MeshLambertMaterial({ map: plankTex, color: 0xffffff });
  let mesh, col;
  if (t.type === 'wall'){
    mesh = new THREE.Mesh(t.axis === 'x' ? geoWallX : geoWallZ, mat);
    if (t.axis === 'x'){ const x = t.e * G; col = { minX: x - 0.15, maxX: x + 0.15, minY: t.L * G, maxY: t.L * G + G, minZ: t.c * G, maxZ: t.c * G + G }; }
    else { const z = t.e * G; col = { minX: t.c * G, maxX: t.c * G + G, minY: t.L * G, maxY: t.L * G + G, minZ: z - 0.15, maxZ: z + 0.15 }; }
  } else if (t.type === 'floor'){
    mesh = new THREE.Mesh(geoFloor, mat);
    col = { minX: t.cx * G, maxX: t.cx * G + G, minY: t.L * G - 0.25, maxY: t.L * G, minZ: t.cz * G, maxZ: t.cz * G + G };
  } else {
    mesh = makeRampObj(mat);
    col = { minX: t.cx * G, maxX: t.cx * G + G, minY: t.L * G, maxY: t.L * G + G, minZ: t.cz * G, maxZ: t.cz * G + G, ramp: true, ux: t.ux, uz: t.uz, sx: t.ux > 0 ? t.cx * G : (t.cx + 1) * G, sz: t.uz > 0 ? t.cz * G : (t.cz + 1) * G, base: t.L * G, cx: t.cx, cz: t.cz, L: t.L };
  }
  mesh.castShadow = mesh.receiveShadow = true;
  positionPiece(mesh, t); mesh.scale.setScalar(0.6);
  scene.add(mesh);
  col.kind = 'build';
  const piece = { key: t.key, type: t.type, hp: BHP[t.type], max: BHP[t.type], mesh, mat, col, anim: 0.14, owner: ch };
  col.ref = piece;
  addCollider(col); builds.set(t.key, piece);
  if (net.on && !net.applying) netEv('bd', [t, cid(ch)]);
  if (ch === player) statBuild();
  sfxBuild(mesh.position.x, mesh.position.y, mesh.position.z, ch.isPlayer);
  emitNoise(mesh.position.x, mesh.position.z, 35, ch);
  return true;
}
function damageBuild(piece, dmg){
  if (!piece || piece.hp <= 0) return;
  piece.hp -= dmg;
  if (piece.hp > 0) sfxBuildHit(piece.mesh.position);
  const f = clamp(piece.hp / piece.max, 0, 1);
  piece.mat.color.setRGB(0.55 + 0.45 * f, 0.5 + 0.5 * f, 0.5 + 0.5 * f);
  if (piece.hp <= 0) destroyBuild(piece);
}
function destroyBuild(piece){
  if (net.on && !net.applying) netEv('bx', [piece.key]);
  removeCollider(piece.col); scene.remove(piece.mesh); piece.mat.dispose(); builds.delete(piece.key);
  const p = piece.mesh.position; burst(p.x, p.y, p.z, 0xc99a5b, 14, 5, 0.3, 0.8, 14); sfxBuildBreak(p.x, p.y, p.z);
}
function clearBuilds(){ for (const piece of builds.values()){ removeCollider(piece.col); scene.remove(piece.mesh); piece.mat.dispose(); } builds.clear(); }
function updateBuildAnims(dt){ for (const piece of builds.values()){ if (piece.anim > 0){ piece.anim -= dt; piece.mesh.scale.setScalar(lerp(1, 0.6, clamp(piece.anim / 0.14, 0, 1))); } } }

/* =================== effects =================== */
const PMAX = 500, parts = [];
const pIM = new THREE.InstancedMesh(new THREE.BoxGeometry(1, 1, 1), new THREE.MeshBasicMaterial({ color: 0xffffff }), PMAX);
pIM.frustumCulled = false; pIM.setColorAt(0, new THREE.Color(1, 1, 1)); pIM.count = 0; scene.add(pIM);
const _pc = new THREE.Color();
function burst(x, y, z, hex, n, speed, size, life, grav){
  speed = speed || 4; size = size || 0.1; life = life || 0.45; grav = grav === undefined ? 12 : grav;
  for (let i = 0; i < n && parts.length < PMAX; i++){
    const a = Math.random() * TAU, u = Math.random() * 2 - 1, s = speed * (0.4 + Math.random() * 0.8), q = Math.sqrt(1 - u * u);
    parts.push({ x, y, z, vx: Math.cos(a) * q * s, vy: Math.abs(u) * s + 1, vz: Math.sin(a) * q * s, life: life * (0.6 + Math.random() * 0.6), max: life, size: size * (0.6 + Math.random() * 0.8), hex, grav });
  }
}
function updateParts(dt){
  let n = 0;
  for (let i = parts.length - 1; i >= 0; i--){
    const p = parts[i]; p.life -= dt;
    if (p.life <= 0){ parts[i] = parts[parts.length - 1]; parts.pop(); continue; }
    p.vy -= p.grav * dt; p.x += p.vx * dt; p.y += p.vy * dt; p.z += p.vz * dt;
    const s = p.size * clamp(p.life / p.max * 1.5, 0, 1);
    _o.position.set(p.x, p.y, p.z); _o.rotation.set(p.life * 7, p.life * 5, 0); _o.scale.set(s, s, s); _o.updateMatrix();
    pIM.setMatrixAt(n, _o.matrix); _pc.setHex(p.hex); pIM.setColorAt(n, _pc); n++;
  }
  pIM.count = n; pIM.instanceMatrix.needsUpdate = true; if (pIM.instanceColor) pIM.instanceColor.needsUpdate = true;
}
const trGeo = new THREE.BoxGeometry(1, 1, 1); trGeo.translate(0, 0, 0.5);
const tracers = [];
for (let i = 0; i < 60; i++){ const m = new THREE.Mesh(trGeo, new THREE.MeshBasicMaterial({ color: 0xfff1a8, transparent: true, opacity: 0.9, depthWrite: false, blending: THREE.AdditiveBlending })); m.visible = false; scene.add(m); tracers.push({ m, life: 0 }); }
let trI = 0;
function tracer(x0, y0, z0, x1, y1, z1, mine){
  const tr = tracers[trI++ % tracers.length];
  const len = Math.hypot(x1 - x0, y1 - y0, z1 - z0); if (len < 0.5) return;
  tr.m.position.set(x0, y0, z0); tr.m.lookAt(x1, y1, z1); tr.m.scale.set(mine ? 0.03 : 0.045, mine ? 0.03 : 0.045, len);
  tr.m.material.color.setHex(mine ? 0xfff1a8 : 0xffb070); tr.m.material.opacity = 0.85; tr.m.visible = true; tr.life = 0.07;
}
const flashes = [];
for (let i = 0; i < 16; i++){ const m = new THREE.Mesh(new THREE.OctahedronGeometry(0.16, 0), basic(0xffe28a, 0.95, true)); m.visible = false; scene.add(m); flashes.push({ m, life: 0 }); }
let flI = 0;
function flash(p){ const f = flashes[flI++ % flashes.length]; f.m.position.copy(p); f.m.rotation.set(Math.random() * 3, Math.random() * 3, 0); f.m.visible = true; f.life = 0.05; lightFlash(p.x, p.y, p.z, 2.5, 12, 0.07); }
function updateFx(dt){
  for (const t of tracers){ if (t.life > 0){ t.life -= dt; t.m.material.opacity = clamp(t.life / 0.07, 0, 1) * 0.85; if (t.life <= 0) t.m.visible = false; } }
  for (const f of flashes){ if (f.life > 0){ f.life -= dt; if (f.life <= 0) f.m.visible = false; } }
  updateParts(dt);
  updateFlashBalls(dt);
  updateRope();
}

/* =================== audio =================== */
// Everything here is synthesized live with WebAudio: no audio files.
// Graph: voices -> [lowpass] -> [stereo pan] -> sfxBus | musicBus -> master -> compressor -> speakers,
// with reverb sends into one shared convolver (separate send buses so each volume slider also scales its reverb).
let AC = null, master = null, sfxBus = null, musicBus = null, revSfx = null, revMusic = null, noiseBuf = null, panOK = false, voices = 0;
let lastCombat = -99, birdT = 4, heartT = 0, whizCd = 0, thunderT = 6, bhCd = 0, clickCd = 0, hornT = 8;
const loops = {};
function initAudio(){
  if (AC){ if (AC.state === 'suspended') AC.resume(); return; }
  try {
    AC = new (window.AudioContext || window.webkitAudioContext)();
    const sr = AC.sampleRate;
    const comp = AC.createDynamicsCompressor();
    comp.threshold.value = -16; comp.knee.value = 12; comp.ratio.value = 4; comp.attack.value = 0.003; comp.release.value = 0.25;
    master = AC.createGain(); master.gain.value = 0.9; master.connect(comp); comp.connect(AC.destination);
    sfxBus = AC.createGain(); sfxBus.connect(master);
    musicBus = AC.createGain(); musicBus.connect(master);
    noiseBuf = AC.createBuffer(1, sr, sr);
    const nd = noiseBuf.getChannelData(0); for (let i = 0; i < nd.length; i++) nd[i] = Math.random() * 2 - 1;
    const irLen = Math.floor(sr * 2.4), ir = AC.createBuffer(2, irLen, sr);
    for (let c = 0; c < 2; c++){ const d = ir.getChannelData(c); for (let i = 0; i < irLen; i++) d[i] = (Math.random() * 2 - 1) * Math.pow(1 - i / irLen, 3.4); }
    const conv = AC.createConvolver(); conv.buffer = ir; conv.connect(master);
    revSfx = AC.createGain(); revSfx.connect(conv);
    revMusic = AC.createGain(); revMusic.connect(conv);
    panOK = typeof AC.createStereoPanner === 'function';
    makeLoops();
    applyVolumes();
  } catch (e){ AC = null; }
}
function applyVolumes(){
  if (!AC) return;
  const t = AC.currentTime, duck = (game.paused || game.state === 'end') ? 0.55 : 1;
  sfxBus.gain.setTargetAtTime(settings.sfx * 0.6, t, 0.05); revSfx.gain.setTargetAtTime(settings.sfx * 0.6, t, 0.05);
  musicBus.gain.setTargetAtTime(settings.music * 0.45 * duck, t, 0.3); revMusic.gain.setTargetAtTime(settings.music * 0.45 * duck, t, 0.3);
}
function outNode(o){
  const g = AC.createGain(); g.gain.value = 0;
  let n = g;
  if (o && o.lp && o.lp < 16000){ const f = AC.createBiquadFilter(); f.type = 'lowpass'; f.frequency.value = o.lp; n.connect(f); n = f; }
  if (o && o.pan && panOK){ const p = AC.createStereoPanner(); p.pan.value = clamp(o.pan, -1, 1); n.connect(p); n = p; }
  n.connect(o && o.music ? musicBus : sfxBus);
  if (o && o.rev){ const s = AC.createGain(); s.gain.value = o.rev; n.connect(s); s.connect(o.music ? revMusic : revSfx); }
  return g;
}
function sNoise(freq, q, dur, vol, type, o){
  if (!AC || vol < 0.012 || (voices > 64 && !(o && o.prio))) return;
  const t = AC.currentTime + ((o && o.at) || 0), a = (o && o.attack) || 0.002;
  const src = AC.createBufferSource(); src.buffer = noiseBuf; src.loop = true;
  const f = AC.createBiquadFilter(); f.type = type || 'lowpass'; f.frequency.setValueAtTime(freq, t); f.Q.value = q;
  if (o && o.sweep) f.frequency.exponentialRampToValueAtTime(o.sweep, t + a + dur);
  const g = outNode(o);
  g.gain.setValueAtTime(0.0001, t); g.gain.linearRampToValueAtTime(vol, t + a); g.gain.exponentialRampToValueAtTime(0.0008, t + a + dur);
  src.connect(f); f.connect(g);
  src.start(t, Math.random() * 0.8); src.stop(t + a + dur + 0.05);
  voices++; src.onended = () => { voices--; };
}
function sTone(f0, f1, dur, vol, type, o){
  if (!AC || vol < 0.012 || (voices > 64 && !(o && o.prio))) return;
  const t = AC.currentTime + ((o && o.at) || 0), a = (o && o.attack) || 0.003;
  const osc = AC.createOscillator(); osc.type = type || 'sine';
  osc.frequency.setValueAtTime(f0, t); if (f1 !== f0) osc.frequency.exponentialRampToValueAtTime(Math.max(20, f1), t + a + dur);
  const g = outNode(o);
  g.gain.setValueAtTime(0.0001, t); g.gain.linearRampToValueAtTime(vol, t + a); g.gain.exponentialRampToValueAtTime(0.0008, t + a + dur);
  osc.connect(g); osc.start(t); osc.stop(t + a + dur + 0.05);
  voices++; osc.onended = () => { voices--; };
}
// 3D-ish placement: volume falls with distance, far sounds get duller and wetter, pan follows the camera's right vector
const SP = { vol: 0, pan: 0, lp: 20000, rev: 0 };
function spatial(x, y, z, maxD){
  const dx = x - camera.position.x, dy = y - camera.position.y, dz = z - camera.position.z;
  const d = Math.sqrt(dx * dx + dy * dy + dz * dz), k = clamp(1 - d / maxD, 0, 1);
  const yaw = camera.rotation.y, right = dx * Math.cos(yaw) - dz * Math.sin(yaw);
  SP.vol = k * k; SP.pan = d > 0.5 ? clamp(right / d, -1, 1) * 0.8 : 0; SP.lp = 900 + 17000 * k * k; SP.rev = 0.06 + 0.35 * (1 - k);
  return SP;
}
function srcOpts(x, y, z, maxD, mine){
  if (mine){ SP.vol = 1; return { rev: 0.05 }; }
  spatial(x, y, z, maxD); if (SP.vol < 0.015) return null;
  return { pan: SP.pan, lp: SP.lp, rev: SP.rev };
}
function withO(o, extra){ const r = Object.assign({}, o); for (const k in extra) r[k] = (k === 'lp' && r.lp) ? Math.min(r.lp, extra.lp) : extra[k]; return r; }

/* ---------- ambience loops ---------- */
function makeLoops(){
  const noiseLoop = (type, freq, q, dest) => {
    const s = AC.createBufferSource(); s.buffer = noiseBuf; s.loop = true;
    const f = AC.createBiquadFilter(); f.type = type; f.frequency.value = freq; f.Q.value = q;
    const g = AC.createGain(); g.gain.value = 0;
    s.connect(f); f.connect(g); g.connect(dest || sfxBus); s.start();
    return { f, g };
  };
  loops.wind = noiseLoop('lowpass', 450, 0.9);
  loops.ocean = noiseLoop('lowpass', 420, 0.5);
  loops.storm = noiseLoop('lowpass', 150, 1.2);
  loops.stormHiss = noiseLoop('bandpass', 900, 0.6);
  loops.rain = noiseLoop('bandpass', 2600, 0.35);
  loops.rainLow = noiseLoop('lowpass', 500, 0.7);
  const f = AC.createBiquadFilter(); f.type = 'lowpass'; f.frequency.value = 260;
  const g = AC.createGain(); g.gain.value = 0;
  for (const hz of [46, 46.8]){ const o = AC.createOscillator(); o.type = 'sawtooth'; o.frequency.value = hz; o.connect(f); o.start(); }
  const sub = AC.createOscillator(); sub.frequency.value = 92; const sg = AC.createGain(); sg.gain.value = 0.4; sub.connect(sg); sg.connect(f); sub.start();
  let p = null; if (panOK){ p = AC.createStereoPanner(); f.connect(g); g.connect(p); p.connect(sfxBus); } else { f.connect(g); g.connect(sfxBus); }
  loops.engine = { f, g, p };
  // a small pool of car engines, handed to the nearest running vehicles every frame
  loops.engines = [];
  for (let i = 0; i < 4; i++){
    const o1 = AC.createOscillator(); o1.type = 'sawtooth'; o1.frequency.value = 50;
    const o2 = AC.createOscillator(); o2.type = 'square'; o2.frequency.value = 25; const g2 = AC.createGain(); g2.gain.value = 0.5; o2.connect(g2);
    const ef = AC.createBiquadFilter(); ef.type = 'lowpass'; ef.frequency.value = 500; ef.Q.value = 2;
    const eg = AC.createGain(); eg.gain.value = 0;
    o1.connect(ef); g2.connect(ef); ef.connect(eg);
    let ep = null; if (panOK){ ep = AC.createStereoPanner(); eg.connect(ep); ep.connect(sfxBus); } else eg.connect(sfxBus);
    o1.start(); o2.start();
    loops.engines.push({ o1, o2, f: ef, g: eg, p: ep });
  }
  loops.skid = noiseLoop('bandpass', 1100, 1.5);
}
function setLoop(node, v, tc){ node.gain.setTargetAtTime(v, AC.currentTime, tc || 0.3); }
function birdChirp(){
  const pan = rand(-0.8, 0.8), base = rand(2300, 3500), n = 2 + Math.floor(Math.random() * 3);
  let at = 0;
  for (let i = 0; i < n; i++){ sTone(base, base * rand(1.15, 1.5), 0.06, 0.045, 'sine', { at, pan, rev: 0.35 }); at += rand(0.09, 0.15); }
}
function cricket(){
  const pan = rand(-0.9, 0.9), f = rand(4200, 4800), groups = 2 + Math.floor(Math.random() * 2);
  for (let g = 0; g < groups; g++) for (let i = 0; i < 3; i++) sTone(f, f, 0.018, 0.03, 'sine', { at: g * 0.35 + i * 0.045, pan });
}
function updateAudio(dt){
  if (!AC) return;
  musicTick(); updateMusicState();
  whizCd -= dt; bhCd -= dt; clickCd -= dt;
  const cx = camera.position.x, cy = camera.position.y, cz = camera.position.z, now = AC.currentTime;
  const p = player, live = game.state === 'play' && p;
  const pf = game.paused ? 0.25 : 1;
  let wv = 0.03, wf = 420;
  if (live && p.alive){ if (p.mode === 'sky'){ wv = 0.5; wf = 1700; } else if (p.mode === 'glide'){ wv = 0.22; wf = 950; } else if (p.mode === 'bus'){ wv = 0.12; wf = 650; } }
  wv += WX.cur.thunder * 0.09 + WX.cur.rain * 0.03;
  setLoop(loops.wind.g, wv * pf, 0.4);
  // rain hiss, duller and quieter under a roof
  const rk = WX.cur.rain * pf * (WX.covered ? 0.5 : 1);
  setLoop(loops.rain.g, rk * 0.2, 0.5); setLoop(loops.rainLow.g, rk * 0.12, 0.5);
  loops.rain.f.frequency.setTargetAtTime(WX.covered ? 1200 : 2600, now, 0.3); loops.wind.f.frequency.setTargetAtTime(wf + Math.sin(wall * 0.7) * 120, now, 0.4);
  const r = Math.hypot(cx, cz), e = edgeR(cx, cz);
  const shore = clamp(1 - Math.abs(r - e) / 45, 0, 1) * clamp(1 - (cy - 6) / 60, 0, 1);
  const wave = 0.55 + 0.45 * Math.sin(wall * 0.45) * Math.sin(wall * 0.17 + 1);
  setLoop(loops.ocean.g, shore * wave * 0.22 * pf, 0.5);
  let sv = 0, sh = 0, inside = false;
  if (game.state !== 'menu' && storm.r < 330){
    const ds = dxz(cx, cz, storm.cx, storm.cz); inside = ds > storm.r;
    sv = clamp(1 - Math.abs(ds - storm.r) / 70, 0, 1) * 0.3 + (inside ? 0.35 : 0); sh = inside ? 0.12 : sv * 0.25;
  }
  setLoop(loops.storm.g, sv * pf, 0.5); setLoop(loops.stormHiss.g, sh * pf, 0.5);
  if (inside && game.state === 'play' && !game.paused){ thunderT -= dt; if (thunderT <= 0){ thunderT = rand(4, 10); sfxThunder(0.6); } }
  if (bus.mesh.visible){
    spatial(bus.pos.x, bus.pos.y, bus.pos.z, 320);
    const inBus = live && p.mode === 'bus';
    setLoop(loops.engine.g, (inBus ? 0.16 : SP.vol * 0.3) * (1 + 0.15 * Math.sin(wall * 9)) * pf, 0.1);
    if (loops.engine.p) loops.engine.p.pan.setTargetAtTime(inBus ? 0 : SP.pan, now, 0.1);
  } else setLoop(loops.engine.g, 0, 0.3);
  const ecand = [];
  if (game.state !== 'menu') for (const v of vehicles){ if (!v.alive || (!v.driver && Math.abs(v.speed) < 0.5)) continue; const d = v.pos.distanceTo(camera.position); if (d < 140) ecand.push([d, v]); }
  ecand.sort((a, b) => a[0] - b[0]);
  for (let i = 0; i < loops.engines.length; i++){
    const e = loops.engines[i], c = ecand[i];
    if (!c){ setLoop(e.g, 0, 0.15); continue; }
    const v = c[1], T = v.T, mine = !!(p && v.driver === p);
    spatial(v.pos.x, v.pos.y + 1, v.pos.z, 140);
    const sp = Math.abs(v.speed), thr = v.driver ? Math.abs(v.driver.isPlayer ? inputAxes().f : (v.driver.drvThr || 0)) : 0;
    const freq = T.idle + sp * T.rpm + thr * 8;
    e.o1.frequency.setTargetAtTime(freq, now, 0.08); e.o2.frequency.setTargetAtTime(freq / 2, now, 0.08);
    e.f.frequency.setTargetAtTime(350 + sp * 45 + thr * 300, now, 0.1);
    setLoop(e.g, (mine ? 0.12 : 0.2 * SP.vol) * pf * (0.6 + 0.4 * thr), 0.08);
    if (e.p) e.p.pan.setTargetAtTime(mine ? 0 : SP.pan, now, 0.1);
  }
  const pv = p && p.vehicle;
  setLoop(loops.skid.g, pv && pv.slip > 3 ? Math.min(0.18, (pv.slip - 3) * 0.03) * pf : 0, 0.08);
  // the lighthouse foghorn, audible around the cape
  if (game.state !== 'menu' && !game.paused && dxz(cx, cz, CAPE.lx, CAPE.lz) < 170){
    hornT -= dt;
    if (hornT <= 0){
      hornT = rand(28, 42);
      const o = srcOpts(CAPE.lx, 36, CAPE.lz, 230, false);
      if (o){ o.prio = true; sTone(98, 96, 2.2, 0.16 * SP.vol, 'sawtooth', withO(o, { lp: 500, attack: 0.3, rev: 0.6 })); sTone(73, 72, 2.0, 0.14 * SP.vol, 'sawtooth', withO(o, { lp: 400, at: 2.5, attack: 0.3, rev: 0.6 })); }
    }
  }
  const calm = game.state === 'menu' || (live && !game.paused && p.mode === 'walk' && !inside);
  if (calm && WX.cur.rain < 0.3){ birdT -= dt; if (birdT <= 0){ if (skyNow.night > 0.5){ birdT = rand(1.2, 3.5); cricket(); } else { birdT = rand(3, 9); if (shore < 0.8) birdChirp(); } } }
  if (live && !game.paused && p.alive && p.hp <= 30 && p.mode === 'walk'){
    heartT -= dt;
    if (heartT <= 0){ heartT = 0.85; sTone(72, 45, 0.12, 0.35, 'sine', { prio: true }); sTone(66, 42, 0.12, 0.25, 'sine', { at: 0.18, prio: true }); }
  }
}

/* ---------- sound effects ---------- */
const GUN = {
  pistol:  { crack: 2600, cdur: 0.08, body: 210, bdur: 0.1, vol: 0.55, tail: 0.25, range: 190 },
  smg:     { crack: 3200, cdur: 0.05, body: 240, bdur: 0.07, vol: 0.42, tail: 0.18, range: 170 },
  ar:      { crack: 2200, cdur: 0.1, body: 170, bdur: 0.13, vol: 0.6, tail: 0.3, range: 240 },
  shotgun: { crack: 1300, cdur: 0.2, body: 110, bdur: 0.24, vol: 0.85, tail: 0.5, range: 200 },
  sniper:  { crack: 1900, cdur: 0.32, body: 120, bdur: 0.3, vol: 0.95, tail: 0.8, range: 380 },
  lmg:     { crack: 2000, cdur: 0.11, body: 150, bdur: 0.14, vol: 0.6, tail: 0.3, range: 240 },
  dbl:     { crack: 1100, cdur: 0.25, body: 95, bdur: 0.3, vol: 0.95, tail: 0.6, range: 220 },
  crossbow:{ range: 40 },
  rocket:  { range: 220 },
};
function sfxGun(kind, x, y, z, mine){
  const g = GUN[kind], o = srcOpts(x, y, z, g.range, mine); if (!o) return;
  if (kind === 'crossbow'){ const v = SP.vol; sTone(260, 140, 0.18, 0.3 * v, 'triangle', o); sNoise(1500, 2, 0.06, 0.2 * v, 'bandpass', o); return; }
  if (kind === 'rocket'){ const v = SP.vol; o.prio = mine; sNoise(800, 0.6, 0.5, 0.6 * v, 'bandpass', withO(o, { sweep: 300, rev: 0.3 })); sTone(140, 60, 0.25, 0.5 * v, 'sine', o); sNoise(3000, 0.8, 0.9, 0.18 * v, 'highpass', withO(o, { attack: 0.05 })); return; }
  const v = g.vol * SP.vol;
  o.rev = mine ? g.tail * 0.3 : o.rev + g.tail * 0.25; o.prio = mine;
  sNoise(g.crack, 0.8, g.cdur, v * 0.9, 'highpass', o);
  sNoise(1000, 0.7, g.bdur * 1.4, v * 0.85, 'lowpass', o);
  sTone(g.body, 38, g.bdur, v * 0.8, 'sine', o);
  if (kind === 'shotgun' && SP.vol > 0.25){ sNoise(2300, 3, 0.03, v * 0.4, 'bandpass', withO(o, { at: 0.4 })); sNoise(1500, 3, 0.05, v * 0.45, 'bandpass', withO(o, { at: 0.55 })); }
  if (kind === 'sniper' && SP.vol > 0.25){ sNoise(1900, 4, 0.04, v * 0.35, 'bandpass', withO(o, { at: 0.75 })); sNoise(2700, 4, 0.05, v * 0.35, 'bandpass', withO(o, { at: 1.0 })); }
}
function checkWhiz(ox, oy, oz, dx, dy, dz, t){
  if (!player || !player.alive || whizCd > 0 || player.mode === 'bus') return;
  const px = player.pos.x - ox, py = player.pos.y + 1.6 - oy, pz = player.pos.z - oz;
  const s = px * dx + py * dy + pz * dz;
  if (s < 4 || s > t) return;
  const qx = px - dx * s, qy = py - dy * s, qz = pz - dz * s, d = Math.sqrt(qx * qx + qy * qy + qz * qz);
  if (d > 2.6 || d < 0.45) return;
  whizCd = 0.12;
  const yaw = camera.rotation.y, side = -(qx * Math.cos(yaw) - qz * Math.sin(yaw));
  sNoise(4200, 2.5, 0.14, 0.08 + 0.3 * (1 - d / 2.6), 'bandpass', { pan: clamp(side / d, -1, 1) * 0.9, sweep: 1300, prio: true });
}
function sfxHitConfirm(head, shield, broke){
  if (head){ sTone(1900, 1700, 0.06, 0.22, 'sine', { prio: true }); sTone(3800, 3400, 0.05, 0.08, 'sine', { prio: true }); }
  else if (shield){ sTone(1500, 1450, 0.06, 0.16, 'triangle', { prio: true }); sNoise(6000, 2, 0.04, 0.08, 'bandpass', { prio: true }); }
  else sTone(1250, 1100, 0.06, 0.2, 'sine', { prio: true });
  if (broke){ sNoise(5000, 1.2, 0.25, 0.22, 'highpass', { prio: true, rev: 0.3 }); sTone(2400, 900, 0.25, 0.1, 'triangle', { prio: true }); }
}
function sfxHurt(amt, storm, shield, broke){
  if (storm){ sTone(90, 60, 0.15, 0.2, 'sawtooth', { lp: 700, prio: true }); sNoise(600, 1, 0.12, 0.1, 'bandpass', { prio: true }); return; }
  const v = clamp(0.2 + amt / 80, 0.2, 0.6);
  if (shield) sNoise(3200, 1.5, 0.08, v * 0.5, 'bandpass', { prio: true });
  sTone(120, 55, 0.14, v, 'sine', { prio: true }); sNoise(400, 0.8, 0.1, v * 0.7, 'lowpass', { prio: true });
  if (broke){ sNoise(4500, 1, 0.35, 0.3, 'highpass', { prio: true, rev: 0.4 }); sTone(1800, 500, 0.3, 0.12, 'triangle', { prio: true }); }
}
function sfxKill(){ sTone(880, 880, 0.12, 0.18, 'triangle', { prio: true, rev: 0.3 }); sTone(1320, 1320, 0.22, 0.18, 'triangle', { at: 0.09, prio: true, rev: 0.3 }); sTone(90, 40, 0.3, 0.3, 'sine', { prio: true }); }
function sfxPoof(x, y, z){ const o = srcOpts(x, y, z, 70, false); if (!o) return; const v = SP.vol; sNoise(600, 1.2, 0.45, 0.3 * v, 'bandpass', withO(o, { sweep: 3500 })); sTone(400, 1200, 0.35, 0.08 * v, 'sine', withO(o, { rev: 0.4 })); }
function sfxPickup(it){
  if (it.t === 'w'){
    const steps = [0, 4, 7, 12, 16, 19], n = Math.min(it.rarity + 2, 5);
    for (let i = 0; i < n; i++){ const f = 660 * Math.pow(2, steps[i] / 12); sTone(f, f, 0.12, 0.11, 'triangle', { at: i * 0.055, rev: 0.25, prio: true }); }
    sNoise(2500, 3, 0.03, 0.18, 'bandpass', { prio: true });
  } else if (it.t === 'c'){ sTone(500, 1000, 0.12, 0.14, 'sine', { prio: true }); sTone(800, 1500, 0.1, 0.1, 'sine', { at: 0.08, prio: true }); }
  else if (it.t === 't'){ sNoise(2200, 3, 0.04, 0.2, 'bandpass', { prio: true }); sTone(900, 1200, 0.08, 0.1, 'triangle', { at: 0.05, prio: true }); }
  else { sNoise(450, 3, 0.05, 0.25, 'bandpass', { prio: true }); sNoise(380, 3, 0.05, 0.2, 'bandpass', { at: 0.06, prio: true }); }
}
function sfxUseStart(kind){
  if (kind === 'energy'){ sNoise(5000, 0.7, 0.25, 0.2, 'highpass'); for (let i = 0; i < 3; i++) sTone(260, 200, 0.12, 0.08, 'sine', { at: 0.3 + i * 0.25 }); return; }
  if (kind === 'bandage'){ for (let i = 0; i < 3; i++) sNoise(3000, 0.7, 0.25, 0.08, 'bandpass', { at: i * 0.6, sweep: 1800 }); return; }
  sTone(600, 240, 0.08, 0.15, 'sine'); sNoise(900, 2, 0.06, 0.12, 'bandpass');
  if (kind === 'shield' || kind === 'minishield') for (let i = 0; i < (kind === 'shield' ? 5 : 2); i++) sTone(rand(500, 900), rand(900, 1300), 0.08, 0.05, 'sine', { at: 0.3 + i * 0.45 });
  else for (let i = 0; i < 3; i++) sNoise(2500, 0.8, 0.35, 0.07, 'bandpass', { at: 0.3 + i * 1.1, attack: 0.05 });
}
function sfxUseEnd(kind){
  if (kind === 'shield' || kind === 'minishield'){ sTone(800, 1600, 0.3, 0.14, 'triangle', { rev: 0.3 }); sTone(1200, 2400, 0.3, 0.08, 'sine', { at: 0.05, rev: 0.3 }); }
  else if (kind === 'energy'){ sTone(400, 1200, 0.35, 0.12, 'sawtooth', { lp: 2500, rev: 0.2 }); sTone(1200, 1800, 0.2, 0.08, 'triangle', { at: 0.25 }); }
  else { sTone(523, 523, 0.15, 0.12, 'triangle', { rev: 0.2 }); sTone(784, 784, 0.25, 0.12, 'triangle', { at: 0.1, rev: 0.2 }); }
}
function sfxThunk(x, y, z){ const o = srcOpts(x, y, z, 40, false); if (!o) return; sNoise(500, 3, 0.06, 0.3 * SP.vol, 'bandpass', o); sTone(300, 180, 0.06, 0.15 * SP.vol, 'triangle', o); }
function sfxCrateOpen(x, y, z, drop, mine){
  const o = srcOpts(x, y, z, 50, mine); if (!o) return; const v = SP.vol; o.prio = true;
  sTone(140, 220, 0.35, 0.12 * v, 'sawtooth', withO(o, { lp: 600 })); sNoise(700, 2, 0.1, 0.25 * v, 'bandpass', o);
  const notes = drop ? [1046, 1318, 1568, 2093] : [1046, 1318, 1568];
  notes.forEach((f, i) => sTone(f, f, 0.2, 0.09 * v, 'triangle', withO(o, { at: 0.15 + i * 0.07, rev: 0.35 })));
}
function sfxDropChime(){ [784, 659, 523, 659].forEach((f, i) => sTone(f, f, 0.3, 0.12, 'triangle', { at: i * 0.18, rev: 0.4, prio: true })); sNoise(600, 0.6, 1.4, 0.06, 'bandpass', { at: 0.2, sweep: 200, attack: 0.4 }); }
function sfxEquip(it){
  if (!it){ sNoise(1300, 2, 0.04, 0.1, 'bandpass'); return; }
  if (it.t === 'w'){ sNoise(1800, 3, 0.04, 0.18, 'bandpass'); sNoise(3200, 3, 0.03, 0.12, 'bandpass', { at: 0.08 }); }
  else sTone(700, 500, 0.05, 0.08, 'triangle');
}
function reloadSfx(ch){
  const it = ch.item; if (!it || it.t !== 'w') return;
  const prog = 1 - ch.reloadT / ch.reloadTotal;
  const marks = it.kind === 'shotgun' ? [0.15, 0.33, 0.51, 0.69, 0.87] : [0.1, 0.58, 0.86];
  while ((ch.reloadStep || 0) < marks.length && prog >= marks[ch.reloadStep || 0]){
    const i = ch.reloadStep || 0; ch.reloadStep = i + 1;
    if (it.kind === 'shotgun'){
      sNoise(1700, 3, 0.04, 0.22, 'bandpass'); sTone(320, 220, 0.04, 0.12, 'square', { lp: 1200 });
      if (i === marks.length - 1){ sNoise(2300, 3, 0.03, 0.2, 'bandpass', { at: 0.06 }); sNoise(1500, 3, 0.05, 0.22, 'bandpass', { at: 0.18 }); }
    } else if (i === 0){ sNoise(1300, 3, 0.05, 0.22, 'bandpass'); sTone(520, 300, 0.05, 0.1, 'triangle'); }
    else if (i === 1){ sNoise(800, 3, 0.06, 0.3, 'bandpass'); sNoise(2400, 4, 0.02, 0.15, 'bandpass', { at: 0.03 }); }
    else { sNoise(3000, 2, 0.08, 0.22, 'bandpass', { sweep: 1500 }); sNoise(2000, 4, 0.03, 0.2, 'bandpass', { at: 0.09 }); }
  }
}
function sfxBuild(x, y, z, mine){
  const o = srcOpts(x, y, z, 70, mine); if (!o) return; const v = 0.35 * SP.vol;
  sNoise(420, 4, 0.07, v, 'bandpass', o); sTone(200, 130, 0.06, v * 0.5, 'square', withO(o, { lp: 900 })); sNoise(900, 3, 0.05, v * 0.5, 'bandpass', withO(o, { at: 0.05 }));
}
function sfxBuildHit(pos){ if (bhCd > 0) return; const o = srcOpts(pos.x, pos.y, pos.z, 50, false); if (!o) return; bhCd = 0.06; sNoise(rand(700, 1100), 3, 0.05, 0.25 * SP.vol, 'bandpass', o); }
function sfxBuildBreak(x, y, z){
  const o = srcOpts(x, y, z, 80, false); if (!o) return; const v = SP.vol;
  sNoise(700, 0.8, 0.4, 0.45 * v, 'lowpass', o); sNoise(350, 2, 0.25, 0.35 * v, 'bandpass', o); sNoise(1600, 2, 0.08, 0.25 * v, 'bandpass', withO(o, { at: 0.05 })); sTone(90, 45, 0.2, 0.3 * v, 'sine', o);
}
function sfxTreeFall(x, y, z){
  const o = srcOpts(x, y, z, 80, false); if (!o) return; const v = SP.vol;
  sTone(160, 70, 0.6, 0.12 * v, 'sawtooth', withO(o, { lp: 600 })); sNoise(600, 0.7, 0.9, 0.4 * v, 'lowpass', withO(o, { at: 0.35, attack: 0.05 })); sTone(70, 35, 0.4, 0.35 * v, 'sine', withO(o, { at: 0.4 }));
}
function sfxRockBreak(x, y, z){ const o = srcOpts(x, y, z, 80, false); if (!o) return; const v = SP.vol; sNoise(1800, 0.8, 0.3, 0.35 * v, 'bandpass', o); sNoise(400, 1, 0.4, 0.4 * v, 'lowpass', o); }
function sfxLand(ch, speed){
  const o = srcOpts(ch.pos.x, ch.pos.y, ch.pos.z, 30, ch.isPlayer); if (!o) return;
  const v = 0.4 * clamp(speed / 20, 0.25, 1) * SP.vol;
  sTone(110, 50, 0.12, v, 'sine', o); sNoise(500, 0.8, 0.12, v * 0.8, 'lowpass', o);
}
function stepSfx(ch, dt){
  if (!AC || !ch.onGround || ch.mode !== 'walk') return;
  const sp = Math.hypot(ch.vel.x, ch.vel.z);
  if (sp < 1.5){ ch.stepAcc = 1.2; return; }
  ch.stepAcc = (ch.stepAcc || 0) + sp * dt;
  if (ch.stepAcc < (ch.aiming ? 1.5 : 2.0)) return;
  ch.stepAcc = 0;
  const o = srcOpts(ch.pos.x, ch.pos.y, ch.pos.z, 32, ch.isPlayer); if (!o) return;
  const v = (ch.isPlayer ? 0.2 : 0.3) * SP.vol, s = ch.surf;
  if (s === 'wood'){ sNoise(rand(380, 480), 3, 0.06, v * 1.1, 'bandpass', o); sTone(140, 90, 0.05, v * 0.6, 'sine', o); }
  else if (s === 'stone'){ sNoise(rand(2200, 2800), 1.5, 0.035, v * 0.7, 'bandpass', o); sNoise(300, 1, 0.05, v * 0.6, 'lowpass', o); }
  else if (s === 'sand') sNoise(rand(1100, 1500), 0.8, 0.09, v * 0.55, 'bandpass', o);
  else { sNoise(rand(600, 900), 0.7, 0.07, v * 0.6, 'lowpass', o); sNoise(rand(2500, 3500), 2, 0.03, v * 0.25, 'bandpass', o); }
}
function sfxJump(){ sNoise(800, 0.9, 0.1, 0.1, 'bandpass', { sweep: 1800 }); }
function sfxGlider(){ for (let i = 0; i < 3; i++) sNoise(700, 1.2, 0.07, 0.25, 'bandpass', { at: i * 0.06 }); sNoise(400, 0.8, 0.4, 0.15, 'lowpass', { attack: 0.05 }); }
function sfxJumpOut(){ sNoise(400, 0.8, 0.8, 0.3, 'bandpass', { sweep: 2400, attack: 0.06 }); }
function sfxHorn(){ for (const [f, at] of [[233, 0.3], [294, 0.9]]){ sTone(f, f, 0.5, 0.12, 'sawtooth', { lp: 1400, at, attack: 0.03, rev: 0.35 }); sTone(f * 1.5, f * 1.5, 0.5, 0.06, 'sawtooth', { lp: 1400, at, attack: 0.03 }); } }
function sfxThunder(v){
  sNoise(3000, 0.6, 0.15, 0.25 * v, 'highpass', { rev: 0.6, prio: true });
  sNoise(180, 0.8, 2.6, 0.55 * v, 'lowpass', { at: 0.05, attack: 0.08, rev: 0.4, prio: true });
  sNoise(90, 1, 3.2, 0.4 * v, 'lowpass', { at: 0.2, attack: 0.3, prio: true });
}
function sfxRiser(){ sNoise(300, 1.5, 2.2, 0.12, 'bandpass', { sweep: 3000, attack: 2.0, prio: true }); sTone(110, 220, 2.2, 0.06, 'sawtooth', { lp: 1200, attack: 1.8, prio: true }); }
function sfxWarn(){ for (let i = 0; i < 2; i++){ sTone(330, 330, 0.18, 0.12, 'triangle', { at: i * 0.5, rev: 0.3, prio: true }); sTone(262, 262, 0.22, 0.12, 'triangle', { at: i * 0.5 + 0.2, rev: 0.3, prio: true }); } }
function uiBlip(on){ sTone(on ? 600 : 900, on ? 900 : 600, 0.06, 0.08, 'square', { lp: 2500, prio: true }); }
function uiClick(){ if (clickCd > 0) return; clickCd = 0.08; sTone(900, 650, 0.04, 0.09, 'triangle', { prio: true }); }
function sfxDoor(open){ sNoise(open ? 900 : 700, 2, 0.06, 0.25, 'bandpass', { prio: true }); sTone(open ? 180 : 140, 90, 0.08, 0.2, 'square', { lp: 800, at: 0.05, prio: true }); }
function sfxCarHorn(x, y, z, mine){ const o = srcOpts(x, y, z, 130, mine); if (!o) return; const v = 0.15 * SP.vol; o.prio = true; sTone(392, 392, 0.45, v, 'square', withO(o, { lp: 1800, attack: 0.02 })); sTone(494, 494, 0.45, v, 'square', withO(o, { lp: 1800, attack: 0.02 })); }
function sfxCrash(x, y, z, impact, mine){ const o = srcOpts(x, y, z, 80, mine); if (!o) return; const v = clamp(impact / 25, 0.2, 1) * SP.vol; o.prio = true; sNoise(400, 0.8, 0.3, 0.6 * v, 'lowpass', o); sNoise(2800, 1.5, 0.2, 0.35 * v, 'bandpass', withO(o, { at: 0.02 })); sTone(90, 40, 0.25, 0.5 * v, 'sine', o); }
function sfxRunOver(x, y, z){ const o = srcOpts(x, y, z, 60, false); if (!o) return; const v = SP.vol; sTone(100, 50, 0.15, 0.5 * v, 'sine', o); sNoise(600, 1, 0.12, 0.4 * v, 'lowpass', o); }
function sfxExplosion(x, y, z){
  const o = srcOpts(x, y, z, 260, false); if (!o) return; const v = SP.vol; o.prio = true;
  sNoise(1500, 0.5, 0.25, 0.6 * v, 'lowpass', withO(o, { rev: 0.5 })); sNoise(200, 0.7, 1.6, 0.9 * v, 'lowpass', withO(o, { attack: 0.01, rev: 0.6 }));
  sTone(70, 28, 0.9, 0.7 * v, 'sine', o); sNoise(3000, 1, 0.6, 0.15 * v, 'bandpass', withO(o, { at: 0.1, sweep: 800 }));
}
function sfxLandVeh(x, y, z, speed, mine){ const o = srcOpts(x, y, z, 50, mine); if (!o) return; const v = clamp(speed / 20, 0.2, 1) * SP.vol; sTone(80, 40, 0.18, 0.5 * v, 'sine', o); sNoise(500, 1, 0.15, 0.35 * v, 'lowpass', o); sTone(900, 600, 0.12, 0.06 * v, 'triangle', withO(o, { at: 0.08 })); }

/* ---------- music: an original procedural score in A minor, built from layers that fade in and out ---------- */
const midi = (n) => 440 * Math.pow(2, (n - 69) / 12);
const PROGS = { calm: [[57, 60, 64], [53, 57, 60], [48, 52, 55], [55, 59, 62]], tense: [[57, 60, 64], [50, 53, 57], [53, 57, 60], [52, 56, 59]] };
// lead motif: [step, note, length in 16ths] per bar
const LEAD = [[[0, 76, 6], [6, 72, 2], [8, 74, 4], [12, 76, 4]], [[0, 77, 6], [6, 76, 2], [8, 72, 4], [12, 69, 4]], [[0, 79, 6], [6, 76, 2], [8, 72, 4], [12, 76, 4]], [[0, 74, 4], [4, 71, 4], [8, 67, 8]]];
const MIX = {
  menu:  { pad: 0.55, bass: 0.32, arp: 0.3, lead: 0.32, drums: 0, tension: 0 },
  drop:  { pad: 0.5, bass: 0.45, arp: 0.42, lead: 0.16, drums: 0.32, tension: 0 },
  match: { pad: 0.36, bass: 0.34, arp: 0.12, lead: 0, drums: 0.16, tension: 0 },
  fight: { pad: 0.3, bass: 0.6, arp: 0.35, lead: 0, drums: 0.62, tension: 0.25 },
  end:   { pad: 0.5, bass: 0.18, arp: 0.25, lead: 0, drums: 0, tension: 0 },
};
const MUS = { on: false, step: 0, nextT: 0, bpm: 92, prog: 'calm', progNext: 'calm', mode: 'menu', layers: {}, lv: {}, duckUntil: 0 };
function startMusic(){
  if (!AC || MUS.on) return;
  for (const n of ['pad', 'bass', 'arp', 'lead', 'drums', 'tension']){
    const g = AC.createGain(); g.gain.value = 0; g.connect(musicBus);
    if (n === 'pad' || n === 'arp' || n === 'lead'){ const s = AC.createGain(); s.gain.value = n === 'pad' ? 0.35 : 0.3; g.connect(s); s.connect(revMusic); }
    MUS.layers[n] = g; MUS.lv[n] = 0;
  }
  MUS.on = true; MUS.step = 0; MUS.nextT = AC.currentTime + 0.1;
}
function updateMusicState(){
  if (!MUS.on) return;
  let mode = 'menu';
  if (game.state === 'end') mode = 'end';
  else if (game.state === 'play' && player){
    if (!player.alive) mode = 'end';
    else if (player.mode === 'bus' || player.mode === 'sky' || player.mode === 'glide') mode = 'drop';
    else mode = game.time - lastCombat < 7 ? 'fight' : 'match';
  }
  MUS.mode = mode;
  const mix = MIX[mode], t = AC.currentTime, duck = t < MUS.duckUntil ? 0.15 : 1;
  let tens = mix.tension;
  if (game.state === 'play' && (mode === 'match' || mode === 'fight')){ if (storm.stage === 'shrink') tens = Math.max(tens, 0.35); tens += storm.phase * 0.05; }
  MUS.progNext = (game.state === 'play' && (mode === 'fight' || storm.stage === 'shrink' || storm.phase >= 3)) ? 'tense' : 'calm';
  MUS.bpm = mode === 'menu' ? 92 : mode === 'end' ? 84 : mode === 'drop' ? 102 : 106 + Math.min(storm.phase, 6) * 2 + (mode === 'fight' ? 6 : 0);
  for (const n in MUS.layers){ const v = (n === 'tension' ? Math.min(0.6, tens) : mix[n]) * duck; MUS.lv[n] = v; MUS.layers[n].gain.setTargetAtTime(v, t, mode === 'fight' ? 0.4 : 1.2); }
}
function musicTick(){
  if (!MUS.on) return;
  const now = AC.currentTime;
  if (MUS.nextT < now - 0.2) MUS.nextT = now + 0.05;
  while (MUS.nextT < now + 0.2){
    if ((MUS.step & 15) === 0) MUS.prog = MUS.progNext;
    playStep(MUS.step, MUS.nextT);
    MUS.nextT += 60 / MUS.bpm / 4;
    MUS.step = (MUS.step + 1) % 64;
  }
}
function playStep(step, t){
  const bar = step >> 4, s = step & 15, ch = PROGS[MUS.prog][bar], lv = MUS.lv, sd = 60 / MUS.bpm / 4, fight = MUS.mode === 'fight';
  if (s === 0 && lv.pad > 0.01) mPad(ch, t, sd * 16);
  if (lv.bass > 0.01){
    let root = ch[0] - 24; if (root < 28) root += 12;
    const drive = fight || lv.tension > 0.3;
    if (drive ? s % 2 === 0 : (s === 0 || s === 6 || s === 8 || s === 14)) mBass(midi(root + (drive && (s === 6 || s === 14) ? 12 : 0)), t, sd * (drive ? 1.6 : 3));
  }
  if (lv.arp > 0.01 && (fight || s % 2 === 0)){ const seq = [0, 1, 2, 1, 0, 2, 1, 2], i = (fight ? s : s >> 1) % 8; mArp(midi(ch[seq[i]] + 12 + (s >= 8 ? 12 : 0)), t); }
  if (lv.lead > 0.01 && MUS.prog === 'calm') for (const n of LEAD[bar]) if (n[0] === s) mLead(midi(n[1]), t, sd * n[2]);
  if (lv.drums > 0.01){
    if (s === 0 || s === 8 || (fight && s === 10)) mKick(t);
    if ((s === 4 || s === 12) && (fight || MUS.mode === 'drop')) mSnare(t);
    if (s % 2 === 0) mHat(t, fight && s % 4 === 2 ? 0.12 : 0.035);
  }
  if (lv.tension > 0.01 && s % 2 === 0) mPulse(midi(ch[0] - 12), t, sd * 1.5, s === 0);
}
function mEnv(g, t, a, peak, dur, rel){ g.gain.setValueAtTime(0.0001, t); g.gain.linearRampToValueAtTime(peak, t + a); g.gain.setValueAtTime(peak, t + Math.max(a, dur - rel)); g.gain.exponentialRampToValueAtTime(0.0001, t + dur); }
function mPad(ch, t, dur){
  const f = AC.createBiquadFilter(); f.type = 'lowpass'; f.Q.value = 0.6;
  f.frequency.setValueAtTime(600, t); f.frequency.linearRampToValueAtTime(1400, t + dur * 0.5); f.frequency.linearRampToValueAtTime(700, t + dur);
  const g = AC.createGain(); mEnv(g, t, 0.8, 0.08, dur + 0.6, 0.9); f.connect(g); g.connect(MUS.layers.pad);
  for (const n of ch) for (const det of [-7, 7]){ const o = AC.createOscillator(); o.type = 'sawtooth'; o.frequency.value = midi(n); o.detune.value = det; o.connect(f); o.start(t); o.stop(t + dur + 0.7); }
}
function mBass(freq, t, dur){
  const o = AC.createOscillator(); o.type = 'sawtooth'; o.frequency.value = freq;
  const f = AC.createBiquadFilter(); f.type = 'lowpass'; f.Q.value = 4; f.frequency.setValueAtTime(900, t); f.frequency.exponentialRampToValueAtTime(180, t + dur);
  const g = AC.createGain(); g.gain.setValueAtTime(0.0001, t); g.gain.linearRampToValueAtTime(0.3, t + 0.01); g.gain.exponentialRampToValueAtTime(0.0001, t + dur);
  o.connect(f); f.connect(g); g.connect(MUS.layers.bass); o.start(t); o.stop(t + dur + 0.05);
  const sub = AC.createOscillator(); sub.frequency.value = freq;
  const sg = AC.createGain(); sg.gain.setValueAtTime(0.0001, t); sg.gain.linearRampToValueAtTime(0.25, t + 0.01); sg.gain.exponentialRampToValueAtTime(0.0001, t + dur);
  sub.connect(sg); sg.connect(MUS.layers.bass); sub.start(t); sub.stop(t + dur + 0.05);
}
function mArp(freq, t){
  const o = AC.createOscillator(); o.type = 'triangle'; o.frequency.value = freq;
  const o2 = AC.createOscillator(); o2.type = 'square'; o2.frequency.value = freq * 2; const g2 = AC.createGain(); g2.gain.value = 0.2; o2.connect(g2);
  const g = AC.createGain(); g.gain.setValueAtTime(0.0001, t); g.gain.linearRampToValueAtTime(0.16, t + 0.004); g.gain.exponentialRampToValueAtTime(0.0001, t + 0.28);
  o.connect(g); g2.connect(g); g.connect(MUS.layers.arp); o.start(t); o.stop(t + 0.3); o2.start(t); o2.stop(t + 0.3);
}
function mLead(freq, t, dur){
  const o = AC.createOscillator(); o.type = 'square'; o.frequency.value = freq;
  const lfo = AC.createOscillator(); lfo.frequency.value = 5.5; const lg = AC.createGain(); lg.gain.value = freq * 0.006; lfo.connect(lg); lg.connect(o.frequency);
  const f = AC.createBiquadFilter(); f.type = 'lowpass'; f.frequency.value = 2200;
  const g = AC.createGain(); mEnv(g, t, 0.02, 0.09, dur, Math.min(0.2, dur * 0.4));
  o.connect(f); f.connect(g); g.connect(MUS.layers.lead); o.start(t); o.stop(t + dur + 0.05); lfo.start(t); lfo.stop(t + dur + 0.05);
}
function mKick(t){
  const o = AC.createOscillator(); o.frequency.setValueAtTime(150, t); o.frequency.exponentialRampToValueAtTime(42, t + 0.12);
  const g = AC.createGain(); g.gain.setValueAtTime(0.9, t); g.gain.exponentialRampToValueAtTime(0.0001, t + 0.32);
  o.connect(g); g.connect(MUS.layers.drums); o.start(t); o.stop(t + 0.35);
}
function mNoiseHit(t, type, freq, q, vol, dur, dest){
  const s = AC.createBufferSource(); s.buffer = noiseBuf; s.loop = true;
  const f = AC.createBiquadFilter(); f.type = type; f.frequency.value = freq; f.Q.value = q;
  const g = AC.createGain(); g.gain.setValueAtTime(vol, t); g.gain.exponentialRampToValueAtTime(0.0001, t + dur);
  s.connect(f); f.connect(g); g.connect(dest); s.start(t, Math.random() * 0.5); s.stop(t + dur + 0.02);
}
function mSnare(t){
  mNoiseHit(t, 'bandpass', 1900, 0.7, 0.5, 0.16, MUS.layers.drums);
  const o = AC.createOscillator(); o.type = 'triangle'; o.frequency.setValueAtTime(200, t); o.frequency.exponentialRampToValueAtTime(120, t + 0.08);
  const g = AC.createGain(); g.gain.setValueAtTime(0.3, t); g.gain.exponentialRampToValueAtTime(0.0001, t + 0.1);
  o.connect(g); g.connect(MUS.layers.drums); o.start(t); o.stop(t + 0.12);
}
function mHat(t, dur){ mNoiseHit(t, 'highpass', 7500, 0.7, 0.18, dur, MUS.layers.drums); }
function mPulse(freq, t, dur, accent){
  const o = AC.createOscillator(); o.type = 'sawtooth'; o.frequency.value = freq;
  const f = AC.createBiquadFilter(); f.type = 'lowpass'; f.Q.value = 6; f.frequency.setValueAtTime(accent ? 1600 : 900, t); f.frequency.exponentialRampToValueAtTime(200, t + dur);
  const g = AC.createGain(); g.gain.setValueAtTime(0.0001, t); g.gain.linearRampToValueAtTime(0.18, t + 0.01); g.gain.exponentialRampToValueAtTime(0.0001, t + dur);
  o.connect(f); f.connect(g); g.connect(MUS.layers.tension); o.start(t); o.stop(t + dur + 0.05);
}
function stinger(win){
  if (!AC) return;
  const t = AC.currentTime + 0.05; MUS.duckUntil = t + (win ? 3 : 2.4);
  const notes = win ? [60, 64, 67, 72, 76, 79, 84] : [69, 65, 62, 57];
  notes.forEach((n, i) => {
    const o = AC.createOscillator(); o.type = win ? 'triangle' : 'sawtooth'; o.frequency.value = midi(n);
    const f = AC.createBiquadFilter(); f.type = 'lowpass'; f.frequency.value = win ? 4000 : 1100;
    const g = AC.createGain(), st = t + i * (win ? 0.09 : 0.24), dur = win ? (i === notes.length - 1 ? 2.2 : 0.5) : (i === notes.length - 1 ? 1.8 : 0.7);
    g.gain.setValueAtTime(0.0001, st); g.gain.linearRampToValueAtTime(win ? 0.16 : 0.12, st + 0.01); g.gain.exponentialRampToValueAtTime(0.0001, st + dur);
    o.connect(f); f.connect(g); g.connect(musicBus); const s = AC.createGain(); s.gain.value = 0.45; g.connect(s); s.connect(revMusic);
    o.start(st); o.stop(st + dur + 0.05);
  });
  if (win) for (const n of [48, 55, 64, 67]){ const o = AC.createOscillator(); o.type = 'sawtooth'; o.frequency.value = midi(n); const f = AC.createBiquadFilter(); f.type = 'lowpass'; f.frequency.value = 1500; const g = AC.createGain(); mEnv(g, t + 0.6, 0.3, 0.05, 3, 1.5); o.connect(f); f.connect(g); g.connect(musicBus); g.connect(revMusic); o.start(t + 0.6); o.stop(t + 3.7); }
}

/* =================== combat =================== */
let CHARS = [], bots = [], player = null, mate = null;
// teams: in solo everyone has a team of their own; in duo the player and the companion share team 0
const ally = (a, b) => a !== b && a.team != null && a.team === b.team;
const humanSide = (c) => !!c && (c.isPlayer || !!c.isMate || !!c.isRemote);
const partnerOf = (c) => c.team == null ? null : CHARS.find(o => o !== c && o.alive && o.team === c.team) || null;
function canKnock(c){ if (!settings.duo || game.mode !== 'br' || c.team == null) return false; const pt = partnerOf(c); return !!pt && pt.mode !== 'down' && pt.mode !== 'bus'; }
function knockDown(c, att, wname){
  if (net.on && !net.applying) netEv('kd', [cid(c), cid(att), wname]);
  if (c.vehicle) exitVehicle(c, true);
  c.mode = 'down'; c.hp = 100; c.sh = 0; c.downBy = att; c.downW = wname; c.useT = 0; c.reloadT = 0; c.grap = null; c.revive = null; c.aiming = false;
  if (c.target) c.target = null;
  for (const o of CHARS) if (o.revive && o.revive.tg === c) o.revive = null;
  feed(`<b class="${nameCls(att)}">${esc(att ? att.name : '—')}</b> ранил <b class="${nameCls(c)}">${esc(c.name)}</b> <span class="w">· ${esc(wname)}</span>`, humanSide(c) || humanSide(att));
  if (c === player){ buildMode = false; showGhost(null); showArc(null); mouseR = false; centerMsg('Тебя ранили', 'Ползи в укрытие — напарник спешит на помощь', 2.5); }
  else if (c.isMate) centerMsg(c.isRemote ? c.name + ' ранен' : 'Напарник ранен', keyLbl('Подойди и нажми E, чтобы поднять', 'Подойди и нажми «Жми», чтобы поднять'), 2.5);
  else if (att === player) centerMsg('Соперник ранен', 'Добей, пока напарник его не поднял', 1.4, 'kill');
}
function reviveChar(c){
  if (net.on && !net.applying) netEv('rv', [cid(c)]);
  c.mode = 'walk'; c.hp = 30; c.sh = 0; c.downBy = null; c.onGround = false; c.m.root.rotation.x = 0;
  if (c === player) centerMsg('Ты снова в строю', 'Подлечись, пока тихо', 2);
  else if (c.isMate) centerMsg('Напарник поднят', '', 1.4);
  sTone(660, 990, 0.25, 0.12, 'triangle', { rev: 0.3, prio: humanSide(c) });
}
const _u = new V3(), _w = new V3(), _up = new V3(0, 1, 0), _xa = new V3(1, 0, 0), _d = new V3(), _bd = new V3();
function coneDir(d, sp, out){
  if (sp <= 0){ out.copy(d); return out; }
  _u.crossVectors(d, Math.abs(d.y) < 0.95 ? _up : _xa).normalize();
  _w.crossVectors(d, _u);
  const r = sp * Math.sqrt(Math.random()), a = Math.random() * TAU;
  out.copy(d).addScaledVector(_u, Math.cos(a) * r).addScaledVector(_w, Math.sin(a) * r).normalize();
  return out;
}
const TS = { t: 0, c: null, ch: null, head: false, terrain: false };
const _cb = { minX: 0, maxX: 0, minY: 0, maxY: 0, minZ: 0, maxZ: 0 };
function traceShot(ox, oy, oz, dx, dy, dz, range, shooter){
  rayWorld(ox, oy, oz, dx, dy, dz, range);
  let t = RW.t, c = RW.c, hitCh = null, head = false, terr = false;
  const tt = rayTerrain(ox, oy, oz, dx, dy, dz, t, 0.9);
  if (tt < t){ t = tt; c = null; terr = true; }
  for (let i = 0; i < CHARS.length; i++){
    const o = CHARS[i];
    if (o === shooter || !o.alive || o.mode === 'bus') continue;
    const qx = o.pos.x - ox, qy = o.pos.y + 1 - oy, qz = o.pos.z - oz;
    const proj = qx * dx + qy * dy + qz * dz;
    if (proj < -1.5 || proj > t + 1.5) continue;
    const px = qx - dx * proj, py = qy - dy * proj, pz = qz - dz * proj;
    if (px * px + py * py + pz * pz > 2.4) continue;
    _cb.minX = o.pos.x - 0.42; _cb.maxX = o.pos.x + 0.42; _cb.minZ = o.pos.z - 0.42; _cb.maxZ = o.pos.z + 0.42; _cb.minY = o.pos.y + (o.mode === 'drive' ? 0.7 : 0); _cb.maxY = o.pos.y + 2.02;
    const h = rayAABB(ox, oy, oz, dx, dy, dz, _cb, t);
    if (h >= 0 && h < t){ t = h; hitCh = o; c = null; terr = false; head = (oy + dy * h) > o.pos.y + 1.56; }
  }
  let hitVeh = null;
  for (let i = 0; i < vehicles.length; i++){
    const v = vehicles[i]; if (!v.alive) continue;
    const qx = v.pos.x - ox, qy = v.pos.y + 1 - oy, qz = v.pos.z - oz, proj = qx * dx + qy * dy + qz * dz;
    if (proj < -3 || proj > t + 3) continue;
    const px = qx - dx * proj, py = qy - dy * proj, pz = qz - dz * proj, rr = v.T.hl + 1.2;
    if (px * px + py * py + pz * pz > rr * rr) continue;
    const h = rayVeh(ox, oy, oz, dx, dy, dz, v, t);
    if (h >= 0 && h < t){ t = h; hitVeh = v; hitCh = null; c = null; terr = false; head = false; }
  }
  // dome shells stop anything crossing them: from outside at the entry point, from inside at the exit point
  let hitDome = null;
  for (let i = 0; i < gadgets.domes.length; i++){
    const d = gadgets.domes[i]; if (d.grow < 0.5) continue;
    const qx = ox - d.x, qy = oy - d.y, qz = oz - d.z, b = qx * dx + qy * dy + qz * dz, cc = qx * qx + qy * qy + qz * qz - d.r * d.r, disc = b * b - cc;
    if (disc < 0) continue;
    const sq = Math.sqrt(disc), th = cc > 0 ? -b - sq : -b + sq;
    if (th > 0.05 && th < t){ t = th; hitDome = d; hitCh = null; hitVeh = null; c = null; terr = false; head = false; }
  }
  TS.t = t; TS.c = c; TS.ch = hitCh; TS.head = head; TS.terrain = terr; TS.veh = hitVeh; TS.dome = hitDome;
  return TS;
}
function fireWeapon(ch, it, ox, oy, oz, dir){
  const W = WEAP[it.kind], rf = 1 + 0.07 * it.rarity;
  ch.fireCd = 1 / W.rate; it.mag--; ch.recoil = W.pel > 1 || W.scope ? 0.3 : 0.1;
  let sp = (ch.aiming ? W.aim : W.spread) * (1 - 0.06 * it.rarity);
  const hv = Math.hypot(ch.vel.x, ch.vel.z);
  if (hv > 1.5) sp += W.spread * 0.3;
  if (!ch.onGround) sp += W.spread * 0.5;
  sp += ch.bloom;
  if (W.rate > 3) ch.bloom = Math.min(W.spread * 0.8, ch.bloom + W.spread * 0.12);
  const mz = muzzleWorld(ch); const mx = mz.x, my = mz.y, mzz = mz.z;
  if (W.proj){
    // rockets and bolts are real projectiles: they fly, drop (bolts) and hit whatever they meet
    coneDir(dir, sp, _d);
    const s = PROJ[W.proj].speed;
    launchProj(W.proj, ox + _d.x * 0.6, oy + _d.y * 0.6, oz + _d.z * 0.6, _d.x * s, _d.y * s, _d.z * s, ch, rf);
    recShot(ch, it.kind, mx, my, mzz, mx + _d.x * 25, my + _d.y * 25, mzz + _d.z * 25);
    if (net.on) netShot(ch, it.kind, mx + _d.x * 25, my + _d.y * 25, mzz + _d.z * 25, true);
    _mz.set(mx, my, mzz); flash(_mz);
    if (W.proj === 'rocket') burst(mx, my, mzz, 0xbdbdbd, 6, 2, 0.3, 0.6, -1);
    sfxGun(it.kind, mx, my, mzz, ch.isPlayer);
    emitNoise(ch.pos.x, ch.pos.z, NOISE[it.kind], ch);
    if (player && (ch.isPlayer || ch.pos.distanceTo(player.pos) < 45)) lastCombat = game.time;
    return;
  }
  let hits = null;
  for (let i = 0; i < W.pel; i++){
    coneDir(dir, sp, _d);
    const h = traceShot(ox, oy, oz, _d.x, _d.y, _d.z, W.range, ch);
    if (!ch.isPlayer && h.ch !== player) checkWhiz(ox, oy, oz, _d.x, _d.y, _d.z, h.t);
    const ex = ox + _d.x * h.t, ey = oy + _d.y * h.t, ez = oz + _d.z * h.t;
    if (i < 4) tracer(mx, my, mzz, ex, ey, ez, ch.isPlayer);
    if (i === 0){ recShot(ch, it.kind, mx, my, mzz, ex, ey, ez); if (net.on) netShot(ch, it.kind, ex, ey, ez, false); }
    if (h.ch){
      let dmg = W.dmg * rf;
      if (W.fall && h.t > W.fall[0]) dmg *= Math.max(W.fall[1], 1 - (1 - W.fall[1]) * (h.t - W.fall[0]) / (W.range - W.fall[0]));
      if (h.head) dmg *= W.hs;
      if (!hits) hits = new Map();
      const e = hits.get(h.ch) || { d: 0, head: false }; e.d += dmg; e.head = e.head || h.head; hits.set(h.ch, e);
      burst(ex, ey, ez, 0xff5a5a, 3, 3, 0.09, 0.35);
    } else if (h.veh){
      const vd = W.dmg * rf * (W.pel > 1 ? 0.7 : 1);
      if (ch.isPlayer){ numAt(ex, ey + 0.3, ez, String(Math.round(vd)), 'veh'); if (i === 0) sTone(2600, 2200, 0.04, 0.12, 'square', { lp: 4000, prio: true }); }
      damageVehicle(h.veh, vd, ch);
      burst(ex, ey, ez, 0xffd28a, 3, 4, 0.07, 0.25);
    } else if (h.c){
      if (h.c.kind === 'build') damageBuild(h.c.ref, W.dmg * rf * (W.pel > 1 ? 0.8 : 1));
      burst(ex, ey, ez, h.c.kind === 'build' ? 0xc99a5b : 0xdedede, 3, 3, 0.08, 0.3);
    } else if (h.terrain) burst(ex, ey, ez, 0x9a8a6a, 3, 3, 0.09, 0.35);
    else if (h.dome) domeHit(h.dome, ex, ey, ez);
  }
  if (ch.isPlayer && training.on){ training.shots++; if (hits) training.hits++; }
  if (ch.isPlayer) statShot(!!hits);
  if (hits) for (const [tg, e] of hits) damage(tg, Math.round(e.d), ch, W.name, e.head, false);
  _mz.set(mx, my, mzz); flash(_mz);
  sfxGun(it.kind, mx, my, mzz, ch.isPlayer);
  emitNoise(ch.pos.x, ch.pos.z, NOISE[it.kind], ch);
  if (player && (ch.isPlayer || ch.pos.distanceTo(player.pos) < 45)) lastCombat = game.time;
}
function pickaxeHit(ch, ox, oy, oz, dx, dy, dz){
  ch.swingAnim = 0.45; ch.swingCd = 0.5;
  if (ch === player) net.swing++;
  const h = traceShot(ox, oy, oz, dx, dy, dz, 2.9, ch);
  const ex = ox + dx * h.t, ey = oy + dy * h.t, ez = oz + dz * h.t;
  const po = srcOpts(ch.pos.x, ch.pos.y + 1.4, ch.pos.z, 40, ch.isPlayer), loud = po ? SP.vol : 0;
  if (ch.isPlayer) sNoise(700, 0.8, 0.15, 0.1, 'bandpass', { sweep: 1800 });
  if (h.ch){ damage(h.ch, 20, ch, 'Кирка', false, false); sNoise(700, 1, 0.08, 0.5 * loud, 'lowpass', po); return; }
  if (h.veh){ damageVehicle(h.veh, 25, ch); sNoise(2400, 2, 0.12, 0.4 * loud, 'bandpass', po); sTone(600, 500, 0.15, 0.15 * loud, 'square', withO(po || {}, { lp: 2000 })); return; }
  if (!h.c) return;
  const c = h.c; let gain = 0;
  if (c.kind === 'tree'){ const t = c.ref; t.hp -= 34; gain = 12; burst(ex, ey, ez, 0x8a5a2e, 6, 3, 0.12, 0.5); if (t.hp <= 0) destroyTree(t); }
  else if (c.kind === 'rock'){ const r = c.ref; r.hp -= 34; gain = 15; burst(ex, ey, ez, 0xb0b0a8, 6, 3, 0.12, 0.5); if (r.hp <= 0) destroyRock(r); }
  else if (c.kind === 'build'){ damageBuild(c.ref, 50); gain = 4; burst(ex, ey, ez, 0xc99a5b, 5, 3, 0.1, 0.4); }
  else { gain = 5; burst(ex, ey, ez, 0xdedede, 5, 3, 0.08, 0.4); }
  ch.mats = Math.min(MAX_MATS, ch.mats + gain);
  if (ch === player) statMats(gain);
  emitNoise(ch.pos.x, ch.pos.z, 28, ch);
  sNoise(c.kind === 'rock' || c.kind === 'static' ? 1500 : 500, 1.4, 0.1, 0.45 * loud, 'bandpass', po);
  if (c.kind === 'tree') sTone(220, 160, 0.08, 0.2 * loud, 'triangle', po);
  if (ch.isPlayer && gain) numAt(ex, ey, ez, '+' + gain, 'mat');
}
function destroyTree(t){ if (net.on && !net.applying) netEv('tr', [trees.indexOf(t)]); sfxTreeFall(t.x, t.y + 2, t.z); t.alive = false; for (const c of t.cols) removeCollider(c); applyTree(t, false); burst(t.x, t.y + 3, t.z, t.pine ? 0x2f7d3a : 0x58a83c, 24, 6, 0.3, 0.9, 10); burst(t.x, t.y + 1, t.z, 0x7a5230, 10, 4, 0.25, 0.8); }
function destroyRock(r){ if (net.on && !net.applying) netEv('rk', [rocks.indexOf(r)]); sfxRockBreak(r.x, r.y + 0.8, r.z); r.alive = false; removeCollider(r.col); applyRock(r, false); burst(r.x, r.y + 0.8, r.z, 0x9a9a92, 20, 6, 0.3, 0.9); }
function damage(tg, amt, att, wname, head, bypass){
  if (!tg.alive || amt <= 0) return;
  if (tg.popup){ if (att === player) popupHit(tg, head); return; }
  if (tg === player && training.on && training.god){ if (att && att !== player) dirIndicator(att.pos); return; }
  if (att && att !== tg && ally(att, tg)) return;   // no friendly fire inside a team
  if (tg.isDecoy && att && (att === tg.owner || (tg.owner && ally(att, tg.owner)))) return;   // nor on your own decoy
  if (net.on && !net.applying){
    // online: the friend's own game owns their health, and the host's game owns the bots
    // the friend (a teammate hit by the host's bots, or the opponent in a duel) takes the hit in their own game
    if (tg.isRemote || tg.netPuppet){
      if (tg.isRemote) netEv('d', [Math.round(amt), head ? 1 : 0, wname, cid(att), bypass ? 1 : 0]);
      else netEv('h', [tg.nid, Math.round(amt), head ? 1 : 0, wname, cid(att)]);
      tg.hurtT = 0.12;
      if (att === player){
        const shieldHit = tg.sh > 0 && tg.mode !== 'down', broke = shieldHit && tg.sh <= amt;
        numAt(tg.pos.x + rand(-0.3, 0.3), tg.pos.y + 2.2, tg.pos.z + rand(-0.3, 0.3), String(Math.round(amt)), head ? 'head' : (shieldHit ? 'sh' : ''));
        hitMarker(head ? 'head' : ''); sfxHitConfirm(head, shieldHit, broke); statDamage(Math.round(amt), head); player.dmgDealt += amt;
      }
      return;
    }
  }
  if (att && !humanSide(att) && !humanSide(tg)) amt = Math.max(1, Math.round(amt * 0.3));
  recHit(tg, att, amt, head, wname);
  let a = amt, shieldHit = false;
  if (!bypass && tg.sh > 0 && tg.mode !== 'down'){ const s = Math.min(tg.sh, a); tg.sh -= s; a -= s; shieldHit = true; }
  tg.hp -= a; tg.hurtT = 0.12; tg.hurtAt = game.time;
  const broke = shieldHit && tg.sh <= 0;
  if (att && att !== tg) att.dmgDealt += amt;
  if (att === player && tg !== player){ numAt(tg.pos.x + rand(-0.3, 0.3), tg.pos.y + 2.2, tg.pos.z + rand(-0.3, 0.3), String(amt), head ? 'head' : (shieldHit ? 'sh' : '')); hitMarker(head ? 'head' : ''); sfxHitConfirm(head, shieldHit, broke); }
  if (tg === player){ hurtFx(amt, bypass); sfxHurt(amt, bypass, shieldHit, broke); if (!bypass) lastCombat = game.time; if (att) dirIndicator(att.pos); }
  if (att === player && training.on && tg !== player) trainingStat(amt, head);
  if (att === player && tg !== player && !tg.dummy && !tg.isDecoy) statDamage(amt, head);
  if (!tg.isPlayer && !tg.dummy && !tg.isDecoy) botOnDamaged(tg, att);
  if (tg.hp <= 0){
    tg.hp = 0;
    if (tg.dummy){ tg.alive = false; tg.downT = 2.5; if (att === player) hitMarker('kill'); sNoise(400, 1, 0.3, 0.3, 'lowpass'); return; }
    if (tg === player && training.on){ trainingPlayerDown(); return; }
    // duo: the first knock only wounds while the partner can still come and help
    if (tg.mode !== 'down' && canKnock(tg)){ knockDown(tg, att, wname); if (att === player) hitMarker('kill'); return; }
    kill(tg, att, wname); if (att === player) hitMarker('kill');
  }
}
function kill(v, k, wname){
  if (v.isDecoy){ removeDecoy(v, true); return; }   // a decoy just pops: no loot, no kill, no place
  if (net.on && !net.applying && game.mode === 'br') netEv('k', [cid(v), cid(k), wname]);
  v.alive = false; v.m.root.visible = false;
  if (v.vehicle){ v.vehicle.driver = null; v.vehicle = null; }
  if (training.on){
    // sparring: no loot, no placement, the partner comes back in 3 seconds
    burst(v.pos.x, v.pos.y + 1, v.pos.z, 0x7fd8ff, 30, 6, 0.18, 0.9, 4); sfxPoof(v.pos.x, v.pos.y + 1, v.pos.z);
    feed(`<b class="${k && k.isPlayer ? 'me' : ''}">${esc(k ? k.name : '—')}</b> победил <b>${esc(v.name)}</b> <span class="w">· ${esc(wname)}</span>`, true);
    if (k === player){ centerMsg('Победа в спарринге', 'Новый соперник через 3 секунды', 2, 'kill'); sfxKill(); }
    if (v === training.bot) training.botRespawnT = 3;
    return;
  }
  burst(v.pos.x, v.pos.y + 1, v.pos.z, 0x7fd8ff, 30, 6, 0.18, 0.9, 4);
  burst(v.pos.x, v.pos.y + 1, v.pos.z, 0xffffff, 12, 4, 0.12, 0.7, 2);
  if (!v.isPlayer) sfxPoof(v.pos.x, v.pos.y + 1, v.pos.z);
  let n = 0;
  for (let i = 0; i < 5; i++){ const it = v.inv[i]; if (it){ const a = n * 1.3 + Math.random(); spawnPickup(it, v.pos.x + Math.cos(a) * 1.4, v.pos.y, v.pos.z + Math.sin(a) * 1.4); n++; v.inv[i] = null; } }
  if (v.mats >= 5 && !noBuild()) spawnPickup({ t: 'm', n: Math.min(200, Math.floor(v.mats)) }, v.pos.x, v.pos.y, v.pos.z);
  game.alive--;
  game.log.push([Math.round(game.time), v.name, k ? k.name : '-', wname]);
  if (k && k !== v){
    k.kills++;
    if (k === player) statKill(v, wname);
    if (!k.isPlayer){ k.lootBoostUntil = game.time + 15; if (k.target === v){ k.target = null; k.visible = false; } }
    feed(`<b class="${nameCls(k)}">${esc(k.name)}</b> устранил <b class="${nameCls(v)}">${esc(v.name)}</b> <span class="w">· ${esc(wname)}</span>`, humanSide(k) || humanSide(v));
  } else feed(`<b class="${nameCls(v)}">${esc(v.name)}</b> <span class="w">${wname === 'Буря' ? 'не выбрался из бури' : 'погиб · ' + esc(wname)}</span>`, humanSide(v));
  if (k === player){ centerMsg('Устранение', v.name, 1.6, 'kill'); sfxKill(); }
  v.revive = null;
  if (v === player){
    // remembered for the replay and the recap
    const kk = k && k !== player && !ally(k, player) ? k : null;
    game.deathInfo = { k: kk, w: wname, t: game.time, dist: kk ? Math.round(kk.pos.distanceTo(player.pos)) : 0, kHp: kk ? Math.max(0, Math.round(kk.hp)) : 0, kSh: kk ? Math.max(0, Math.round(kk.sh)) : 0 };
  }
  // a wounded partner can't hold on alone: the whole team is out
  if (v.team != null) for (const c of CHARS) if (c !== v && c.alive && c.team === v.team && c.mode === 'down') kill(c, k, wname);
  afterElimination(v, k);
}
// match flow by teams (in solo every player is a team of one)
function aliveTeams(){ const s = new Set(); for (const c of CHARS) if (c.alive && !c.dummy && !c.popup && !c.isDecoy) s.add(c.team); return s.size; }
function afterElimination(v, k){
  if (!player || game.ended) return;
  if (net.on && net.duel && (v === player || v === net.remote)){ netDuelEnd(v === net.remote, k); return; }
  const myTeam = CHARS.some(c => c.alive && c.team === player.team);
  if (v === player || (mate && v === mate)){
    if (!myTeam) onPlayerDeath(k);
    else if (v === player){
      game.spectate = mate; game.deathPos.copy(player.pos); buildMode = false; showGhost(null); showArc(null); player.grap = null; stinger(false);
      const D = game.deathInfo;
      const after = () => { centerMsg('Напарник ещё в бою', 'Болей за него — победа засчитается обоим', 3); showRecapPanel(); };
      setTimeout(() => { if (game.state === 'play' && !game.ended && (!D || !D.k || !startReplay(D.k, D.w, after))) after(); }, 900);
      centerMsg('Тебя устранили', D && D.k ? 'Это был ' + D.k.name : '', 1.2);
    }
    else centerMsg('Напарник выбыл', 'Дальше ты один', 2.2);
  } else if (myTeam && aliveTeams() === 1) onVictory();
  else if (!myTeam && aliveTeams() === 1){ const w = CHARS.filter(c => c.alive); if (w.length) feed(`<b>${esc(w.map(c => c.name).join(' и '))}</b> <span class="w">${w.length > 1 ? 'выиграли' : 'выиграл'} матч</span>`, false); }
}

/* =================== inventory =================== */
function pickUp(ch, pk){
  const it = pk.item;
  if (it.t === 'm'){ ch.mats = Math.min(MAX_MATS, ch.mats + it.n); removePickup(pk); return true; }
  if (it.t === 'c' || it.t === 't'){
    const mx = stackMax(it);
    for (let i = 0; i < 5; i++){ const s = ch.inv[i]; if (s && s.t === it.t && s.kind === it.kind && s.n < mx){ const add = Math.min(it.n, mx - s.n); s.n += add; it.n -= add; if (it.n <= 0){ removePickup(pk); if (ch.isPlayer) sfxPickup(it); return true; } } }
  }
  const empty = ch.inv.indexOf(null);
  if (empty >= 0){
    ch.inv[empty] = it; removePickup(pk);
    if (ch.isPlayer){ sfxPickup(it); if (ch.slot === 0 && it.t === 'w' && !buildMode) setSlot(ch, empty + 1); else refreshTool(ch); }
    return true;
  }
  if (ch.slot > 0){
    const old = ch.inv[ch.slot - 1]; ch.inv[ch.slot - 1] = it; removePickup(pk);
    if (old) spawnPickup(old, ch.pos.x + rand(-0.6, 0.6), ch.pos.y, ch.pos.z + rand(-0.6, 0.6));
    ch.reloadT = 0; ch.useT = 0; refreshTool(ch);
    if (ch.isPlayer) sfxPickup(it);
    return true;
  }
  return false;
}
function canUse(ch, it){
  const C = CONS[it.kind];
  if (C.hp && ch.hp < (C.hpCap || 100)) return true;
  if (C.sh && ch.sh < (C.shCap || 100)) return true;
  if (C.speed && (ch.speedT || 0) < 3) return true;
  return false;
}
function startUse(ch){ const it = ch.item; if (!it || it.t !== 'c' || !canUse(ch, it) || ch.useT > 0) return false; ch.useT = CONS[it.kind].time; ch.useTotal = ch.useT; if (ch.isPlayer) sfxUseStart(it.kind); return true; }
function finishUse(ch){
  const it = ch.item; if (!it || it.t !== 'c') return;
  const C = CONS[it.kind];
  if (C.hp) ch.hp = Math.max(ch.hp, Math.min(C.hpCap || 100, ch.hp + C.hp));
  if (C.sh) ch.sh = Math.max(ch.sh, Math.min(C.shCap || 100, ch.sh + C.sh));
  if (C.speed) ch.speedT = C.speed;
  it.n--;
  if (ch.isPlayer) sfxUseEnd(it.kind);
  if (it.n <= 0){ ch.inv[ch.slot - 1] = null; refreshTool(ch); }
}
function startReload(ch){
  const it = ch.item; if (!it || it.t !== 'w') return;
  const W = WEAP[it.kind]; if (it.mag >= W.mag || ch.reloadT > 0) return;
  ch.reloadT = W.reload * (1 - 0.05 * it.rarity); ch.reloadTotal = ch.reloadT; ch.reloadStep = 0;
  if (ch.isPlayer && it.mag === 0) sNoise(2600, 4, 0.03, 0.2, 'bandpass');
}
function tickTimers(ch, dt){
  if (ch.fireCd > 0) ch.fireCd -= dt;
  if (ch.equipT > 0) ch.equipT -= dt;
  if (ch.swingAnim > 0) ch.swingAnim -= dt;
  if (ch.swingCd > 0) ch.swingCd -= dt;
  if (ch.speedT > 0) ch.speedT -= dt;
  ch.bloom = Math.max(0, ch.bloom - dt * 0.1);
  ch.recoil = Math.max(0, ch.recoil - dt * 1.4);
  if (ch.reloadT > 0){
    ch.reloadT -= dt;
    if (ch.isPlayer) reloadSfx(ch);
    if (ch.reloadT <= 0){ ch.reloadT = 0; const it = ch.item; if (it && it.t === 'w') it.mag = WEAP[it.kind].mag; }
  }
  if (ch.useT > 0){ ch.useT -= dt; if (ch.useT <= 0){ ch.useT = 0; finishUse(ch); } }
}
function autoMats(ch){
  for (const pk of pickups){
    if (!pk.alive || pk.item.t !== 'm') continue;
    if (Math.abs(pk.pos.x - ch.pos.x) < 1.6 && Math.abs(pk.pos.z - ch.pos.z) < 1.6 && Math.abs(pk.pos.y - ch.pos.y) < 2){ pickUp(ch, pk); if (ch.isPlayer) sfxPickup(pk.item); }
  }
}

/* =================== bus (airship) =================== */
const bus = { start: new V3(), end: new V3(), dir: new V3(1, 0, 0), pos: new V3(), len: 640, speed: 30, time: 0, done: true, mesh: null, prop: null };
(function makeBlimp(){
  const g = new THREE.Group();
  const env = new THREE.Mesh(new THREE.SphereGeometry(1, 22, 14), flat(0xf1ede2)); env.scale.set(16, 5.4, 5.4); g.add(env);
  const band = new THREE.Mesh(new THREE.CylinderGeometry(1.01, 1.01, 0.22, 22, 1, true), flat(0x2a9d8f)); band.rotation.z = PI / 2; band.scale.set(5.45, 16, 5.45); g.add(band);
  const nose = new THREE.Mesh(new THREE.SphereGeometry(1.3, 12, 8), flat(0xe76f51)); nose.position.x = 15.6; g.add(nose);
  const gond = new THREE.Mesh(new THREE.BoxGeometry(8, 2.3, 3.2), flat(0x30363f)); gond.position.y = -6.1; g.add(gond);
  const win = new THREE.Mesh(new THREE.BoxGeometry(6.6, 0.6, 3.25), flat(0xffd166)); win.position.y = -5.9; g.add(win);
  for (const s of [-1, 1]){ const strut = new THREE.Mesh(new THREE.BoxGeometry(0.3, 1.6, 0.3), flat(0x30363f)); strut.position.set(s * 2.8, -4.6, 0); g.add(strut); }
  const finG = new THREE.BoxGeometry(4, 0.3, 4.2), fin2 = new THREE.BoxGeometry(4, 4.2, 0.3), finM = flat(0x2a9d8f);
  const f1 = new THREE.Mesh(finG, finM); f1.position.set(-13.5, 0, 0); g.add(f1);
  const f2 = new THREE.Mesh(fin2, finM); f2.position.set(-13.5, 0, 0); g.add(f2);
  const prop = new THREE.Group(); prop.position.set(-16.6, 0, 0);
  for (let i = 0; i < 3; i++){ const b = new THREE.Mesh(new THREE.BoxGeometry(0.2, 3.2, 0.4), flat(0x30363f)); b.rotation.x = i * TAU / 3; prop.add(b); }
  g.add(prop);
  g.traverse(o => { if (o.isMesh) o.castShadow = true; });
  g.visible = false; scene.add(g);
  bus.mesh = g; bus.prop = prop;
})();
function setupBus(){
  const a = Math.random() * TAU, off = rand(-90, 90);
  const dx = Math.cos(a), dz = Math.sin(a), px = -dz, pz = dx;
  bus.start.set(-dx * 320 + px * off, 135, -dz * 320 + pz * off);
  bus.end.set(dx * 320 + px * off, 135, dz * 320 + pz * off);
  bus.dir.set(dx, 0, dz); bus.len = 640; bus.time = 0; bus.done = false; bus.pos.copy(bus.start);
  bus.mesh.visible = true; bus.mesh.rotation.y = Math.atan2(-dz, dx);
}
function updateBus(dt){
  if (!bus.mesh.visible) return;
  bus.time += dt;
  const d = bus.time * bus.speed;
  if (d >= bus.len) bus.done = true;
  bus.pos.copy(bus.start).addScaledVector(bus.dir, d);
  bus.mesh.position.copy(bus.pos);
  bus.prop.rotation.x += dt * 12;
  if (d > bus.len + 260) bus.mesh.visible = false;
}
function exitBus(ch){
  ch.mode = 'sky';
  ch.pos.set(bus.pos.x, bus.pos.y - 7, bus.pos.z);
  ch.vel.set(bus.dir.x * 12, -4, bus.dir.z * 12);
  ch.m.root.visible = true; ch.onGround = false;
  if (ch.isPlayer){ centerMsg('', '', 0); sfxJumpOut(); }
}

/* =================== vehicles =================== */
// Arcade driving: a heading + a scalar engine speed; the actual velocity chases the heading with tyre grip (less grip = drift).
// The body sits on the ground under its centre, tilts to the ground under its four corners, and keeps its vertical
// speed when the ground falls away, so ramps and hill crests launch it.
const VT = {
  quad:  { name: 'Квадроцикл', hp: 250, max: 27, accel: 15, rev: 8, turn: 2.5, hw: 0.68, hl: 1.15, h: 1.35, seat: [0, 0.98, 0.2], cam: 6.5, smash: 13, ram: 3.4, circles: [-0.55, 0.55], cr: 0.72, idle: 55, rpm: 5.2, boxTop: 0.75 },
  truck: { name: 'Пикап', hp: 520, max: 22, accel: 10, rev: 7, turn: 1.8, hw: 1.05, hl: 2.25, h: 2.25, seat: [-0.45, 1.12, -0.35], cam: 8.5, smash: 7, ram: 4.6, circles: [-1.45, 0, 1.45], cr: 1.08, idle: 38, rpm: 3.6, boxTop: 0.95 },
};
const QUAD_COLS = [0xe63946, 0x2a9d8f, 0xf4a261, 0x3a86ff, 0x8338ec];
const TRUCK_COLS = [0x2d6a4f, 0x6d597a, 0xb56576, 0x264653, 0xe9c46a, 0xd9d9d9];
const GLASS = new THREE.MeshLambertMaterial({ color: 0x9fd3ff, transparent: true, opacity: 0.45 });
const vehicles = [], vehSpots = [], _qv = [];
const vehGeo = { wheelQ: new THREE.CylinderGeometry(0.42, 0.42, 0.34, 12), wheelT: new THREE.CylinderGeometry(0.5, 0.5, 0.42, 14), rimQ: new THREE.CylinderGeometry(0.2, 0.2, 0.36, 8), rimT: new THREE.CylinderGeometry(0.24, 0.24, 0.44, 8) };
for (const k in vehGeo) vehGeo[k].rotateZ(PI / 2);
(function genVehSpots(){
  const blocked = (x, z) => insideHouse(x, z, 3) || Math.hypot(x, z) > edgeR(x, z) - 14 || trees.some(t => dxz(t.x, t.z, x, z) < 3.5) || rocks.some(r => dxz(r.x, r.z, x, z) < 4);
  for (const s of ROADS){
    const n = 1 + (R() < 0.5 ? 1 : 0), len = Math.hypot(s[2] - s[0], s[3] - s[1]), dx = (s[2] - s[0]) / len, dz = (s[3] - s[1]) / len;
    for (let i = 0; i < n; i++){
      const t = srand(0.2, 0.8), side = R() < 0.5 ? 1 : -1;
      const x = s[0] + (s[2] - s[0]) * t - dz * 4.2 * side, z = s[1] + (s[3] - s[1]) * t + dx * 4.2 * side;
      if (!blocked(x, z)) vehSpots.push({ x, z, yaw: Math.atan2(-dx, -dz) + (R() < 0.5 ? PI : 0) });
    }
  }
  for (const p of POIS){
    for (let k = 0; k < 12; k++){ const a = R() * TAU, d = p.r + srand(2, 8), x = p.x + Math.cos(a) * d, z = p.z + Math.sin(a) * d; if (!blocked(x, z)){ vehSpots.push({ x, z, yaw: R() * TAU }); break; } }
  }
})();
function vbox(parent, w, h, d, mat, x, y, z){ const m = new THREE.Mesh(new THREE.BoxGeometry(w, h, d), mat); m.position.set(x, y, z); m.castShadow = true; m.receiveShadow = true; parent.add(m); return m; }
function addWheels(root, geo, rim, xs, y, zs){
  const front = [], hubs = [];
  for (const z of zs) for (const x of xs){
    const piv = new THREE.Group(); piv.position.set(x, y, z); root.add(piv);
    const hub = new THREE.Group(); piv.add(hub);
    const w = new THREE.Mesh(geo, lam(0x1b1e23)); w.castShadow = true; hub.add(w);
    hub.add(new THREE.Mesh(rim, lam(0xb8c0ca)));
    hubs.push(hub); if (z < 0) front.push(piv);
  }
  return { front, hubs };
}
function makeQuadMesh(col){
  const root = new THREE.Group(); root.rotation.order = 'YXZ';
  const M = lam(col), dark = lam(0x23272e), metal = lam(0x9aa3ad);
  vbox(root, 0.95, 0.34, 1.6, M, 0, 0.62, 0);
  vbox(root, 1.3, 0.1, 0.62, M, 0, 0.86, -0.72); vbox(root, 1.3, 0.1, 0.62, M, 0, 0.86, 0.74);
  vbox(root, 0.5, 0.26, 0.5, M, 0, 0.9, -0.32);
  vbox(root, 0.44, 0.15, 0.78, dark, 0, 0.9, 0.2);
  vbox(root, 0.07, 0.42, 0.07, dark, 0, 1.02, -0.6); vbox(root, 0.82, 0.06, 0.06, dark, 0, 1.24, -0.58);
  vbox(root, 0.95, 0.05, 0.36, metal, 0, 0.97, 0.98); vbox(root, 0.95, 0.05, 0.3, metal, 0, 0.97, -1.0);
  vbox(root, 0.32, 0.14, 0.06, basic(0xfff1a8, 1), 0, 0.72, -0.83);
  const w = addWheels(root, vehGeo.wheelQ, vehGeo.rimQ, [-0.62, 0.62], 0.42, [-0.68, 0.7]);
  const seat = new THREE.Object3D(); seat.position.set(0, 0.98 - 0.86, 0.2); root.add(seat);
  scene.add(root);
  return { root, seat, front: w.front, hubs: w.hubs, wheelR: 0.42 };
}
function makeTruckMesh(col){
  const root = new THREE.Group(); root.rotation.order = 'YXZ';
  const M = lam(col), dark = lam(0x23272e);
  vbox(root, 2.0, 0.55, 4.3, M, 0, 0.88, 0);
  vbox(root, 1.9, 0.5, 1.7, M, 0, 1.4, -0.45);
  vbox(root, 1.84, 0.52, 1.5, GLASS, 0, 1.91, -0.42);
  vbox(root, 1.9, 0.1, 1.7, M, 0, 2.22, -0.45);
  vbox(root, 0.1, 0.42, 2.0, M, -0.95, 1.36, 1.1); vbox(root, 0.1, 0.42, 2.0, M, 0.95, 1.36, 1.1); vbox(root, 2.0, 0.42, 0.1, M, 0, 1.36, 2.1);
  vbox(root, 2.1, 0.22, 0.22, dark, 0, 0.66, -2.24); vbox(root, 2.1, 0.22, 0.22, dark, 0, 0.66, 2.24);
  for (const s of [-1, 1]){ vbox(root, 0.36, 0.16, 0.06, basic(0xfff1a8, 1), s * 0.62, 1.0, -2.17); vbox(root, 0.3, 0.14, 0.05, basic(0xff4d4d, 1), s * 0.7, 1.0, 2.17); }
  const w = addWheels(root, vehGeo.wheelT, vehGeo.rimT, [-1.0, 1.0], 0.5, [-1.45, 1.45]);
  const seat = new THREE.Object3D(); seat.position.set(-0.45, 1.12 - 0.86, -0.35); root.add(seat);
  scene.add(root);
  return { root, seat, front: w.front, hubs: w.hubs, wheelR: 0.5 };
}
function vehGround(v, x, z, maxY){
  let h = terrainH(x, z);
  const list = queryArea(x - 0.3, x + 0.3, z - 0.3, z + 0.3, _qv);
  for (let i = 0; i < list.length; i++){
    const c = list[i]; if (c === v.col) continue;
    if (c.ramp){ if (x >= c.minX - 0.1 && x <= c.maxX + 0.1 && z >= c.minZ - 0.1 && z <= c.maxZ + 0.1){ const rh = rampH(c, x, z); if (rh <= maxY && rh > h) h = rh; } continue; }
    if (c.maxY <= maxY && c.maxY > h && x > c.minX - 0.3 && x < c.maxX + 0.3 && z > c.minZ - 0.3 && z < c.maxZ + 0.3) h = c.maxY;
  }
  return h;
}
function vehHit(v, nx, nz, ox, oz){
  const T = v.T, fx = -Math.sin(v.yaw), fz = -Math.cos(v.yaw);
  for (const off of T.circles){
    const cx = nx + fx * off, cz = nz + fz * off, ocx = ox + fx * off, ocz = oz + fz * off;
    const list = queryArea(cx - T.cr, cx + T.cr, cz - T.cr, cz + T.cr, _qv);
    for (let i = 0; i < list.length; i++){
      const c = list[i];
      if (c === v.col || c.ramp) continue;
      if (c.maxY <= v.pos.y + 0.9 || c.minY >= v.pos.y + T.h) continue;
      if (!overlapsXZ(c, cx, cz, T.cr) || overlapsXZ(c, ocx, ocz, T.cr)) continue;
      return c;
    }
  }
  return null;
}
function updateVehCol(v){
  const c = v.col, T = v.T; removeCollider(c);
  const cs = Math.abs(Math.cos(v.yaw)), sn = Math.abs(Math.sin(v.yaw));
  const ex = cs * T.hw + sn * T.hl, ez = sn * T.hw + cs * T.hl;
  c.minX = v.pos.x - ex; c.maxX = v.pos.x + ex; c.minZ = v.pos.z - ez; c.maxZ = v.pos.z + ez; c.minY = v.pos.y + 0.25; c.maxY = v.pos.y + T.h * 0.8;
  addCollider(c);
}
function makeVehicle(type, x, z, yaw){
  const T = VT[type];
  const m = type === 'quad' ? makeQuadMesh(pick(QUAD_COLS)) : makeTruckMesh(pick(TRUCK_COLS));
  m.hb = new THREE.Mesh(headGeo, beamMat); m.hb.position.set(0, 0.95, -T.hl); m.hb.visible = false; m.root.add(m.hb);
  const v = { type, T, m, pos: new V3(x, 0, z), vel: new V3(), yaw, speed: 0, vy: 0, gvy: 0, steer: 0, pitch: 0, roll: 0, hp: T.hp, alive: true, driver: null, onGround: true,
    col: { kind: 'veh' }, fxT: 0, reserved: null, runCd: new Map(), crashCd: 0, wheelRot: 0, slip: 0, sleepT: 0, noiseT: 0, lastAtt: null };
  v.col.ref = v;
  v.pos.y = vehGround(v, x, z, 60);
  updateVehCol(v); placeVehMesh(v);
  if (vehHit(v, x, z, 1e6, 1e6)){ removeVehicle(v); return null; }
  vehicles.push(v);
  return v;
}
function removeVehicle(v){ removeCollider(v.col); scene.remove(v.m.root); }
function clearVehicles(){ for (const v of vehicles) removeVehicle(v); vehicles.length = 0; }
function spawnVehicles(){ clearVehicles(); const all = settings.noBuild && game.mode === 'br'; for (const s of vehSpots) if (all || Math.random() < 0.8) makeVehicle(Math.random() < 0.6 ? 'quad' : 'truck', s.x, s.z, s.yaw); }
function placeVehMesh(v){
  const m = v.m;
  m.root.position.copy(v.pos); m.root.rotation.set(v.pitch, v.yaw, v.roll);
  for (const h of m.hubs) h.rotation.x = -v.wheelRot;
  for (const f of m.front) f.rotation.y = v.steer * 0.5;
}
function nearestVehicle(ch, maxD){
  let best = null, bd = maxD;
  for (const v of vehicles){ if (!v.alive || v.driver) continue; if (Math.abs(v.pos.y - ch.pos.y) > 2.5) continue; const d = dxz(v.pos.x, v.pos.z, ch.pos.x, ch.pos.z) - v.T.hw; if (d < bd){ bd = d; best = v; } }
  return best;
}
function charFits(x, y, z){
  const list = queryArea(x - PR, x + PR, z - PR, z + PR, _qa);
  for (const c of list){ if (c.ramp) continue; if (c.maxY <= y + STEP_H || c.minY >= y + PH) continue; if (overlapsXZ(c, x, z, PR)) return false; }
  return true;
}
function enterVehicle(ch, v){
  if (!v || !v.alive || v.driver || !ch.alive) return false;
  v.driver = ch; ch.vehicle = v; ch.mode = 'drive'; v.reserved = null; v.sleepT = 0;
  ch.vel.set(0, 0, 0); ch.reloadT = 0; ch.useT = 0; ch.aiming = false;
  if (ch.isPlayer){ buildMode = false; showGhost(null); sfxDoor(true); }
  return true;
}
function exitVehicle(ch, eject){
  const v = ch.vehicle; if (!v) return;
  v.driver = null; ch.vehicle = null; ch.mode = 'walk'; ch.onGround = false; v.m.hb.visible = false;
  const T = v.T, fx = -Math.sin(v.yaw), fz = -Math.cos(v.yaw), rx = -fz, rz = fx;
  let px = v.pos.x, py = v.pos.y + T.h + 0.2, pz = v.pos.z;
  for (const [a, b] of [[-(T.hw + 0.9), 0], [T.hw + 0.9, 0], [0, T.hl + 1.1], [0, -(T.hl + 1.1)]]){
    const x = v.pos.x + rx * a + fx * b, z = v.pos.z + rz * a + fz * b, y = supportHeight(x, z, v.pos.y + 1.5);
    if (Math.abs(y - v.pos.y) < 2 && charFits(x, y, z)){ px = x; py = y; pz = z; break; }
  }
  ch.pos.set(px, py + 0.05, pz);
  ch.vel.set(v.vel.x * 0.5, eject ? 6 : 2, v.vel.z * 0.5);
  if (ch.isPlayer) sfxDoor(false);
}
function damageVehicle(v, amt, att){
  if (!v.alive || amt <= 0) return;
  if (netGuest() && !net.applying){ netEv('vh', [vehicles.indexOf(v), Math.round(amt)]); return; }   // the host keeps every car's health
  v.hp -= amt; if (att) v.lastAtt = att;
  if (v.hp <= 0) explodeVehicle(v, att || v.lastAtt);
}
function explodeVehicle(v, att){
  if (net.on && !net.applying) netEv('vb', [vehicles.indexOf(v)]);
  const visual = net.on && net.applying;   // the host's blast already hurt whoever stood there
  v.alive = false; removeVehicle(v);
  const p = v.pos;
  burst(p.x, p.y + 1, p.z, 0xff8a2a, 40, 9, 0.35, 0.9, 6);
  burst(p.x, p.y + 1, p.z, 0xffe28a, 20, 6, 0.25, 0.6, 4);
  burst(p.x, p.y + 1.5, p.z, 0x3a3a3a, 30, 4, 0.55, 1.6, -2);
  burst(p.x, p.y + 0.5, p.z, 0x2b2f36, 14, 7, 0.3, 1.0, 14);
  sfxExplosion(p.x, p.y + 1, p.z);
  lightFlash(p.x, p.y + 1.5, p.z, 7, 30, 0.45);
  if (v.driver){ const d = v.driver; if (!d.isRemote && !d.netPuppet) exitVehicle(d, true); else { v.driver = null; d.vehicle = null; v.netDriven = false; } }
  if (visual) return;
  for (const ch of CHARS){
    if (!ch.alive || ch.mode === 'bus') continue;
    const d = ch.pos.distanceTo(p);
    if (d < 7) damage(ch, Math.round(80 * (1 - d / 7)), att && att !== ch && att.alive !== undefined ? att : null, 'Взрыв', false, false);
  }
  for (const piece of [...builds.values()]) if (piece.mesh.position.distanceTo(p) < 5) damageBuild(piece, 120);
  emitNoise(p.x, p.z, 120, att);
}
function updateVehicle(v, dt){
  if (!v.alive) return;
  const T = v.T, d = v.driver;
  if (!d && v.onGround && Math.abs(v.speed) < 0.05 && v.vel.lengthSq() < 0.01){
    v.speed = 0; v.vel.set(0, 0, 0);
    v.sleepT -= dt;
    if (v.sleepT <= 0){ v.sleepT = 0.5; if (vehGround(v, v.pos.x, v.pos.z, v.pos.y + 0.9) < v.pos.y - 0.3) v.onGround = false; }
    vehSmoke(v, dt);
    return;
  }
  let thr = 0, st = 0, hand = !d;
  if (d){
    if (d.isPlayer){ if (game.state === 'play' && !game.paused){ const ax = inputAxes(); thr = ax.f; st = -ax.s; hand = !!keys.Space; } }
    else { thr = d.drvThr || 0; st = d.drvSteer || 0; }
  }
  if (v.crashCd > 0) v.crashCd -= dt;
  if (v.onGround){
    if (thr > 0) v.speed += (v.speed < -0.5 ? T.accel * 2.5 : T.accel * (1 - 0.6 * Math.max(0, v.speed) / T.max)) * thr * dt;
    else if (thr < 0) v.speed += (v.speed > 0.5 ? -T.accel * 2.5 : -T.accel * 0.6) * -thr * dt;
    else v.speed -= Math.sign(v.speed) * Math.min(Math.abs(v.speed), 3.5 * dt);
    if (hand) v.speed -= Math.sign(v.speed) * Math.min(Math.abs(v.speed), 9 * dt);
    v.speed -= Math.sin(v.pitch) * 9 * dt;
    v.speed = clamp(v.speed, -T.rev, T.max);
    v.steer = lerp(v.steer, st, 1 - Math.exp(-7 * dt));
    const sp = Math.abs(v.speed), turnK = clamp(sp / 5, 0, 1) * (1 - 0.4 * clamp((sp - 10) / 15, 0, 1));
    v.yaw += v.steer * T.turn * turnK * (v.speed < 0 ? -1 : 1) * dt * (hand && sp > 6 ? 1.5 : 1);
  }
  const fx = -Math.sin(v.yaw), fz = -Math.cos(v.yaw);
  const kk = 1 - Math.exp(-(v.onGround ? (hand ? 2.2 : 8) : 0.2) * dt);
  v.vel.x += (fx * v.speed - v.vel.x) * kk; v.vel.z += (fz * v.speed - v.vel.z) * kk;
  v.slip = v.onGround ? Math.abs(v.vel.x * -fz + v.vel.z * fx) : 0;
  // horizontal move with collisions
  const ox = v.pos.x, oz = v.pos.z;
  let nx = ox + v.vel.x * dt, nz = oz + v.vel.z * dt;
  let c = vehHit(v, nx, nz, ox, oz);
  if (c && c.kind === 'build' && Math.abs(v.speed) > T.smash){ destroyBuild(c.ref); v.speed *= 0.8; c = vehHit(v, nx, nz, ox, oz); }
  if (c){
    const impact = Math.max(Math.abs(v.speed), Math.hypot(v.vel.x, v.vel.z));
    if (!vehHit(v, nx, oz, ox, oz)){ nz = oz; v.vel.z *= 0.3; v.speed *= 0.7; }
    else if (!vehHit(v, ox, nz, ox, oz)){ nx = ox; v.vel.x *= 0.3; v.speed *= 0.7; }
    else { nx = ox; nz = oz; v.speed *= -0.25; v.vel.multiplyScalar(-0.2); }
    if (impact > 7 && v.crashCd <= 0){
      v.crashCd = 0.5;
      sfxCrash(v.pos.x, v.pos.y + 1, v.pos.z, impact, d && d.isPlayer);
      damageVehicle(v, impact * 2.5, null);
      if (c.kind === 'veh') damageVehicle(c.ref, impact * 2, d);
      if (d && d.alive && impact > 15) damage(d, Math.round((impact - 15) * 2), null, 'Авария', false, false);
      if (!v.alive) return;
    }
  }
  const r = Math.hypot(nx, nz), lim = edgeR(nx, nz) + 4;
  if (r > lim && !inOpenZone(nx, nz)){ nx *= lim / r; nz *= lim / r; v.speed *= 0.5; }
  v.pos.x = nx; v.pos.z = nz;
  // vertical: stick to the ground, launch off ramps and crests
  const prevY = v.pos.y;
  if (v.onGround){
    const gy = vehGround(v, v.pos.x, v.pos.z, prevY + 0.9);
    const rise = (gy - prevY) / dt;
    if (gy < prevY - 0.6 || (v.gvy > 5 && rise < -1)){ v.onGround = false; v.vy = Math.max(0, v.gvy) * 0.85; }
    else { v.gvy = lerp(v.gvy, clamp(rise, -30, 25), 0.3); v.pos.y = gy; v.vy = 0; }
  }
  if (!v.onGround){
    v.vy -= GRAV * dt;
    let ny = prevY + v.vy * dt;
    const gy = vehGround(v, v.pos.x, v.pos.z, prevY + 0.9);
    if (ny <= gy){
      const fall = -v.vy;
      if (fall > 6) sfxLandVeh(v.pos.x, gy, v.pos.z, fall, d && d.isPlayer);
      if (fall > 15) damageVehicle(v, (fall - 15) * 8, null);
      if (!v.alive) return;
      ny = gy; v.onGround = true; v.vy = 0; v.gvy = 0;
    }
    v.pos.y = ny;
  }
  // tilt to the ground under the corners
  const rx = -fz, rz = fx, hl = T.hl * 0.8, hw = T.hw, yMax = v.pos.y + 1.2;
  let tp, tr;
  if (v.onGround){
    const hf = vehGround(v, v.pos.x + fx * hl, v.pos.z + fz * hl, yMax), hb = vehGround(v, v.pos.x - fx * hl, v.pos.z - fz * hl, yMax);
    const hr = vehGround(v, v.pos.x + rx * hw, v.pos.z + rz * hw, yMax), hL = vehGround(v, v.pos.x - rx * hw, v.pos.z - rz * hw, yMax);
    tp = clamp(Math.atan2(hf - hb, 2 * hl), -0.7, 0.7); tr = clamp(Math.atan2(hr - hL, 2 * hw), -0.5, 0.5);
  } else { tp = v.pitch - dt * 0.25; tr = v.roll * 0.98; }
  const tk = 1 - Math.exp(-10 * dt);
  v.pitch = lerp(v.pitch, clamp(tp, -0.8, 0.8), tk); v.roll = lerp(v.roll, tr, tk);
  v.wheelRot += v.speed * dt / v.m.wheelR;
  // run people over
  if (Math.abs(v.speed) > 5){
    for (const ch of CHARS){
      if (!ch.alive || ch === d || ch.mode === 'bus' || ch.mode === 'drive') continue;
      const qx = ch.pos.x - v.pos.x, qz = ch.pos.z - v.pos.z;
      if (qx * qx + qz * qz > (T.hl + 1.5) * (T.hl + 1.5)) continue;
      if (ch.pos.y > v.pos.y + T.h || ch.pos.y + 1.8 < v.pos.y) continue;
      const lz = qx * fx + qz * fz, lx = qx * rx + qz * rz;
      if (Math.abs(lx) > T.hw + 0.45 || Math.abs(lz) > T.hl + 0.45) continue;
      if (game.time < (v.runCd.get(ch) || 0)) continue;
      v.runCd.set(ch, game.time + 0.7);
      const side = lx >= 0 ? 1 : -1;
      ch.vel.set(v.vel.x * 0.9 + rx * 4 * side, 6, v.vel.z * 0.9 + rz * 4 * side); ch.onGround = false;
      v.speed *= 0.85;
      sfxRunOver(ch.pos.x, ch.pos.y + 1, ch.pos.z);
      damage(ch, Math.round(Math.abs(v.speed) * T.ram), d, T.name, false, false);
    }
  }
  updateVehCol(v); placeVehMesh(v);
  v.m.hb.visible = !!d && skyNow.night > 0.4;
  if (d){
    v.m.seat.getWorldPosition(d.pos); d.vel.copy(v.vel);
    if (!d.isPlayer) d.yaw = v.yaw;
    v.noiseT -= dt; if (v.noiseT <= 0 && Math.abs(v.speed) > 3){ v.noiseT = 0.6; emitNoise(v.pos.x, v.pos.z, 45, d); }
  }
  vehSmoke(v, dt);
}
function vehSmoke(v, dt){
  const f = v.hp / v.T.hp; if (f > 0.4) return;
  v.fxT -= dt; if (v.fxT > 0) return;
  v.fxT = f < 0.2 ? 0.08 : 0.18;
  const fx = -Math.sin(v.yaw), fz = -Math.cos(v.yaw);
  const x = v.pos.x + fx * v.T.hl * 0.6, y = v.pos.y + v.T.h * 0.7, z = v.pos.z + fz * v.T.hl * 0.6;
  burst(x, y, z, 0x4a4a4a, 2, 1, 0.35, 1.2, -2.5);
  if (f < 0.2) burst(x, y, z, 0xff7a2a, 2, 1.5, 0.2, 0.4, -3);
}
const _vb = { minX: 0, maxX: 0, minY: 0, maxY: 0, minZ: 0, maxZ: 0 };
function rayVeh(ox, oy, oz, dx, dy, dz, v, maxT){
  const c = Math.cos(v.yaw), s = Math.sin(v.yaw);
  const rx = ox - v.pos.x, rz = oz - v.pos.z;
  _vb.minX = -v.T.hw; _vb.maxX = v.T.hw; _vb.minZ = -v.T.hl; _vb.maxZ = v.T.hl; _vb.minY = v.pos.y + 0.25; _vb.maxY = v.pos.y + v.T.h * v.T.boxTop;
  return rayAABB(rx * c - rz * s, oy, rx * s + rz * c, dx * c - dz * s, dy, dx * s + dz * c, _vb, maxT);
}

/* =================== projectiles, explosions, smoke, hook, crates, airdrops =================== */
const PROJ = { rocket: { speed: 55, grav: 0 }, bolt: { speed: 75, grav: 6 }, grenade: { speed: 22, grav: 20 }, smoke: { speed: 20, grav: 20 },
  jump: { speed: 15, grav: 22 }, dome: { speed: 15, grav: 22 }, decoy: { speed: 15, grav: 22 }, sensor: { speed: 22, grav: 20 } };
const projs = [], smokes = [], crates = [], drops = [];
const projGeo = { rocket: new THREE.CylinderGeometry(0.09, 0.09, 0.7, 8), tip: new THREE.ConeGeometry(0.09, 0.2, 8), bolt: new THREE.BoxGeometry(0.04, 0.04, 0.75), fletch: new THREE.BoxGeometry(0.14, 0.02, 0.12), puff: new THREE.IcosahedronGeometry(1, 1), flame: new THREE.OctahedronGeometry(0.16, 0) };
projGeo.rocket.rotateX(PI / 2); projGeo.tip.rotateX(PI / 2);
function makeProjMesh(kind){
  const g = new THREE.Group();
  if (kind === 'rocket'){
    g.add(new THREE.Mesh(projGeo.rocket, lam(0x5d6b4a)));
    const tip = new THREE.Mesh(projGeo.tip, lam(0xc0392b)); tip.position.z = 0.45; g.add(tip);
    const fl = new THREE.Mesh(projGeo.flame, basic(0xffb347, 0.95, true)); fl.position.z = -0.45; g.add(fl);
  } else if (kind === 'bolt'){
    g.add(new THREE.Mesh(projGeo.bolt, lam(0x3b2a1a)));
    const f = new THREE.Mesh(projGeo.fletch, lam(0xd9d2c3)); f.position.z = -0.3; g.add(f);
  } else if (kind === 'grenade') g.add(new THREE.Mesh(pkGeo.nade, lam(0x4f6b3a)));
  else if (GADGETS[kind]) g.add(gadgetMini(kind, 0.55));
  else g.add(new THREE.Mesh(pkGeo.smokeCan, lam(0x8b939c)));
  g.traverse(o => { if (o.isMesh) o.castShadow = true; });
  scene.add(g);
  return g;
}
function launchProj(kind, x, y, z, vx, vy, vz, owner, rf){
  const p = { kind, pos: new V3(x, y, z), vel: new V3(vx, vy, vz), owner, rf: rf || 1, life: 0, mesh: makeProjMesh(kind), fuse: kind === 'grenade' ? 2.4 : 0, rest: false, stuck: 0, beepT: 0.3, trailT: 0, dead: false };
  p.mesh.position.copy(p.pos);
  projs.push(p);
  // online: the thrower's game does the damage; the friend's game flies a harmless copy
  if (net.on){ if (net.applying) p.netVisual = true; else if (owner && netAuth(owner)) netEv('j', [kind, r3(x), r3(y), r3(z), r3(vx), r3(vy), r3(vz), cid(owner), rf || 1]); }
  return p;
}
function removeProj(p){ p.dead = true; scene.remove(p.mesh); }
const _pn = new V3(), _tv = new V3(), _ao = new V3(), _av = new V3();
function surfaceNormal(h, x, y, z, dx, dy, dz, out){
  if (h.dome){ const d = h.dome; out.set(x - d.x, y - d.y, z - d.z).normalize(); if (out.x * dx + out.y * dy + out.z * dz > 0) out.negate(); domeHit(d, x, y, z); return out; }
  if (h.terrain){ const e = 0.6; return out.set(terrainH(x - e, z) - terrainH(x + e, z), 2 * e, terrainH(x, z - e) - terrainH(x, z + e)).normalize(); }
  const c = h.c;
  if (c && c.ramp) return out.set(-c.ux, 1, -c.uz).normalize();
  if (c){
    const d = [Math.abs(x - c.minX), Math.abs(x - c.maxX), Math.abs(y - c.minY), Math.abs(y - c.maxY), Math.abs(z - c.minZ), Math.abs(z - c.maxZ)];
    let k = 0; for (let i = 1; i < 6; i++) if (d[i] < d[k]) k = i;
    return out.set(k === 0 ? -1 : k === 1 ? 1 : 0, k === 2 ? -1 : k === 3 ? 1 : 0, k === 4 ? -1 : k === 5 ? 1 : 0);
  }
  return out.set(-dx, -dy, -dz);
}
function projHit(p, h, x, y, z, dx, dy, dz){
  if (p.kind === 'rocket'){ explodeAt(x - dx * 0.3, y - dy * 0.3, z - dz * 0.3, p.owner, { r: 6, dmg: 105 * p.rf, build: 300, veh: 230, name: 'Ракетница', self: 0.35, visual: p.netVisual }); removeProj(p); return; }
  if (p.kind === 'bolt'){
    if (h.ch){ if (!p.netVisual) damage(h.ch, Math.round(WEAP.crossbow.dmg * p.rf * (h.head ? 2 : 1)), p.owner, 'Арбалет', h.head, false); burst(x, y, z, 0xff5a5a, 4, 3, 0.09, 0.35); sfxThunk(x, y, z); removeProj(p); return; }
    if (h.veh){ if (!p.netVisual) damageVehicle(h.veh, 55 * p.rf, p.owner); sfxThunk(x, y, z); removeProj(p); return; }
    if (h.c && h.c.kind === 'build' && !p.netVisual) damageBuild(h.c.ref, 45);
    p.pos.set(x - dx * 0.25, y - dy * 0.25, z - dz * 0.25); p.mesh.position.copy(p.pos);
    _tv.copy(p.pos).add(_pn.set(dx, dy, dz)); p.mesh.lookAt(_tv);
    p.stuck = 6; burst(x, y, z, 0xcdbb9a, 4, 2, 0.06, 0.3); sfxThunk(x, y, z);
    return;
  }
  // grenades and smoke cans bounce off whatever they hit
  const n = surfaceNormal(h, x, y, z, dx, dy, dz, _pn);
  const vn = p.vel.dot(n);
  p.vel.addScaledVector(n, -1.55 * vn).multiplyScalar(0.55);
  p.pos.set(x + n.x * 0.14, y + n.y * 0.14, z + n.z * 0.14);
  const sp = p.vel.length();
  if (sp > 3){ const o = srcOpts(x, y, z, 35, false); if (o) sTone(1700 + Math.random() * 500, 1500, 0.05, 0.14 * SP.vol, 'triangle', o); }
  if (sp < 1.6 && n.y > 0.5){ p.rest = true; p.vel.set(0, 0, 0); }
}
function updateProjs(dt){
  for (let i = projs.length - 1; i >= 0; i--){
    const p = projs[i];
    if (p.dead){ projs.splice(i, 1); continue; }
    p.life += dt;
    if (p.stuck > 0){ p.stuck -= dt; if (p.stuck <= 0) removeProj(p); continue; }
    if (p.kind === 'grenade'){
      p.beepT -= dt;
      if (p.beepT <= 0){ p.beepT = p.fuse - p.life > 1 ? 0.5 : 0.16; const o = srcOpts(p.pos.x, p.pos.y, p.pos.z, 30, false); if (o) sTone(2300, 2300, 0.035, 0.12 * SP.vol, 'square', withO(o, { lp: 4000 })); }
      if (p.life >= p.fuse){ explodeAt(p.pos.x, p.pos.y + 0.2, p.pos.z, p.owner, { r: 6, dmg: 95, build: 220, veh: 160, name: 'Граната', self: 0.6, visual: p.netVisual }); removeProj(p); continue; }
    }
    if (p.kind === 'smoke' && (p.life >= 1.5 || (p.rest && p.life > 0.6))){ createSmoke(p.pos.x, p.pos.y, p.pos.z); removeProj(p); continue; }
    if (GADGETS[p.kind] && ((p.rest && p.life > 0.3) || p.life >= 2.4)){ deployGadget(p.kind, p.pos.x, p.pos.y, p.pos.z, p.owner); removeProj(p); continue; }
    if (p.life > 10){ removeProj(p); continue; }
    if (!p.rest){
      p.vel.y -= PROJ[p.kind].grav * dt;
      const mx = p.vel.x * dt, my = p.vel.y * dt, mz = p.vel.z * dt, len = Math.hypot(mx, my, mz);
      if (len > 1e-5){
        const dx = mx / len, dy = my / len, dz = mz / len, sx = p.pos.x, sy = p.pos.y, sz = p.pos.z;
        const h = traceShot(sx, sy, sz, dx, dy, dz, len + 0.05, p.life < 0.15 ? p.owner : null);
        if (h.t < len + 0.05){ projHit(p, h, sx + dx * h.t, sy + dy * h.t, sz + dz * h.t, dx, dy, dz); if (p.dead || p.stuck > 0) continue; }
        else p.pos.set(sx + mx, sy + my, sz + mz);
      }
    }
    p.mesh.position.copy(p.pos);
    if (p.kind === 'rocket' || p.kind === 'bolt'){ _tv.copy(p.pos).add(p.vel); p.mesh.lookAt(_tv); }
    else if (!p.rest){ p.mesh.rotation.x += dt * 8; p.mesh.rotation.z += dt * 5; }
    if (p.kind === 'rocket'){ p.trailT -= dt; if (p.trailT <= 0){ p.trailT = 0.02; burst(p.pos.x - p.vel.x * 0.012, p.pos.y - p.vel.y * 0.012, p.pos.z - p.vel.z * 0.012, 0xa0a0a0, 1, 0.6, 0.28, 0.9, -1); } }
  }
}
function clearProjs(){ for (const p of projs) scene.remove(p.mesh); projs.length = 0; for (const s of smokes){ for (const m of s.puffs) scene.remove(m); s.mat.dispose(); } smokes.length = 0; }
// ---- explosions
const flashBalls = [];
for (let i = 0; i < 6; i++){ const m = new THREE.Mesh(new THREE.SphereGeometry(1, 14, 10), new THREE.MeshBasicMaterial({ color: 0xffb347, transparent: true, opacity: 0, depthWrite: false, blending: THREE.AdditiveBlending })); m.visible = false; scene.add(m); flashBalls.push({ m, t: 0, r: 1 }); }
let fbI = 0;
function flashBall(x, y, z, r){ const f = flashBalls[fbI++ % flashBalls.length]; f.m.position.set(x, y, z); f.t = 0.35; f.r = r; f.m.visible = true; }
function updateFlashBalls(dt){ for (const f of flashBalls){ if (f.t > 0){ f.t -= dt; const k = 1 - Math.max(0, f.t) / 0.35; f.m.scale.setScalar(f.r * (0.3 + 0.7 * k)); f.m.material.opacity = 0.8 * (1 - k); if (f.t <= 0) f.m.visible = false; } } }
const _ep = new V3();
function explodeAt(x, y, z, att, o){
  recBoom(x, y, z);
  const R = o.r || 6;
  burst(x, y, z, 0xff8a2a, 36, 9, 0.35, 0.8, 6); burst(x, y, z, 0xffe28a, 18, 6, 0.25, 0.5, 4);
  burst(x, y + 0.5, z, 0x3a3a3a, 26, 4, 0.55, 1.5, -2); burst(x, y, z, 0x2b2f36, 12, 7, 0.25, 0.9, 14);
  flashBall(x, y, z, R * 0.7);
  lightFlash(x, y + 1, z, 7, 30, 0.45);
  sfxExplosion(x, y, z);
  const attacker = att && att.alive !== undefined ? att : null;
  if (o.visual){ emitNoise(x, z, 130, attacker); return; }   // the friend's own game already did the damage
  for (const ch of CHARS){
    if (!ch.alive || ch.mode === 'bus') continue;
    const dx = ch.pos.x - x, dy = ch.pos.y + 1 - y, dz = ch.pos.z - z, d = Math.sqrt(dx * dx + dy * dy + dz * dz);
    if (d >= R) continue;
    if (gadgets.domes.length && domeBetween(x, y, z, ch.pos.x, ch.pos.y + 1, ch.pos.z)) continue;   // a dome shields from blasts too
    const k = 1 - d / R;
    if (ch.mode !== 'drive'){ const l = Math.hypot(dx, dz) || 1; ch.vel.x += dx / l * 10 * k; ch.vel.z += dz / l * 10 * k; ch.vel.y = Math.max(ch.vel.y, 9 * k + 2); ch.onGround = false; ch.grap = null; }
    const dmg = Math.round(o.dmg * k * (ch === attacker ? (o.self === undefined ? 0.3 : o.self) : 1));
    if (dmg > 0) damage(ch, dmg, ch === attacker ? null : attacker, o.name, false, false);
  }
  _ep.set(x, y, z);
  if (o.build) for (const piece of [...builds.values()]){ const d = piece.mesh.position.distanceTo(_ep); if (d < R * 0.85) damageBuild(piece, o.build * (1 - d / (R * 0.85)) + 30); }
  if (o.veh) for (const v of vehicles){ if (!v.alive) continue; const d = v.pos.distanceTo(_ep); if (d < R) damageVehicle(v, o.veh * (1 - d / R), attacker); }
  emitNoise(x, z, 130, attacker);
}
// ---- smoke: a cloud that blocks bots' line of sight (and yours, visually)
function createSmoke(x, y, z){
  const mat = new THREE.MeshLambertMaterial({ color: 0xd3d7dd, transparent: true, opacity: 0, depthWrite: false });
  const s = { x, y: y + 1.2, z, r: 0.5, t: 0, life: 15, mat, puffs: [] };
  for (let i = 0; i < 24; i++){
    const m = new THREE.Mesh(projGeo.puff, mat);
    const a = Math.random() * TAU, u = Math.random() * 2 - 1, q = Math.sqrt(1 - u * u), rr = Math.cbrt(Math.random());
    m.userData.o = new V3(Math.cos(a) * q * rr, u * rr * 0.5 + 0.2, Math.sin(a) * q * rr); m.userData.s = rand(0.35, 0.6); m.userData.spin = rand(-0.3, 0.3);
    scene.add(m); s.puffs.push(m);
  }
  smokes.push(s);
  const o = srcOpts(x, y, z, 50, false); if (o) sNoise(3500, 0.6, 3, 0.12 * SP.vol, 'highpass', withO(o, { attack: 0.1 }));
}
function updateSmokes(dt){
  for (let i = smokes.length - 1; i >= 0; i--){
    const s = smokes[i]; s.t += dt;
    s.r = Math.min(7.5, 0.5 + s.t * 4);
    s.mat.opacity = 0.88 * Math.min(1, s.t / 0.6) * clamp((s.life - s.t) / 3, 0, 1);
    for (const m of s.puffs){ const u = m.userData; m.position.set(s.x + u.o.x * s.r, s.y + u.o.y * s.r + s.t * 0.05, s.z + u.o.z * s.r); m.scale.setScalar(u.s * s.r); m.rotation.y += u.spin * dt; }
    if (s.t >= s.life){ for (const m of s.puffs) scene.remove(m); s.mat.dispose(); smokes.splice(i, 1); }
  }
}
function smokeBlocks(ax, ay, az, bx, by, bz){
  for (const s of smokes){
    if (s.r < 2 || s.t > s.life - 1.5) continue;
    const dx = bx - ax, dy = by - ay, dz = bz - az, l2 = dx * dx + dy * dy + dz * dz;
    const t = clamp(l2 ? ((s.x - ax) * dx + (s.y - ay) * dy + (s.z - az) * dz) / l2 : 0, 0, 1);
    const px = ax + dx * t - s.x, py = ay + dy * t - s.y, pz = az + dz * t - s.z;
    if (px * px + py * py + pz * pz < s.r * s.r * 0.75) return true;
  }
  return false;
}
// ---- throwing
function throwOrigin(ch, out){ return out.set(ch.pos.x + Math.cos(ch.yaw) * 0.35, ch.pos.y + 1.6, ch.pos.z - Math.sin(ch.yaw) * 0.35); }
function throwVel(ch, kind, dir, out){ const s = PROJ[kind].speed; return out.set(dir.x * s, dir.y * s + 2.5, dir.z * s); }
function throwItem(ch, it, ox, oy, oz, vx, vy, vz){
  launchProj(it.kind, ox, oy, oz, vx, vy, vz, ch, 1);
  it.n--;
  if (it.n <= 0){ const i = ch.inv.indexOf(it); if (i >= 0) ch.inv[i] = null; refreshTool(ch); }
  const o = srcOpts(ox, oy, oz, 40, ch.isPlayer); if (o){ sNoise(900, 0.8, 0.18, 0.18 * SP.vol, 'bandpass', withO(o, { sweep: 400 })); if (it.kind === 'grenade') sTone(2600, 2400, 0.03, 0.1 * SP.vol, 'square', withO(o, { lp: 5000 })); }
}
// bots: launch speed that lands on (tx, ty, tz) on the low arc, or null if out of reach
function ballistic(ch, tx, ty, tz, kind){
  throwOrigin(ch, _ao);
  const v = PROJ[kind].speed, g = PROJ[kind].grav;
  const dx = tx - _ao.x, dz = tz - _ao.z, d = Math.hypot(dx, dz), h = ty - _ao.y;
  if (d < 1) return null;
  const disc = v * v * v * v - g * (g * d * d + 2 * h * v * v);
  if (disc < 0) return null;
  const th = Math.atan((v * v - Math.sqrt(disc)) / (g * d));
  return _av.set(dx / d * v * Math.cos(th), v * Math.sin(th), dz / d * v * Math.cos(th));
}
// arc preview while holding a throwable
const ARC_N = 48;
const arcGeo = new THREE.BufferGeometry(); arcGeo.setAttribute('position', new THREE.BufferAttribute(new Float32Array(ARC_N * 3), 3));
const arcLine = new THREE.Line(arcGeo, new THREE.LineBasicMaterial({ color: 0xffffff, transparent: true, opacity: 0.8 }));
arcLine.frustumCulled = false; arcLine.visible = false; scene.add(arcLine);
const arcRing = new THREE.Mesh(pkGeo.ring, basic(0xffffff, 0.6, true)); arcRing.visible = false; scene.add(arcRing);
const _a1 = new V3(), _a2 = new V3();
function showArc(kind){
  if (!kind || !player){ arcLine.visible = false; arcRing.visible = false; return; }
  const pos = arcGeo.attributes.position.array, g = PROJ[kind].grav;
  throwOrigin(player, _a1); throwVel(player, kind, camDir, _a2);
  let x = _a1.x, y = _a1.y, z = _a1.z, vx = _a2.x, vy = _a2.y, vz = _a2.z, n = 0, hit = false;
  for (let i = 0; i < ARC_N; i++){
    pos[n * 3] = x; pos[n * 3 + 1] = y; pos[n * 3 + 2] = z; n++;
    if (hit) break;
    const st = 0.05; let nx = x + vx * st, ny = y + vy * st, nz = z + vz * st; vy -= g * st;
    const dx = nx - x, dy = ny - y, dz = nz - z, l = Math.hypot(dx, dy, dz);
    if (l > 1e-5){
      const ux = dx / l, uy = dy / l, uz = dz / l;
      let t = rayWorld(x, y, z, ux, uy, uz, l).t; const tt = rayTerrain(x, y, z, ux, uy, uz, t, 0.5); if (tt < t) t = tt;
      if (t < l){ nx = x + ux * t; ny = y + uy * t; nz = z + uz * t; hit = true; }
    }
    x = nx; y = ny; z = nz;
  }
  arcGeo.setDrawRange(0, n); arcGeo.attributes.position.needsUpdate = true; arcLine.visible = true;
  arcRing.position.set(x, y + 0.05, z); arcRing.visible = hit;
}
// ---- gadgets: thrown like grenades, they come to rest and switch on
//   jump   — a launch pad: step on it to fly up, then the glider opens;
//   dome   — a see-through bubble for 8 s that no bullet, bolt or blast crosses, either way;
//   decoy  — a running copy of the thrower that makes noise and draws enemy fire;
//   sensor — for 10 s marks every opponent within 45 m on the map and with a red diamond overhead.
const gadgets = { pads: [], domes: [], decoys: [], sensors: [], marks: [] };
const gGeo = { pad: new THREE.CylinderGeometry(0.95, 1.05, 0.22, 18), padTop: new THREE.CylinderGeometry(0.8, 0.8, 0.06, 18), dome: new THREE.SphereGeometry(1, 28, 16), core: new THREE.OctahedronGeometry(0.22, 0), pole: new THREE.CylinderGeometry(0.05, 0.07, 1.1, 6), lamp: new THREE.SphereGeometry(0.12, 10, 8), mark: new THREE.OctahedronGeometry(0.3, 0) };
const gMat = { mini: new THREE.MeshLambertMaterial({ color: 0x7fe0ff, emissive: 0x1a5a88, transparent: true, opacity: 0.85 }), mark: new THREE.MeshBasicMaterial({ color: 0xff3b3b, depthTest: false, transparent: true, opacity: 0.9 }) };
function gadgetMini(kind, s){
  const g = new THREE.Group();
  if (kind === 'jump'){ const a = new THREE.Mesh(gGeo.pad, lam(0x2e7d32)); a.scale.setScalar(0.45 * s); g.add(a); const b = new THREE.Mesh(gGeo.padTop, lam(0x7cff6b)); b.scale.setScalar(0.45 * s); b.position.y = 0.07 * s; g.add(b); }
  else if (kind === 'dome'){ const a = new THREE.Mesh(gGeo.dome, gMat.mini); a.scale.setScalar(0.28 * s); g.add(a); const b = new THREE.Mesh(gGeo.padTop, lam(0x2b3440)); b.scale.setScalar(0.4 * s); b.position.y = -0.24 * s; g.add(b); }
  else if (kind === 'decoy'){ const a = new THREE.Mesh(pkGeo.med, lam(0xff7a1a)); a.scale.setScalar(0.8 * s); g.add(a); const e = new THREE.Mesh(gGeo.core, lam(0x16c6b4)); e.scale.setScalar(0.5 * s); e.position.y = 0.26 * s; g.add(e); }
  else { const a = new THREE.Mesh(gGeo.pole, lam(0x3a4350)); a.scale.setScalar(s * 0.6); g.add(a); const l = new THREE.Mesh(gGeo.lamp, basic(0xff3b3b, 1)); l.position.y = 0.36 * s; l.scale.setScalar(s); g.add(l); }
  g.traverse(o => { if (o.isMesh) o.castShadow = true; });
  return g;
}
function gTone(x, y, z, f0, f1, len, mine){ const o = srcOpts(x, y, z, 45, mine); if (o) sTone(f0, f1, len, 0.14 * SP.vol, 'triangle', withO(o, { rev: 0.3 })); }
function deployGadget(kind, x, y, z, owner){
  const mine = owner === player;
  if (kind === 'jump'){
    const g = new THREE.Group(); g.position.set(x, y, z);
    const a = new THREE.Mesh(gGeo.pad, lam(0x2e7d32)); a.position.y = 0.11; a.castShadow = a.receiveShadow = true; g.add(a);
    const b = new THREE.Mesh(gGeo.padTop, lam(0x7cff6b)); b.position.y = 0.25; g.add(b);
    scene.add(g); gadgets.pads.push({ x, y, z, g, top: b, t: 25, cd: new Map(), bounce: 0 });
    gTone(x, y, z, 300, 700, 0.25, mine);
  } else if (kind === 'dome'){
    const R = 3.4, mat = new THREE.MeshPhongMaterial({ color: 0x7fe0ff, emissive: 0x1a6a99, specular: 0xffffff, shininess: 80, transparent: true, opacity: 0, depthWrite: false, side: THREE.DoubleSide });
    const m = new THREE.Mesh(gGeo.dome, mat); m.scale.setScalar(R); m.position.set(x, y + 0.2, z); scene.add(m);
    gadgets.domes.push({ x, y: y + 0.2, z, r: R, t: 8, m, mat, flash: 0, grow: 0 });
    gTone(x, y, z, 500, 1200, 0.4, mine); burst(x, y + 1, z, 0x7fe0ff, 16, 4, 0.18, 0.6);
  } else if (kind === 'decoy'){
    const c = new Char(false, owner ? owner.name : 'Игрок', owner === player ? playerLook() : randomLook());
    c.isDecoy = true; c.bait = true; c.owner = owner; c.mode = 'walk'; c.hp = 60; c.sh = 0;
    c.inv[0] = newWeapon('ar', 1); c.slot = 1; refreshTool(c);
    c.pos.set(x, y + 0.1, z); c.m.root.visible = true;
    const fx = owner ? x - owner.pos.x : 1, fz = owner ? z - owner.pos.z : 0, fl = Math.hypot(fx, fz) || 1;
    c.yaw = Math.atan2(-fx / fl, -fz / fl);
    CHARS.push(c); gadgets.decoys.push({ c, t: 10, noiseT: 0, dx: fx / fl, dz: fz / fl, stuck: 0 });
    burst(x, y + 1, z, 0xff9a4a, 14, 3, 0.2, 0.5); gTone(x, y, z, 700, 400, 0.2, mine);
  } else if (kind === 'sensor'){
    const g = new THREE.Group(); g.position.set(x, y, z);
    const a = new THREE.Mesh(gGeo.pole, lam(0x3a4350)); a.position.y = 0.55; g.add(a);
    const l = new THREE.Mesh(gGeo.lamp, basic(0xff3b3b, 1)); l.position.y = 1.15; g.add(l);
    scene.add(g); gadgets.sensors.push({ x, y, z, g, lamp: l, t: 10, r: 45, owner, pingT: 0 });
    gTone(x, y, z, 1200, 1800, 0.18, mine);
  }
}
function removeDecoy(d, popped){
  const c = d.c || d; c.alive = false; scene.remove(c.m.root); for (const k in c.m.M) c.m.M[k].dispose();
  const i = CHARS.indexOf(c); if (i >= 0) CHARS.splice(i, 1);
  const j = gadgets.decoys.findIndex(q => q.c === c); if (j >= 0) gadgets.decoys.splice(j, 1);
  burst(c.pos.x, c.pos.y + 1, c.pos.z, 0xff9a4a, 22, 5, 0.18, 0.7, 3);
  if (popped && c.owner === player) centerMsg('', 'Приманку раскусили', 1.2);
}
// does the segment A→B cross a dome's shell? (one end inside and the other out, or passing through it)
function domeBetween(ax, ay, az, bx, by, bz){
  for (const d of gadgets.domes){
    if (d.grow < 0.5) continue;
    const R2 = d.r * d.r, inA = (ax - d.x) ** 2 + (ay - d.y) ** 2 + (az - d.z) ** 2 < R2, inB = (bx - d.x) ** 2 + (by - d.y) ** 2 + (bz - d.z) ** 2 < R2;
    if (inA !== inB) return true;
    if (inA && inB) continue;
    const vx = bx - ax, vy = by - ay, vz = bz - az, l2 = vx * vx + vy * vy + vz * vz;
    const t = clamp(l2 ? ((d.x - ax) * vx + (d.y - ay) * vy + (d.z - az) * vz) / l2 : 0, 0, 1);
    if ((ax + vx * t - d.x) ** 2 + (ay + vy * t - d.y) ** 2 + (az + vz * t - d.z) ** 2 < R2) return true;
  }
  return false;
}
function domeHit(d, x, y, z){ d.flash = 0.35; burst(x, y, z, 0xbfefff, 5, 2, 0.08, 0.3); const o = srcOpts(x, y, z, 40, false); if (o) sTone(2200, 1600, 0.06, 0.08 * SP.vol, 'sine', o); }
function gadgetsTick(dt){
  // launch pads
  for (let i = gadgets.pads.length - 1; i >= 0; i--){
    const P = gadgets.pads[i]; P.t -= dt;
    if (P.bounce > 0){ P.bounce -= dt; P.top.position.y = 0.25 + Math.sin((0.3 - P.bounce) * 30) * 0.08; }
    if (P.t <= 0){ scene.remove(P.g); gadgets.pads.splice(i, 1); continue; }
    for (const c of CHARS){
      if (!c.alive || c.mode !== 'walk' || !c.onGround || c.dummy || c.popup) continue;
      if (Math.hypot(c.pos.x - P.x, c.pos.z - P.z) > 1.15 || Math.abs(c.pos.y - P.y) > 1.2) continue;
      if ((P.cd.get(c) || 0) > game.time) continue;
      P.cd.set(c, game.time + 1.2); P.bounce = 0.3;
      c.vel.y = 25; c.onGround = false; c.padLaunch = true; c.grap = null;
      if (c === player){ buildMode = false; sTone(220, 880, 0.35, 0.16, 'triangle', { rev: 0.3, prio: true }); }
      else gTone(P.x, P.y, P.z, 220, 880, 0.3, false);
      burst(P.x, P.y + 0.3, P.z, 0x7cff6b, 12, 4, 0.15, 0.5);
    }
  }
  // past the top of the jump the glider opens
  for (const c of CHARS){
    if (!c.padLaunch || !c.alive) continue;
    if (c.mode !== 'walk'){ c.padLaunch = false; continue; }
    if (c.vel.y < 1.5){ c.padLaunch = false; if (c.pos.y - terrainH(c.pos.x, c.pos.z) > 4){ c.mode = 'glide'; if (c === player) sfxGlider(); if (c.landX !== undefined && !c.isMate){ const g = c.goal; c.landX = g ? g.x : c.pos.x + c.vel.x * 3; c.landZ = g ? g.z : c.pos.z + c.vel.z * 3; } } }
  }
  // domes: grow in, glow when hit, fade out
  for (let i = gadgets.domes.length - 1; i >= 0; i--){
    const D = gadgets.domes[i]; D.t -= dt; D.grow = Math.min(1, D.grow + dt * 4); D.flash = Math.max(0, D.flash - dt);
    D.m.scale.setScalar(D.r * (0.3 + 0.7 * D.grow));
    D.mat.opacity = (0.16 + D.flash * 0.9) * Math.min(1, D.grow * 2) * clamp(D.t, 0, 1);
    if (D.t <= 0){ scene.remove(D.m); D.mat.dispose(); gadgets.domes.splice(i, 1); }
  }
  // decoys: run in the throw's direction, hop over obstacles, make noise
  for (let i = gadgets.decoys.length - 1; i >= 0; i--){
    const d = gadgets.decoys[i], c = d.c;
    if (!c.alive){ gadgets.decoys.splice(i, 1); continue; }
    d.t -= dt;
    if (d.t <= 0){ removeDecoy(d, false); continue; }
    const k = 1 - Math.exp(-10 * dt); c.vel.x += (d.dx * RUN * 0.95 - c.vel.x) * k; c.vel.z += (d.dz * RUN * 0.95 - c.vel.z) * k;
    if (Math.hypot(c.vel.x, c.vel.z) < 1.5 && c.onGround){ d.stuck += dt; if (d.stuck > 0.25){ c.vel.y = JUMP_V; c.onGround = false; d.stuck = 0; const a = Math.atan2(d.dz, d.dx) + rand(-1, 1); d.dx = Math.cos(a); d.dz = Math.sin(a); } }
    c.yaw = Math.atan2(-d.dx, -d.dz); c.pitch = 0;
    d.noiseT -= dt; if (d.noiseT <= 0){ d.noiseT = 0.7; emitNoise(c.pos.x, c.pos.z, 45, c); }
  }
  // sensors: blink and ping while revealing
  let shown = 0;
  for (let i = gadgets.sensors.length - 1; i >= 0; i--){
    const S = gadgets.sensors[i]; S.t -= dt;
    S.lamp.visible = Math.sin(wall * 12) > -0.3;
    if (S.t <= 0){ scene.remove(S.g); gadgets.sensors.splice(i, 1); continue; }
    if (S.owner !== player && !(S.owner && ally(S.owner, player))) continue;
    S.pingT -= dt; if (S.pingT <= 0){ S.pingT = 1; gTone(S.x, S.y, S.z, 1500, 1500, 0.05, true); }
    for (const c of sensed(S)){
      let mk = gadgets.marks[shown]; if (!mk){ mk = new THREE.Mesh(gGeo.mark, gMat.mark); mk.renderOrder = 30; scene.add(mk); gadgets.marks.push(mk); }
      mk.visible = true; mk.position.set(c.pos.x, c.pos.y + 2.9 + Math.sin(wall * 4) * 0.1, c.pos.z); mk.rotation.y += dt * 3; shown++;
    }
  }
  for (let i = shown; i < gadgets.marks.length; i++) gadgets.marks[i].visible = false;
}
// opponents a sensor sees: alive, out of the bus, not on the sensor owner's team, not decoys
function sensed(S){ return CHARS.filter(c => c.alive && c.mode !== 'bus' && !c.isDecoy && c !== S.owner && !(S.owner && ally(c, S.owner)) && dxz(c.pos.x, c.pos.z, S.x, S.z) < S.r); }
function clearGadgets(){
  for (const P of gadgets.pads) scene.remove(P.g);
  for (const D of gadgets.domes){ scene.remove(D.m); D.mat.dispose(); }
  for (const S of gadgets.sensors) scene.remove(S.g);
  for (const m of gadgets.marks) m.visible = false;
  gadgets.pads.length = 0; gadgets.domes.length = 0; gadgets.sensors.length = 0; gadgets.decoys.length = 0;
}
// ---- grappling hook (player only): pulls you toward the hit point
const ropeGeo = new THREE.BufferGeometry(); ropeGeo.setAttribute('position', new THREE.BufferAttribute(new Float32Array(6), 3));
const ropeLine = new THREE.Line(ropeGeo, new THREE.LineBasicMaterial({ color: 0x3b2a1a }));
ropeLine.frustumCulled = false; ropeLine.visible = false; scene.add(ropeLine);
const hookMesh = new THREE.Mesh(pkGeo.hookHead, lam(0x9aa3ad)); hookMesh.visible = false; scene.add(hookMesh);
function fireHook(ch, ox, oy, oz, dir){
  const h = traceShot(ox, oy, oz, dir.x, dir.y, dir.z, 46, ch);
  sTone(520, 300, 0.1, 0.18, 'square', { lp: 1500, prio: true }); sNoise(2500, 1.2, 0.3, 0.12, 'bandpass', { at: 0.03 });
  if (h.t >= 46 || h.ch) return false;
  ch.grap = { x: ox + dir.x * h.t, y: oy + dir.y * h.t, z: oz + dir.z * h.t, t: 0 };
  sNoise(1800, 3, 0.06, 0.25, 'bandpass', { at: 0.08, prio: true }); sNoise(1200, 1, 0.6, 0.1, 'bandpass', { at: 0.1, sweep: 2600 });
  emitNoise(ch.pos.x, ch.pos.z, 20, ch);
  return true;
}
function updateGrapple(ch, dt){
  const g = ch.grap; if (!g) return;
  g.t += dt;
  const dx = g.x - ch.pos.x, dy = g.y - (ch.pos.y + 1), dz = g.z - ch.pos.z, d = Math.hypot(dx, dy, dz);
  if (d < 2.2 || g.t > 2 || (jumpPressed && g.t > 0.15)){ ch.grap = null; ch.vel.y = Math.max(ch.vel.y, 5); return; }
  const sp = 27; ch.vel.set(dx / d * sp, dy / d * sp + 2, dz / d * sp); ch.onGround = false;
}
function updateRope(){
  const g = player && player.alive && player.grap;
  ropeLine.visible = hookMesh.visible = !!g;
  if (!g) return;
  const a = ropeGeo.attributes.position.array;
  a[0] = player.pos.x + Math.cos(player.yaw) * 0.45; a[1] = player.pos.y + 1.3; a[2] = player.pos.z - Math.sin(player.yaw) * 0.45;
  a[3] = g.x; a[4] = g.y; a[5] = g.z; ropeGeo.attributes.position.needsUpdate = true;
  hookMesh.position.set(g.x, g.y, g.z);
}
// ---- supply crates (and the red airdrop crates)
const crateGeo = { base: new THREE.BoxGeometry(1.3, 0.72, 0.85), band: new THREE.BoxGeometry(1.33, 0.1, 0.88), lid: new THREE.BoxGeometry(1.36, 0.14, 0.9), glow: new THREE.BoxGeometry(0.9, 0.06, 0.02), canopy: new THREE.SphereGeometry(2.4, 12, 6, 0, TAU, 0, PI / 2), line: new THREE.BoxGeometry(0.02, 3.6, 0.02) };
// kind: false/'box' — green supply crate, true/'drop' — red airdrop, 'gold' — golden event drop, 'treasure' — the hunt's chest
const CRATE_LOOK = { box: [0x3d5a3a, 0xd4a72c, 0xffd35a], drop: [0x8a2f28, 0xf1f1f1, 0xff6b5a], gold: [0xb8860b, 0xfff1b8, 0xffe066], treasure: [0x4b2a6b, 0xd9b44a, 0xc68bff] };
function crateMesh(g, kind){
  const L = CRATE_LOOK[kind === true ? 'drop' : (kind || 'box')] || CRATE_LOOK.box, drop = kind === true || kind === 'drop';
  const body = lam(L[0]), band = lam(L[1]);
  const b = new THREE.Mesh(crateGeo.base, body); b.position.y = 0.36; b.castShadow = b.receiveShadow = true; g.add(b);
  for (const y of [0.15, 0.57]){ const s = new THREE.Mesh(crateGeo.band, band); s.position.y = y; g.add(s); }
  const lid = new THREE.Group(); lid.position.set(0, 0.72, 0.45); g.add(lid);
  const lm = new THREE.Mesh(crateGeo.lid, body); lm.position.set(0, 0.07, -0.45); lm.castShadow = true; lid.add(lm);
  const glow = new THREE.Mesh(crateGeo.glow, basic(L[2], 1)); glow.position.set(0, 0.5, -0.44); g.add(glow);
  return { lid, glow };
}
function makeCrate(x, y, z, tier, nid){
  const g = new THREE.Group(); g.position.set(x, y, z);
  const parts = crateMesh(g, tier);
  scene.add(g);
  const col = { minX: x - 0.65, maxX: x + 0.65, minZ: z - 0.43, maxZ: z + 0.43, minY: y, maxY: y + 0.86, kind: 'crate' };
  const cr = { x, y, z, tier, opened: false, g, lid: parts.lid, glow: parts.glow, col, anim: 0, smokeT: 0, nid: nid || ('c' + crates.length) };
  col.ref = cr; addCollider(col); crates.push(cr);
  return cr;
}
function openCrate(ch, cr){
  if (cr.opened) return;
  cr.opened = true; cr.anim = 0.35; cr.glow.visible = false;
  if (ch === player) statCrate(cr.tier !== 'box');
  if (net.on && !net.applying) netEv('cr', [cr.nid, cid(ch)]);
  // online: whoever opened it rolls the contents and shares them
  if (!(net.on && net.applying)){
  const items = cr.tier === 'gold'
    ? [randomWeapon(4), randomWeapon(4), newCons('shield', 1), newCons('shield', 1), newCons('med', 1), newThrow('grenade', 3)]
    : cr.tier === 'treasure'
    ? [randomWeapon(3), newCons('shield', 1), newCons('minishield', 3), newThrow('hook', 3)]
    : cr.tier === 'drop'
    ? [Math.random() < 0.4 ? newWeapon('rocket', 4) : randomWeapon(3), randomWeapon(2), newCons('shield', 1), newCons('shield', 1), newThrow('grenade', 3)]
    : [randomWeapon(1), randomSupply(), { t: 'm', n: 30 }];
  items.forEach((it, i) => { const a = (i - (items.length - 1) / 2) * 0.55; spawnPickup(it, cr.x + Math.sin(a) * 1.6, cr.y + 0.9, cr.z - Math.cos(a) * 1.6); });
  }
  sfxCrateOpen(cr.x, cr.y, cr.z, cr.tier !== 'box', ch && ch.isPlayer);
  emitNoise(cr.x, cr.z, 30, ch);
  if (cr.tier === 'gold' || cr.tier === 'treasure') eventCrateOpened(cr, ch);
}
function nearestCrate(ch, maxD){
  let best = null, bd = maxD;
  for (const cr of crates){ if (cr.opened || Math.abs(cr.y - ch.pos.y) > 2) continue; const d = dxz(cr.x, cr.z, ch.pos.x, ch.pos.z) - 0.5; if (d < bd){ bd = d; best = cr; } }
  return best;
}
function updateCrates(dt){
  for (const cr of crates){
    if (cr.anim > 0){ cr.anim -= dt; cr.lid.rotation.x = 1.9 * (1 - Math.max(0, cr.anim) / 0.35); }
    if ((cr.tier === 'drop' || cr.tier === 'gold') && !cr.opened){ cr.smokeT -= dt; if (cr.smokeT <= 0){ cr.smokeT = 0.15; burst(cr.x, cr.y + 1, cr.z, cr.tier === 'gold' ? 0xffd35a : 0xff5a4a, 2, 1, 0.35, 2.2, -3); } }
  }
}
function clearCrates(){ for (const cr of crates){ removeCollider(cr.col); scene.remove(cr.g); } crates.length = 0; for (const d of drops) scene.remove(d.g); drops.length = 0; }
function spawnAirdrop(gold, at){
  let px = storm.tx, pz = storm.tz;
  if (at){ px = at.x; pz = at.z; }   // online guest: the host picked the spot
  else for (let i = 0; i < 40; i++){
    const a = Math.random() * TAU, r = Math.sqrt(Math.random()) * storm.tr * 0.6, x = storm.tx + Math.cos(a) * r, z = storm.tz + Math.sin(a) * r;
    if (terrainH(x, z) > 0.3 && !insideHouse(x, z, 2.5) && Math.hypot(x, z) < edgeR(x, z) - 15 && !trees.some(t => t.alive && dxz(t.x, t.z, x, z) < 3.5)){ px = x; pz = z; break; }
  }
  const g = new THREE.Group();
  crateMesh(g, gold ? 'gold' : true);
  const can = new THREE.Mesh(crateGeo.canopy, flat(gold ? 0xf2b705 : 0xe74c3c)); can.position.y = 4.2; g.add(can);
  const top = new THREE.Mesh(new THREE.SphereGeometry(0.9, 10, 5, 0, TAU, 0, PI / 2), flat(0xf4f4f4)); top.position.y = 6.25; g.add(top);
  for (const [sx, sz] of [[-1, -1], [1, -1], [1, 1], [-1, 1]]){ const l = new THREE.Mesh(crateGeo.line, lam(0x222222)); l.position.set(sx * 1.2, 2.5, sz * 0.9); l.rotation.set(sz * 0.25, 0, -sx * 0.3); g.add(l); }
  g.position.set(px, 150, pz); scene.add(g);
  const d = { x: px, z: pz, y: 150, g, landed: false, smokeT: 0, crate: null, gold: !!gold, nid: at ? at.nid : 'd' + drops.length };
  drops.push(d);
  if (net.on && net.host && !at) netEv('ad', [r2(px), r2(pz), gold ? 1 : 0, d.nid]);
  if (!gold) centerMsg('Сброс припасов', 'Красный ящик падает в безопасную зону: смотри на карту', 3);
  sfxDropChime();
  return d;
}
function updateDrops(dt){
  for (const d of drops){
    if (d.landed) continue;
    d.y -= 7 * dt;
    d.g.position.set(d.x, d.y, d.z); d.g.rotation.z = Math.sin(wall * 1.3) * 0.06;
    const sc = d.gold ? 0xffd35a : 0xff5a4a;
    d.smokeT -= dt; if (d.smokeT <= 0){ d.smokeT = 0.12; burst(d.x, d.y + 0.4, d.z, sc, 2, 0.8, 0.3, 1.0, -1.5); }
    const gy = supportHeight(d.x, d.z, d.y + 0.5);
    if (d.y <= gy){
      d.landed = true; scene.remove(d.g);
      d.crate = makeCrate(d.x, gy, d.z, d.gold ? 'gold' : 'drop', d.nid);
      burst(d.x, gy + 0.5, d.z, sc, 30, 4, 0.5, 2, -2);
      const o = srcOpts(d.x, gy, d.z, 120, false); if (o){ sTone(80, 40, 0.3, 0.5 * SP.vol, 'sine', o); sNoise(400, 1, 0.3, 0.4 * SP.vol, 'lowpass', o); }
      // a golden drop pulls in nearly everyone around
      const R = d.gold ? 250 : 170, P = d.gold ? 0.9 : 0.6;
      for (const b of bots){ if (!b.alive || b.mode !== 'walk' || !hasGun(b) || b.tac < 0.3 || b.isMate) continue; if (dxz(b.pos.x, b.pos.z, d.x, d.z) < R && Math.random() < P) b.invest = { x: d.x + rand(-2, 2), z: d.z + rand(-2, 2), until: game.time + (d.gold ? 45 : 30) }; }
    }
  }
}

/* =================== match events =================== */
// Once or twice a match something happens on the island, announced ten seconds ahead:
//   gold  — a golden drop with legendary weapons that pulls in everyone nearby;
//   hunt  — a hidden treasure chest marked on the map: first to open it takes the prize;
//   storm — lightning hits high places (and anyone standing there), with a warning ring first;
//   fog   — a thick fog bank rolls over the island for a while (only when the weather is set to "changing").
const EVENTS = {
  gold: { name: 'Золотой сброс', warn: 'Золотой ящик с легендарным оружием упадёт в безопасную зону', icon: '★', dur: 120 },
  hunt: { name: 'Охота за сокровищем', warn: 'На острове спрятан сундук — он отмечен на карте фиолетовым ромбом', icon: '◆', dur: 120 },
  storm: { name: 'Гроза над островом', warn: 'Молнии бьют в высокие места — не стой на постройках и крышах', icon: 'ϟ', dur: 50 },
  fog: { name: 'Туманная полоса', warn: 'Остров накроет плотный туман — враги появятся совсем близко', icon: '≋', dur: 80 },
};
const evt = { plan: [], cur: null, curT: 0, drop: null, treasure: null, beam: null, strikeT: 0, strikes: [], fogPrev: null };
// a tall violet beam over the treasure, and a pool of warning rings and bolts for the lightning
const evtFx = (function(){
  const beam = new THREE.Mesh(new THREE.CylinderGeometry(0.55, 0.55, 60, 10, 1, true), new THREE.MeshBasicMaterial({ color: 0xc68bff, transparent: true, opacity: 0.3, depthWrite: false, side: THREE.DoubleSide, fog: false }));
  beam.visible = false; scene.add(beam);
  const rings = [], bolts = [];
  for (let i = 0; i < 4; i++){
    const r = new THREE.Mesh(new THREE.RingGeometry(2.4, 3, 32), new THREE.MeshBasicMaterial({ color: 0xff3b3b, transparent: true, opacity: 0.8, depthWrite: false, side: THREE.DoubleSide }));
    r.rotation.x = -PI / 2; r.visible = false; scene.add(r); rings.push(r);
    const b = new THREE.Mesh(new THREE.CylinderGeometry(0.18, 0.35, 140, 6, 1, true), new THREE.MeshBasicMaterial({ color: 0xe6f0ff, transparent: true, opacity: 0.95, depthWrite: false, fog: false }));
    b.visible = false; scene.add(b); bolts.push({ m: b, t: 0 });
  }
  return { beam, rings, bolts };
})();
function eventsReset(){
  evt.plan = []; evt.cur = null; evt.drop = null; evt.treasure = null; evt.strikes = []; evt.fogPrev = null;
  evtFx.beam.visible = false; for (const r of evtFx.rings) r.visible = false; for (const b of evtFx.bolts){ b.m.visible = false; b.t = 0; }
}
function planEvents(){
  eventsReset();
  const kinds = ['gold', 'hunt', 'storm'].concat(settings.weather === 0 ? ['fog'] : []).sort(() => Math.random() - 0.5);
  evt.plan = [{ kind: kinds[0], at: rand(75, 105), warned: false }, { kind: kinds[1], at: rand(195, 245), warned: false }];
}
// a reachable open spot inside the safe zone, preferably a fair way from the player
function eventSpot(minD){
  let best = null;
  for (let i = 0; i < 60; i++){
    const a = Math.random() * TAU, r = Math.sqrt(Math.random()) * storm.tr * 0.7, x = storm.tx + Math.cos(a) * r, z = storm.tz + Math.sin(a) * r;
    if (terrainH(x, z) < 0.4 || insideHouse(x, z, 2.5) || Math.hypot(x, z) > edgeR(x, z) - 15 || trees.some(t => t.alive && dxz(t.x, t.z, x, z) < 3.5)) continue;
    best = { x, z };
    if (!player || dxz(x, z, player.pos.x, player.pos.z) >= minD) break;
  }
  return best || { x: storm.tx, z: storm.tz };
}
function startEvent(kind){
  const E = EVENTS[kind]; evt.cur = kind; evt.curT = E.dur;
  centerMsg(E.name, kind === 'gold' ? 'Ящик падает — смотри на карту, там золотой квадрат' : E.warn, 3.5);
  if (kind === 'gold') evt.drop = spawnAirdrop(true);
  else if (kind === 'hunt'){
    const s = eventSpot(70), y = supportHeight(s.x, s.z, terrainH(s.x, s.z) + 20);
    evt.treasure = makeCrate(s.x, y, s.z, 'treasure');
    evtFx.beam.position.set(s.x, y + 30, s.z); evtFx.beam.visible = true;
    // some bots smell it too
    for (const b of bots){ if (!b.alive || b.mode !== 'walk' || b.isMate || !hasGun(b)) continue; if (dxz(b.pos.x, b.pos.z, s.x, s.z) < 200 && Math.random() < 0.35) b.invest = { x: s.x, z: s.z, until: game.time + 60 }; }
    sfxDropChime();
  } else if (kind === 'storm'){ evt.strikeT = 3; WX.flash = 1; sfxThunder(1); }
  else if (kind === 'fog'){ evt.fogPrev = WX.type; setWeather('fog', false, false); WX.nextT = 999; }
  if (net.on && net.host){ const T = evt.treasure; netEv('es', kind === 'hunt' && T ? [kind, r2(T.x), r2(T.y), r2(T.z), T.nid] : [kind]); }
}
function endEvent(quiet){
  const k = evt.cur; if (!k) return;
  evt.cur = null;
  if (net.on && net.host) netEv('ee', [quiet ? 1 : 0]);
  if (k === 'storm'){ for (const r of evtFx.rings) r.visible = false; evt.strikes = []; if (!quiet) centerMsg('', 'Гроза ушла', 1.8); }
  if (k === 'fog'){ if (settings.weather === 0) setWeather(evt.fogPrev && evt.fogPrev !== 'fog' ? evt.fogPrev : 'clear', false, false); if (!quiet) centerMsg('', 'Туман рассеивается', 1.8); }
  if (k === 'hunt' && evt.treasure && !evt.treasure.opened){ evtFx.beam.visible = false; }
}
function eventCrateOpened(cr, ch){
  const mine = ch === player || (ch && ch.isMate);
  if (cr.tier === 'gold'){
    centerMsg(ch === player ? 'Золотой ящик твой!' : 'Золотой ящик открыт', ch === player ? 'Легендарное оружие рядом с ящиком' : (ch ? ch.name + ' забрал добычу' : ''), 2.4, ch === player ? 'kill' : '');
    if (evt.cur === 'gold') endEvent(true);
  } else {
    evtFx.beam.visible = false;
    if (ch === player){ centerMsg('Сокровище твоё!', '+150 опыта и добыча рядом с сундуком', 2.6, 'kill'); addXP(150); unlock('treasure'); if (ms && !ms.done) ms.treasureXP = 150; }
    else centerMsg('Сокровище нашли', ch ? (mine ? 'Его открыл напарник' : ch.name + ' успел первым') : '', 2.2);
    if (evt.cur === 'hunt') endEvent(true);
  }
}
// lightning: aim at whoever stands high, otherwise near someone; ring first, strike 1.6 s later
function pickStrike(){
  const alive = CHARS.filter(c => c.alive && c.mode === 'walk');
  const high = alive.filter(c => c.pos.y - terrainH(c.pos.x, c.pos.z) > 4.5);
  let x, z, y;
  if (high.length && Math.random() < 0.75){ const c = pick(high); x = c.pos.x + rand(-1.2, 1.2); z = c.pos.z + rand(-1.2, 1.2); y = c.pos.y; }
  else if (builds.size && Math.random() < 0.5){ const pcs = [...builds.values()]; const pc = pick(pcs); x = pc.mesh.position.x; z = pc.mesh.position.z; y = pc.mesh.position.y; }
  else if (alive.length){ const c = pick(alive); const a = Math.random() * TAU, r = rand(3, 14); x = c.pos.x + Math.cos(a) * r; z = c.pos.z + Math.sin(a) * r; y = supportHeight(x, z, c.pos.y + 6); }
  else return null;
  return { x, z, y: Math.max(y, terrainH(x, z)), t: 1.6 };
}
function strike(s){
  WX.flash = 1; recBoom(s.x, s.y + 1, s.z);
  const b = evtFx.bolts.find(q => q.t <= 0) || evtFx.bolts[0];
  b.m.position.set(s.x, s.y + 70, s.z); b.m.visible = true; b.t = 0.22;
  burst(s.x, s.y + 0.5, s.z, 0xcfe4ff, 26, 7, 0.22, 0.6); burst(s.x, s.y + 0.3, s.z, 0xffffff, 10, 3, 0.4, 0.4);
  const o = srcOpts(s.x, s.y, s.z, 260, false); sfxThunder(o ? 1 : 0.6);
  if (netGuest()) return;   // online: the host's lightning does the damage
  for (const c of CHARS){ if (!c.alive || c.mode === 'bus') continue; const d = Math.hypot(c.pos.x - s.x, c.pos.z - s.z), dy = Math.abs(c.pos.y - s.y); if (d < 3.2 && dy < 3) damage(c, Math.round(45 * (1 - d / 4.5)), null, 'Молния', false, false); }
  for (const pc of [...builds.values()]){ const p = pc.mesh.position; if (Math.hypot(p.x - s.x, p.z - s.z) < 2.6 && Math.abs(p.y - s.y) < 4) damageBuild(pc, 400); }
}
function eventsTick(dt){
  if (game.mode !== 'br' || game.ended || !player) return;
  for (const P of evt.plan){
    if (!P.warned && game.time >= P.at - 10){ P.warned = true; const E = EVENTS[P.kind]; centerMsg('Через 10 секунд: ' + E.name, E.warn, 3.5); sTone(523, 784, 0.3, 0.12, 'triangle', { rev: 0.3, prio: true }); }
    if (!P.done && game.time >= P.at && !netGuest()){ P.done = true; if (evt.cur) endEvent(true); startEvent(P.kind); }
  }
  for (const b of evtFx.bolts) if (b.t > 0){ b.t -= dt; b.m.material.opacity = Math.max(0, b.t / 0.22); if (b.t <= 0) b.m.visible = false; }
  if (!evt.cur) return;
  evt.curT -= dt;
  if (evt.cur === 'storm'){
    evt.strikeT -= dt;
    if (evt.strikeT <= 0 && evt.curT > 2 && !netGuest()){ evt.strikeT = rand(2.2, 3.8); const s = pickStrike(); if (s){ evt.strikes.push(s); if (net.on) netEv('ls', [r2(s.x), r2(s.y), r2(s.z)]); if (player.alive && Math.hypot(s.x - player.pos.x, s.z - player.pos.z) < 6) sTone(1800, 2600, 0.25, 0.08, 'square', { lp: 4000, prio: true }); } }
    evt.strikes.forEach((s, i) => { s.t -= dt; const r = evtFx.rings[i % evtFx.rings.length]; if (s.t > 0){ r.visible = true; r.position.set(s.x, s.y + 0.08, s.z); const k = 1 - s.t / 1.6; r.scale.setScalar(1.4 - 0.4 * k); r.material.opacity = 0.4 + 0.5 * Math.abs(Math.sin(k * 14)); } });
    const due = evt.strikes.filter(s => s.t <= 0); evt.strikes = evt.strikes.filter(s => s.t > 0);
    for (const s of due) strike(s);
    for (let i = evt.strikes.length; i < evtFx.rings.length; i++) evtFx.rings[i].visible = false;
  }
  if (evt.cur === 'hunt' && evt.treasure){ evtFx.beam.material.opacity = 0.22 + Math.sin(wall * 3) * 0.08; }
  if (evt.curT <= 0) endEvent(false);
}
// the event line under the clock: what is coming, what is on and for how long
function eventHUDText(){
  if (game.mode !== 'br' || !player) return '';
  if (evt.cur){
    const E = EVENTS[evt.cur];
    if (evt.cur === 'hunt' && evt.treasure && !evt.treasure.opened && player.alive){ const d = Math.round(dxz(evt.treasure.x, evt.treasure.z, player.pos.x, player.pos.z)); return E.icon + ' ' + E.name + ' · до сундука ' + d + ' м'; }
    if (evt.cur === 'gold' && evt.drop){ const d = Math.round(dxz(evt.drop.x, evt.drop.z, player.pos.x, player.pos.z)); return E.icon + ' ' + E.name + ' · ' + d + ' м'; }
    return E.icon + ' ' + E.name + ' · ' + fmtTime(evt.curT);
  }
  const next = evt.plan.find(P => P.warned && !P.done);
  return next ? EVENTS[next.kind].icon + ' ' + EVENTS[next.kind].name + ' через ' + Math.max(0, Math.ceil(next.at - game.time)) + ' с' : '';
}

/* =================== storm =================== */
const PHASES = [
  { wait: 60, shrink: 45, r: 150, dmg: 1 }, { wait: 45, shrink: 35, r: 95, dmg: 2 }, { wait: 35, shrink: 30, r: 55, dmg: 4 },
  { wait: 30, shrink: 25, r: 28, dmg: 6 }, { wait: 20, shrink: 20, r: 12, dmg: 8 }, { wait: 15, shrink: 15, r: 4, dmg: 10 }, { wait: 10, shrink: 15, r: 0, dmg: 12 },
];
const storm = { cx: 0, cz: 0, r: 420, sx: 0, sz: 0, sr: 420, tx: 0, tz: 0, tr: 150, phase: 0, stage: 'wait', timer: 60, dmg: 1, tick: 0 };
const stormTex = (function(){
  const c = document.createElement('canvas'); c.width = 256; c.height = 128; const g = c.getContext('2d');
  const grd = g.createLinearGradient(0, 0, 0, 128); grd.addColorStop(0, 'rgba(255,255,255,0.12)'); grd.addColorStop(0.6, 'rgba(255,255,255,0.7)'); grd.addColorStop(1, 'rgba(255,255,255,0.95)');
  g.fillStyle = grd; g.fillRect(0, 0, 256, 128);
  for (let i = 0; i < 80; i++){ g.fillStyle = `rgba(255,255,255,${Math.random() * 0.35})`; g.fillRect(Math.random() * 256, 0, 2 + Math.random() * 10, 128); }
  const t = new THREE.CanvasTexture(c); t.wrapS = THREE.RepeatWrapping; t.repeat.set(16, 1); return t;
})();
const stormMesh = new THREE.Mesh(new THREE.CylinderGeometry(1, 1, 1, 96, 1, true), new THREE.MeshBasicMaterial({ color: 0xa855f7, map: stormTex, transparent: true, opacity: 0.55, side: THREE.DoubleSide, depthWrite: false, fog: false }));
stormMesh.renderOrder = 2; scene.add(stormMesh);
function nextCircle(){
  const P = PHASES[storm.phase], nr = P.r;
  const curR = Math.min(storm.r, ISLAND_R);
  let bx = storm.cx, bz = storm.cz;
  for (let i = 0; i < 40; i++){
    const a = Math.random() * TAU, d = Math.random() * Math.max(0, curR - nr) * 0.8;
    const x = storm.cx + Math.cos(a) * d, z = storm.cz + Math.sin(a) * d;
    if (Math.hypot(x, z) + nr <= ISLAND_R - 4){ bx = x; bz = z; break; }
  }
  storm.tx = bx; storm.tz = bz; storm.tr = nr;
}
var stormK = 1;   // phase lengths × this: 0.5 in an online duel without bots, so two people meet sooner
function resetStorm(){ storm.cx = 0; storm.cz = 0; storm.r = 420; storm.phase = 0; storm.dmg = 1; storm.tick = 0; nextCircle(); storm.stage = 'wait'; storm.timer = PHASES[0].wait * stormK; }
function updateStorm(dt){
  if (storm.stage !== 'done') storm.timer -= dt;
  if (storm.stage === 'wait'){
    if (storm.timer <= 10 && storm.timer + dt > 10 && game.state === 'play'){ sfxWarn(); centerMsg('', 'Буря сдвинется через 10 секунд', 2); }
    if (storm.timer <= 0){ storm.stage = 'shrink'; storm.timer = PHASES[storm.phase].shrink * stormK; storm.sx = storm.cx; storm.sz = storm.cz; storm.sr = storm.r; storm.dmg = PHASES[storm.phase].dmg; centerMsg('Буря наступает', 'Беги в белый круг на карте', 2.6); sfxThunder(1); sfxRiser(); }
  } else if (storm.stage === 'shrink'){
    const P = PHASES[storm.phase]; const k = 1 - Math.max(0, storm.timer) / (P.shrink * stormK);
    storm.cx = lerp(storm.sx, storm.tx, k); storm.cz = lerp(storm.sz, storm.tz, k); storm.r = lerp(storm.sr, storm.tr, k);
    // online guest: the next circle and the airdrops come from the host
    if (storm.timer <= 0){ storm.phase++; if (storm.phase >= PHASES.length) storm.stage = 'done'; else { if (!netGuest()) nextCircle(); storm.stage = 'wait'; storm.timer = PHASES[storm.phase].wait * stormK; if ((storm.phase === 1 || storm.phase === 3) && !netGuest()) spawnAirdrop(); } }
  }
  storm.tick += dt;
  if (storm.tick >= 1){
    storm.tick -= 1;
    // online: each player's own game burns that player; the host's game burns the bots
    for (const ch of CHARS){ if (!ch.alive || ch.mode === 'bus' || ch.isRemote || ch.netPuppet) continue; if (dxz(ch.pos.x, ch.pos.z, storm.cx, storm.cz) > storm.r) damage(ch, storm.dmg, null, 'Буря', false, true); }
  }
}
function updateStormMesh(t){
  const r = Math.max(storm.r, 0.2);
  stormMesh.visible = game.state !== 'menu' && storm.r < 330;
  stormMesh.scale.set(r, 300, r); stormMesh.position.set(storm.cx, 120, storm.cz);
  stormTex.offset.x = t * 0.01;
}

/* =================== bots =================== */
const BOT_NAMES = ['Тапок', 'Пельмень', 'Ёжик', 'Ракета', 'Лось', 'Пиксель', 'Зефир', 'Барсук', 'Шаурма', 'Вжух', 'Кактус', 'Бублик', 'Тайфун', 'Енот', 'Пингвин', 'Сокол', 'Чебурек', 'Квант', 'Йети', 'Комар', 'Бобёр', 'Мангуст', 'Сырник', 'Батон', 'Гусь', 'Тостер', 'Мармелад', 'Хомяк', 'Утюг', 'Пончик', 'Морж', 'Шмель', 'Носорог', 'Кальмар', 'Компот', 'Валенок', 'Тюлень', 'Гром', 'Филин', 'Жук', 'Робокот', 'Арбуз', 'Крендель', 'Мухомор', 'Карась', 'Окунь'];
function botNames(n){ const pool = BOT_NAMES.slice().sort(() => Math.random() - 0.5); const out = []; for (let i = 0; i < n; i++){ const b = pool[i % pool.length]; out.push(Math.random() < 0.55 ? b + '_' + Math.floor(rand(2, 999)) : b); } return out; }
function hasGun(b){ for (const it of b.inv) if (it && it.t === 'w') return true; return false; }
const KIND_SCORE = { ar: 30, shotgun: 28, smg: 24, sniper: 18, pistol: 10, lmg: 28, dbl: 24, crossbow: 18, rocket: 24 };
const weaponScore = (it) => it.rarity * 10 + KIND_SCORE[it.kind];
// difficulty presets: skill range, reaction and aim multipliers, how often they build, how tactical they play, how far they hear
const DIFF = [
  { sk: [0.15, 0.5], react: 1.4, err: 1.45, build: 0.5, tac: 0.6, hear: 0.7 },
  { sk: [0.3, 0.85], react: 1, err: 1, build: 1, tac: 1, hear: 1 },
  { sk: [0.6, 1.0], react: 0.7, err: 0.7, build: 1.4, tac: 1.25, hear: 1.25 },
];
const EFF = { shotgun: 18, smg: 40, pistol: 60, ar: 120, sniper: 300, lmg: 90, dbl: 10, crossbow: 160, rocket: 110 };
const PREF = { shotgun: 5, smg: 11, pistol: 16, ar: 24, sniper: 55, lmg: 25, dbl: 3, crossbow: 40, rocket: 30 };
const NOISE = { pistol: 80, smg: 70, ar: 110, shotgun: 85, sniper: 190, lmg: 120, dbl: 90, crossbow: 12, rocket: 120 };
function emitNoise(x, z, radius, src){
  for (let i = 0; i < bots.length; i++){
    const b = bots[i]; if (!b.alive || b === src || b.mode !== 'walk') continue;
    const d = dxz(b.pos.x, b.pos.z, x, z); if (d > radius * b.hearing * (1 - 0.4 * WX.cur.rain)) continue;
    if (b.heard && game.time - b.heard.t < 1.5 && b.heard.d < d) continue;
    b.heard = { x, z, t: game.time, d, src };
  }
}
function hasHeal(b){ for (const it of b.inv) if (it && it.t === 'c') return true; return false; }
function structsAt(x, z, out){ out.length = 0; for (const s of structs) if (x > s.x0 && x < s.x1 && z > s.z0 && z < s.z1) out.push(s); return out; }
const _sa = [], _sb = [], _nav = { x: 0, z: 0 };
// where to walk next to reach (gx, gz): leave the building we're in through its best door, or enter the goal's building through its door
function navTarget(b, gx, gz){
  _nav.x = gx; _nav.z = gz;
  const A = structsAt(b.pos.x, b.pos.z, _sa), B = structsAt(gx, gz, _sb);
  let exitS = null; for (const s of A) if (!B.includes(s) && (!exitS || s.area < exitS.area)) exitS = s;
  let S = exitS, exiting = true;
  if (!S){ for (const s of B) if (!A.includes(s) && (!S || s.area > S.area)) S = s; exiting = false; }
  if (!S) return _nav;
  let door = null, best = 1e9;
  for (const dr of S.doors){
    const c = exiting ? dxz(b.pos.x, b.pos.z, dr.ix, dr.iz) + dxz(dr.ox, dr.oz, gx, gz) : dxz(b.pos.x, b.pos.z, dr.ox, dr.oz) + dxz(dr.ix, dr.iz, gx, gz);
    if (c < best){ best = c; door = dr; }
  }
  const tx = -door.nz, tz = door.nx;
  const rx = b.pos.x - (exiting ? door.ix : door.ox), rz = b.pos.z - (exiting ? door.iz : door.oz);
  const along = (rx * door.nx + rz * door.nz) * (exiting ? 1 : -1), lat = Math.abs(rx * tx + rz * tz);
  const depth = dxz(door.ix, door.iz, door.ox, door.oz);
  const through = along > -0.4 && along < depth + 0.6 && lat < 0.7;
  if (exiting){ _nav.x = through ? door.ox : door.ix; _nav.z = through ? door.oz : door.iz; }
  else { _nav.x = through ? door.ix : door.ox; _nav.z = through ? door.iz : door.oz; }
  return _nav;
}
// 2D segment vs rectangle (slab test): entry fraction along the segment, or -1 if it misses
function segRect(ax, az, bx, bz, x0, z0, x1, z1){
  let t0 = 0, t1 = 1; const dx = bx - ax, dz = bz - az;
  if (Math.abs(dx) < 1e-9){ if (ax < x0 || ax > x1) return -1; }
  else { let a = (x0 - ax) / dx, c = (x1 - ax) / dx; if (a > c){ const s = a; a = c; c = s; } if (a > t0) t0 = a; if (c < t1) t1 = c; if (t0 > t1) return -1; }
  if (Math.abs(dz) < 1e-9){ if (az < z0 || az > z1) return -1; }
  else { let a = (z0 - az) / dz, c = (z1 - az) / dz; if (a > c){ const s = a; a = c; c = s; } if (a > t0) t0 = a; if (c < t1) t1 = c; if (t0 > t1) return -1; }
  return t0;
}
// if a building stands between us and the waypoint, walk to the best visible corner of it instead
function routeAround(b, tx, tz){
  const bx = b.pos.x, bz = b.pos.z;
  let best = null, bt = 2;
  for (const s of structs){
    if (bx > s.x0 && bx < s.x1 && bz > s.z0 && bz < s.z1) continue;
    if (tx > s.x0 && tx < s.x1 && tz > s.z0 && tz < s.z1) continue;
    const t = segRect(bx, bz, tx, tz, s.x0 - 0.6, s.z0 - 0.6, s.x1 + 0.6, s.z1 + 0.6);
    if (t >= 0 && t < bt){ bt = t; best = s; }
  }
  if (!best) return;
  // shortest path over a tiny visibility graph: us, the 4 padded corners, the waypoint
  const m = 1.7, x0 = best.x0 - 0.25, z0 = best.z0 - 0.25, x1 = best.x1 + 0.25, z1 = best.z1 + 0.25;
  const N = _rn; N[0][0] = bx; N[0][1] = bz; N[5][0] = tx; N[5][1] = tz;
  N[1][0] = best.x0 - m; N[1][1] = best.z0 - m; N[2][0] = best.x1 + m; N[2][1] = best.z0 - m;
  N[3][0] = best.x1 + m; N[3][1] = best.z1 + m; N[4][0] = best.x0 - m; N[4][1] = best.z1 + m;
  const dist = [0, 1e9, 1e9, 1e9, 1e9, 1e9], prev = [-1, -1, -1, -1, -1, -1], done = [false, false, false, false, false, false];
  for (let k = 0; k < 6; k++){
    let u = -1; for (let i = 0; i < 6; i++) if (!done[i] && (u < 0 || dist[i] < dist[u])) u = i;
    if (u < 0 || dist[u] >= 1e9) break;
    done[u] = true; if (u === 5) break;
    for (let v = 0; v < 6; v++){
      if (done[v] || v === u) continue;
      if (segRect(N[u][0], N[u][1], N[v][0], N[v][1], x0, z0, x1, z1) >= 0) continue;
      const nd = dist[u] + dxz(N[u][0], N[u][1], N[v][0], N[v][1]);
      if (nd < dist[v]){ dist[v] = nd; prev[v] = u; }
    }
  }
  if (prev[5] < 0) return;
  let v = 5; while (prev[v] > 0) v = prev[v];
  _nav.x = N[v][0]; _nav.z = N[v][1];
}
const _rn = [[0, 0], [0, 0], [0, 0], [0, 0], [0, 0], [0, 0]];
function navGo(b, gx, gz){ navTarget(b, gx, gz); routeAround(b, _nav.x, _nav.z); return _nav; }
function initBot(b){
  const D = DIFF[settings.diff] || DIFF[1];
  b.skill = rand(D.sk[0], D.sk[1]); b.react = (0.25 + (1 - b.skill) * 0.55) * D.react;
  b.errMul = D.err; b.buildMul = D.build; b.tac = b.skill * D.tac; b.hearing = rand(0.75, 1) * D.hear;
  b.aggro = rand(0.12, 0.5); b.calmUntil = rand(50, 100); b.aggroRollT = 0; b.aggroOn = false;
  b.target = null; b.visible = false; b.lostT = 0; b.reactT = 0; b.lastSeen = new V3();
  b.goal = null; b.goalType = ''; b.thinkT = Math.random() * 0.3; b.strafe = Math.random() < 0.5 ? 1 : -1; b.strafeT = 0;
  b.stuckT = 0; b.chkT = 0; b.chkX = 0; b.chkZ = 0; b.detourT = 0; b.detourA = 0; b.buildCd = 0; b.burstT = 0; b.restT = 0; b.jump = false;
  b.trackT = 0; b.retreatT = 0; b.rampCd = 0; b.climbT = 0; b.nadeCd = rand(2, 6); b.lootCrate = null;
  b.vehicle = null; b.carGoal = null; b.carCheckT = 0; b.carUntil = 0; b.drvThr = 0; b.drvSteer = 0; b.revT = 0; b.drvStuck = 0; b.drvStuckN = 0; b.ramUntil = 0; b.ramDecided = false; b.lookT = 0; b.lookX = 0; b.lookZ = 0; b.heard = null; b.heardSeenT = -1;
  b.invest = null; b.flee = null; b.cover = null; b.coverPt = new V3(); b.lastHitT = -99; b.lootBoostUntil = 0;
  b.lootTarget = null; b.ignore = new Set();
  const near = lootSpots.filter(s => distToBusLine(s.x, s.z) < 110);
  const spot = (near.length && Math.random() < 0.85) ? pick(near) : pick(lootSpots);
  b.landX = spot.x + rand(-5, 5); b.landZ = spot.z + rand(-5, 5);
  const tProj = (b.landX - bus.start.x) * bus.dir.x + (b.landZ - bus.start.z) * bus.dir.z;
  b.dropT = clamp(tProj / bus.speed - rand(1.5, 4), 1 + Math.random() * 2, bus.len / bus.speed - 0.5);
}
function distToBusLine(x, z){ const t = (x - bus.start.x) * bus.dir.x + (z - bus.start.z) * bus.dir.z; const px = bus.start.x + bus.dir.x * t, pz = bus.start.z + bus.dir.z * t; return dxz(x, z, px, pz); }
function losBetween(a, b){
  const ox = a.pos.x, oy = a.pos.y + 1.55, oz = a.pos.z;
  let dx = b.pos.x - ox, dy = b.pos.y + 1.2 - oy, dz = b.pos.z - oz;
  const d = Math.hypot(dx, dy, dz); if (d < 0.01) return true;
  dx /= d; dy /= d; dz /= d;
  if (rayWorld(ox, oy, oz, dx, dy, dz, d).c) return false;
  if (smokes.length && smokeBlocks(ox, oy, oz, b.pos.x, b.pos.y + 1.2, b.pos.z)) return false;
  if (gadgets.domes.length && domeBetween(ox, oy, oz, b.pos.x, b.pos.y + 1.2, b.pos.z)) return false;
  return rayTerrain(ox, oy, oz, dx, dy, dz, d, 2) >= d;
}
function botWantsPickup(b, pk){
  const it = pk.item;
  if (it.t === 'm' || b.ignore.has(pk)) return false;
  let free = 0; for (const s of b.inv) if (!s) free++;
  const armed = hasGun(b);
  if (it.t === 'c' || it.t === 't'){
    if (it.t === 't' && (it.kind === 'hook' || GADGETS[it.kind])) return false;   // bots leave hooks and gadgets alone
    if (b.inv.some(s => s && s.t === it.t && s.kind === it.kind && s.n < stackMax(s))) return true;
    return armed ? free >= 1 : free >= 2;   // keep room for a gun
  }
  if (free > 0) return true;
  let worst = 1e9; for (const s of b.inv) if (s && s.t === 'w') worst = Math.min(worst, weaponScore(s));
  return worst >= 1e9 || weaponScore(it) > worst + 5;
}
function botPickup(b, pk){
  if (!pk.alive) return;
  const it = pk.item;
  if (it.t === 'w' && b.inv.indexOf(null) < 0){
    let wi = -1, worst = 1e9; b.inv.forEach((s, i) => { if (s && s.t === 'w' && weaponScore(s) < worst){ worst = weaponScore(s); wi = i; } });
    if (wi < 0){ wi = b.inv.findIndex(s => s && s.t !== 'w'); if (wi < 0){ b.ignore.add(pk); return; } }
    else if (weaponScore(it) <= worst){ b.ignore.add(pk); return; }
    const old = b.inv[wi]; b.inv[wi] = it; removePickup(pk); spawnPickup(old, b.pos.x + rand(-1, 1), b.pos.y, b.pos.z + rand(-1, 1));
    if (b.slot === wi + 1) refreshTool(b);
    return;
  }
  if (!pickUp(b, pk)) b.ignore.add(pk);
  else refreshTool(b);
}
function botChooseSlot(b, d){
  let best = -1, bs = -1e9;
  for (let i = 0; i < 5; i++){
    const it = b.inv[i]; if (!it || it.t !== 'w') continue;
    let s = weaponScore(it); const k = it.kind;
    if (k === 'shotgun') s += d < 10 ? 40 : (d < 16 ? 0 : -40);
    if (k === 'smg') s += d < 20 ? 20 : (d < 35 ? 0 : -25);
    if (k === 'ar') s += d < 60 ? 15 : 5;
    if (k === 'sniper') s += d > 45 ? 45 : (d > 25 ? 0 : -40);
    if (k === 'pistol') s += d < 40 ? 0 : -10;
    if (k === 'dbl') s += d < 6 ? 45 : (d < 10 ? 0 : -45);
    if (k === 'lmg') s += d < 50 ? 16 : 2;
    if (k === 'crossbow') s += d > 25 && d < 120 ? 20 : -10;
    if (k === 'rocket') s += (d > 12 && d < 90) ? 22 + (b.cover ? 40 : 0) : -60;
    if (it.mag <= 0) s -= d < 25 ? 45 : 15;
    if (s > bs){ bs = s; best = i; }
  }
  return best >= 0 ? best + 1 : 0;
}
function placeWallFacing(b, yaw){ const sy = b.yaw, sp = b.pitch; b.yaw = yaw; b.pitch = 0; const ok = placeBuild(b, buildTarget(b, 'wall')); b.yaw = sy; b.pitch = sp; return ok; }
function botOnDamaged(b, att){
  if (!att || att === b || !att.alive || b.mode === 'bus') return;
  b.lastHitT = game.time;
  if (b.revive && !b.isMate && Math.random() < 0.5) b.revive = null;   // under fire, a bot may abandon the revive
  if (!b.target || b.target === att || !b.visible || Math.random() < 0.4){
    if (b.target !== att){ b.target = att; b.reactT = b.react * 0.6; b.trackT = 0; }
    b.lastSeen.copy(att.pos); b.lostT = 0;
  }
  if (b.useT > 0 && att.pos.distanceTo(b.pos) < 30) b.useT = 0;
  if (b.mode === 'walk' && b.buildCd <= 0 && b.mats >= BUILD_COST && Math.random() < (0.3 + 0.4 * b.skill) * b.buildMul){
    const yaw = Math.atan2(-(att.pos.x - b.pos.x), -(att.pos.z - b.pos.z));
    if (b.hp + b.sh < 70 && b.mats >= 40 && Math.random() < 0.4 + 0.4 * b.tac){ for (let i = 0; i < 4; i++) placeWallFacing(b, yaw + i * PI / 2); }
    else placeWallFacing(b, yaw);
    b.buildCd = rand(2.5, 5) / b.buildMul;
  }
}
function clampToPlay(x, z){
  const sd = dxz(x, z, storm.cx, storm.cz), sr = Math.min(storm.r, 330) * 0.85;
  if (sd > sr && sd > 0){ x = storm.cx + (x - storm.cx) * sr / sd; z = storm.cz + (z - storm.cz) * sr / sd; }
  const r = Math.hypot(x, z), lim = edgeR(x, z) - 12;
  if (r > lim){ x *= lim / r; z *= lim / r; }
  return { x, z };
}
function botThink(b){
  const armed = hasGun(b);
  const sniper = armed && b.inv.some(i => i && i.t === 'w' && i.kind === 'sniper');
  const range = sniper ? 140 : 85;
  if (game.time > b.aggroRollT){ b.aggroOn = game.time > b.calmUntil && Math.random() < b.aggro; b.aggroRollT = game.time + rand(4, 8); }
  const H = b.heard, heardFresh = H && game.time - H.t < 3;
  // --- perception: sight inside a view cone, but anyone we just heard nearby gets noticed regardless of facing
  const cand = [];
  for (const o of CHARS){
    if (o === b || !o.alive || o.mode === 'bus' || o.dummy || o.popup || ally(o, b)) continue;
    if (o.isDecoy && o.owner && (o.owner === b || ally(o.owner, b))) continue;   // our own side's decoy
    if (!armed && o !== b.target) continue;
    // the player's side (and its decoys) is always worth a look; bot-vs-bot fights only in "aggro" moods (the companion always hunts)
    const hot = humanSide(o) || b.isMate || !!o.bait;
    if (!hot && o !== b.target && !b.aggroOn) continue;
    const dx = o.pos.x - b.pos.x, dz = o.pos.z - b.pos.z, dy = o.pos.y - b.pos.y;
    const d = Math.sqrt(dx * dx + dz * dz + dy * dy);
    const heardIt = heardFresh && H.src === o && d < 45;
    // at night an unlit target is seen from about half as far; flashlights and headlights give you away
    const lit = o.isPlayer ? (!!o.flash || o.mode === 'drive') : skyNow.night > 0.4;
    const dark = skyNow.night > 0.05 && !lit ? lerp(1, 0.45, skyNow.night) : 1;
    if (d > (hot ? range : range * 0.7) * dark * (skyNow.visMul || 1) && !heardIt) continue;
    if (o !== b.target && d > 14 && !heardIt){ const a = Math.abs(angDiff(b.yaw, Math.atan2(-dx, -dz))); if (a > 1.6) continue; }
    cand.push([d, o]);
  }
  cand.sort((p, q) => p[0] - q[0]);
  let found = null;
  for (let i = 0; i < Math.min(3, cand.length); i++){ if (losBetween(b, cand[i][1])){ found = cand[i][1]; break; } }
  if (b.target && b.target.alive && found !== b.target && cand.some(c => c[1] === b.target) && losBetween(b, b.target)) found = b.target;
  if (found){ if (found !== b.target){ b.target = found; b.reactT = b.react * (found.isPlayer ? 1.2 : 1); b.trackT = 0; } b.visible = true; b.lostT = 0; b.lastSeen.copy(found.pos); }
  else b.visible = false;
  if (b.target && (!b.target.alive || b.lostT > 5)){ b.target = null; b.visible = false; }
  // --- the enemy ducked behind a build: remember that piece so we can shoot through it
  b.cover = null;
  if (b.target && !b.visible && b.lostT < 6 && b.tac > 0.3){
    const ox = b.pos.x, oy = b.pos.y + 1.55, oz = b.pos.z;
    let dx = b.lastSeen.x - ox, dy = b.lastSeen.y + 1.2 - oy, dz = b.lastSeen.z - oz; const d = Math.hypot(dx, dy, dz);
    if (d < 50 && d > 1){ dx /= d; dy /= d; dz /= d; const r = rayWorld(ox, oy, oz, dx, dy, dz, d); if (r.c && r.c.kind === 'build' && r.t > 0.8){ b.cover = r.c.ref; b.coverPt.set(ox + dx * r.t, oy + dy * r.t, oz + dz * r.t); } }
  }
  // --- losing a trade with healing in the bag: back off, wall up, heal
  if (b.target && b.visible && b.retreatT <= 0){
    const myHP = b.hp + b.sh, tHP = b.target.hp + b.target.sh;
    if (myHP < 50 && tHP > myHP + 25 && hasHeal(b) && b.tac > 0.25 && Math.random() < 0.5){
      b.retreatT = rand(2.5, 4);
      // pop smoke between us and them
      const si = b.inv.findIndex(x => x && x.t === 't' && x.kind === 'smoke');
      if (si >= 0 && b.mode === 'walk'){ throwOrigin(b, _ao); throwItem(b, b.inv[si], _ao.x, _ao.y, _ao.z, (b.target.pos.x - b.pos.x) * 0.12, 3, (b.target.pos.z - b.pos.z) * 0.12); }
    }
  }
  if (b.target && b.useT <= 0){ const s = botChooseSlot(b, b.pos.distanceTo(b.target.pos)); if (s !== b.slot && s !== 0) setSlot(b, s); }
  const outNow = dxz(b.pos.x, b.pos.z, storm.cx, storm.cz) > storm.r - 3;
  // --- heal only out of sight and not while being shot; wall up first if the enemy is still close
  if (b.mode === 'walk' && !b.visible && !outNow && b.useT <= 0 && b.hp + b.sh < 140 && game.time - b.lastHitT > 1.2){
    let ci = -1; for (let i = 0; i < 5; i++){ const it = b.inv[i]; if (it && it.t === 'c' && canUse(b, it)){ ci = i; break; } }
    if (ci >= 0){
      if (b.target && b.lostT < 4 && b.mats >= 40 && b.buildCd <= 0 && Math.random() < b.tac * b.buildMul){ for (let k = 0; k < 4; k++) placeWallFacing(b, b.yaw + k * PI / 2); b.buildCd = 3; }
      setSlot(b, ci + 1); startUse(b);
    }
  }
  // --- hearing: turn toward new noises; investigate if armed and healthy, back away if not
  if (!b.visible && H && H.t > b.heardSeenT && game.time - H.t < 4 && H.src && H.src.alive){
    b.heardSeenT = H.t; b.lookT = 1.4; b.lookX = H.x; b.lookZ = H.z;
    const myHP = b.hp + b.sh;
    if (!armed || myHP < 40){ const fx = b.pos.x - H.x, fz = b.pos.z - H.z, fl = Math.hypot(fx, fz) || 1; const p = clampToPlay(b.pos.x + fx / fl * 30, b.pos.z + fz / fl * 30); b.flee = { x: p.x, z: p.z, until: game.time + 5 }; b.invest = null; }
    else if (!b.target && Math.random() < (0.25 + 0.5 * b.skill) * (H.src.isPlayer || H.src.isRemote || b.aggroOn ? 1 : 0.3)) b.invest = { x: H.x + rand(-4, 4), z: H.z + rand(-4, 4), until: game.time + 12 };
  }
  // --- storm: leave early enough to make it, based on distance and time left
  const nextD = dxz(b.pos.x, b.pos.z, storm.tx, storm.tz);
  const P = PHASES[storm.phase];
  const avail = storm.stage === 'wait' ? storm.timer + (P ? P.shrink * stormK * 0.5 : 0) : storm.timer * 0.5;
  const need = Math.max(0, nextD - storm.tr * 0.7) / (RUN * 0.85) + 6 + (1 - b.skill) * 12;
  if (storm.stage !== 'done' && (outNow || (nextD > storm.tr * 0.85 && need >= avail))){
    if (b.goalType !== 'zone' || !b.goal){ const a = Math.random() * TAU, rr = Math.random() * storm.tr * 0.5; b.goal = { x: storm.tx + Math.cos(a) * rr, z: storm.tz + Math.sin(a) * rr }; b.goalType = 'zone'; }
    b.lootTarget = null;
  } else if (storm.stage === 'done' && outNow){
    b.goal = { x: storm.cx, z: storm.cz }; b.goalType = 'zone';
  } else if (!b.target || !armed){
    if (b.goalType === 'zone') b.goal = null;
    if (b.flee && game.time < b.flee.until){ b.goal = { x: b.flee.x, z: b.flee.z }; b.goalType = 'flee'; b.lootTarget = null; }
    else if (armed && !b.target && b.invest && game.time < b.invest.until && dxz(b.invest.x, b.invest.z, b.pos.x, b.pos.z) > 4){ b.goal = { x: b.invest.x, z: b.invest.z }; b.goalType = 'invest'; b.lootTarget = null; }
    else {
      b.invest = null; b.flee = null;
      if (!b.lootTarget || !b.lootTarget.alive){
        b.lootTarget = null; let bd = armed ? (game.time < b.lootBoostUntil ? 40 : 22) : 70;
        for (const pk of pickups){ if (!pk.alive) continue; const d = dxz(pk.pos.x, pk.pos.z, b.pos.x, b.pos.z); if (d < bd && Math.abs(pk.pos.y - b.pos.y) < 3 && botWantsPickup(b, pk)){ bd = d; b.lootTarget = pk; } }
        b.lootCrate = null;
        for (const cr of crates){ if (cr.opened || b.ignore.has(cr)) continue; const d = dxz(cr.x, cr.z, b.pos.x, b.pos.z) * (cr.tier === 'gold' || cr.tier === 'treasure' ? 0.3 : (cr.tier === 'drop' ? 0.5 : 0.85)); if (d < bd && Math.abs(cr.y - b.pos.y) < 3){ bd = d; b.lootCrate = cr; b.lootTarget = null; } }
      }
      if (b.lootTarget){ b.goal = { x: b.lootTarget.pos.x, z: b.lootTarget.pos.z }; b.goalType = 'loot'; }
      else if (b.lootCrate && !b.lootCrate.opened){ b.goal = { x: b.lootCrate.x, z: b.lootCrate.z }; b.goalType = 'loot'; }
      else if (!b.goal || b.goalType === 'loot' || b.goalType === 'invest' || b.goalType === 'flee' || dxz(b.goal.x, b.goal.z, b.pos.x, b.pos.z) < 3){
        const a = Math.random() * TAU, rr = Math.sqrt(Math.random()) * Math.min(storm.tr, 200) * 0.7;
        b.goal = { x: storm.tx + Math.cos(a) * rr, z: storm.tz + Math.sin(a) * rr }; b.goalType = 'roam';
      }
    }
  }
  // long trip ahead and a free car nearby: go take it
  if (b.mode === 'walk' && !b.target && !b.carGoal && game.time > b.carCheckT && b.goal && dxz(b.goal.x, b.goal.z, b.pos.x, b.pos.z) > 80){
    b.carCheckT = game.time + 2;
    let best = null, bd = 35;
    for (const v of vehicles){
      if (!v.alive || v.driver || (v.reserved && v.reserved !== b && v.reserved.alive)) continue;
      const d = dxz(v.pos.x, v.pos.z, b.pos.x, b.pos.z);
      if (d < bd && Math.abs(v.pos.y - b.pos.y) < 3 && v.hp > v.T.hp * 0.3){ bd = d; best = v; }
    }
    if (best){ b.carGoal = best; best.reserved = b; b.carUntil = game.time + 15; }
  }
  if (b.carGoal && (b.target || !b.carGoal.alive || b.carGoal.driver || game.time > b.carUntil || b.mode !== 'walk')){ if (b.carGoal.reserved === b) b.carGoal.reserved = null; b.carGoal = null; }
  if (b.isMate) mateThink(b);
  else if (b.partner) pairThink(b);
}
function botAct(b, dt){
  let wx = 0, wz = 0, spd = RUN * 0.92;
  if (!b.target) b.mats = Math.min(220, b.mats + dt * 2.5);
  b.buildCd -= dt; b.rampCd -= dt; if (b.retreatT > 0) b.retreatT -= dt;
  const it = b.item;
  const outNow = dxz(b.pos.x, b.pos.z, storm.cx, storm.cz) > storm.r - 2;
  if (b.target && b.target.alive){
    const T = b.target, tp = b.visible ? T.pos : b.lastSeen;
    if (!b.visible){ b.lostT += dt; b.trackT = Math.max(0, b.trackT - dt * 2); } else b.trackT += dt;
    const cover = !b.visible && b.cover && b.cover.hp > 0 ? b.cover : null;
    const dx = tp.x - b.pos.x, dz = tp.z - b.pos.z, d = Math.hypot(dx, dz) || 0.01;
    let aimX = tp.x, aimY = tp.y + 1.15, aimZ = tp.z;
    if (cover){ aimX = b.coverPt.x; aimY = b.coverPt.y; aimZ = b.coverPt.z; }
    const adx = aimX - b.pos.x, adz = aimZ - b.pos.z, ad = Math.hypot(adx, adz) || 0.01;
    const wantYaw = Math.atan2(-adx, -adz), wantPitch = Math.atan2(aimY - (b.pos.y + 1.55), ad);
    const turn = 1 - Math.exp(-dt * (5 + b.skill * 7));
    b.yaw += angDiff(b.yaw, wantYaw) * turn; b.pitch += (wantPitch - b.pitch) * turn;
    const fx = dx / d, fz = dz / d, px = -fz, pz = fx;
    if (it && it.t === 'w'){
      const W = WEAP[it.kind], tHP = T.hp + T.sh;
      const retreat = b.retreatT > 0;
      const vulnerable = T.reloadT > 0 || T.useT > 0 || tHP < 45;
      const pd = PREF[it.kind];
      let fwd = d > pd + 5 ? 1 : (d < pd - 4 ? -0.7 : 0);
      if (retreat) fwd = -1;
      else if (b.visible && vulnerable && b.tac > 0.35) fwd = 1;          // punish reloads, heals and low health
      else if (cover) fwd = d > pd + 6 ? 0.6 : 0;
      else if (!b.visible) fwd = 1;
      if (b.visible && fwd > 0 && b.pos.y - T.pos.y > 2.5 && d < 45) fwd = 0;   // keep the high ground
      let mx = fx, mz = fz;
      if (fwd > 0){ const nt = navGo(b, tp.x, tp.z); const nx = nt.x - b.pos.x, nz = nt.z - b.pos.z, nl = Math.hypot(nx, nz); if (nl > 0.3){ mx = nx / nl; mz = nz / nl; } }
      b.strafeT -= dt;
      if (b.strafeT <= 0){ b.strafe = Math.random() < 0.2 ? 0 : (b.strafe >= 0 ? -1 : 1); b.strafeT = rand(0.35, 1.0) * (1.7 - b.skill); }
      const sniping = it.kind === 'sniper' && d > 35 && b.visible;
      const st = sniping ? 0 : b.strafe;
      wx = mx * fwd + px * st; wz = mz * fwd + pz * st;
      // the enemy is above us: ramp up toward them
      if (!retreat && T.pos.y - b.pos.y > 3 && d < 24 && b.mats >= 20 && b.tac > 0.45 && b.rampCd <= 0 && b.onGround){
        const sy = b.yaw; b.yaw = Math.atan2(-dx, -dz); if (placeBuild(b, buildTarget(b, 'ramp'))) b.climbT = 1.2; b.yaw = sy;
        b.rampCd = 0.45;
      }
      // while climbing our ramps: run straight at the target and hop over ledges
      if (b.climbT > 0){
        b.climbT -= dt; wx = fx; wz = fz;
        if (b.onGround && Math.hypot(b.vel.x, b.vel.z) < 1.5) b.jump = true;
        if (T.pos.y - b.pos.y > 1.5 && d < 24 && b.onGround && b.mats >= 20) b.climbT = Math.max(b.climbT, 0.3);
      }
      if (retreat && b.visible && b.buildCd <= 0 && b.mats >= BUILD_COST){ placeWallFacing(b, Math.atan2(-dx, -dz)); b.buildCd = rand(1.2, 2.2) / b.buildMul; }
      b.aiming = sniping || (d > 18 && (it.kind === 'ar' || it.kind === 'sniper' || it.kind === 'pistol'));
      if (b.aiming) spd = AIM_RUN;
      if (b.onGround && d < 40 && Math.random() < dt * (0.2 + 0.5 * b.tac) * (it.kind === 'shotgun' && d < 12 ? 2 : 1)) b.jump = true;
      // flush them out: lob a grenade at someone hiding behind cover or holding high ground
      if (b.nadeCd > 0) b.nadeCd -= dt;
      else if (b.tac > 0.35 && b.mode === 'walk' && d > 7 && d < 24 && b.lostT < 4 && (cover || !b.visible || T.pos.y - b.pos.y > 2.5)){
        const gi = b.inv.findIndex(x => x && x.t === 't' && x.kind === 'grenade');
        if (gi >= 0){ const sol = ballistic(b, tp.x, tp.y + 0.3, tp.z, 'grenade'); if (sol) throwItem(b, b.inv[gi], _ao.x, _ao.y, _ao.z, sol.x, sol.y, sol.z); }
        b.nadeCd = rand(5, 9);
      }
      if (b.reactT > 0) b.reactT -= dt;
      else if (b.restT > 0) b.restT -= dt;
      else {
        const aimed = Math.abs(angDiff(b.yaw, wantYaw)) < 0.14;
        const canSee = b.visible || cover || b.lostT < 1.2;
        const settled = (it.kind !== 'sniper' && it.kind !== 'crossbow') || b.trackT > 0.55 || cover;
        if (canSee && aimed && settled && ad < EFF[it.kind] * 1.15 && !(it.kind === 'rocket' && ad < 9) && b.reloadT <= 0 && b.equipT <= 0 && b.useT <= 0){
          if (it.mag <= 0){
            if (b.visible && d < 30 && b.mats >= BUILD_COST && b.buildCd <= 0 && Math.random() < b.tac){ placeWallFacing(b, Math.atan2(-dx, -dz)); b.buildCd = 2 / b.buildMul; }
            startReload(b);
          } else if (b.fireCd <= 0){
            const tv = Math.hypot(T.vel.x, T.vel.z);
            let err = (0.012 + (1 - b.skill) * 0.05 + ad * 0.00022 + (T.isPlayer ? 0.004 : 0) + tv * 0.0025) * b.errMul;
            err *= 1 + 1.4 * Math.exp(-b.trackT * 2.2);   // first shots after spotting someone are rushed
            if (!b.onGround) err *= 1.3;
            if (cover) err = 0.01;
            const ox = b.pos.x, oy = b.pos.y + 1.55, oz = b.pos.z;
            const hy = cover ? 0 : (Math.random() < 0.15 * b.skill ? 0.6 : 0);
            let lx = aimX, ly = aimY + hy, lz = aimZ;
            if (W.proj && !cover){   // lead moving targets; aim rockets at the feet, bolts above the head for drop
              const tf = ad / PROJ[W.proj].speed;
              lx += T.vel.x * tf * b.skill; lz += T.vel.z * tf * b.skill;
              ly += W.proj === 'rocket' ? -0.9 : 0.5 * PROJ.bolt.grav * tf * tf;
            }
            _bd.set(lx - ox, ly - oy, lz - oz).normalize();
            coneDir(_bd, err, _w); _bd.copy(_w);
            fireWeapon(b, it, ox, oy, oz, _bd);
            if (W.rate > 3){ b.burstT += 1 / W.rate; if (b.burstT > rand(0.5, 1.3)){ b.burstT = 0; b.restT = rand(0.25, 0.7); } }
            else b.restT = rand(0.05, 0.35) * (1.5 - b.skill);
          }
        } else if (it.mag <= 0 && b.reloadT <= 0) startReload(b);
      }
    } else {
      b.aiming = false;
      if (d < 5 || !hasGun(T)){
        if (d < 14){ wx = fx; wz = fz; if (d < 2.4 && b.swingCd <= 0){ if (b.slot !== 0) setSlot(b, 0); const ox = b.pos.x, oy = b.pos.y + 1.4, oz = b.pos.z; let ax = tp.x - ox, ay = tp.y + 1.1 - oy, az = tp.z - oz; const l = Math.hypot(ax, ay, az) || 1; pickaxeHit(b, ox, oy, oz, ax / l, ay / l, az / l); } }
        else if (b.goal){ const gx = b.goal.x - b.pos.x, gz = b.goal.z - b.pos.z, gl = Math.hypot(gx, gz) || 1; wx = gx / gl; wz = gz / gl; }
      } else {
        // a pickaxe against a gun: get away, still heading for loot
        wx = -fx; wz = -fz;
        if (b.goal){ const nt = navGo(b, b.goal.x, b.goal.z); const gx = nt.x - b.pos.x, gz = nt.z - b.pos.z, gl = Math.hypot(gx, gz) || 1; wx += gx / gl * 0.9; wz += gz / gl * 0.9; }
      }
    }
    if (outNow){ const zx = storm.cx - b.pos.x, zz = storm.cz - b.pos.z, zl = Math.hypot(zx, zz) || 1; wx = zx / zl + wx * 0.3; wz = zz / zl + wz * 0.3; }
  } else {
    b.target = null; b.aiming = false; b.trackT = 0;
    if (b.useT > 0){ wx = 0; wz = 0; }
    else if (b.carGoal){
      const v = b.carGoal, d = dxz(v.pos.x, v.pos.z, b.pos.x, b.pos.z);
      if (d < v.T.hw + 1.7){ b.carGoal = null; if (enterVehicle(b, v)) return; }
      else { const nt = navGo(b, v.pos.x, v.pos.z); const nx = nt.x - b.pos.x, nz = nt.z - b.pos.z, nl = Math.hypot(nx, nz) || 1; wx = nx / nl; wz = nz / nl; }
    }
    else if (b.goal){
      const d = dxz(b.goal.x, b.goal.z, b.pos.x, b.pos.z);
      if (d < 1.3){ if (b.goalType === 'loot' && b.lootTarget && b.lootTarget.alive) botPickup(b, b.lootTarget); b.lootTarget = null; b.goal = null; }
      else { const nt = navGo(b, b.goal.x, b.goal.z); const nx = nt.x - b.pos.x, nz = nt.z - b.pos.z, nl = Math.hypot(nx, nz) || 1; wx = nx / nl; wz = nz / nl; }
      if (b.goalType === 'roam') spd = RUN * 0.8;
      else if (b.goalType === 'invest') spd = RUN * 0.85;
      else if (b.goalType === 'follow' || b.goalType === 'revive' || b.goalType === 'ping') spd = RUN * (b.isMate ? 1.08 : 1);
    }
    if (b.lookT > 0){ b.lookT -= dt; b.yaw = lerpAngle(b.yaw, Math.atan2(-(b.lookX - b.pos.x), -(b.lookZ - b.pos.z)), dt * 8); }
    else if (wx || wz) b.yaw = lerpAngle(b.yaw, Math.atan2(-wx, -wz), dt * 6);
    b.pitch *= 0.9;
    if (b.useT <= 0 && hasGun(b)){ const cur = b.item; if (!cur || cur.t !== 'w') setSlot(b, botChooseSlot(b, 25)); }
  }
  if (b.lootTarget && b.lootTarget.alive && dxz(b.pos.x, b.pos.z, b.lootTarget.pos.x, b.lootTarget.pos.z) < 1.6 && Math.abs(b.lootTarget.pos.y - b.pos.y) < 2){ botPickup(b, b.lootTarget); b.lootTarget = null; if (b.goalType === 'loot') b.goal = null; }
  if (b.lootCrate){ const cr = b.lootCrate; if (cr.opened) b.lootCrate = null; else if (dxz(b.pos.x, b.pos.z, cr.x, cr.z) < 1.9 && Math.abs(cr.y - b.pos.y) < 2){ openCrate(b, cr); b.lootCrate = null; b.lootBoostUntil = game.time + 8; if (b.goalType === 'loot') b.goal = null; } }
  b.chkT -= dt;
  if (b.chkT <= 0){
    b.chkT = 0.6;
    const moved = dxz(b.pos.x, b.pos.z, b.chkX, b.chkZ);
    if ((wx || wz) && moved < 0.8){
      b.stuckT++;
      if (b.onGround) b.jump = true;
      const fl = Math.hypot(wx, wz) || 1;
      const rw = rayWorld(b.pos.x, b.pos.y + 1.0, b.pos.z, wx / fl, 0, wz / fl, 2.2);
      if (rw.c && rw.c.kind === 'build'){ damageBuild(rw.c.ref, 60); b.swingAnim = 0.45; }
      if (b.stuckT >= 2){
        const base = Math.atan2(wz, wx), clear = findClearDir(b, base);
        b.detourA = clear !== null ? angDiff(base, clear) : (Math.random() < 0.5 ? 1 : -1) * rand(1.2, 2.0);
        // boxed in with no way around: build a ramp and climb over
        if (clear === null && b.mats >= BUILD_COST && b.tac > 0.5){ const sy = b.yaw; b.yaw = Math.atan2(-wx, -wz); if (placeBuild(b, buildTarget(b, 'ramp'))) b.detourT = 0; b.yaw = sy; }
        b.detourT = rand(1.0, 1.8); b.stuckT = 0;
        if (b.goalType === 'loot' && b.lootTarget){ b.ignore.add(b.lootTarget); b.lootTarget = null; b.goal = null; }
        if (b.goalType === 'loot' && b.lootCrate){ b.ignore.add(b.lootCrate); b.lootCrate = null; b.goal = null; }
      }
    } else b.stuckT = 0;
    b.chkX = b.pos.x; b.chkZ = b.pos.z;
  }
  if (b.detourT > 0){ b.detourT -= dt; const l = Math.hypot(wx, wz); if (l > 0){ const a = Math.atan2(wz, wx) + b.detourA; wx = Math.cos(a); wz = Math.sin(a); } }
  const l = Math.hypot(wx, wz); if (l > 1){ wx /= l; wz /= l; }
  if (b.useT > 0) spd = 3;
  if (b.speedT > 0) spd *= 1.25;
  if (it && it.t === 'w') spd *= WEAP[it.kind].move || 1;
  const k = b.onGround ? 1 - Math.exp(-12 * dt) : 1 - Math.exp(-2.5 * dt);
  b.vel.x += (wx * spd - b.vel.x) * k; b.vel.z += (wz * spd - b.vel.z) * k;
  if (b.jump && b.onGround){ b.vel.y = JUMP_V; b.onGround = false; }
  b.jump = false;
}
function findClearDir(b, base){
  let best = null, bestScore = -1e9;
  for (let i = 1; i < 12; i++){
    const a = base + (i % 2 ? 1 : -1) * Math.ceil(i / 2) * (PI / 6);
    const r = rayWorld(b.pos.x, b.pos.y + 1.0, b.pos.z, Math.cos(a), 0, Math.sin(a), 8);
    const free = r.c ? r.t : 8;
    const score = free - Math.abs(angDiff(base, a)) * 1.5;
    if (free > 3 && score > bestScore){ bestScore = score; best = a; }
  }
  return best;
}
function updateBot(b, dt){
  if (!b.alive) return;
  if (b.isMate && mateSpecial(b, dt)) return;
  if (b.mode === 'down'){ downedBot(b, dt); return; }
  if (b.revive){ if (reviveTick(b, dt)) return; }
  if (b.mode === 'bus'){ if (bus.time >= b.dropT || bus.done) exitBus(b); else b.pos.copy(bus.pos); return; }
  if (b.mode === 'sky' || b.mode === 'glide'){
    const dx = b.landX - b.pos.x, dz = b.landZ - b.pos.z, d = Math.hypot(dx, dz);
    const sp = b.mode === 'sky' ? 22 : 13, want = Math.min(sp, d * 1.5), k = 1 - Math.exp(-2.5 * dt);
    b.vel.x += ((d > 0.1 ? dx / d * want : 0) - b.vel.x) * k; b.vel.z += ((d > 0.1 ? dz / d * want : 0) - b.vel.z) * k;
    if (d > 1) b.yaw = lerpAngle(b.yaw, Math.atan2(-dx, -dz), dt * 3);
    return;
  }
  b.thinkT -= dt;
  if (b.thinkT <= 0){ b.thinkT = 0.22 + Math.random() * 0.1; botThink(b); }
  if (b.mode === 'drive') botDrive(b, dt);
  else botAct(b, dt);
}
// driving: steer along the route, look ahead for obstacles, back up when stuck,
// bail out to fight, or (if bold) try to run the enemy over first
function botDrive(b, dt){
  const v = b.vehicle;
  if (!v || !v.alive){ b.mode = 'walk'; b.vehicle = null; return; }
  b.yaw = v.yaw; b.pitch = 0;
  const T = b.target;
  let gx, gz, ram = false;
  if (T && T.alive && b.visible){
    const d = dxz(T.pos.x, T.pos.z, b.pos.x, b.pos.z);
    if (!b.ramDecided){ b.ramDecided = true; b.ramUntil = (b.tac > 0.55 && T.mode !== 'drive' && v.hp > v.T.hp * 0.4 && Math.random() < 0.6) ? game.time + 6 : 0; if (b.ramUntil) sfxCarHorn(v.pos.x, v.pos.y + 1, v.pos.z, false); }
    if (game.time < b.ramUntil && d < 70){ gx = T.pos.x; gz = T.pos.z; ram = true; }
    else { exitVehicle(b, false); b.ramDecided = false; return; }
  } else b.ramDecided = false;
  if (!ram){
    if (!b.goal || v.hp < v.T.hp * 0.25 || dxz(b.goal.x, b.goal.z, b.pos.x, b.pos.z) < 18){ exitVehicle(b, false); return; }
    const nt = navGo(b, b.goal.x, b.goal.z); gx = nt.x; gz = nt.z;
  }
  let diff = angDiff(v.yaw, Math.atan2(-(gx - v.pos.x), -(gz - v.pos.z)));
  let thr = Math.abs(diff) > 1.3 ? 0.35 : 1;
  const fx = -Math.sin(v.yaw), fz = -Math.cos(v.yaw), oy = v.pos.y + 1.0;
  const look = 5 + Math.abs(v.speed) * 0.5;
  const ahead = rayWorld(v.pos.x + fx * v.T.hl, oy, v.pos.z + fz * v.T.hl, fx, 0, fz, look), hitT = ahead.t, hitC = ahead.c;
  if (hitC && !hitC.ramp && !(hitC.kind === 'build' && Math.abs(v.speed) > v.T.smash)){
    const aL = v.yaw + 0.6, aR = v.yaw - 0.6;
    const l = rayWorld(v.pos.x, oy, v.pos.z, -Math.sin(aL), 0, -Math.cos(aL), look + v.T.hl); const dl = l.c ? l.t : 99;
    const r = rayWorld(v.pos.x, oy, v.pos.z, -Math.sin(aR), 0, -Math.cos(aR), look + v.T.hl); const dr = r.c ? r.t : 99;
    diff = dl >= dr ? 1.2 : -1.2;
    if (hitT < 3.5) thr = 0.3;
  }
  if (b.revT > 0){ b.revT -= dt; b.drvThr = -1; b.drvSteer = diff >= 0 ? -1 : 1; return; }
  if (Math.abs(v.speed) < 1.5 && thr > 0.3){
    b.drvStuck += dt;
    if (b.drvStuck > 1.2){ b.drvStuck = 0; b.revT = 1.2; if (++b.drvStuckN > 4){ b.drvStuckN = 0; exitVehicle(b, false); return; } }
  } else { b.drvStuck = 0; if (Math.abs(v.speed) > 8) b.drvStuckN = 0; }
  b.drvThr = thr; b.drvSteer = clamp(diff * 2.2, -1, 1);
}

/* =================== duo =================== */
// A bot companion shares the player's team: it jumps with you, follows, fights, shares heals and picks you up.
// In duo every team (enemy bots go in pairs too) can be wounded first and revived by the partner.
const MATE_NAMES = ['Искра', 'Бриз', 'Кедр', 'Ворон', 'Гроза', 'Сокол', 'Полынь', 'Янтарь'];
const REVIVE_T = 4.5, BLEED = 2.6, DOWN_SPD = 1.5;
const duoPing = { on: false, x: 0, y: 0, z: 0, until: 0 };
const pingMark = (function(){
  const g = new THREE.Group();
  const beam = new THREE.Mesh(new THREE.CylinderGeometry(0.35, 0.35, 26, 10, 1, true), new THREE.MeshBasicMaterial({ color: 0x4fb4ff, transparent: true, opacity: 0.35, depthWrite: false, side: THREE.DoubleSide }));
  beam.position.y = 13;
  const ring = new THREE.Mesh(new THREE.RingGeometry(0.9, 1.3, 24), new THREE.MeshBasicMaterial({ color: 0x4fb4ff, transparent: true, opacity: 0.9, depthWrite: false, side: THREE.DoubleSide }));
  ring.rotation.x = -PI / 2; ring.position.y = 0.08;
  g.add(beam, ring); g.visible = false; scene.add(g); return g;
})();
const nameCls = (c) => c && c.isPlayer ? 'me' : (c && c.isMate ? 'mt' : '');
function setupDuo(){
  mate = new Char(false, pick(MATE_NAMES), randomLook()); initBot(mate);
  Object.assign(mate, { isMate: true, team: 0, skill: 0.82, react: 0.3, errMul: 0.85, buildMul: 1, tac: 0.75, hearing: 1.1, aggro: 1, calmUntil: 0, dropT: 1e9, shareT: 25, tpT: 0, dropDelay: 0.45 });
  const tag = textSprite(mate.name, 256, 64, 'bold 38px "Russo One", Arial, sans-serif', 'rgba(10,40,80,0.82)', '#9fd8ff');
  tag.material.depthTest = false; tag.renderOrder = 20; tag.scale.set(1.5, 0.375, 1); tag.position.y = 2.75; mate.m.root.add(tag); mate.tag = tag;
  bots.push(mate); CHARS.push(mate);
}
// enemies in duo jump, land and roam in pairs, and pick each other up
function pairEnemies(list){
  for (let i = 0; i < list.length; i++) list[i].team = 1 + i;
  if (!settings.duo) return;
  for (let i = 0; i + 1 < list.length; i += 2){
    const a = list[i], b = list[i + 1]; b.team = a.team; a.partner = b; b.partner = a;
    b.landX = a.landX + rand(-4, 4); b.landZ = a.landZ + rand(-4, 4); b.dropT = a.dropT + rand(0.2, 0.6);
  }
}
function pairThink(b){
  const pt = b.partner; if (!pt || !pt.alive || b.mode !== 'walk') return;
  if (pt.mode === 'down'){
    if (!(b.target && b.visible && b.pos.distanceTo(b.target.pos) < 10)){ b.target = null; b.visible = false; b.goal = { x: pt.pos.x, z: pt.pos.z }; b.goalType = 'revive'; b.lootTarget = null; b.lootCrate = null; }
    if (!b.revive && b.pos.distanceTo(pt.pos) < 2.1) b.revive = { tg: pt, t: 0 };
    return;
  }
  if (!b.target && pt.mode === 'walk' && b.goalType !== 'zone' && dxz(b.pos.x, b.pos.z, pt.pos.x, pt.pos.z) > 24){ b.goal = { x: pt.pos.x + rand(-4, 4), z: pt.pos.z + rand(-4, 4) }; b.goalType = 'follow'; b.lootTarget = null; b.lootCrate = null; }
}
function mateThink(b){
  const p = player; if (!p || !p.alive || b.mode !== 'walk') return;   // after the player is out the companion plays on its own
  b.flee = null; b.invest = null;   // a companion never runs off on its own
  const d = dxz(b.pos.x, b.pos.z, p.pos.x, p.pos.z);
  if (p.mode === 'down'){
    // help first, unless an enemy is right on top of us
    if (!(b.target && b.visible && b.pos.distanceTo(b.target.pos) < 12)){ b.target = null; b.visible = false; b.goal = { x: p.pos.x, z: p.pos.z }; b.goalType = 'revive'; b.lootTarget = null; b.lootCrate = null; b.carGoal = null; }
    return;
  }
  if (b.target && d > 45){ b.target = null; b.visible = false; }   // too far from the player: regroup
  if (b.target && b.visible) return;
  if (duoPing.on && game.time < duoPing.until){
    if (dxz(b.pos.x, b.pos.z, duoPing.x, duoPing.z) > 3.5){ b.goal = { x: duoPing.x, z: duoPing.z }; b.goalType = 'ping'; b.lootTarget = null; b.lootCrate = null; b.carGoal = null; }
    else { b.goal = null; b.goalType = 'hold'; }
    return;
  }
  if (duoPing.on){ duoPing.on = false; pingMark.visible = false; }
  // loot only around the player, otherwise keep to their shoulder
  const lootNear = (b.lootTarget && b.lootTarget.alive && dxz(b.lootTarget.pos.x, b.lootTarget.pos.z, p.pos.x, p.pos.z) < 16) || (b.lootCrate && !b.lootCrate.opened && dxz(b.lootCrate.x, b.lootCrate.z, p.pos.x, p.pos.z) < 16);
  if (d > 12 || !lootNear){
    b.lootTarget = null; b.lootCrate = null;
    if (d > 6){ const fx = -Math.sin(p.yaw), fz = -Math.cos(p.yaw); b.goal = { x: p.pos.x - fx * 3.5 + fz * 2.5, z: p.pos.z - fz * 3.5 - fx * 2.5 }; b.goalType = 'follow'; }
    else if (b.goalType !== 'loot'){ b.goal = null; b.goalType = ''; }
  }
}
// bus, sky and revive-start handling for the companion; returns true when the frame is fully handled
function mateSpecial(b, dt){
  const p = player;
  if (b.mode === 'bus'){
    if ((p && p.mode !== 'bus') || bus.done){ b.dropDelay -= dt; if (b.dropDelay <= 0 || bus.done){ exitBus(b); b.vel.x += rand(-2, 2); } else b.pos.copy(bus.pos); }
    else b.pos.copy(bus.pos);
    return true;
  }
  if (p && p.alive && (b.mode === 'sky' || b.mode === 'glide')){ b.landX = p.pos.x + 4; b.landZ = p.pos.z + 3; }
  if (b.mode === 'walk' && p && p.alive && p.mode === 'down' && !b.revive && b.pos.distanceTo(p.pos) < 2.1) b.revive = { tg: p, t: 0 };
  return false;
}
function reviveTick(c, dt){
  const r = c.revive, tg = r.tg;
  if (!tg.alive || tg.mode !== 'down' || c.mode !== 'walk' || c.pos.distanceTo(tg.pos) > 2.8){ c.revive = null; return false; }
  r.t += dt; c.aiming = false;
  const k = 1 - Math.exp(-10 * dt); c.vel.x -= c.vel.x * k; c.vel.z -= c.vel.z * k;
  c.yaw = lerpAngle(c.yaw, Math.atan2(-(tg.pos.x - c.pos.x), -(tg.pos.z - c.pos.z)), dt * 8);
  if (r.t >= REVIVE_T){ c.revive = null; reviveChar(tg); }
  return true;
}
function downedBot(b, dt){
  const pt = b.isMate ? (player && player.alive && player.mode !== 'down' ? player : null) : partnerOf(b);
  let wx = 0, wz = 0;
  if (pt && pt.mode === 'walk'){
    const d = dxz(pt.pos.x, pt.pos.z, b.pos.x, b.pos.z);
    if (d > 2.2){ const nt = navGo(b, pt.pos.x, pt.pos.z); const nx = nt.x - b.pos.x, nz = nt.z - b.pos.z, nl = Math.hypot(nx, nz) || 1; wx = nx / nl; wz = nz / nl; }
  }
  const k = 1 - Math.exp(-8 * dt); b.vel.x += (wx * DOWN_SPD - b.vel.x) * k; b.vel.z += (wz * DOWN_SPD - b.vel.z) * k;
  if (wx || wz) b.yaw = lerpAngle(b.yaw, Math.atan2(-wx, -wz), dt * 4);
}
function reviveTarget(p){
  if (!settings.duo || !mate || !mate.alive || mate.mode !== 'down' || p.mode !== 'walk' || p.revive) return null;
  return p.pos.distanceTo(mate.pos) < 2.6 ? mate : null;
}
// T / "Сюда": send the companion to the spot under the crosshair; again to call it back
function duoCommand(){
  if (!settings.duo || !mate || !mate.alive || !player || !player.alive || game.mode !== 'br') return;
  if (duoPing.on){ duoPing.on = false; pingMark.visible = false; mate.goal = null; feed(`<b class="me">${esc(player.name)}</b>: за мной!` + (mate.isRemote ? '' : ` · <b class="mt">${esc(mate.name)}</b>: иду к тебе`), true); sTone(880, 660, 0.12, 0.1, 'triangle', { prio: true }); if (mate.isRemote) netEv('pg', [0]); return; }
  const o = camShotOrigin(), h = traceShot(o.x, o.y, o.z, camDir.x, camDir.y, camDir.z, 220, player);
  const t = Math.min(h.t, 220); let x = o.x + camDir.x * t, z = o.z + camDir.z * t;
  const rr = Math.hypot(x, z), lim = edgeR(x, z) - 5; if (rr > lim){ x *= lim / rr; z *= lim / rr; }   // keep the spot on land
  duoPing.on = true; duoPing.x = x; duoPing.z = z; duoPing.y = Math.max(terrainH(x, z), o.y + camDir.y * t - 0.2); duoPing.until = game.time + 30;
  pingMark.position.set(x, duoPing.y, z); pingMark.visible = true;
  feed(`<b class="me">${esc(player.name)}</b>: сюда!` + (mate.isRemote ? '' : ` · <b class="mt">${esc(mate.name)}</b>: понял, иду`), true);
  sTone(660, 990, 0.12, 0.12, 'triangle', { prio: true });
  if (mate.isRemote) netEv('pg', [1, r2(x), r2(duoPing.y), r2(z)]);
}
function duoTick(dt){
  if (!settings.duo || game.mode !== 'br') return;
  // the wounded bleed out unless picked up in time
  for (const c of CHARS){
    if (!c.alive || c.mode !== 'down' || c.isRemote || c.netPuppet) continue;   // online: their own game bleeds them
    c.hp -= BLEED * dt;
    if (c.hp <= 0){ c.hp = 0; kill(c, c.downBy && c.downBy.alive ? c.downBy : null, c.downW || 'Ранение'); }
  }
  const p = player; if (!p) return;
  if (p.revive){
    const r = p.revive, tg = r.tg;
    if (!tg.alive || tg.mode !== 'down' || p.mode !== 'walk' || p.pos.distanceTo(tg.pos) > 2.8 || mouseL) p.revive = null;
    else { r.t += dt; if (r.t >= REVIVE_T){ p.revive = null; reviveChar(tg); if (ms && !ms.done) ms.revives++; } }
  }
  if (duoPing.on){ pingMark.scale.setScalar(1 + Math.sin(wall * 5) * 0.08); if (game.time > duoPing.until){ duoPing.on = false; pingMark.visible = false; } }
  const m = mate; if (!m || !m.alive || !p.alive || m.isRemote) return;
  // share: a heal when you're hurt, a spare gun when you have none
  if (m.mode === 'walk' && p.mode === 'walk' && game.time > m.shareT && !(m.target && m.visible) && m.pos.distanceTo(p.pos) < 7){
    let give = null;
    if (p.hp + p.sh < 110){
      const i = m.inv.findIndex(it => it && it.t === 'c' && (CONS[it.kind].hp || CONS[it.kind].sh) && canUse(p, it));
      if (i >= 0){ const it = m.inv[i]; if (it.n > 1){ it.n--; give = newCons(it.kind, 1); } else { give = it; m.inv[i] = null; refreshTool(m); } }
    }
    if (!give && !p.inv.some(it => it && it.t === 'w')){
      const guns = m.inv.map((it, i) => [it, i]).filter(e => e[0] && e[0].t === 'w');
      if (guns.length >= 2){ guns.sort((a, b) => weaponScore(a[0]) - weaponScore(b[0])); give = guns[0][0]; m.inv[guns[0][1]] = null; if (m.slot === guns[0][1] + 1) setSlot(m, 0); refreshTool(m); }
    }
    if (give){
      const fx = p.pos.x - m.pos.x, fz = p.pos.z - m.pos.z, fl = Math.hypot(fx, fz) || 1;
      spawnPickup(give, m.pos.x + fx / fl * 1.4, m.pos.y, m.pos.z + fz / fl * 1.4);
      centerMsg('', m.name + ': держи, пригодится!', 1.8); sTone(990, 1320, 0.1, 0.1, 'triangle', { prio: true });
      m.shareT = game.time + 30;
    } else m.shareT = game.time + 3;
  }
  // a companion left far behind (you drove off, say) catches up out of sight
  if (m.mode === 'walk' && (p.mode === 'walk' || p.mode === 'drive') && !(m.target && m.visible) && game.time > m.tpT && dxz(m.pos.x, m.pos.z, p.pos.x, p.pos.z) > 110){
    m.tpT = game.time + 15;
    for (let k = 0; k < 8; k++){
      const a = p.yaw + PI + rand(-0.8, 0.8), r = rand(9, 14), x = p.pos.x - Math.sin(a) * r, z = p.pos.z - Math.cos(a) * r;
      if (insideHouse(x, z, 1.2) || terrainH(x, z) < 0.2) continue;
      m.pos.set(x, supportHeight(x, z, terrainH(x, z) + 30) + 0.1, z); m.vel.set(0, 0, 0); m.goal = null;
      centerMsg('', m.name + ' догнал тебя', 1.5); break;
    }
  }
}

/* =================== death replay =================== */
// The last seconds of a battle-royale match are recorded: everyone's position and aim, shots, explosions and the hits
// the player takes. When an opponent eliminates the player, the simulation pauses and the scene plays back from over
// that opponent's shoulder, slowing down for the final shots; a recap then says who, with what, from how far,
// how much health they had left and how the fight went.
const REC_SPAN = 6.5, REC_STEP = 0.05, REPLAY_LEN = 4.6;
const rec = { frames: [], shots: [], hits: [], dealt: new Map(), acc: 0, on: false };
function recReset(){ rec.frames.length = 0; rec.shots.length = 0; rec.hits.length = 0; rec.dealt = new Map(); rec.acc = 0; rec.on = false; }
function recTick(dt){
  const p = player;
  rec.on = game.mode === 'br' && !!p && p.alive && game.state === 'play' && !net.on;   // online the world can't pause for a replay
  if (!rec.on) return;
  rec.acc += dt; if (rec.acc < REC_STEP) return; rec.acc = 0;
  const chars = [], vehs = [];
  for (const c of CHARS){
    if (!c.alive || c.mode === 'bus') continue;
    const v = c.mode === 'drive' ? c.vehicle : null;
    chars.push([c, c.pos.x, c.pos.y, c.pos.z, v ? v.yaw : c.yaw, v ? v.pitch : c.pitch, c.mode, c.slot, v ? v.roll : 0]);
  }
  for (const v of vehicles) if (v.alive) vehs.push([v, v.pos.x, v.pos.y, v.pos.z, v.yaw, v.pitch, v.roll]);
  rec.frames.push({ t: game.time, chars, vehs });
  const cut = game.time - REC_SPAN;
  while (rec.frames.length && rec.frames[0].t < cut) rec.frames.shift();
  while (rec.shots.length && rec.shots[0].t < cut) rec.shots.shift();
  while (rec.hits.length && rec.hits[0].t < game.time - 20) rec.hits.shift();
}
function recShot(ch, kind, sx, sy, sz, ex, ey, ez){ if (rec.on) rec.shots.push({ t: game.time, ch, kind, a: [sx, sy, sz, ex, ey, ez] }); }
function recBoom(x, y, z){ if (rec.on) rec.shots.push({ t: game.time, boom: [x, y, z] }); }
function recHit(tg, att, amt, head, wname){
  if (!rec.on) return;
  if (tg === player) rec.hits.push({ t: game.time, att: att && att !== player ? att : null, amt, head: !!head, w: wname, x: player.pos.x, y: player.pos.y, z: player.pos.z });
  else if (att === player){ const e = rec.dealt.get(tg) || { amt: 0, n: 0 }; e.amt += amt; e.n++; rec.dealt.set(tg, e); }
}
function startReplay(killer, wname, done){
  const F = rec.frames;
  if (!killer || killer === player || F.length < 6 || !F.some(f => f.chars.some(e => e[0] === killer))){ return false; }
  const tEnd = F[F.length - 1].t, t0 = Math.max(F[0].t, tEnd - REPLAY_LEN);
  const R = game.replay = { killer, wname, t0, t: t0, tEnd: tEnd + 0.6, frameI: 0, shotI: 0, hitI: 0, posed: new Set(), posedV: new Set(), kyaw: killer.yaw, kpitch: 0, kx: killer.pos.x, ky: killer.pos.y, kz: killer.pos.z, done, hudWas: H.hud.hidden };
  while (R.shotI < rec.shots.length && rec.shots[R.shotI].t < t0) R.shotI++;
  while (R.hitI < rec.hits.length && rec.hits[R.hitI].t < t0) R.hitI++;
  if (document.pointerLockElement) document.exitPointerLock();
  H.hud.hidden = true; $('replayUI').hidden = false;
  $('rpName').textContent = killer.name; $('rpW').textContent = wname || '';
  $('rpHint').textContent = touchMode ? 'Коснись, чтобы пропустить' : 'Пробел — пропустить';
  return true;
}
function poseReplay(c, e, eb, k){
  const m = c.m, R = game.replay;
  m.root.visible = true; R.posed.add(c);
  const x = lerp(e[1], eb[1], k), y = lerp(e[2], eb[2], k), z = lerp(e[3], eb[3], k), yaw = lerpAngle(e[4], eb[4], k), pitch = lerp(e[5], eb[5], k), mode = e[6];
  m.root.position.set(x, y, z);
  if (c === R.killer){ R.kx = x; R.ky = y; R.kz = z; R.kyaw = yaw; R.kpitch = mode === 'drive' ? 0 : pitch; R.kdrive = mode === 'drive'; }
  const sp = Math.hypot(eb[1] - e[1], eb[3] - e[3]) / REC_STEP;
  c._rpPh = (c._rpPh || 0) + sp * 0.03;
  m.beam.visible = false; m.glider.visible = mode === 'glide';
  if (mode === 'drive'){
    m.root.rotation.set(pitch, yaw, lerp(e[8], eb[8], k));
    m.legL.rotation.set(PI / 2 - 0.15, 0, 0.12); m.legR.rotation.set(PI / 2 - 0.15, 0, -0.12); m.armL.rotation.set(1.15, 0, 0.35); m.armR.rotation.set(1.15, 0, -0.35);
    m.gun.visible = false; m.pick.visible = false; return;
  }
  if (mode === 'down'){
    m.root.rotation.set(-1.25, yaw, 0); m.root.position.y += 0.38;
    m.armL.rotation.set(PI * 0.85, 0, 0.2); m.armR.rotation.set(PI * 0.85, 0, -0.2); m.legL.rotation.x = 0; m.legR.rotation.x = 0;
    m.gun.visible = false; m.pick.visible = false; return;
  }
  m.root.rotation.set(mode === 'sky' ? -0.9 : 0, yaw, 0);
  const legSw = Math.sin(c._rpPh) * Math.min(1, sp / 5) * 0.75;
  m.legL.rotation.x = legSw; m.legR.rotation.x = -legSw;
  const walk = mode === 'walk';
  m.gun.visible = walk && e[7] > 0; m.pick.visible = walk && e[7] === 0;
  if (mode === 'glide'){ m.armL.rotation.set(PI * 0.95, 0, 0.25); m.armR.rotation.set(PI * 0.95, 0, -0.25); }
  else if (mode === 'sky'){ m.armL.rotation.set(0, 0, -1.3); m.armR.rotation.set(0, 0, 1.3); }
  else if (m.gun.visible){ const a = PI / 2 + pitch; m.armR.rotation.set(a, 0, 0); m.armL.rotation.set(a, 0, 0.55); }
  else { m.armR.rotation.set(-legSw * 0.8 + 0.35, 0, -0.08); m.armL.rotation.set(legSw * 0.8, 0, 0.08); }
}
function replayTick(dt){
  const R = game.replay; if (!R) return;
  const slow = R.t > R.tEnd - 1.9;   // the final shots in slow motion
  R.t += dt * (slow ? 0.42 : 1);
  const F = rec.frames; let i = R.frameI;
  while (i < F.length - 2 && F[i + 1].t <= R.t) i++;
  R.frameI = i;
  const a = F[i], b = F[Math.min(i + 1, F.length - 1)], k = b.t > a.t ? clamp((R.t - a.t) / (b.t - a.t), 0, 1) : 0;
  const seen = new Set();
  for (const e of a.chars){ const c = e[0]; poseReplay(c, e, b.chars.find(q => q[0] === c) || e, k); seen.add(c); }
  for (const c of R.posed) if (!seen.has(c)) c.m.root.visible = false;   // gone by this moment (or not yet arrived)
  for (const e of a.vehs){ const v = e[0], eb = b.vehs.find(q => q[0] === v) || e; R.posedV.add(v); v.m.root.position.set(lerp(e[1], eb[1], k), lerp(e[2], eb[2], k), lerp(e[3], eb[3], k)); v.m.root.rotation.set(lerp(e[5], eb[5], k), lerpAngle(e[4], eb[4], k), lerp(e[6], eb[6], k)); }
  while (R.shotI < rec.shots.length && rec.shots[R.shotI].t <= R.t){
    const s = rec.shots[R.shotI++];
    if (s.boom) burst(s.boom[0], s.boom[1], s.boom[2], 0xffb347, 22, 7, 0.25, 0.7);
    else { tracer(s.a[0], s.a[1], s.a[2], s.a[3], s.a[4], s.a[5], s.ch === player); if (s.ch === R.killer) sfxGun(s.kind, s.a[0], s.a[1], s.a[2], false); }
  }
  while (R.hitI < rec.hits.length && rec.hits[R.hitI].t <= R.t){ const h = rec.hits[R.hitI++]; burst(h.x, h.y + 1.3, h.z, h.head ? 0xffc83d : 0xff5a5a, h.head ? 10 : 5, 3, 0.1, 0.45); }
  $('rpFill').style.width = (clamp((R.t - R.t0) / (R.tEnd - R.t0), 0, 1) * 100).toFixed(1) + '%';
  $('replayUI').classList.toggle('slow', slow);
  if (R.t >= R.tEnd) endReplay();
}
// over the opponent's shoulder, looking where they aimed
function replayCamera(dt){
  const R = game.replay;
  const yaw = R.kyaw, pitch = clamp(R.kpitch, -0.9, 0.9), cp = Math.cos(pitch);
  const dx = -Math.sin(yaw) * cp, dy = Math.sin(pitch), dz = -Math.cos(yaw) * cp;
  const back = R.kdrive ? 7 : 3.6, right = R.kdrive ? 0 : 0.9, up = R.kdrive ? 1.6 : 0.5;
  const px = R.kx, py = R.ky + 1.6, pz = R.kz, rx = Math.cos(yaw), rz = -Math.sin(yaw);
  let cx = px + rx * right - dx * back, cy = py + up - dy * back, cz = pz + rz * right - dz * back;
  let vx = cx - px, vy = cy - py, vz = cz - pz; const len = Math.hypot(vx, vy, vz);
  if (len > 0.01){ vx /= len; vy /= len; vz /= len; const w = rayWorld(px, py, pz, vx, vy, vz, len + 0.3); if (w.c){ const t = Math.max(0.3, w.t - 0.3); cx = px + vx * t; cy = py + vy * t; cz = pz + vz * t; } }
  cy = Math.max(cy, terrainH(cx, cz) + 0.4);
  camera.position.set(cx, cy, cz); camera.rotation.set(pitch, yaw, 0);
  const fov = R.t > R.tEnd - 1.9 ? 52 : 62;
  const nf = lerp(camera.fov, fov, 1 - Math.exp(-5 * dt)); if (Math.abs(nf - camera.fov) > 0.01){ camera.fov = nf; camera.updateProjectionMatrix(); }
  updateSun(px, Math.max(0, py - 20), pz);
}
function endReplay(){
  const R = game.replay; if (!R) return;
  game.replay = null; $('replayUI').hidden = true; $('replayUI').classList.remove('slow');
  // hand the meshes back to the live game
  for (const c of CHARS){ if (!c.alive || c.mode === 'bus') c.m.root.visible = false; else { c.m.root.visible = true; animChar(c, 0.001); } }
  for (const v of R.posedV) if (v.alive) placeVehMesh(v); else v.m.root.visible = false;
  if (game.state === 'play') H.hud.hidden = R.hudWas;
  if (R.done) R.done();
}
// the recap: who, with what, from how far, how they stood, and how the last fights went
function recapHTML(){
  const D = game.deathInfo; if (!D || !D.k) return '';
  const k = D.k, dealt = rec.dealt.get(k), left = D.kHp + D.kSh;
  let h = `<p class="rcmain"><b>${esc(k.name)}</b> · ${esc(D.w || '')} · ${D.dist} м</p>`;
  h += `<p>У соперника осталось: <b>${D.kHp}</b> здоровья${D.kSh ? ' + <b>' + D.kSh + '</b> щита' : ''}.</p>`;
  h += dealt ? `<p>Ты нанёс ему <b>${nf(dealt.amt)}</b> урона (${dealt.n} ${plural(dealt.n, 'попадание', 'попадания', 'попаданий')}).</p>` : '<p>Ты не успел нанести ему урон.</p>';
  const by = new Map();
  for (const x of rec.hits){ if (D.t - x.t > 15) continue; const key = x.att || 'none'; const e = by.get(key) || { att: x.att, w: x.w, amt: 0, n: 0, heads: 0 }; e.amt += x.amt; e.n++; if (x.head) e.heads++; e.w = x.w; by.set(key, e); }
  const list = [...by.values()].sort((a, b) => b.amt - a.amt);
  if (list.length) h += '<div class="rclist"><p class="lbl">Урон по тебе за последние 15 с</p>' + list.map(e => `<div><span>${esc(e.att ? e.att.name : 'Буря и падения')}</span><span class="w">${esc(e.w || '')}</span><span>${e.n} ${plural(e.n, 'попадание', 'попадания', 'попаданий')}${e.heads ? ', в голову ' + e.heads : ''}</span><b>${nf(e.amt)}</b></div>`).join('') + '</div>';
  const mine = by.get(k) || { heads: 0 };
  let tip = '';
  if (list.filter(e => e.att).length > 1) tip = 'По тебе стреляли сразу несколько соперников — не стой между двумя перестрелками.';
  else if (!dealt) tip = 'Ты не ответил ни разу: в следующий раз сначала укрытие, потом ответный огонь.';
  else if (left <= 40) tip = 'Не хватило совсем немного — подлечись и пополни щит перед следующей дракой.';
  else if (mine.heads >= 2) tip = 'Он попадал в голову — двигайся и прыгай, чтобы сбить ему прицел.';
  else if (D.dist > 60) tip = 'Тебя сняли издалека — на открытом месте держись укрытий и камней.';
  else if (D.dist < 10) tip = 'Ближний бой: дробовик или обрез здесь сильнее винтовки.';
  if (tip) h += `<p class="rctip">${tip}</p>`;
  return h;
}

// while spectating the companion: the recap sits in a corner for a while
let recapT = 0;
function showRecapPanel(){
  const h = recapHTML(); if (!h) return;
  $('recapBody').innerHTML = h; $('recapPanel').hidden = false;
  clearTimeout(recapT); recapT = setTimeout(() => { $('recapPanel').hidden = true; }, 12000);
}
// "watch again" from the end screen
function replayFromEnd(){
  const D = game.deathInfo; if (!D || !D.k) return;
  $('end').hidden = true;
  if (!startReplay(D.k, D.w, () => { $('end').hidden = false; })) $('end').hidden = false;
}
$('rpSkip').addEventListener('click', (e) => { e.stopPropagation(); endReplay(); });
$('endReplay').addEventListener('click', replayFromEnd);
canvas.addEventListener('pointerdown', () => { if (game.replay && touchMode) endReplay(); });

function updateMateHUD(){
  const on = settings.duo && !!mate && game.mode === 'br';
  setHidden($('mateBox'), 'mtb', !on);
  if (!on) return;
  const m = mate, p = player;
  let st;
  if (!m.alive) st = 'выбыл';
  else if (m.mode === 'down') st = 'ранен — помоги!';
  else if (m.revive) st = 'поднимает тебя';
  else if (m.mode === 'bus') st = 'в дирижабле';
  else if (m.mode === 'sky' || m.mode === 'glide') st = 'в полёте';
  else if (m.mode === 'drive') st = 'за рулём';
  else if (m.target && m.visible) st = 'в бою';
  else if (m.isRemote) st = net.stale ? 'нет связи…' : 'в игре';
  else if (duoPing.on) st = 'идёт к метке';
  else st = 'рядом';
  if (m.alive && m.mode !== 'bus' && p) st += ' · ' + Math.round(m.pos.distanceTo(p.pos)) + ' м';
  setT($('mateName'), 'mtn', m.name); setT($('mateSt'), 'mts', st);
  const hpW = Math.round(m.alive ? m.hp : 0) + '%', shW = Math.round(m.alive && m.mode !== 'down' ? m.sh : 0) + '%';
  if (lastV.mth !== hpW){ lastV.mth = hpW; $('mateHp').style.width = hpW; }
  if (lastV.mts2 !== shW){ lastV.mts2 = shW; $('mateSh').style.width = shW; }
  const cls = !m.alive ? 'out' : (m.mode === 'down' ? 'down' : '');
  if (lastV.mtc !== cls){ lastV.mtc = cls; $('mateBox').className = cls; }
}

/* =================== player =================== */
const keys = {};
let mouseL = false, mouseR = false, jumpPressed = false, buildMode = false, buildType = 'wall', buildCd = 0;
const camDir = new V3(), _org = new V3();
function camShotOrigin(){
  const p = player; const hx = p.pos.x - camera.position.x, hy = p.pos.y + 1.55 - camera.position.y, hz = p.pos.z - camera.position.z;
  const s = Math.max(0, hx * camDir.x + hy * camDir.y + hz * camDir.z);
  _org.copy(camera.position).addScaledVector(camDir, s); return _org;
}
function updatePlayer(dt){
  const p = player;
  if (p.mode === 'bus'){ if ((jumpPressed && bus.time > 1.2) || bus.done) exitBus(p); return; }
  if (p.mode === 'drive'){ p.aiming = false; p.grap = null; showGhost(null); showArc(null); return; }
  if (p.mode === 'down'){
    // wounded: crawl only — no weapons, building or items until the partner helps
    p.aiming = false; showGhost(null); showArc(null);
    const da = inputAxes(), sy0 = Math.sin(p.yaw), cy0 = Math.cos(p.yaw);
    let wx = -sy0 * da.f + cy0 * da.s, wz = -cy0 * da.f - sy0 * da.s; const wl = Math.hypot(wx, wz); if (wl > 0){ wx /= wl; wz /= wl; }
    const kk = 1 - Math.exp(-8 * dt); p.vel.x += (wx * DOWN_SPD - p.vel.x) * kk; p.vel.z += (wz * DOWN_SPD - p.vel.z) * kk;
    return;
  }
  const ax = inputAxes(), f = ax.f, s = ax.s;
  const sy = Math.sin(p.yaw), cy = Math.cos(p.yaw);
  let wx = -sy * f + cy * s, wz = -cy * f - sy * s; const l = Math.hypot(wx, wz); if (l > 0){ wx *= ax.mag / l; wz *= ax.mag / l; }
  const it = p.item;
  p.aiming = mouseR && p.mode === 'walk' && !buildMode && !!(it && it.t === 'w');
  let spd, acc;
  if (p.mode === 'sky'){ spd = 22; acc = 2.2; }
  else if (p.mode === 'glide'){ spd = 13; acc = 2.5; }
  else { spd = (p.useT > 0 ? 3.2 : (p.aiming ? AIM_RUN : RUN)) * (p.speedT > 0 ? 1.25 : 1) * (it && it.t === 'w' && !buildMode ? (WEAP[it.kind].move || 1) : 1); acc = p.onGround ? 14 : 2.5; }
  const k = 1 - Math.exp(-acc * dt);
  p.vel.x += (wx * spd - p.vel.x) * k; p.vel.z += (wz * spd - p.vel.z) * k;
  if (jumpPressed && p.mode === 'walk' && p.onGround){ p.vel.y = JUMP_V; p.onGround = false; p.jumps = (p.jumps || 0) + 1; sfxJump(); }
  // running is audible to nearby bots; walking while aiming is quiet
  p.noiseT = (p.noiseT || 0) - dt;
  if (p.mode === 'walk' && p.onGround && !p.aiming && Math.hypot(p.vel.x, p.vel.z) > 3 && p.noiseT <= 0){ p.noiseT = 0.5; emitNoise(p.pos.x, p.pos.z, 14, p); }
  if (buildCd > 0) buildCd -= dt;
  if (p.grap) updateGrapple(p, dt);
  const click = mouseL && !p._lmb; p._lmb = mouseL;
  showArc(p.mode === 'walk' && !buildMode && it && it.t === 't' && it.kind !== 'hook' ? it.kind : null);
  if (p.mode !== 'walk'){ showGhost(null); return; }
  if (buildMode){
    const t = buildTarget(p, buildType); showGhost(t);
    if (mouseL && buildCd <= 0){ if (placeBuild(p, t)) buildCd = 0.12; else { buildCd = 0.25; if (p.mats < BUILD_COST) centerMsg('', 'Мало материалов: бей деревья и камни киркой', 1.5); } }
    return;
  }
  showGhost(null);
  if (p.slot === 0){ if (mouseL && p.swingCd <= 0){ const o = camShotOrigin(); pickaxeHit(p, o.x, o.y, o.z, camDir.x, camDir.y, camDir.z); } }
  else if (it && it.t === 'w'){
    if (p.reloadT <= 0 && p.equipT <= 0 && p.fireCd <= 0){
      if (it.mag > 0){ if (mouseL){ const o = camShotOrigin(); fireWeapon(p, it, o.x, o.y, o.z, camDir); } }
      else startReload(p);
    }
  } else if (it && it.t === 'c'){
    if (mouseL && p.useT <= 0){ if (!startUse(p) && !p._fullMsg){ p._fullMsg = true; const C = CONS[it.kind]; centerMsg('', C.hp ? 'Здоровье и так ' + (C.hpCap ? 'выше ' + C.hpCap : 'полное') : 'Щит и так ' + (C.shCap ? 'выше ' + C.shCap : 'полный'), 1.2); } }
    if (!mouseL) p._fullMsg = false;
  } else if (it && it.t === 't'){
    if (click && p.fireCd <= 0){
      if (it.kind === 'hook'){
        if (p.grap) p.grap = null;
        else { const o = camShotOrigin(); if (fireHook(p, o.x, o.y, o.z, camDir)){ it.n--; if (it.n <= 0){ p.inv[p.slot - 1] = null; refreshTool(p); } p.fireCd = 0.4; } else centerMsg('', 'Слишком далеко: крюк достаёт на 45 м', 1.2); }
      } else { throwOrigin(p, _ao); throwVel(p, it.kind, camDir, _av); throwItem(p, it, _ao.x, _ao.y, _ao.z, _av.x, _av.y, _av.z); p.fireCd = 0.8; }
    }
  }
}

/* =================== camera =================== */
const camState = { back: 3.4, right: 0.8, up: 0.3 };
let menuAng = 0.6, specYaw = 0;
const _piv = new V3();
function updateCamera(dt){
  if (game.state === 'menu'){
    if (custom.open && custom.mesh){ showroomCamera(dt); return; }
    if (camera.view && camera.view.enabled) camera.clearViewOffset();
    menuAng += dt * 0.035;
    camera.position.set(Math.cos(menuAng) * 175, 70, Math.sin(menuAng) * 175);
    camera.lookAt(Math.cos(menuAng + 0.9) * 30, 4, Math.sin(menuAng + 0.9) * 30);
    if (Math.abs(camera.fov - 60) > 0.1){ camera.fov = 60; camera.updateProjectionMatrix(); }
    updateSun(0, 0, 0);
    return;
  }
  if (game.replay){ replayCamera(dt); return; }
  const p = player;
  let back = 4.1, right = 0.85, up = 0.45, fov = 75, yaw = p.yaw, pitch = p.pitch, collide = true;
  if (p.mode === 'bus'){ _piv.copy(bus.pos); back = 38; right = 0; up = 4; collide = false; }
  else if (!p.alive){
    const tgt = (game.spectate && game.spectate.alive) ? game.spectate : ((game.killer && game.killer.alive) ? game.killer : null);
    _piv.set(tgt ? tgt.pos.x : game.deathPos.x, (tgt ? tgt.pos.y : game.deathPos.y) + 1.6, tgt ? tgt.pos.z : game.deathPos.z);
    specYaw += dt * 0.25; yaw = specYaw; pitch = -0.35; back = 9; right = 0; up = 0.5;
  } else {
    _piv.set(p.pos.x, p.pos.y + 1.6, p.pos.z);
    if (p.mode === 'drive' && p.vehicle){ const v = p.vehicle; _piv.set(v.pos.x, v.pos.y + v.T.h * 0.7 + 0.5, v.pos.z); back = v.T.cam; right = 0; up = 1.1; fov = 75 + Math.min(14, Math.abs(v.speed) * 0.5); }
    else if (p.mode === 'sky' || p.mode === 'glide'){ back = 7.5; right = 0; up = 1; }
    else if (p.aiming){ back = 1.8; right = 0.62; up = 0.12; fov = WEAP[p.item.kind].scope ? 22 : 58; }
  }
  const kk = 1 - Math.exp(-12 * dt);
  camState.back = lerp(camState.back, back, kk); camState.right = lerp(camState.right, right, kk); camState.up = lerp(camState.up, up, kk);
  if (p.mode === 'bus'){ camState.back = back; camState.right = right; camState.up = up; }
  const cp = Math.cos(pitch);
  camDir.set(-Math.sin(yaw) * cp, Math.sin(pitch), -Math.cos(yaw) * cp);
  const rx = Math.cos(yaw), rz = -Math.sin(yaw);
  let cx = _piv.x + rx * camState.right - camDir.x * camState.back;
  let cy = _piv.y + camState.up - camDir.y * camState.back;
  let cz = _piv.z + rz * camState.right - camDir.z * camState.back;
  if (collide){
    let vx = cx - _piv.x, vy = cy - _piv.y, vz = cz - _piv.z; const len = Math.hypot(vx, vy, vz);
    if (len > 0.01){
      vx /= len; vy /= len; vz /= len;
      const w = rayWorld(_piv.x, _piv.y, _piv.z, vx, vy, vz, len + 0.3);
      if (w.c){ const t = Math.max(0.3, w.t - 0.3); cx = _piv.x + vx * t; cy = _piv.y + vy * t; cz = _piv.z + vz * t; }
    }
    const th = terrainH(cx, cz) + 0.4; if (cy < th) cy = th;
  }
  camera.position.set(cx, cy, cz);
  camera.rotation.set(pitch, yaw, 0);
  const nf = lerp(camera.fov, fov, 1 - Math.exp(-14 * dt));
  if (Math.abs(nf - camera.fov) > 0.01){ camera.fov = nf; camera.updateProjectionMatrix(); }
  if (p.alive){ const dh = Math.hypot(cx - p.pos.x, cy - (p.pos.y + 1.5), cz - p.pos.z); p.m.root.visible = p.mode !== 'bus' && dh > 0.9 && !(p.aiming && camera.fov < 35); }
  const focus = p.mode === 'bus' ? bus.pos : (p.alive ? p.pos : _piv);
  updateSun(focus.x, Math.max(0, focus.y - 20), focus.z);
}

/* =================== HUD =================== */
const H = {}; ['hud', 'stormTint', 'vig', 'scope', 'cross', 'hit', 'dirs', 'nums', 'stormBox', 'stormTxt', 'mini', 'aliveTxt', 'killsTxt', 'feed', 'center', 'bigMsg', 'subMsg', 'prompt', 'useBar', 'useLbl', 'useFill', 'shFill', 'shTxt', 'hpFill', 'hpTxt', 'buildBar', 'matsTxt', 'ammoTxt', 'wName', 'hotbar', 'mapWrap', 'bigmap'].forEach(id => { H[id] = $(id); });
const lastV = {};
function setT(el, key, val){ if (lastV[key] !== val){ lastV[key] = val; el.textContent = val; } }
function setW(el, key, val){ if (lastV[key] !== val){ lastV[key] = val; el.style.width = val + '%'; } }
function setHidden(el, key, val){ if (lastV[key] !== val){ lastV[key] = val; el.hidden = val; } }
let msgT = 0;
function centerMsg(big, sub, dur, cls){ H.bigMsg.textContent = big; H.subMsg.textContent = sub; H.center.className = cls || ''; H.center.style.opacity = dur > 0 ? '1' : '0'; msgT = dur; }
function feed(html, mine){
  const el = document.createElement('div'); el.className = 'fi' + (mine ? ' mine' : ''); el.innerHTML = html;
  H.feed.prepend(el);
  while (H.feed.children.length > 6) H.feed.lastChild.remove();
  setTimeout(() => el.classList.add('out'), 5500); setTimeout(() => el.remove(), 6100);
}
let hitT = 0;
function hitMarker(kind){ H.hit.className = kind || ''; H.hit.style.opacity = '1'; hitT = kind === 'kill' ? 0.4 : 0.18; }
let vigA = 0;
function hurtFx(amt, storm){ vigA = Math.min(0.9, vigA + amt / 60 + 0.15); }
function dirIndicator(from){
  const el = document.createElement('div'); el.className = 'dir';
  const ang = angDiff(player.yaw, Math.atan2(-(from.x - player.pos.x), -(from.z - player.pos.z)));
  el.style.transform = `rotate(${-ang}rad)`; H.dirs.appendChild(el);
  requestAnimationFrame(() => { el.style.opacity = '0'; });
  setTimeout(() => el.remove(), 1200);
  while (H.dirs.children.length > 4) H.dirs.firstChild.remove();
}
const nums = [];
const _pv = new V3();
function numAt(x, y, z, text, cls){
  const el = document.createElement('div'); el.className = 'num' + (cls ? ' ' + cls : ''); el.textContent = text;
  H.nums.appendChild(el); nums.push({ el, x, y, z, t: 0 });
  if (nums.length > 30){ const n = nums.shift(); n.el.remove(); }
}
function updateNums(dt){
  const w = window.innerWidth, h = window.innerHeight;
  for (let i = nums.length - 1; i >= 0; i--){
    const n = nums[i]; n.t += dt;
    if (n.t > 0.9){ n.el.remove(); nums.splice(i, 1); continue; }
    _pv.set(n.x, n.y + n.t * 0.9, n.z).project(camera);
    if (_pv.z > 1){ n.el.style.opacity = '0'; continue; }
    const sx = (_pv.x * 0.5 + 0.5) * w, sy = (-_pv.y * 0.5 + 0.5) * h;
    const sc = n.t < 0.1 ? 1.4 - n.t * 4 : 1;
    n.el.style.transform = `translate(${sx.toFixed(1)}px,${sy.toFixed(1)}px) translate(-50%,-50%) scale(${sc.toFixed(2)})`;
    n.el.style.opacity = String(clamp((0.9 - n.t) / 0.3, 0, 1));
  }
}
function hotbarSig(){ const p = player; let s = p.slot + '|' + (buildMode ? 1 : 0); for (const it of p.inv) s += '|' + (it ? (it.t === 'w' ? it.kind + it.rarity + ':' + it.mag : it.kind + ':' + it.n) : '-'); return s; }
function renderHotbar(){
  const p = player; let h = '';
  for (let i = 0; i < 6; i++){
    const sel = (!buildMode && p.slot === i) ? ' sel' : '';
    if (i === 0){ h += `<div class="slot${sel}"><span class="k">1</span><span class="n">Кирка</span><span class="a"></span><i class="rar"></i></div>`; continue; }
    const it = p.inv[i - 1];
    if (!it){ h += `<div class="slot empty${sel}"><span class="k">${i + 1}</span></div>`; continue; }
    if (it.t === 'w') h += `<div class="slot${sel}" style="--rc:${RAR[it.rarity].c}"><span class="k">${i + 1}</span><span class="n">${WEAP[it.kind].short}</span><span class="a">${it.mag}</span><i class="rar"></i></div>`;
    else { const D = it.t === 'c' ? CONS[it.kind] : THROW[it.kind]; h += `<div class="slot${sel}" style="--rc:${D.color}"><span class="k">${i + 1}</span><span class="n">${D.short}</span><span class="a">×${it.n}</span><i class="rar"></i></div>`; }
  }
  H.hotbar.innerHTML = h;
}
const miniCtx = H.mini.getContext('2d'), bigCtx = H.bigmap.getContext('2d');
function sizeMini(){
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  const cs = H.mini.getBoundingClientRect().width || 184;
  H.mini.width = Math.round(cs * dpr); H.mini.height = Math.round(cs * dpr);
}
function drawMap(ctx, W, cx, cz, range, names){
  ctx.save();
  ctx.fillStyle = '#2b78bd'; ctx.fillRect(0, 0, W, W);
  const s = W / range; ctx.translate(W / 2, W / 2); ctx.scale(s, s); ctx.translate(-cx, -cz);
  ctx.drawImage(mapBase, -MAPW / 2, -MAPW / 2, MAPW, MAPW);
  const sr = Math.max(storm.r, 0.01);
  ctx.beginPath(); ctx.rect(cx - range, cz - range, range * 2, range * 2); ctx.moveTo(storm.cx + sr, storm.cz); ctx.arc(storm.cx, storm.cz, sr, 0, TAU);
  ctx.fillStyle = 'rgba(140,60,240,0.42)'; ctx.fill('evenodd');
  ctx.lineWidth = 2 / s; ctx.strokeStyle = 'rgba(233,213,255,0.95)'; ctx.beginPath(); ctx.arc(storm.cx, storm.cz, sr, 0, TAU); ctx.stroke();
  if (storm.stage !== 'done'){ ctx.setLineDash([6 / s, 4 / s]); ctx.strokeStyle = '#ffffff'; ctx.beginPath(); ctx.arc(storm.tx, storm.tz, Math.max(storm.tr, 0.5), 0, TAU); ctx.stroke(); ctx.setLineDash([]); }
  if (!bus.done){
    ctx.setLineDash([5 / s, 4 / s]); ctx.strokeStyle = 'rgba(255,200,61,0.95)'; ctx.lineWidth = 2 / s;
    ctx.beginPath(); ctx.moveTo(bus.start.x, bus.start.z); ctx.lineTo(bus.end.x, bus.end.z); ctx.stroke(); ctx.setLineDash([]);
    ctx.fillStyle = '#ffc83d'; ctx.beginPath(); ctx.arc(bus.pos.x, bus.pos.z, 5 / s, 0, TAU); ctx.fill();
  }
  if (names){
    ctx.font = `${14 / s}px Rubik, 'Segoe UI', sans-serif`; ctx.textAlign = 'center'; ctx.lineJoin = 'round';
    for (const q of POIS){ ctx.lineWidth = 4 / s; ctx.strokeStyle = 'rgba(10,16,30,0.85)'; ctx.strokeText(q.name, q.x, q.z - q.r * 0.2); ctx.fillStyle = '#ffffff'; ctx.fillText(q.name, q.x, q.z - q.r * 0.2); }
  }
  ctx.fillStyle = '#eef2f8'; ctx.strokeStyle = 'rgba(20,24,32,0.9)'; ctx.lineWidth = 1.2 / s;
  for (const v of vehicles){ if (!v.alive || v.driver) continue; ctx.fillRect(v.pos.x - 3.5 / s, v.pos.z - 2.5 / s, 7 / s, 5 / s); ctx.strokeRect(v.pos.x - 3.5 / s, v.pos.z - 2.5 / s, 7 / s, 5 / s); }
  // companion (blue dot) and the "сюда" ping
  if (mate && mate.alive && mate.mode !== 'bus'){ ctx.fillStyle = mate.mode === 'down' ? '#ff5468' : '#4fb4ff'; ctx.strokeStyle = '#0b1322'; ctx.lineWidth = 1.5 / s; ctx.beginPath(); ctx.arc(mate.pos.x, mate.pos.z, 4.5 / s, 0, TAU); ctx.fill(); ctx.stroke(); }
  if (duoPing.on){ ctx.strokeStyle = '#4fb4ff'; ctx.lineWidth = 2 / s; ctx.beginPath(); ctx.arc(duoPing.x, duoPing.z, 6 / s, 0, TAU); ctx.stroke(); }
  // our sensors: their range and every opponent they currently see
  for (const S of gadgets.sensors){
    if (!player || !(S.owner === player || (S.owner && ally(S.owner, player)))) continue;
    ctx.strokeStyle = 'rgba(255,84,104,0.85)'; ctx.lineWidth = 2 / s; ctx.beginPath(); ctx.arc(S.x, S.z, S.r, 0, TAU); ctx.stroke();
    ctx.fillStyle = '#ff3b3b'; ctx.strokeStyle = '#ffffff'; ctx.lineWidth = 1.2 / s;
    for (const c of sensed(S)){ ctx.beginPath(); ctx.arc(c.pos.x, c.pos.z, 4 / s, 0, TAU); ctx.fill(); ctx.stroke(); }
  }
  ctx.fillStyle = '#ff4d3d'; ctx.strokeStyle = '#ffffff'; ctx.lineWidth = 1.5 / s;
  for (const d of drops){ if (d.landed && (!d.crate || d.crate.opened)) continue; ctx.fillStyle = d.gold ? '#ffc83d' : '#ff4d3d'; ctx.fillRect(d.x - 5 / s, d.z - 5 / s, 10 / s, 10 / s); ctx.strokeRect(d.x - 5 / s, d.z - 5 / s, 10 / s, 10 / s); }
  // the treasure of an active hunt: a pulsing violet diamond
  if (evt.treasure && !evt.treasure.opened){ const T = evt.treasure, r = (7 + Math.sin(wall * 5) * 2) / s; ctx.fillStyle = '#c68bff'; ctx.strokeStyle = '#ffffff'; ctx.lineWidth = 1.5 / s; ctx.beginPath(); ctx.moveTo(T.x, T.z - r); ctx.lineTo(T.x + r, T.z); ctx.lineTo(T.x, T.z + r); ctx.lineTo(T.x - r, T.z); ctx.closePath(); ctx.fill(); ctx.stroke(); }
  const p = player;
  if (p && p.alive){
    const px = p.mode === 'bus' ? bus.pos.x : p.pos.x, pz = p.mode === 'bus' ? bus.pos.z : p.pos.z;
    ctx.translate(px, pz); ctx.rotate(-p.yaw); ctx.scale(1 / s, 1 / s);
    ctx.beginPath(); ctx.moveTo(0, -8); ctx.lineTo(6, 6); ctx.lineTo(0, 3); ctx.lineTo(-6, 6); ctx.closePath();
    ctx.fillStyle = '#ffc83d'; ctx.strokeStyle = '#1a1a1a'; ctx.lineWidth = 1.5; ctx.fill(); ctx.stroke();
  }
  ctx.restore();
}
let mapOpen = false, lastGap = -1;
function updateHUD(dt){
  const p = player;
  setT(H.hpTxt, 'hp', String(Math.ceil(p.hp))); setW(H.hpFill, 'hpw', Math.round(p.hp));
  setT(H.shTxt, 'sh', String(Math.ceil(p.sh))); setW(H.shFill, 'shw', Math.round(p.sh));
  setT(H.matsTxt, 'mats', String(Math.floor(p.mats)));
  setT(H.aliveTxt, 'alive', String(game.alive)); setT(H.killsTxt, 'kills', String(p.kills));
  const outside = p.alive && p.mode !== 'bus' && dxz(p.pos.x, p.pos.z, storm.cx, storm.cz) > storm.r;
  let st;
  if (p.mode === 'bus') st = 'Дирижабль летит · ' + keyLbl('Пробел, чтобы прыгнуть', 'жми «Прыгнуть»');
  else if (storm.stage === 'wait') st = 'Буря сдвинется через ' + fmtTime(storm.timer);
  else if (storm.stage === 'shrink') st = 'Буря сжимается · ' + fmtTime(storm.timer);
  else st = 'Последний круг';
  if (outside) st = 'Ты в буре · −' + storm.dmg + ' HP/с · ' + st;
  if (training.on) st = 'Полигон · ' + keyLbl('Esc', 'пауза') + ' — настройки';
  if (tut.on) st = 'Обучение · ' + keyLbl('Esc', 'пауза') + ' — пропустить шаг';
  setT(H.stormTxt, 'storm', st);
  setHidden($('trainBox'), 'trb', !training.on || tut.on); setHidden($('stats'), 'sts', training.on); setHidden(H.stormBox, 'sbx', training.on);
  if (training.on && !tut.on) updateTrainHUD(p);
  updateTutHUD();
  if (lastV.out !== outside){ lastV.out = outside; H.stormBox.classList.toggle('danger', outside); H.stormTint.style.opacity = outside ? '1' : '0'; }
  const sig = hotbarSig(); if (lastV.hb !== sig){ lastV.hb = sig; renderHotbar(); }
  const todLbl = skyNow.night > 0.5 ? 'Ночь' : (skyNow.dusk > 0.45 ? (tod.t < 0.5 ? 'Рассвет' : 'Закат') : 'День');
  const evTxt = eventHUDText(); setHidden($('evBox'), 'evb', !evTxt); if (evTxt){ setT($('evBox'), 'evt', evTxt); $('evBox').classList.toggle('on', !!evt.cur); }
  setT($('todBox'), 'tod', todLbl + ' · ' + todClock() + (WX.type !== 'clear' ? ' · ' + WTYPES[WX.type].name : '') + (skyNow.night > 0.4 ? ' · ' + keyLbl('F — ', '') + 'фонарик ' + (p.flash ? 'вкл' : 'выкл') : ''));
  const buffOn = p.alive && p.speedT > 0;
  setHidden($('buff'), 'buff', !buffOn);
  if (buffOn) setT($('buff'), 'bufft', 'Ускорение · ' + Math.ceil(p.speedT) + ' с');
  const it = p.item, LMB = keyLbl('ЛКМ', 'Огонь');
  if (p.mode === 'drive' && p.vehicle){ const v = p.vehicle; setT(H.ammoTxt, 'ammo', Math.round(Math.abs(v.speed) * 3.6) + ' км/ч'); setT(H.wName, 'wn', v.T.name + ' · прочность ' + Math.max(0, Math.ceil(v.hp / v.T.hp * 100)) + '%'); }
  else if (buildMode){ setT(H.ammoTxt, 'ammo', ''); setT(H.wName, 'wn', 'Режим стройки · Q — выйти'); }
  else if (it && it.t === 'w'){ setT(H.ammoTxt, 'ammo', it.mag + ' / ' + WEAP[it.kind].mag); setT(H.wName, 'wn', WEAP[it.kind].name + ' · ' + RAR[it.rarity].n); }
  else if (it && it.t === 'c'){ setT(H.ammoTxt, 'ammo', '×' + it.n); setT(H.wName, 'wn', CONS[it.kind].name + ' · ' + LMB + ' — применить'); }
  else if (it && it.t === 't'){ setT(H.ammoTxt, 'ammo', '×' + it.n); setT(H.wName, 'wn', THROW[it.kind].name + ' · ' + LMB + (it.kind === 'hook' ? (p.grap ? ' — отцепиться' : ' — зацепиться, до 45 м') : ' — бросить') + (GADGETS[it.kind] ? ' · ' + GADGETS[it.kind].desc : '')); }
  else if (p.slot === 0){ setT(H.ammoTxt, 'ammo', ''); setT(H.wName, 'wn', 'Кирка · бей деревья и камни'); }
  else { setT(H.ammoTxt, 'ammo', ''); setT(H.wName, 'wn', 'Пустой слот'); }
  setHidden(H.buildBar, 'bb', !buildMode);
  if (buildMode && lastV.bt !== buildType){ lastV.bt = buildType; for (const t of ['wall', 'floor', 'ramp']) $('bp-' + t).classList.toggle('on', t === buildType); }
  // prompt
  let pr = '';
  const KE = touchMode ? '<kbd class="tap">Жми</kbd>' : '<kbd>E</kbd>';
  const rvT = p.alive ? reviveTarget(p) : null;
  if (rvT) pr = `${KE}<span>Поднять напарника: <span class="rn">${esc(rvT.name)}</span></span>`;
  else if (p.alive && p.mode === 'walk'){
    const t = interactTarget(p);
    if (t && t.kind === 'veh'){ const vh = t.o; pr = `${KE}<span>Сесть: <span class="rn">${vh.T.name}</span> · прочность ${Math.ceil(vh.hp / vh.T.hp * 100)}%</span>`; }
    else if (t && t.kind === 'crate'){ const CL = { drop: ['#ff7a6a', 'сброс припасов'], gold: ['#ffd35a', 'золотой ящик'], treasure: ['#c68bff', 'сокровище'], box: ['#ffd35a', 'ящик с припасами'] }[t.o.tier] || ['#ffd35a', 'ящик']; pr = `${KE}<span>Открыть <span class="rn" style="color:${CL[0]}">${CL[1]}</span></span>`; }
    else if (t){ const pk = t.o; pr = `${KE}<span>Подобрать <span class="rn" style="color:${itemColor(pk.item)}">${esc(itemLabel(pk.item))}</span>${pk.item.t === 'w' ? ' · ' + RAR[pk.item.rarity].n + weaponStatsLine(pk.item, p) : ''}${pk.item.t === 't' && GADGETS[pk.item.kind] ? '<span class="st">' + GADGETS[pk.item.kind].desc + '</span>' : ''}</span>`; }
  } else if (p.alive && p.mode === 'drive') pr = touchMode ? KE + '<span>выйти из машины · «Тормоз» — ручник</span>' : '<kbd>E</kbd><span>выйти</span><kbd>Пробел</kbd><span>ручник</span><kbd>H</kbd><span>гудок</span>';
  else if (p.mode === 'bus' && bus.time > 1.2) pr = touchMode ? KE + '<span>Прыгнуть с дирижабля</span>' : '<kbd>Пробел</kbd><span>Прыгнуть с дирижабля</span>';
  if (lastV.pr !== pr){ lastV.pr = pr; H.prompt.innerHTML = pr; H.prompt.hidden = !pr; }
  // use / reload bar
  let ub = null, uf = 0;
  const helper = p.mode === 'down' ? CHARS.find(c => c.revive && c.revive.tg === p) : null;
  if (p.alive && p.mode === 'down'){ ub = helper ? helper.name + ' поднимает тебя' : 'Ранен · кровотечение'; uf = helper ? helper.revive.t / REVIVE_T : p.hp / 100; }
  else if (p.revive){ ub = 'Поднимаю: ' + p.revive.tg.name; uf = p.revive.t / REVIVE_T; }
  else if (p.useT > 0 && p.item && p.item.t === 'c'){ ub = 'Применяю: ' + CONS[p.item.kind].name; uf = 1 - p.useT / p.useTotal; }
  else if (p.reloadT > 0){ ub = 'Перезарядка'; uf = 1 - p.reloadT / p.reloadTotal; }
  setHidden(H.useBar, 'ub', !ub);
  if (ub){ setT(H.useLbl, 'ul', ub); H.useFill.style.width = (uf * 100).toFixed(1) + '%'; }
  updateMateHUD();
  // crosshair
  const showCross = p.alive && p.mode === 'walk' && !buildMode && !(p.aiming && camera.fov < 40);
  setHidden(H.cross, 'cr', !showCross);
  if (showCross){
    let sp = 0.006;
    if (it && it.t === 'w'){ const W = WEAP[it.kind]; sp = (p.aiming ? W.aim : W.spread) * (1 - 0.06 * it.rarity); if (Math.hypot(p.vel.x, p.vel.z) > 1.5) sp += W.spread * 0.3; if (!p.onGround) sp += W.spread * 0.5; sp += p.bloom; }
    const g = Math.round(3 + Math.tan(sp) / Math.tan(camera.fov * PI / 360) * window.innerHeight / 2);
    if (g !== lastGap){ lastGap = g; H.cross.style.setProperty('--g', g + 'px'); }
  }
  setHidden(H.scope, 'sc', !(p.alive && p.aiming && camera.fov < 40));
  // timers
  if (msgT > 0){ msgT -= dt; if (msgT <= 0) H.center.style.opacity = '0'; }
  if (hitT > 0){ hitT -= dt; if (hitT <= 0) H.hit.style.opacity = '0'; }
  if (vigA > 0){ vigA = Math.max(0, vigA - dt * 1.2); H.vig.style.opacity = vigA.toFixed(2); }
  updateNums(dt);
  game.frame++;
  if (game.frame % 2 === 0) drawMap(miniCtx, H.mini.width, p.mode === 'bus' ? bus.pos.x : p.pos.x, p.mode === 'bus' ? bus.pos.z : p.pos.z, p.mode === 'bus' ? 420 : 210, false);
  if (mapOpen) drawMap(bigCtx, H.bigmap.width, 0, 0, MAPW, true);
}
// one line of numbers under the pickup prompt, plus how it compares with the same gun you already carry
function weaponStatsLine(it, p){
  const W = WEAP[it.kind], rf = 1 + 0.07 * it.rarity;
  let cmp = '';
  const same = p.inv.filter(s => s && s.t === 'w' && s.kind === it.kind);
  if (same.length){
    const best = Math.max(...same.map(s => s.rarity));
    cmp = it.rarity > best ? ' · <b class="up">лучше твоего</b>' : (it.rarity < best ? ' · <b class="down">хуже твоего</b>' : ' · такой же, как у тебя');
  }
  return `<small class="st">${Math.round(W.dmg * rf)}${W.pel > 1 ? '×' + W.pel : ''} урона · ${W.rate} выстр./с · магазин ${W.mag} · ${W.role}${cmp}</small>`;
}
// whatever E would act on: the closest of a pickup, a free vehicle or a closed crate
function interactTarget(p){
  const pk = nearestPickup(p, 2.4), vh = nearestVehicle(p, 2.4), cr = nearestCrate(p, 2.0);
  const pd = pk ? dxz(pk.pos.x, pk.pos.z, p.pos.x, p.pos.z) : 99;
  const vd = vh ? dxz(vh.pos.x, vh.pos.z, p.pos.x, p.pos.z) - vh.T.hw : 99;
  const cd = cr ? dxz(cr.x, cr.z, p.pos.x, p.pos.z) - 0.5 : 99;
  if (cr && cd <= pd && cd <= vd) return { kind: 'crate', o: cr };
  if (vh && vd <= pd) return { kind: 'veh', o: vh };
  if (pk) return { kind: 'pk', o: pk };
  return null;
}
function nearestPickup(ch, maxD){
  let best = null, bd = maxD * maxD;
  for (const pk of pickups){
    if (!pk.alive || pk.item.t === 'm') continue;
    const dy = pk.pos.y - ch.pos.y; if (dy < -1.5 || dy > 2.2) continue;
    const dx = pk.pos.x - ch.pos.x, dz = pk.pos.z - ch.pos.z; const d = dx * dx + dz * dz;
    if (d < bd){ bd = d; best = pk; }
  }
  return best;
}

/* =================== input =================== */
let locked = false;
function lockPointer(){ if (touchMode) return; try { const r = canvas.requestPointerLock(); if (r && r.catch) r.catch(() => {}); } catch (e) {} }
document.addEventListener('pointerlockchange', () => {
  locked = document.pointerLockElement === canvas;
  if (!locked && game.state === 'play' && !game.paused && !game.ended && !game.replay) pauseGame(true);
});
canvas.addEventListener('mousedown', (e) => {
  if (game.replay){ endReplay(); return; }
  if (game.state !== 'play' || game.paused) return;
  if (!locked) lockPointer();
  initAudio();
  if (e.button === 0) mouseL = true;
  if (e.button === 2) mouseR = true;
});
window.addEventListener('mouseup', (e) => { if (e.button === 0) mouseL = false; if (e.button === 2) mouseR = false; });
canvas.addEventListener('contextmenu', (e) => e.preventDefault());
window.addEventListener('mousemove', (e) => {
  if (game.state !== 'play' || game.paused || !player || !player.alive) return;
  if (!locked && !e.buttons) return;
  const k = 0.0022 * settings.sens * (player.aiming ? (camera.fov < 35 ? 0.35 : 0.65) : 1) * assist.slow;
  player.yaw -= (e.movementX || 0) * k;
  player.pitch = clamp(player.pitch - (e.movementY || 0) * k, -1.4, 1.35);
});
window.addEventListener('wheel', (e) => {
  if (game.state !== 'play' || game.paused || !player || !player.alive) return;
  if (buildMode){ const order = ['wall', 'floor', 'ramp']; buildType = order[(order.indexOf(buildType) + (e.deltaY > 0 ? 1 : 2)) % 3]; return; }
  setSlot(player, (player.slot + (e.deltaY > 0 ? 1 : 5)) % 6);
}, { passive: true });
window.addEventListener('keydown', (e) => {
  if (game.replay){ if (e.code === 'Space' || e.code === 'Escape' || e.code === 'Enter'){ e.preventDefault(); endReplay(); } return; }
  if (game.state !== 'play') return;
  if (['Space', 'Tab', 'KeyQ', 'KeyM'].includes(e.code)) e.preventDefault();
  if (e.code === 'Escape' && !locked){ pauseGame(!game.paused); return; }
  if (game.paused || !player || !player.alive) return;
  if (e.repeat){ keys[e.code] = true; return; }
  keys[e.code] = true;
  const p = player;
  if (e.code === 'KeyT'){ duoCommand(); return; }
  if (p.mode === 'down' && e.code !== 'KeyM') return;
  if (e.code === 'Space') jumpPressed = true;
  else if (/^Digit[1-6]$/.test(e.code)){ buildMode = false; setSlot(p, +e.code.slice(5) - 1); }
  else if (e.code === 'KeyQ') actBuild(p);
  else if (e.code === 'KeyZ' || e.code === 'KeyX' || e.code === 'KeyC') actPiece(p, e.code === 'KeyZ' ? 'wall' : (e.code === 'KeyX' ? 'floor' : 'ramp'));
  else if (e.code === 'KeyR'){ if (!buildMode) startReload(p); }
  else if (e.code === 'KeyE') actInteract(p);
  else if (e.code === 'KeyF') actFlash(p);
  else if (e.code === 'KeyH'){ if (p.mode === 'drive' && p.vehicle){ sfxCarHorn(p.pos.x, p.pos.y, p.pos.z, true); emitNoise(p.pos.x, p.pos.z, 60, p); } }
  else if (e.code === 'KeyG') actDrop(p);
  else if (e.code === 'KeyM') actMap();
});
window.addEventListener('keyup', (e) => { keys[e.code] = false; });
window.addEventListener('blur', () => { for (const k in keys) keys[k] = false; mouseL = mouseR = false; resetTouch(); });
// shared by keyboard and touch buttons
function noBuildMsg(){ centerMsg('', 'В этом матче стройки нет — прячься за баррикадами и камнями', 1.6); }
function actBuild(p){ if (noBuild()){ buildMode = false; noBuildMsg(); return; } buildMode = !buildMode && p.mode === 'walk'; if (buildMode){ p.reloadT = 0; p.useT = 0; mouseR = false; } uiBlip(buildMode); }
function actPiece(p, t){ if (p.mode !== 'walk') return; if (noBuild()){ noBuildMsg(); return; } buildMode = true; buildType = t; p.reloadT = 0; p.useT = 0; mouseR = false; uiBlip(true); }
function actInteract(p){
  const rv = reviveTarget(p); if (rv){ p.revive = { tg: rv, t: 0 }; uiBlip(true); return; }
  if (p.mode === 'drive') exitVehicle(p, false);
  else if (p.mode === 'walk'){
    const t = interactTarget(p);
    if (t && t.kind === 'veh') enterVehicle(p, t.o);
    else if (t && t.kind === 'crate') openCrate(p, t.o);
    else if (t && !pickUp(p, t.o)) centerMsg('', 'Инвентарь полон: выбери слот 2–6, чтобы заменить предмет', 1.8);
  }
}
function actFlash(p){ p.flash = !p.flash; sTone(p.flash ? 1900 : 1500, p.flash ? 1700 : 1300, 0.03, 0.12, 'square', { lp: 3500, prio: true }); }
function actDrop(p){ const it = p.item; if (it && p.mode === 'walk'){ p.inv[p.slot - 1] = null; const fx = -Math.sin(p.yaw), fz = -Math.cos(p.yaw); spawnPickup(it, p.pos.x + fx * 1.5, p.pos.y + 0.5, p.pos.z + fz * 1.5); p.reloadT = 0; p.useT = 0; refreshTool(p); } }
function actMap(){ mapOpen = !mapOpen; H.mapWrap.hidden = !mapOpen; sNoise(1200, 0.7, 0.18, 0.1, 'bandpass', { sweep: mapOpen ? 2400 : 500 }); }

/* =================== touch controls =================== */
// Turned on by the first finger on the screen (or a coarse-pointer device); a real mouse click turns it off again.
let touchMode = false, aimUiReady = false;
const TC = { stick: null, mv: { x: 0, y: 0 }, look: new Map(), fire: null, jump: null, hold: null };
const STICK_R = 52;
const tui = $('touchUI'), tcStick = $('tcStick'), tcKnob = tcStick.querySelector('i');
const keyLbl = (desk, touch) => touchMode ? touch : desk;
function setTouch(on){
  if (touchMode === on) return;
  touchMode = on; document.body.classList.toggle('touch', on);
  resetTouch();
  $('touchNote').hidden = !on;
  $('trHint').textContent = keyLbl('Esc — настройки полигона', 'Пауза — настройки полигона');
  $('mapHint').textContent = keyLbl('M — закрыть карту', 'Коснись карты, чтобы закрыть');
  delete lastV.pr; delete lastV.storm; delete lastV.tod; delete lastV.wn;
  if (aimUiReady) renderAim(); // "Авто" aim assist follows the input device
}
function resetTouch(){
  TC.stick = null; TC.mv.x = TC.mv.y = 0; TC.look.clear();
  if (TC.fire != null){ TC.fire = null; mouseL = false; }
  if (TC.jump != null){ TC.jump = null; keys.Space = false; }
  if (TC.hold){ clearTimeout(TC.hold.t); TC.hold = null; }
  tcStick.classList.remove('act'); tcStick.style.left = tcStick.style.top = ''; tcKnob.style.transform = '';
  tui.querySelectorAll('.down').forEach(b => b.classList.remove('down'));
}
// movement from keys plus the stick; `mag` lets a light push walk slowly
const _ax = { f: 0, s: 0, mag: 1 };
function inputAxes(){
  let f = (keys.KeyW ? 1 : 0) - (keys.KeyS ? 1 : 0), s = (keys.KeyD ? 1 : 0) - (keys.KeyA ? 1 : 0), mag = 1;
  if (TC.stick){
    const m = Math.hypot(TC.mv.x, TC.mv.y);
    if (m > 0.16){ const k = Math.min(1, (m - 0.16) / 0.6); f = clamp(f - TC.mv.y / m * k, -1, 1); s = clamp(s + TC.mv.x / m * k, -1, 1); if (!f && !s) mag = 1; else if (!keys.KeyW && !keys.KeyS && !keys.KeyA && !keys.KeyD) mag = Math.max(0.4, k); }
  }
  _ax.f = f; _ax.s = s; _ax.mag = mag; return _ax;
}
function touchLook(dx, dy){
  const p = player; if (!p || !p.alive || game.paused) return;
  const k = 0.0055 * settings.sens * (p.aiming ? (camera.fov < 35 ? 0.33 : 0.6) : 1) * assist.slow;
  p.yaw -= dx * k; p.pitch = clamp(p.pitch - dy * k, -1.4, 1.35);
}
function tcPress(kind, e, el){
  const p = player; if (!p || !p.alive) return;
  el.classList.add('down');
  if (kind === 'fire'){ TC.fire = e.pointerId; mouseL = true; TC.look.set(e.pointerId, { x: e.clientX, y: e.clientY, el }); return; }
  TC.look.set(e.pointerId, { x: e.clientX, y: e.clientY, el, still: true });
  if (kind === 'jump'){ TC.jump = e.pointerId; jumpPressed = true; keys.Space = true; }
  else if (kind === 'aim') mouseR = !mouseR;
  else if (kind === 'reload'){ if (!buildMode) startReload(p); }
  else if (kind === 'build') actBuild(p);
  else if (kind === 'wall' || kind === 'floor' || kind === 'ramp') actPiece(p, kind);
  else if (kind === 'light') actFlash(p);
  else if (kind === 'ping') duoCommand();
  else if (kind === 'pause'){ el.classList.remove('down'); pauseGame(true); }
}
tui.addEventListener('pointerdown', (e) => {
  if (e.pointerType === 'mouse'){ setTouch(false); return; }
  e.preventDefault(); initAudio();
  try { tui.setPointerCapture(e.pointerId); } catch (err) {}
  const btn = e.target.closest('[data-tc]');
  if (btn){ tcPress(btn.dataset.tc, e, btn); return; }
  if (!TC.stick && e.clientX < window.innerWidth * 0.42){
    TC.stick = { id: e.pointerId, ox: e.clientX, oy: e.clientY };
    tcStick.classList.add('act'); tcStick.style.left = e.clientX + 'px'; tcStick.style.top = e.clientY + 'px'; tcKnob.style.transform = '';
  } else TC.look.set(e.pointerId, { x: e.clientX, y: e.clientY });
});
tui.addEventListener('pointermove', (e) => {
  const id = e.pointerId, S = TC.stick;
  if (S && S.id === id){
    let dx = e.clientX - S.ox, dy = e.clientY - S.oy; const l = Math.hypot(dx, dy);
    // a thumb that slides far drags the stick base along with it
    if (l > STICK_R * 1.5){ const pull = (l - STICK_R * 1.5) / l; S.ox += dx * pull; S.oy += dy * pull; dx = e.clientX - S.ox; dy = e.clientY - S.oy; tcStick.style.left = S.ox + 'px'; tcStick.style.top = S.oy + 'px'; }
    const l2 = Math.hypot(dx, dy), k = l2 > STICK_R ? STICK_R / l2 : 1;
    TC.mv.x = dx * k / STICK_R; TC.mv.y = dy * k / STICK_R;
    tcKnob.style.transform = `translate(${(dx * k).toFixed(1)}px,${(dy * k).toFixed(1)}px)`;
    return;
  }
  const L = TC.look.get(id); if (!L) return;
  const dx = e.clientX - L.x, dy = e.clientY - L.y;
  // buttons other than fire only start turning the camera once the finger clearly slides off them
  if (L.still && Math.hypot(dx, dy) < 14) return;
  L.still = false; touchLook(dx, dy); L.x = e.clientX; L.y = e.clientY;
});
function tcEnd(e){
  const id = e.pointerId;
  if (TC.stick && TC.stick.id === id){ TC.stick = null; TC.mv.x = TC.mv.y = 0; tcStick.classList.remove('act'); tcStick.style.left = tcStick.style.top = ''; tcKnob.style.transform = ''; }
  if (TC.fire === id){ TC.fire = null; mouseL = false; }
  if (TC.jump === id){ TC.jump = null; keys.Space = false; }
  const L = TC.look.get(id); if (L && L.el) L.el.classList.remove('down');
  TC.look.delete(id);
}
tui.addEventListener('pointerup', tcEnd); tui.addEventListener('pointercancel', tcEnd);
tui.addEventListener('contextmenu', (e) => e.preventDefault());
// HUD parts that become buttons on touch screens: hotbar slots (hold to drop), the action prompt, the map
H.hotbar.addEventListener('pointerdown', (e) => {
  if (!touchMode || !player || !player.alive || game.paused) return;
  const s = e.target.closest('.slot'); if (!s) return;
  e.preventDefault();
  const i = Array.prototype.indexOf.call(H.hotbar.children, s); if (i < 0) return;
  buildMode = false; setSlot(player, i);
  if (TC.hold) clearTimeout(TC.hold.t);
  if (i > 0) TC.hold = { id: e.pointerId, t: setTimeout(() => { TC.hold = null; if (player && player.alive && player.slot === i && player.item){ actDrop(player); centerMsg('', 'Предмет выброшен', 1); } }, 550) };
});
const holdEnd = (e) => { if (TC.hold && TC.hold.id === e.pointerId){ clearTimeout(TC.hold.t); TC.hold = null; } };
H.hotbar.addEventListener('pointerup', holdEnd); H.hotbar.addEventListener('pointercancel', holdEnd); H.hotbar.addEventListener('pointerleave', holdEnd);
H.prompt.addEventListener('pointerdown', (e) => {
  if (!touchMode || !player || game.paused) return;
  e.preventDefault();
  if (player.mode === 'bus') jumpPressed = true; else actInteract(player);
});
$('mini').addEventListener('pointerdown', (e) => { if (touchMode && game.state === 'play' && !game.paused){ e.preventDefault(); actMap(); } });
H.mapWrap.addEventListener('pointerdown', (e) => { if (touchMode && mapOpen){ e.preventDefault(); actMap(); } });
window.addEventListener('pointerdown', (e) => { if (e.pointerType === 'touch') setTouch(true); }, true);
canvas.addEventListener('pointerdown', (e) => { if (e.pointerType === 'mouse') setTouch(false); });
try { if (window.matchMedia('(hover: none) and (pointer: coarse)').matches) setTouch(true); } catch (e) {}
/* =================== aim assist =================== */
// Helps thumbs (and anyone who switches it on): the camera slows down over a visible opponent and the
// crosshair drifts toward their chest, faster while aiming or firing. Never through walls, only within weapon range.
const AIM_LV = [null,
  { cone: 0.06, ads: 0.085, slow: 0.25, pull: 0, pullFire: 2.6, snap: 0 },
  { cone: 0.095, ads: 0.13, slow: 0.42, pull: 1.4, pullFire: 5.5, snap: 0.6 }];
const AIM_NAMES = ['выкл', 'слабая', 'сильная'];
const assist = { t: null, vis: false, chk: 0, slow: 1, wasAim: false, lock: false };
const aimLevel = () => settings.aim === 0 ? (touchMode ? 2 : 0) : settings.aim - 1;
const _aa = { yaw: 0, pitch: 0 }, _ld = new V3();
const aimY = (c) => c.pos.y + (c.mode === 'drive' ? 1 : 1.2);
function aimCandidate(p, coneMul, range){
  const cx = camera.position.x, cy = camera.position.y, cz = camera.position.z, cpch = Math.cos(p.pitch);
  let best = null, bestS = Infinity;
  for (let i = 0; i < CHARS.length; i++){
    const c = CHARS[i];
    if (c === p || !c.alive || c.mode === 'bus' || ally(c, p) || c.isDecoy) continue;
    const dx = c.pos.x - cx, dy = aimY(c) - cy, dz = c.pos.z - cz;
    const hd = Math.hypot(dx, dz), d = Math.hypot(hd, dy);
    if (d < 1.5 || d > range) continue;
    const ay = Math.atan2(-dx, -dz), ap = Math.atan2(dy, hd);
    const err = Math.hypot(angDiff(p.yaw, ay) * cpch, ap - p.pitch);
    // the body's own size counts, and the current target is a little "stickier"
    const cone = (coneMul + Math.atan(0.45 / d)) * (c === assist.t ? 1.35 : 1);
    if (err > cone) continue;
    const s = err / cone + d * 0.003;
    if (s < bestS){ bestS = s; best = c; _aa.yaw = ay; _aa.pitch = ap; }
  }
  return best;
}
function aimVisible(p, c){
  const cx = camera.position.x, cy = camera.position.y, cz = camera.position.z;
  _ld.set(c.pos.x - cx, aimY(c) - cy, c.pos.z - cz); const d = _ld.length(); if (d < 0.01) return false; _ld.divideScalar(d);
  return traceShot(cx, cy, cz, _ld.x, _ld.y, _ld.z, d + 1, p).ch === c;
}
function setAimLock(v){ if (assist.lock !== v){ assist.lock = v; H.cross.classList.toggle('lock', v); } }
function updateAimAssist(dt){
  const p = player, lv = p && p.alive ? AIM_LV[aimLevel()] : null, it = p && p.item;
  if (!lv || game.state !== 'play' || p.mode !== 'walk' || buildMode || !it || it.t !== 'w'){
    assist.t = null; assist.slow = 1; assist.wasAim = !!(p && p.aiming); setAimLock(false); return;
  }
  const W = WEAP[it.kind], scope = p.aiming && !!W.scope;
  const range = Math.min(W.range || 120, scope ? 220 : 120);
  const coneMul = (p.aiming ? lv.ads : lv.cone) * (scope ? 0.55 : 1);
  // the moment the sights come up, swing most of the way onto a nearby visible target
  if (p.aiming && !assist.wasAim && lv.snap > 0){
    const c = aimCandidate(p, coneMul * 2.2, range);
    if (c && aimVisible(p, c)){ p.yaw += angDiff(p.yaw, _aa.yaw) * lv.snap; p.pitch = clamp(p.pitch + (_aa.pitch - p.pitch) * lv.snap, -1.4, 1.35); }
  }
  assist.wasAim = p.aiming;
  const c = aimCandidate(p, coneMul, range);
  if (c !== assist.t){ assist.t = c; assist.chk = 0; }
  if (c){ assist.chk -= dt; if (assist.chk <= 0){ assist.chk = 0.15; assist.vis = aimVisible(p, c); } }
  const on = !!c && assist.vis;
  assist.slow = on ? 1 - lv.slow * (scope ? 0.6 : 1) : 1;
  if (on){
    const rate = (mouseL || p.aiming ? lv.pullFire : lv.pull) * (scope ? 0.5 : 1);
    if (rate > 0){ const k = 1 - Math.exp(-rate * dt); p.yaw += angDiff(p.yaw, _aa.yaw) * k; p.pitch = clamp(p.pitch + (_aa.pitch - p.pitch) * k, -1.4, 1.35); }
  }
  setAimLock(on);
}

function updateTouchUI(){
  const p = player, on = touchMode && game.state === 'play' && !game.paused && !!p && p.alive;
  setHidden(tui, 'tui', !on);
  if (!on){ if (TC.stick || TC.look.size || TC.fire != null) resetTouch(); return; }
  const walk = p.mode === 'walk', it = p.item, gun = !!(it && it.t === 'w');
  setHidden($('tcFire'), 'tcf', !walk);
  setHidden($('tcAim'), 'tca', !walk || buildMode || !gun);
  setHidden($('tcReload'), 'tcr', !walk || buildMode || !gun);
  setHidden($('tcBuild'), 'tcb', !walk);
  setHidden($('tcPieces'), 'tcp', !(walk && buildMode));
  setHidden($('tcLight'), 'tcl', skyNow.night < 0.35);
  setHidden($('tcJump'), 'tcj', p.mode === 'sky' || p.mode === 'glide' || p.mode === 'down');
  setHidden($('tcPing'), 'tcpg', !(settings.duo && mate && mate.alive && game.mode === 'br' && (walk || p.mode === 'drive')));
  setT($('tcPing'), 'tcpgt', duoPing.on ? 'За мной' : 'Сюда');
  setHidden($('tcTurn'), 'tct', window.innerWidth >= window.innerHeight);
  setT($('tcJump'), 'tcjt', p.mode === 'bus' ? 'Прыгнуть' : (p.mode === 'drive' ? 'Тормоз' : 'Прыжок'));
  setT($('tcMats'), 'tcm', String(Math.floor(p.mats)));
  let fl = '';
  if (buildMode) fl = 'Ставить'; else if (gun) fl = it.mag + '/' + WEAP[it.kind].mag; else if (it) fl = '×' + it.n; else if (p.slot === 0) fl = 'Удар';
  setT($('tcAmmo'), 'tca2', fl);
  const tog = (id, key, v) => { if (lastV[key] !== v){ lastV[key] = v; $(id).classList.toggle('on', v); } };
  tog('tcBuild', 'tcbo', buildMode); tog('tcAim', 'tcao', mouseR); tog('tcLight', 'tclo', !!p.flash);
  if (buildMode && lastV.tcbt !== buildType){ lastV.tcbt = buildType; $('tcPieces').querySelectorAll('[data-tc]').forEach(b => b.classList.toggle('on', b.dataset.tc === buildType)); }
}

/* =================== game flow =================== */
const game = { mode: 'br', state: 'menu', time: 0, paused: false, ended: false, alive: 0, frame: 0, killer: null, deathPos: new V3(), total: 20, log: [] };
function clearMatch(){
  for (const ch of CHARS){ scene.remove(ch.m.root); for (const k in ch.m.M) ch.m.M[k].dispose(); }
  clearGadgets();
  CHARS = []; bots = []; player = null; mate = null; game.spectate = null; duoPing.on = false; pingMark.visible = false;
  document.body.classList.remove('duo', 'nobuild'); clearCover();
  if (game.replay){ game.replay = null; $('replayUI').hidden = true; }
  recReset(); game.deathInfo = null; $('recapPanel').hidden = true;
  eventsReset();
  clearVehicles(); clearProjs(); clearCrates(); showArc(null);
  clearBuilds();
  for (const pk of pickups) scene.remove(pk.g);
  pickups.length = 0;
  parts.length = 0;
  for (const n of nums) n.el.remove(); nums.length = 0;
  H.feed.innerHTML = ''; H.dirs.innerHTML = '';
}
function startMatch(){
  // a weekly challenge sets its own conditions; an ordinary match brings the player's own settings back
  // online duo: the host's settings for this match, and one seed so both games build the same island
  // a duel: the two of you are opponents (each a team of one), with the bots or alone with a faster storm
  const on = net.on && !!net.cfg, C = net.cfg, duel = on && C.mo === 'duel';
  game.challenge = on ? null : pendingChallenge; pendingChallenge = null;
  if (!game.challenge) restoreChallengeSettings();
  if (on) applyChallengeSettings({ set: { players: duel && C.nob ? 2 : C.p, diff: C.d, noBuild: !!C.nb, duo: !duel, tod: C.tod, weather: C.wxs } });
  stormK = duel && C.nob ? 0.5 : 1;
  initAudio(); startMusic(); lastCombat = -99;
  if (on){ setWeather(WTYPES[C.wx] ? C.wx : 'clear', false, true); WX.flash = 0; tod.t = C.t; }
  else { resetWeather(); tod.t = settings.tod ? TOD_PRESETS[settings.tod] : 0.31 + Math.random() * 0.1; }
  updateSky(); tod.lastNight = skyNow.night; scene.fog.color.copy(skyNow.fog); scene.background.copy(skyNow.fog); scene.fog.near = 170; scene.fog.far = 640;
  clearMatch(); trainingCleanup(); game.mode = 'br'; newMatchStats();
  ensureDay(); for (const q of daily.quests) q.p0 = q.prog; // remembered so the end screen can show this match's progress
  restoreNature();
  const world = () => { spawnLoot(); if (settings.noBuild) spawnCover(); spawnVehicles(); setupBus(); resetStorm(); planEvents(); };
  if (on){ net.seeding = true; try { seeded(C.s, world); } finally { net.seeding = false; } } else world();
  document.body.classList.toggle('nobuild', settings.noBuild);
  game.state = 'play'; game.time = 0; game.paused = false; game.ended = false; game.killer = null; game.total = settings.players; game.log = [];
  player = new Char(true, playerName(), playerLook());
  player.team = 0;
  CHARS = [player];
  const nEnemy = Math.max(0, settings.players - 1 - (on || settings.duo ? 1 : 0));   // online the friend takes one place
  const enemies = [];
  const makeBots = () => {
    const names = botNames(nEnemy);
    for (let i = 0; i < nEnemy; i++){ const b = new Char(false, names[i], randomLook()); initBot(b); b.nid = i; bots.push(b); CHARS.push(b); enemies.push(b); }
    pairEnemies(enemies);
  };
  if (on) seeded(C.s + 7, makeBots); else makeBots();
  if (on) netSetupFriend(enemies, duel);
  else if (settings.duo) setupDuo();
  document.body.classList.toggle('duo', settings.duo); $('mateBox').hidden = !settings.duo;
  for (const ch of CHARS){ ch.mode = 'bus'; ch.pos.copy(bus.pos); }
  game.alive = CHARS.length; game.total = aliveTeams();
  player.yaw = Math.atan2(-bus.dir.x, -bus.dir.z) + PI / 2; player.pitch = -0.35;
  buildMode = false; mapOpen = false; H.mapWrap.hidden = true;
  for (const k in lastV) delete lastV[k];
  lastGap = -1;
  $('menu').hidden = true; $('pause').hidden = true; $('end').hidden = true; H.hud.hidden = false;
  sizeMini();
  if (duel) centerMsg('Дуэль 1 на 1', 'Соперник — ' + net.remote.name + '. ' + (nEnemy ? 'Кто из вас двоих продержится дольше, тот и победил. Боты мешают обоим. ' : 'На острове только вы двое, а буря сжимается вдвое быстрее. ') + keyLbl((net.host ? '' : 'Кликни по экрану, чтобы управлять мышью. ') + 'Пробел — прыжок', 'Жми «Прыгнуть» над нужным местом'), 6);
  else if (on) centerMsg('Дуэт с другом', 'Ты и ' + net.remote.name + ' — одна команда. ' + keyLbl((net.host ? '' : 'Кликни по экрану, чтобы управлять мышью. ') + 'Пробел — прыжок, T — метка для друга', 'Жми «Прыгнуть» над нужным местом'), 6);
  else if (game.challenge) centerMsg('Вызов недели: ' + game.challenge.name, game.challenge.desc + '. ' + keyLbl('Жми Пробел', 'Жми «Прыгнуть»') + ' над нужным местом', 5.5);
  else if (settings.noBuild) centerMsg('Матч без стройки', 'Прячься за баррикадами. Щит до 50 восстанавливается сам. ' + keyLbl('Жми Пробел', 'Жми «Прыгнуть»') + ' над нужным местом', 5);
  else centerMsg('Дирижабль взлетел', keyLbl('Жми Пробел', 'Жми «Прыгнуть»') + ', когда окажешься над нужным местом', 4.5);
  applyVolumes(); sfxHorn();
  lockPointer();
}
function pauseGame(on){
  if (game.state !== 'play' || game.ended) return;
  game.paused = on; $('pause').hidden = !on; applyVolumes();
  $('trainOpts').hidden = !training.on || tut.on;
  $('tutOpts').hidden = !tut.on; $('resume').hidden = tut.on && tut.finished;
  for (const id of ['tutSkip', 'tutRestart']) $(id).hidden = tut.finished;
  $('tutFree').textContent = tut.finished ? 'Остаться на полигоне' : 'Свободный полигон';
  $('tutFight').textContent = tut.finished ? 'В бой!' : 'Сразу в бой';
  if (tut.on && tut.finished){ $('pEyebrow').textContent = 'Обучение пройдено'; $('pTitle').textContent = 'Ты готов к буре'; $('pLead').textContent = 'Дальше — настоящий матч: прыжок с дирижабля, оружие в домах и ящиках, буря сжимает остров. Или останься на полигоне и потренируйся.'; }
  else if (tut.on){ $('pEyebrow').textContent = 'Обучение · пауза'; $('pTitle').textContent = 'Шаг ' + (tut.i + 1) + ' из ' + TUT.length; $('pLead').textContent = 'Сейчас: «' + TUT[tut.i].title + '». Можно пропустить шаг, начать заново или сразу отправиться в бой.'; }
  else if (training.on){ $('pEyebrow').textContent = 'Полигон · пауза'; $('pTitle').textContent = 'Настройки полигона'; $('pLead').textContent = 'Включи спарринг-бота или испытание на меткость, затем нажми «Продолжить».'; renderTrainOpts(); }
  else if (net.on){ $('pEyebrow').textContent = net.duel ? 'Дуэль с другом' : 'Дуэт с другом'; $('pTitle').textContent = 'Матч идёт'; $('pLead').textContent = 'Онлайн-матч не останавливается: ' + (net.duel ? 'соперник' : 'друг') + ' и боты продолжают играть.' + (net.host ? ' Ты хозяин комнаты — если выйдешь в меню, матч закончится и для друга.' : ''); }
  else { $('pEyebrow').textContent = 'Пауза'; $('pTitle').textContent = 'Буря подождёт'; $('pLead').textContent = touchMode ? 'Матч стоит на месте. Нажми «Продолжить», чтобы вернуться в бой.' : 'Матч стоит на месте. Кликни «Продолжить», и мышь снова будет управлять камерой.'; }
  mouseL = mouseR = false; for (const k in keys) keys[k] = false; resetTouch();
  const showQ = on && game.mode === 'br' && !tut.on && daily.quests.length > 0;
  $('pQuests').hidden = !showQ; if (showQ) $('pQuestList').innerHTML = questRowsHTML(false, false);
  if (on){ if (document.pointerLockElement) document.exitPointerLock(); }
}
function onPlayerDeath(k){
  const wasSpectating = !player.alive && !!game.spectate;
  game.ended = true; game.killer = k && k !== player ? k : null; if (!wasSpectating) game.deathPos.copy(player.pos);
  buildMode = false; showGhost(null); showArc(null); player.grap = null;
  const place = aliveTeams() + 1;
  finishMatch(false, place, false);
  if (!wasSpectating) stinger(false);
  if (settings.duo && mate) centerMsg('Команда выбыла', k && k !== player && k !== mate ? 'Последним был ' + k.name : 'Буря не прощает', 2);
  else centerMsg('Тебя устранили', k && k !== player ? 'Это был ' + k.name : 'Буря не прощает', 2);
  // first the last seconds from the opponent's side, then the results
  const D = game.deathInfo;
  setTimeout(() => {
    if (game.state !== 'play') return;
    if (wasSpectating || !D || !D.k || !startReplay(D.k, D.w, () => showEnd(false, place, k))) showEnd(false, place, k);
  }, wasSpectating ? 1600 : 900);
}
function onVictory(){
  finishMatch(true, 1, false); game.ended = true; buildMode = false; showGhost(null);
  const duoWin = settings.duo && mate;
  centerMsg('Победа!', duoWin ? (player.alive ? 'Ваша команда — последняя на острове' : 'Напарник дотащил победу за вас обоих') : 'Ты последний на острове', 2.5, 'kill');
  stinger(true); setTimeout(() => showEnd(true, 1, null), 1800);
}
function showEnd(win, place, k){
  if (game.state !== 'play') return;
  game.state = 'end';
  if (document.pointerLockElement) document.exitPointerLock();
  mapOpen = false; H.mapWrap.hidden = true;
  $('endPlace').textContent = place;
  $('endEyebrow').textContent = (win ? 'Победа' : 'Матч окончен') + (game.challenge ? ' · вызов недели' : '') + (net.on ? (net.duel ? ' · дуэль с другом' : ' · дуэт с другом') : (settings.duo && mate ? ' · дуэт' : '')) + (settings.noBuild ? ' · без стройки' : '');
  $('again').textContent = net.room ? 'В комнату' : 'Ещё раз';
  const duo = settings.duo && !!mate;
  $('endTitle').textContent = win ? (duo ? 'Остров ваш' : 'Остров твой') : (place <= 5 ? 'Почти!' : (duo ? 'Команда выбыла' : 'Тебя устранили'));
  if (duo) $('endSub').textContent = (win ? (mate.isRemote ? 'Вы вдвоём пережили бурю и всех соперников. ' : 'Вы с напарником пережили бурю и всех соперников. ') : (k && k !== player && k !== mate ? 'Последним команду добил ' + k.name + '. ' : 'Команду забрала буря. ')) + (mate.isRemote ? 'Друг ' : 'Напарник ') + mate.name + ': ' + mate.kills + ' ' + plural(mate.kills, 'устранение', 'устранения', 'устранений') + '. Место ' + place + ' из ' + game.total + ' команд.';
  else $('endSub').textContent = win ? 'Ты пережил бурю и всех соперников.' : (k && k !== player ? 'Тебя устранил ' + k.name + '. ' : 'Тебя забрала буря. ') + 'Место ' + place + ' из ' + game.total + '.';
  $('stK').textContent = player.kills; $('stD').textContent = Math.round(player.dmgDealt); $('stT').textContent = fmtTime(game.time); $('stP').textContent = game.total;
  $('stPLbl').textContent = duo ? 'Команд' : 'Игроков';
  if (net.on && net.duel){
    const foe = net.remote, fn = foe ? foe.name : 'Соперник';
    $('endTitle').textContent = win ? 'Дуэль твоя' : 'Дуэль проиграна';
    $('endSub').textContent = win ? (k === player ? 'Соперник ' + fn + ' выбит — твоим выстрелом.' : fn + ' выбыл первым — ты продержался дольше.')
      : (k && k === foe ? 'Тебя устранил ' + fn + '.' : (k && k !== player ? 'Тебя устранил ' + k.name + ', а ' + fn + ' продержался дольше.' : 'Буря забрала тебя раньше, чем ' + fn + '.'));
    $('stP').textContent = '2'; $('stPLbl').textContent = 'Дуэлянтов';
  }
  clearToasts();
  const na = ms ? ms.newAch : [], recs = ms ? ms.records : [];
  $('endExtra').hidden = !na.length && !recs.length;
  $('endAchLbl').hidden = !na.length;
  $('endAchList').innerHTML = na.map(a => { const un = unlocksOf(a.id); return `<span class="chip">${esc(a.name)}${un.length ? ' · в гардеробе: ' + esc(un.join(', ')) : ''}</span>`; }).join('');
  $('endRecords').textContent = recs.length ? 'Личный рекорд: ' + recs.join(' · ') : '';
  renderEndXP(); renderEndCh();
  const rc = win ? '' : recapHTML();
  $('endRecap').hidden = !rc; if (rc) $('endRecapBody').innerHTML = rc;
  $('endReplay').hidden = !rc || rec.frames.length < 6;
  $('recapPanel').hidden = true;
  $('endBoardHint').hidden = true;
  boardApi().then(db => { $('endBoardHint').hidden = !(db && board.uid && !boardLocal.joined); });
  const qShow = game.mode === 'br' && daily.quests.length > 0;
  $('endQuests').hidden = !qShow;
  if (qShow){ $('endQuestList').innerHTML = questRowsHTML(false, true); $('endQTotal').textContent = 'всего выполнено: ' + daily.total; }
  $('end').hidden = false; H.hud.hidden = true;
  applyVolumes();
}
function toMenu(){
  if (document.pointerLockElement) document.exitPointerLock();
  if (game.mode === 'br' && ms && !ms.done) finishMatch(false, 0, true);
  netMatchOver();
  restoreChallengeSettings(); game.challenge = null;
  $('profile').hidden = true; clearToasts();
  clearMatch(); trainingCleanup(); game.mode = 'br'; restoreNature(); spawnVehicles();
  bus.mesh.visible = false; bus.done = true;
  storm.r = 420; storm.cx = 0; storm.cz = 0;
  game.state = 'menu'; game.paused = false; game.ended = false;
  $('pause').hidden = true; $('end').hidden = true; H.hud.hidden = true; $('menu').hidden = false;
  showGhost(null); applyVolumes(); refreshNewDot(); refreshTutBtn(); renderDaily(); renderLevel(); renderCloud(); renderChallenge();
  if (cloud.askLater) showCloudChoice();
}
$('play').addEventListener('click', startMatch);
$('again').addEventListener('click', () => { if (net.room){ toMenu(); openOnline(); } else if (game.challenge) startChallenge(); else startMatch(); });
$('toMenu').addEventListener('click', () => { netLeave(); toMenu(); });
$('quit').addEventListener('click', () => { netLeave(); toMenu(); });
$('resume').addEventListener('click', () => { pauseGame(false); lockPointer(); });
// the end-of-lesson panel uses the pause screen; its own buttons decide where to go next
// menu options
function renderPlayers(){ for (const n of [10, 20, 30]) $('pl' + n).setAttribute('aria-checked', String(settings.players === n)); }
for (const n of [10, 20, 30]) $('pl' + n).addEventListener('click', () => { settings.players = n; renderPlayers(); saveSettings(); });
if (![10, 20, 30].includes(settings.players)) settings.players = 20;
renderPlayers();
spawnVehicles();
function renderDiff(){ for (const n of [0, 1, 2]) $('df' + n).setAttribute('aria-checked', String(settings.diff === n)); }
for (const n of [0, 1, 2]) $('df' + n).addEventListener('click', () => { settings.diff = n; renderDiff(); saveSettings(); });
renderDiff();
function renderTod(){ for (const n of [0, 1, 2, 3]) $('tod' + n).setAttribute('aria-checked', String(settings.tod === n)); }
for (const n of [0, 1, 2, 3]) $('tod' + n).addEventListener('click', () => { settings.tod = n; renderTod(); saveSettings(); if (n) tod.t = TOD_PRESETS[n]; });
renderTod();
if (settings.tod) tod.t = TOD_PRESETS[settings.tod];
function renderWx(){ for (const n of [0, 1, 2, 3, 4]) $('wx' + n).setAttribute('aria-checked', String(settings.weather === n)); }
for (const n of [0, 1, 2, 3, 4]) $('wx' + n).addEventListener('click', () => { settings.weather = n; renderWx(); saveSettings(); if (n) setWeather(WEATHER_SET[n], false, false); });
renderWx();
if (WEATHER_SET[settings.weather]) setWeather(WEATHER_SET[settings.weather], false, true);
// solo / duo
function renderMode(){
  $('md0').setAttribute('aria-checked', String(!settings.duo)); $('md1').setAttribute('aria-checked', String(settings.duo));
  $('nb0').setAttribute('aria-checked', String(!settings.noBuild)); $('nb1').setAttribute('aria-checked', String(settings.noBuild));
}
for (const n of [0, 1]) $('md' + n).addEventListener('click', () => { settings.duo = n === 1; saveSettings(); renderMode(); });
for (const n of [0, 1]) $('nb' + n).addEventListener('click', () => { settings.noBuild = n === 1; saveSettings(); renderMode(); if ($('dailyList')) renderDaily(); });
renderMode();
// graphics quality + frame counter (menu and pause share the setting)
function renderGfx(){
  for (const n of [0, 1, 2, 3]){ $('gq' + n).setAttribute('aria-checked', String(settings.gfx === n)); $('pgq' + n).setAttribute('aria-checked', String(settings.gfx === n)); }
  const now = settings.gfx === 0 ? 'сейчас ' + GFX[gfxLevel].n.toLowerCase() : '';
  $('gfxNow').textContent = now; $('pgfxNow').textContent = now;
  for (const n of [0, 1]) $('fps' + n).setAttribute('aria-checked', String(settings.fps === !!n));
}
function setGfx(n){ settings.gfx = n; applyGfx(gfxWanted()); perf.slow = 0; perf.cool = 0; saveSettings(); renderGfx(); }
for (const n of [0, 1, 2, 3]){ $('gq' + n).addEventListener('click', () => setGfx(n)); $('pgq' + n).addEventListener('click', () => setGfx(n)); }
for (const n of [0, 1]) $('fps' + n).addEventListener('click', () => { settings.fps = !!n; saveSettings(); renderGfx(); });
renderGfx();
function renderAim(){
  for (const n of [0, 1, 2, 3]){ $('aa' + n).setAttribute('aria-checked', String(settings.aim === n)); $('paa' + n).setAttribute('aria-checked', String(settings.aim === n)); }
  const now = settings.aim === 0 ? 'сейчас ' + AIM_NAMES[aimLevel()] : '';
  $('aimNow').textContent = now; $('paimNow').textContent = now;
}
for (const n of [0, 1, 2, 3]){ const f = () => { settings.aim = n; saveSettings(); renderAim(); }; $('aa' + n).addEventListener('click', f); $('paa' + n).addEventListener('click', f); }
aimUiReady = true; renderAim();
const perf = { n: 0, acc: 0, fps: 60, slow: 0, cool: 0, warm: 0 };
function perfTick(rd){
  if (!(rd > 0) || rd > 0.5){ perf.n = 0; perf.acc = 0; return; } // tab switch or a long hitch: start a fresh window
  perf.n++; perf.acc += rd;
  if (perf.acc < 0.5) return;
  perf.fps = perf.n / perf.acc; perf.n = 0; perf.acc = 0;
  const showF = settings.fps && game.state === 'play';
  setHidden($('fpsBox'), 'fpsb', !showF);
  if (showF){ setT($('fpsBox'), 'fpst', Math.round(perf.fps) + ' к/с · ' + GFX[gfxLevel].n.toLowerCase()); $('fpsBox').classList.toggle('slow', perf.fps < 30); }
  // "Авто": during a running match, after a few seconds of warm-up, step down when it stays below 40 fps
  const live = game.state === 'play' && !game.paused && !document.hidden;
  if (!live){ perf.slow = 0; perf.warm = 0; return; }
  perf.warm += 0.5; if (perf.cool > 0) perf.cool -= 0.5;
  if (settings.gfx !== 0 || gfxLevel === 0 || perf.warm < 4 || perf.cool > 0) return;
  if (perf.fps < 40) perf.slow++; else perf.slow = Math.max(0, perf.slow - 1);
  if (perf.slow >= 4){
    applyGfx(gfxLevel - 1); settings.gfxAuto = gfxLevel; saveSettings(); renderGfx();
    perf.slow = 0; perf.cool = 6;
    centerMsg('', 'Графика: «' + GFX[gfxLevel].n + '» — так игра идёт плавнее', 2.5);
  }
}
$('sens').value = settings.sens; $('sensVal').textContent = Number(settings.sens).toFixed(1);
$('sens').addEventListener('input', (e) => { settings.sens = +e.target.value; $('sensVal').textContent = settings.sens.toFixed(1); saveSettings(); });
// volume sliders (menu + pause stay in sync)
const VOLS = [['musicVol', 'musicVal', 'music'], ['sfxVol', 'sfxVal', 'sfx'], ['pMusicVol', 'pMusicVal', 'music'], ['pSfxVol', 'pSfxVal', 'sfx']];
function syncVolUI(){ for (const [id, val, k] of VOLS){ const v = Math.round(settings[k] * 100); $(id).value = v; $(val).textContent = v + '%'; } }
for (const [id, , k] of VOLS){
  $(id).addEventListener('input', (e) => {
    settings[k] = clampVol(+e.target.value / 100); syncVolUI(); saveSettings();
    initAudio(); startMusic(); applyVolumes(); if (k === 'sfx') uiClick();
  });
}
syncVolUI();
// audio can only start after a user gesture: the first click or key press anywhere wakes it and starts the menu music
const wakeAudio = () => { initAudio(); startMusic(); applyVolumes(); };
window.addEventListener('pointerdown', wakeAudio);
window.addEventListener('keydown', wakeAudio);
document.addEventListener('visibilitychange', () => {
  // leaving the tab (or the phone's app switcher) pauses the match
  if (document.hidden && game.state === 'play' && !game.paused && !game.ended && !game.replay) pauseGame(true);
  if (!AC) return; if (document.hidden) AC.suspend(); else AC.resume();
});
document.querySelectorAll('button').forEach(b => b.addEventListener('click', () => uiClick()));

/* =================== training ground =================== */
// An open meadow south of Маячный мыс, cleared of trees: spawn at TR facing north, targets at 10/25/50/100 m.
const TR = { x: 20, z: -92 };
const training = { on: false, god: true, infAmmo: true, moving: false, sparring: false, bot: null, botRespawnT: 0, dummies: [], popups: [], rack: [], objs: [], cols: [], shots: 0, hits: 0, total: 0, heads: 0, dmgLog: [], aim: null, best: 0 };
try { training.best = +(localStorage.getItem('ostrov-buri-aim') || 0) || 0; } catch (e) {}
const DUMMY_LOOK = { skin: 0xd9c7a0, shirt: 0xb4553c, pants: 0x6b5a45, acc: 0xffd35a, hat: 0 };
const POPUP_LOOK = { skin: 0xd9c7a0, shirt: 0xff8a1f, pants: 0x6b5a45, acc: 0xffffff, hat: 2 };
const RACK = [['w', 'ar'], ['w', 'smg'], ['w', 'shotgun'], ['w', 'dbl'], ['w', 'lmg'], ['w', 'pistol'], ['w', 'sniper'], ['w', 'crossbow'], ['w', 'rocket'], ['c', 'med'], ['c', 'shield'], ['c', 'energy'], ['t', 'grenade'], ['t', 'smoke'], ['t', 'hook'], ['t', 'jump'], ['t', 'dome'], ['t', 'decoy'], ['t', 'sensor']];
const rackItem = (e) => e[0] === 'w' ? newWeapon(e[1], 4) : (e[0] === 'c' ? newCons(e[1], CONS[e[1]].max) : newThrow(e[1], THROW[e[1]].max));
function textSprite(text, w, h, font, bg, fg){
  const c = document.createElement('canvas'); c.width = w; c.height = h; const g = c.getContext('2d');
  if (bg){ g.fillStyle = bg; g.fillRect(0, 0, w, h); }
  g.fillStyle = fg || '#fff'; g.font = font; g.textAlign = 'center'; g.textBaseline = 'middle'; g.fillText(text, w / 2, h / 2 + 2);
  return new THREE.Sprite(new THREE.SpriteMaterial({ map: new THREE.CanvasTexture(c), depthWrite: false }));
}
function makeBar(){ const c = document.createElement('canvas'); c.width = 128; c.height = 22; const tex = new THREE.CanvasTexture(c); const s = new THREE.Sprite(new THREE.SpriteMaterial({ map: tex, depthWrite: false })); s.scale.set(1.4, 0.24, 1); s.position.y = 2.55; return { s, c, tex, key: '' }; }
function drawBar(bar, hp, sh){
  const key = Math.ceil(hp) + ':' + Math.ceil(sh); if (bar.key === key) return; bar.key = key;
  const g = bar.c.getContext('2d'); g.clearRect(0, 0, 128, 22);
  g.fillStyle = 'rgba(10,14,24,0.82)'; g.fillRect(0, 0, 128, 22);
  g.fillStyle = '#4fb4ff'; g.fillRect(2, 2, 124 * clamp(sh, 0, 100) / 100, 7);
  g.fillStyle = '#5ee06a'; g.fillRect(2, 11, 124 * clamp(hp, 0, 100) / 100, 9);
  bar.tex.needsUpdate = true;
}
function makeDummy(x, z, o){
  const d = new Char(false, o.popup ? 'Мишень' : 'Манекен', o.popup ? POPUP_LOOK : DUMMY_LOOK);
  d.dummy = !o.popup; d.popup = !!o.popup; d.slot = -1; refreshTool(d);
  d.mode = 'walk'; d.onGround = true; d.hp = 100; d.sh = 100; d.base = { x, z }; d.amp = o.amp || 0; d.ph = Math.random() * TAU; d.downT = 0; d.life = 0;
  d.pos.set(x, terrainH(x, z), z); d.m.root.visible = true;
  if (!d.popup){ d.bar = makeBar(); d.m.root.add(d.bar.s); drawBar(d.bar, 100, 100); }
  CHARS.push(d);
  return d;
}
function tBox(x0, x1, y0, y1, z0, z1, mat){
  const m = new THREE.Mesh(new THREE.BoxGeometry(x1 - x0, y1 - y0, z1 - z0), mat);
  m.position.set((x0 + x1) / 2, (y0 + y1) / 2, (z0 + z1) / 2); m.castShadow = m.receiveShadow = true; scene.add(m);
  training.objs.push(m); training.cols.push(addCollider({ minX: x0, maxX: x1, minY: y0, maxY: y1, minZ: z0, maxZ: z1, kind: 'static' }));
}
function clearRangeNature(){
  for (const t of trees) if (t.alive && t.x > -15 && t.x < 62 && t.z > -205 && t.z < -70){ t.alive = false; for (const c of t.cols) removeCollider(c); applyTree(t, false); }
  for (const r of rocks) if (r.alive && r.x > -15 && r.x < 62 && r.z > -205 && r.z < -70){ r.alive = false; removeCollider(r.col); applyRock(r, false); }
}
function buildTrainingRange(){
  const gy = terrainH(TR.x - 6, TR.z);
  // weapon table: every gun at legendary, plus heals and gadgets; anything taken comes back in 2 seconds
  tBox(TR.x - 6.6, TR.x - 5.4, gy - 0.6, gy + 0.55, TR.z - 16, TR.z + 9, lam(0x8a6a48));
  const sign = textSprite('Оружейная стойка', 512, 96, 'bold 52px "Russo One", Arial, sans-serif', 'rgba(10,16,28,0.8)', '#ffc83d');
  sign.position.set(TR.x - 6, gy + 3, TR.z - 1); sign.scale.set(4.2, 0.8, 1); scene.add(sign); training.objs.push(sign);
  RACK.forEach((e, i) => { const r = { e, x: TR.x - 6, y: gy + 0.55, z: TR.z + 8 - i * 1.25, pk: null, t: 0 }; r.pk = spawnPickup(rackItem(e), r.x, r.y, r.z); training.rack.push(r); });
  // target dummies with distance signs, plus two that strafe when "moving" is on
  for (const [d, dx] of [[10, 0], [25, -6], [50, 6], [100, 0]]){
    const x = TR.x + dx, z = TR.z - d; training.dummies.push(makeDummy(x, z, {}));
    const s = textSprite(d + ' м', 256, 96, 'bold 60px "Russo One", Arial, sans-serif', 'rgba(10,16,28,0.75)', '#ffffff');
    s.position.set(x + 1.6, terrainH(x, z) + 0.9, z); s.scale.set(1.4, 0.52, 1); scene.add(s); training.objs.push(s);
  }
  training.dummies.push(makeDummy(TR.x + 10, TR.z - 20, { amp: 5 }), makeDummy(TR.x - 12, TR.z - 38, { amp: 7 }));
  for (let i = 0; i < 4; i++){ const pp = makeDummy(TR.x, TR.z - 20, { popup: true }); pp.alive = false; pp.m.root.visible = false; training.popups.push(pp); }
  // stunt ramps and two vehicles off to the right
  const fake = { mats: 1e9, isPlayer: false };
  placeBuild(fake, mkRamp(11, -26, 0, 0, -1)); placeBuild(fake, mkRamp(11, -27, 1, 0, -1)); placeBuild(fake, mkRamp(13, -25, 0, 0, -1));
  clearVehicles(); makeVehicle('quad', TR.x + 16, TR.z + 3, 0); makeVehicle('truck', TR.x + 22, TR.z + 3, 0);
}
function trainingCleanup(){
  for (const o of training.objs) scene.remove(o);
  for (const c of training.cols) removeCollider(c);
  training.objs = []; training.cols = []; training.dummies = []; training.popups = []; training.rack = [];
  training.bot = null; training.botRespawnT = 0; training.aim = null; training.on = false; training.sparring = false;
  training.shots = 0; training.hits = 0; training.total = 0; training.heads = 0; training.dmgLog = [];
  tutCleanup();
}
function resetTrainingStats(){ training.shots = 0; training.hits = 0; training.total = 0; training.heads = 0; training.dmgLog = []; }
function placeAtSpawn(p){
  if (p.vehicle) exitVehicle(p, false);
  p.pos.set(TR.x, terrainH(TR.x, TR.z) + 0.1, TR.z); p.vel.set(0, 0, 0); p.grap = null; p.yaw = 0; p.pitch = -0.05; p.onGround = false; p.mode = 'walk';
}
function startTraining(){
  restoreChallengeSettings(); game.challenge = null;
  initAudio(); startMusic(); lastCombat = -99;
  resetWeather(); tod.t = settings.tod ? TOD_PRESETS[settings.tod] : 0.31 + Math.random() * 0.1; updateSky(); tod.lastNight = skyNow.night; scene.fog.color.copy(skyNow.fog); scene.background.copy(skyNow.fog); scene.fog.near = 170; scene.fog.far = 640;
  clearMatch(); trainingCleanup(); restoreNature();
  game.mode = 'training'; training.on = true; ms = null;
  bus.mesh.visible = false; bus.done = true;
  Object.assign(storm, { cx: 0, cz: 0, r: 420, tx: TR.x, tz: TR.z - 30, tr: 40, phase: 0, stage: 'done', timer: 0, dmg: 0, tick: 0 });
  clearRangeNature();
  game.state = 'play'; game.time = 0; game.paused = false; game.ended = false; game.killer = null; game.total = 1; game.log = [];
  player = new Char(true, playerName(), playerLook());
  CHARS = [player]; bots = [];
  placeAtSpawn(player); player.m.root.visible = true; player.sh = 100;
  player.inv = [newWeapon('ar', 4), newWeapon('shotgun', 4), newThrow('grenade', 6), null, null];
  player.slot = 0; setSlot(player, 1);
  game.alive = 1;
  buildTrainingRange();
  buildMode = false; mapOpen = false; H.mapWrap.hidden = true;
  for (const k in lastV) delete lastV[k];
  lastGap = -1;
  $('menu').hidden = true; $('pause').hidden = true; $('end').hidden = true; H.hud.hidden = false;
  sizeMini(); applyVolumes();
  centerMsg('Полигон', keyLbl('Esc', 'Пауза') + ' — настройки: спарринг-бот, испытание на меткость, неуязвимость', 4);
  lockPointer();
}
function resetTrainingRange(){
  for (const d of [...training.dummies, ...training.popups]){ scene.remove(d.m.root); const i = CHARS.indexOf(d); if (i >= 0) CHARS.splice(i, 1); }
  for (const o of training.objs) scene.remove(o);
  for (const c of training.cols) removeCollider(c);
  training.objs = []; training.cols = []; training.dummies = []; training.popups = []; training.rack = []; training.aim = null;
  for (const pk of pickups) removePickup(pk);
  clearBuilds(); clearProjs();
  resetTrainingStats();
  buildTrainingRange();
  placeAtSpawn(player); player.hp = 100; player.sh = 100;
}
function spawnSparBot(){
  removeSparBot();
  const b = new Char(false, 'Спарринг-партнёр', randomLook());
  initBot(b);
  const x = TR.x + rand(-15, 15), z = TR.z - rand(30, 45);
  b.mode = 'walk'; b.pos.set(x, terrainH(x, z) + 0.2, z); b.m.root.visible = true;
  b.inv = [newWeapon(pick(['ar', 'smg', 'shotgun', 'lmg']), 2 + Math.floor(Math.random() * 3)), newWeapon('ar', 2), newCons('shield', 2), newThrow('grenade', 2), null];
  b.slot = 0; setSlot(b, 1); b.sh = 100; b.mats = 200; b.calmUntil = 0;
  b.target = player; b.lastSeen.copy(player.pos); b.lostT = 0; b.reactT = 1.5;
  bots.push(b); CHARS.push(b); training.bot = b;
}
function removeSparBot(){
  const b = training.bot; if (!b) return;
  b.alive = false; scene.remove(b.m.root);
  const i = bots.indexOf(b); if (i >= 0) bots.splice(i, 1);
  const j = CHARS.indexOf(b); if (j >= 0) CHARS.splice(j, 1);
  if (b.vehicle) b.vehicle.driver = null;
  training.bot = null;
}
function trainingStat(amt, head){ training.total += amt; if (head) training.heads++; training.dmgLog.push([game.time, amt]); }
function trainingPlayerDown(){
  placeAtSpawn(player); player.hp = 100; player.sh = 100;
  vigA = 0; centerMsg('Тебя победили', 'Возвращаю на старт', 2);
}
function popupHit(tg, head){
  const A = training.aim; if (!A || A.count > 0) return;
  const pts = head ? 2 : 1; A.score += pts;
  tg.alive = false; tg.m.root.visible = false;
  burst(tg.pos.x, tg.pos.y + 1.2, tg.pos.z, 0xff8a1f, 14, 4, 0.14, 0.5);
  numAt(tg.pos.x, tg.pos.y + 2.2, tg.pos.z, '+' + pts, head ? 'head' : 'mat');
  hitMarker(head ? 'head' : ''); sTone(head ? 1500 : 1100, head ? 1900 : 1400, 0.08, 0.2, 'triangle', { prio: true });
}
function startAim(){
  training.aim = { count: 3.5, t: 30, score: 0, spawnT: 0, lastC: 0 };
  for (const pp of training.popups){ pp.alive = false; pp.m.root.visible = false; }
  placeAtSpawn(player);
}
function endAim(){
  const A = training.aim; training.aim = null;
  for (const pp of training.popups){ pp.alive = false; pp.m.root.visible = false; }
  const rec = A.score > training.best;
  if (A.score >= 30) unlock('aim30');
  if (rec){ training.best = A.score; try { localStorage.setItem('ostrov-buri-aim', String(A.score)); } catch (e) {} cloudDirty(); }
  centerMsg('Счёт: ' + A.score, rec ? 'Новый рекорд!' : 'Рекорд: ' + training.best, 3, rec ? 'kill' : '');
  [523, 659, 784].forEach((f, i) => sTone(f, f, 0.2, 0.12, 'triangle', { at: i * 0.1, rev: 0.3, prio: true }));
}
function updateTraining(dt){
  if (!training.on) return;
  const p = player;
  if (p && p.alive){
    if (!tut.on) p.mats = 999;
    if (training.infAmmo) for (const it of p.inv){ if (!it) continue; if (it.t === 'w'){ if (p.reloadT <= 0) it.mag = WEAP[it.kind].mag; } else if (it.t === 't') it.n = Math.max(it.n, stackMax(it)); }
  }
  for (const d of training.dummies){
    if (d.downT > 0){
      d.downT -= dt;
      d.m.root.rotation.x = -Math.min(1, (2.5 - d.downT) * 4) * PI / 2;
      if (d.downT <= 0){ d.alive = true; d.hp = 100; d.sh = 100; d.m.root.rotation.x = 0; }
    } else {
      if (d.amp && training.moving){ d.ph += dt * 1.1; const nx = d.base.x + Math.sin(d.ph) * d.amp; d.vel.set((nx - d.pos.x) / Math.max(dt, 1e-3), 0, 0); d.pos.x = nx; }
      else { d.pos.x = d.base.x; d.vel.set(0, 0, 0); }
      d.pos.z = d.base.z; d.pos.y = terrainH(d.pos.x, d.pos.z);
      if (p) d.yaw = Math.atan2(-(p.pos.x - d.pos.x), -(p.pos.z - d.pos.z));
      d.m.root.position.copy(d.pos); d.m.root.rotation.y = d.yaw;
      d.m.armL.rotation.set(0, 0, -1.2); d.m.armR.rotation.set(0, 0, 1.2);
    }
    if (d.bar) drawBar(d.bar, d.hp, d.sh);
  }
  // rack: put back whatever was taken
  for (const r of training.rack){ if (!r.pk.alive){ r.t += dt; if (r.t > 2){ r.t = 0; r.pk = spawnPickup(rackItem(r.e), r.x, r.y, r.z); } } }
  // sparring partner
  if (training.sparring && !training.bot && training.botRespawnT <= 0) spawnSparBot();
  if (training.botRespawnT > 0){ training.botRespawnT -= dt; if (training.botRespawnT <= 0 && training.sparring){ removeSparBot(); spawnSparBot(); } }
  // aim challenge: orange targets pop up for 1.7 s each, 30 s in total
  const A = training.aim;
  if (A){
    if (A.count > 0){
      A.count -= dt;
      const c = Math.ceil(A.count);
      if (c !== A.lastC && c > 0 && c <= 3){ A.lastC = c; centerMsg(String(c), 'Испытание на меткость', 1); sTone(660, 660, 0.1, 0.15, 'triangle', { prio: true }); }
      if (A.count <= 0){ centerMsg('Стреляй!', 'Сбивай оранжевые мишени, в голову — 2 очка', 1.2); sTone(990, 990, 0.2, 0.18, 'triangle', { prio: true }); }
    } else {
      A.t -= dt; A.spawnT -= dt;
      if (A.spawnT <= 0 && A.t > 0.6){
        A.spawnT = rand(0.55, 0.9);
        const pp = training.popups.find(q => !q.alive);
        if (pp){ const x = TR.x + rand(-18, 18), z = TR.z - rand(12, 45); pp.pos.set(x, terrainH(x, z), z); pp.yaw = Math.atan2(-(TR.x - x), -(TR.z - z)); pp.alive = true; pp.m.root.visible = true; pp.life = 1.7; sTone(300, 500, 0.08, 0.08, 'square', { lp: 1500 }); }
      }
      for (const pp of training.popups) if (pp.alive){ pp.life -= dt; if (pp.life <= 0){ pp.alive = false; pp.m.root.visible = false; } }
      if (A.t <= 0) endAim();
    }
  }
}

/* =================== tutorial =================== */
// A guided first lesson on the training range: each step watches for the real action, then moves on.
// Hints name keys or on-screen buttons depending on how the player is playing.
const TUT_KEY = 'ostrov-buri-tut';
let tutDone = false; try { tutDone = localStorage.getItem(TUT_KEY) === '1'; } catch (e) {}
const tut = { on: false, finished: false, i: 0, wait: 0, prog: 0, b: {}, mk: null };
const tutMark = (function(){
  const g = new THREE.Group();
  const beam = new THREE.Mesh(new THREE.CylinderGeometry(0.45, 0.45, 34, 12, 1, true), new THREE.MeshBasicMaterial({ color: 0xffc83d, transparent: true, opacity: 0.32, depthWrite: false, side: THREE.DoubleSide }));
  beam.position.y = 17;
  const ring = new THREE.Mesh(new THREE.RingGeometry(1.1, 1.55, 28), new THREE.MeshBasicMaterial({ color: 0xffc83d, transparent: true, opacity: 0.85, depthWrite: false, side: THREE.DoubleSide }));
  ring.rotation.x = -PI / 2; ring.position.y = 0.08;
  g.add(beam, ring); g.visible = false; scene.add(g);
  return { g, ring };
})();
const kb = (k) => '<kbd>' + k + '</kbd>';
function tutTree(from, skip){
  let best = null, bd = Infinity;
  for (const t of trees){ if (!t.alive || t === skip) continue; const d = dxz(t.x, t.z, from.x, from.z); if (d < bd){ bd = d; best = t; } }
  return best;
}
function tutWeaponSlot(){ return player.inv.findIndex(it => it && it.t === 'w') + 1; }
const TUT = [
  { title: 'Осмотрись', hint: () => keyLbl('Двигай мышью — камера поворачивается. Если не двигается, кликни по игре.', 'Веди пальцем по правой половине экрана.'),
    start(){ tut.b.look = 0; tut.b.yaw = player.yaw; tut.b.pitch = player.pitch; },
    tick(){ const p = player; tut.b.look += Math.abs(angDiff(tut.b.yaw, p.yaw)) + Math.abs(p.pitch - tut.b.pitch); tut.b.yaw = p.yaw; tut.b.pitch = p.pitch; return tut.b.look / 2.4; } },
  { title: 'Добеги до метки', hint: () => keyLbl(kb('W A S D') + ' — бег. Иди к жёлтому лучу.', 'Левый палец — джойстик бега. Иди к жёлтому лучу.'),
    start(){
      const t = tutTree(player.pos), p = player.pos;
      const dx = p.x - t.x, dz = p.z - t.z, l = Math.hypot(dx, dz) || 1;
      tut.b.x = t.x + dx / l * 2.6; tut.b.z = t.z + dz / l * 2.6; tut.b.d0 = Math.max(4, dxz(p.x, p.z, tut.b.x, tut.b.z)); tut.mk = { x: tut.b.x, z: tut.b.z };
    },
    tick(){ const d = dxz(player.pos.x, player.pos.z, tut.b.x, tut.b.z); return d < 3.2 ? 1 : clamp(1 - (d - 3.2) / tut.b.d0, 0, 0.95); } },
  { title: 'Подпрыгни', hint: () => keyLbl(kb('Пробел') + ' — прыжок. Так перескакивают заборы и уходят от пуль.', 'Кнопка «Прыжок» справа внизу.'),
    start(){ tut.b.j = player.jumps || 0; tut.mk = null; },
    tick(){ return (player.jumps || 0) > tut.b.j ? 1 : 0; } },
  { title: 'Добудь 30 материалов', hint: () => keyLbl('Кирка в слоте ' + kb('1') + '. Бей дерево: ' + kb('ЛКМ') + '. Материалы нужны для стройки.', 'Кирка — первый слот внизу. Бей дерево кнопкой «Огонь». Материалы нужны для стройки.'),
    start(){ buildMode = false; setSlot(player, 0); tut.b.tree = tutTree(player.pos); tut.mk = tut.b.tree ? { x: tut.b.tree.x, z: tut.b.tree.z } : null; },
    tick(){
      if (tut.b.tree && !tut.b.tree.alive){ tut.b.tree = tutTree(player.pos, tut.b.tree); tut.mk = tut.b.tree ? { x: tut.b.tree.x, z: tut.b.tree.z } : null; }
      return player.mats / 30;
    },
    count: () => Math.min(30, Math.floor(player.mats)) + ' / 30' },
  { title: 'Подбери винтовку', hint: () => keyLbl('Подойди и нажми ' + kb('E') + '. Цвет полоски — редкость: чем ярче, тем сильнее оружие.', 'Подойди и нажми на подсказку «Жми» внизу экрана.'),
    start(){
      const p = player, fx = -Math.sin(p.yaw), fz = -Math.cos(p.yaw), x = p.pos.x + fx * 4, z = p.pos.z + fz * 4;
      tut.b.pk = spawnPickup(newWeapon('ar', 2), x, terrainH(x, z), z); tut.mk = tut.b.pk.pos;
    },
    tick(){ return tutWeaponSlot() > 0 ? 1 : 0; } },
  { title: 'Порази манекен 5 раз', hint: () => keyLbl('Выбери винтовку (' + kb('2') + '), ' + kb('ПКМ') + ' — прицел, ' + kb('ЛКМ') + ' — огонь. Манекен под лучом.', 'Выбери винтовку в слотах внизу. «Прицел», затем держи «Огонь». Манекен под лучом.'),
    start(){ tut.b.h = training.hits; const d = training.dummies[1] || training.dummies[0]; tut.mk = d ? d.pos : null; const s = tutWeaponSlot(); if (s > 0 && player.slot !== s){ buildMode = false; setSlot(player, s); } },
    tick(){ return (training.hits - tut.b.h) / 5; },
    count: () => Math.min(5, training.hits - tut.b.h) + ' / 5' },
  { title: 'Перезарядись', hint: () => keyLbl(kb('R') + ' — перезарядка. С пустым магазином она начнётся сама.', 'Кнопка «Перезар.» над кнопкой огня.'),
    start(){
      tut.mk = null; const s = tutWeaponSlot(); if (s > 0 && player.slot !== s){ buildMode = false; setSlot(player, s); }
      const it = player.inv[s - 1]; if (it) it.mag = Math.min(it.mag, Math.floor(WEAP[it.kind].mag / 2));
    },
    tick(){ return player.reloadT > 0 ? 1 : 0; } },
  { title: 'Построй стену', hint: () => keyLbl(kb('Q') + ' — режим стройки, ' + kb('Z') + ' — стена, ' + kb('ЛКМ') + ' — поставить. Стена спасает от пуль.', '«Стройка», затем «Стена» и «Огонь» — поставить. Стена спасает от пуль.'),
    start(){ if (player.mats < 40) player.mats = 40; tut.b.w = player.builtW || 0; },
    tick(){ return (player.builtW || 0) > tut.b.w ? 1 : 0; } },
  { title: 'Построй рампу и забеги наверх', hint: () => keyLbl(kb('C') + ' — рампа. Поставь её и взбеги — так занимают высоту.', 'Выбери «Рампа», поставь кнопкой «Огонь» и взбеги наверх.'),
    start(){ if (player.mats < 40) player.mats = 40; tut.b.r = player.builtR || 0; tut.b.ramp = false; },
    tick(){
      const p = player; if ((p.builtR || 0) > tut.b.r) tut.b.ramp = true;
      if (tut.b.ramp && p.onGround && p.mode === 'walk' && p.pos.y - terrainH(p.pos.x, p.pos.z) > 1.8) return 1;
      return tut.b.ramp ? 0.5 : 0;
    } },
  { title: 'Сядь в квадроцикл', hint: () => keyLbl('Подойди к машине под лучом и нажми ' + kb('E') + '.', 'Подойди к машине под лучом и нажми «Жми» внизу.'),
    start(){ buildMode = false; const v = vehicles.find(x => x.alive && x.T === VT.quad) || vehicles.find(x => x.alive); tut.mk = v ? v.pos : null; },
    tick(){ return player.mode === 'drive' ? 1 : 0; } },
  { title: 'Проедь 80 метров', hint: () => keyLbl(kb('W') + ' — газ, ' + kb('A D') + ' — руль, ' + kb('Пробел') + ' — ручник.', 'Джойстик — газ и руль, «Тормоз» — ручник.'),
    start(){ tut.b.dist = 0; tut.mk = null; },
    tick(dt){ const v = player.vehicle; if (v) tut.b.dist += Math.hypot(v.vel.x, v.vel.z) * dt; return tut.b.dist / 80; },
    count: () => Math.min(80, Math.round(tut.b.dist)) + ' / 80 м' },
  { title: 'Выйди из машины', hint: () => keyLbl(kb('E') + ' — выйти.', 'Нажми «Жми» внизу экрана.'),
    start(){}, tick(){ return player.mode === 'walk' ? 1 : 0; } },
  { title: 'Спланируй и приземлись', hint: () => 'В матче ты прыгаешь с дирижабля. Планер раскроется сам у земли — ' + keyLbl('рули ' + kb('W A S D') + ' к лучу.', 'рули джойстиком к лучу.'),
    start(){
      const p = player; if (p.vehicle) exitVehicle(p, false);
      buildMode = false; p.mode = 'sky'; p.onGround = false; p.grap = null;
      const x = TR.x + 55, z = TR.z + 35; p.pos.set(x, terrainH(x, z) + 150, z); p.vel.set(0, -4, 0);
      p.yaw = Math.atan2(-(TR.x - x), -(TR.z - z)); p.pitch = -0.5;
      tut.mk = { x: TR.x, z: TR.z };
    },
    tick(){ return player.mode === 'walk' && player.onGround ? 1 : 0; } },
];
function tutStart(i){
  tut.i = i; tut.wait = 0; tut.prog = 0; tut.b = {}; tut.mk = null;
  const S = TUT[i]; S.start();
  $('tutBox').classList.remove('ok');
  $('tutStep').textContent = 'Обучение · шаг ' + (i + 1) + ' из ' + TUT.length;
  $('tutTitle').textContent = S.title;
  $('tutHint').innerHTML = S.hint();
  delete lastV.tutp; delete lastV.tutc;
}
function updateTutorial(dt){
  if (!tut.on || tut.finished || !player || !player.alive) return;
  if (tut.wait > 0){ tut.wait -= dt; if (tut.wait <= 0){ if (tut.i + 1 < TUT.length) tutStart(tut.i + 1); else tutFinish(); } return; }
  const S = TUT[tut.i];
  tut.prog = clamp(S.tick(dt) || 0, 0, 1);
  if (tut.prog >= 1){
    tut.wait = 0.9; $('tutBox').classList.add('ok');
    [784, 988, 1319].forEach((f, k) => sTone(f, f, 0.14, 0.1, 'triangle', { at: k * 0.07, rev: 0.3, prio: true }));
  }
}
function updateTutHUD(){
  setHidden($('tutBox'), 'tutb', !tut.on || tut.finished);
  if (!tut.on || tut.finished) return;
  const S = TUT[tut.i];
  const w = Math.round(tut.prog * 100) + '%';
  if (lastV.tutp !== w){ lastV.tutp = w; $('tutProg').style.setProperty('--w', w); }
  setT($('tutCount'), 'tutc', S.count ? S.count() : '');
  // hints follow the input device (keys vs on-screen buttons)
  const hk = touchMode ? 't' : 'k'; if (lastV.tuth !== hk){ lastV.tuth = hk; $('tutHint').innerHTML = S.hint(); }
}
function updateTutMarker(){
  const m = tut.on && !tut.finished && tut.wait <= 0 ? tut.mk : null;
  tutMark.g.visible = !!m;
  if (!m) return;
  const y = m.y != null ? m.y : terrainH(m.x, m.z);
  tutMark.g.position.set(m.x, y, m.z);
  const s = 1 + Math.sin(wall * 4) * 0.12; tutMark.ring.scale.set(s, s, s);
}
function startTutorial(){
  startTraining();
  tut.on = true; tut.finished = false; training.infAmmo = false;
  const p = player; p.inv = [null, null, null, null, null]; p.mats = 0; p.slot = -1; setSlot(p, 0); p.jumps = 0; p.builtW = 0; p.builtR = 0;
  for (const k in lastV) delete lastV[k];
  centerMsg('Обучение', 'Следуй заданиям вверху экрана. ' + keyLbl('Esc', 'Пауза') + ' — пропустить шаг', 3.5);
  tutStart(0);
}
function tutCleanup(){ tut.on = false; tut.finished = false; tut.mk = null; tutMark.g.visible = false; training.infAmmo = true; }
function tutFinish(){
  tut.finished = true; tut.mk = null; tutMark.g.visible = false;
  tutDone = true; try { localStorage.setItem(TUT_KEY, '1'); } catch (e) {} cloudDirty();
  unlock('tut'); refreshTutBtn();
  [523, 659, 784, 1047].forEach((f, k) => sTone(f, f, 0.25, 0.12, 'triangle', { at: k * 0.1, rev: 0.4, prio: true }));
  pauseGame(true);
}
// leave the lesson but stay on the range with the usual training kit
function tutToFree(){
  tutCleanup();
  const p = player; p.inv = [newWeapon('ar', 4), newWeapon('shotgun', 4), newThrow('grenade', 6), null, null]; p.slot = 0; setSlot(p, 1);
  for (const k in lastV) delete lastV[k];
  pauseGame(false); lockPointer();
  centerMsg('Полигон', keyLbl('Esc', 'Пауза') + ' — настройки: спарринг-бот, испытание на меткость, неуязвимость', 3);
}
function refreshTutBtn(){
  const fresh = !tutDone && profile.stats.matches < 3;
  $('tutBtn').innerHTML = 'Обучение' + (fresh ? '<span class="newdot">начни отсюда</span>' : '');
}
$('tutBtn').addEventListener('click', startTutorial);
$('tutSkip').addEventListener('click', () => { if (!tut.on || tut.finished) return; pauseGame(false); lockPointer(); tut.wait = 0.01; tut.prog = 1; });
$('tutRestart').addEventListener('click', () => { startTutorial(); });
$('tutFight').addEventListener('click', () => { startMatch(); });
$('tutFree').addEventListener('click', tutToFree);
function updateTrainHUD(p){
  const now = game.time, L = training.dmgLog;
  while (L.length && now - L[0][0] > 5) L.shift();
  let s2 = 0; for (const e of L) if (now - e[0] <= 2) s2 += e[1];
  setT($('trDps'), 'trd', String(Math.round(s2 / 2)));
  setT($('trTot'), 'trt', String(Math.round(training.total)));
  setT($('trAcc'), 'tra', training.shots ? Math.round(training.hits / training.shots * 100) + '% · ' + training.hits + '/' + training.shots : '—');
  setT($('trHead'), 'trh', String(training.heads));
  const hgt = p.pos.y - terrainH(p.pos.x, p.pos.z);
  setHidden($('trHRow'), 'trhr', hgt < 2);
  if (hgt >= 2) setT($('trH'), 'trhv', Math.round(hgt) + ' м');
  const A = training.aim;
  const aimTxt = A ? (A.count > 0 ? 'Испытание начинается…' : 'Испытание: ' + Math.ceil(Math.max(0, A.t)) + ' с · очки ' + A.score + ' · рекорд ' + training.best) : (training.best ? 'Рекорд в испытании: ' + training.best : '');
  setHidden($('trAim'), 'trai', !aimTxt); setT($('trAim'), 'trat', aimTxt);
}
function renderTrainOpts(){
  $('tBot').setAttribute('aria-pressed', String(training.sparring));
  $('tMove').setAttribute('aria-pressed', String(training.moving));
  $('tGod').setAttribute('aria-pressed', String(training.god));
  $('tAmmo').setAttribute('aria-pressed', String(training.infAmmo));
}
$('train').addEventListener('click', startTraining);
$('tBot').addEventListener('click', () => { training.sparring = !training.sparring; training.botRespawnT = 0; if (training.sparring) spawnSparBot(); else removeSparBot(); renderTrainOpts(); });
$('tMove').addEventListener('click', () => { training.moving = !training.moving; renderTrainOpts(); });
$('tGod').addEventListener('click', () => { training.god = !training.god; renderTrainOpts(); });
$('tAmmo').addEventListener('click', () => { training.infAmmo = !training.infAmmo; renderTrainOpts(); });
$('tClear').addEventListener('click', () => { clearBuilds(); centerMsg('', 'Все постройки убраны', 1.5); });
$('tReset').addEventListener('click', () => { resetTrainingRange(); centerMsg('', 'Полигон сброшен', 1.5); });
$('tAim').addEventListener('click', () => { startAim(); pauseGame(false); lockPointer(); });

/* =================== statistics & achievements =================== */
// Career numbers live in this browser's localStorage; `ms` holds the current battle-royale match.
const PROFILE_KEY = 'ostrov-buri-profile';
const ACH = [
  { id: 'firstblood', name: 'Первая кровь', desc: 'Устрани первого соперника' },
  { id: 'win1', name: 'Хозяин острова', desc: 'Выиграй матч' },
  { id: 'win5', name: 'Пять корон', desc: 'Выиграй 5 матчей', goal: 5, prog: (P) => P.stats.wins },
  { id: 'k5', name: 'Охотник', desc: '5 устранений за один матч' },
  { id: 'k10', name: 'Ураган', desc: '10 устранений за один матч' },
  { id: 'longshot', name: 'Дальнобой', desc: 'Устрани соперника с 150 м или дальше' },
  { id: 'heads10', name: 'Точно в цель', desc: '10 попаданий в голову за один матч' },
  { id: 'explode', name: 'Подрывник', desc: 'Устрани соперника гранатой, ракетой или взрывом' },
  { id: 'silent', name: 'Тихая охота', desc: 'Устрани соперника из арбалета' },
  { id: 'roadkill', name: 'Дорожный патруль', desc: 'Сбей соперника машиной' },
  { id: 'nightkill', name: 'Ночной хищник', desc: 'Устрани соперника ночью' },
  { id: 'builder', name: 'Архитектор', desc: 'Поставь 100 построек за один матч' },
  { id: 'tower', name: 'Выше облаков', desc: 'Поднимись на 40 м над землёй' },
  { id: 'lumber', name: 'Лесоруб', desc: 'Добудь киркой 500 материалов', goal: 500, prog: (P) => P.stats.mats },
  { id: 'driver', name: 'Дальнобойщик', desc: 'Проедь за рулём 2 км', goal: 2000, prog: (P) => P.stats.drive, unit: ' м' },
  { id: 'stunt', name: 'Каскадёр', desc: 'Пролети на машине 1,5 секунды' },
  { id: 'keeper', name: 'Смотритель', desc: 'Поднимись на балкон маяка' },
  { id: 'airdrop', name: 'Подарок с неба', desc: 'Открой сброс припасов' },
  { id: 'crates', name: 'Кладоискатель', desc: 'Открой 25 ящиков с припасами', goal: 25, prog: (P) => P.stats.crates },
  { id: 'survivor', name: 'Выживший', desc: 'Продержись в матче 5 минут' },
  { id: 'pacifist', name: 'Миротворец', desc: 'Попади в пятёрку лучших, никого не устранив' },
  { id: 'clutch', name: 'На волоске', desc: 'Выиграй, когда у тебя меньше 20 здоровья' },
  { id: 'pro', name: 'Против профи', desc: 'Выиграй на сложности «Профи»' },
  { id: 'aim30', name: 'Глаз-алмаз', desc: 'Набери 30 очков в испытании на меткость' },
  { id: 'tut', name: 'Курс молодого бойца', desc: 'Пройди обучение до конца' },
  { id: 'weekly', name: 'Вызов принят', desc: 'Сыграй вызов недели до конца' },
  { id: 'treasure', name: 'Охотник за сокровищами', desc: 'Первым открой сундук во время охоты за сокровищем' },
];
function blankProfile(){ return { v: 1, stats: { matches: 0, wins: 0, top5: 0, top10: 0, kills: 0, deaths: 0, damage: 0, heads: 0, shots: 0, hits: 0, placeSum: 0, bestPlace: 0, longest: 0, maxKills: 0, time: 0, builds: 0, mats: 0, drive: 0, crates: 0, drops: 0 }, weapons: {}, ach: {}, history: [] }; }
let profile = blankProfile();
try {
  const raw = JSON.parse(localStorage.getItem(PROFILE_KEY) || 'null');
  if (raw && raw.v === 1){ const b = blankProfile(); profile = { v: 1, stats: Object.assign(b.stats, raw.stats || {}), weapons: raw.weapons || {}, ach: raw.ach || {}, history: Array.isArray(raw.history) ? raw.history.slice(0, 20) : [] }; }
} catch (e) {}
function saveProfile(){ try { localStorage.setItem(PROFILE_KEY, JSON.stringify(profile)); } catch (e) {} cloudDirty(); }
let ms = null;
function newMatchStats(){ ms = { kills: 0, damage: 0, heads: 0, shots: 0, hits: 0, builds: 0, mats: 0, drive: 0, crates: 0, drops: 0, longest: 0, weapons: {}, newAch: [], records: [], done: false, driveChk: 0, revives: 0, questXP: 0, xpBefore: xpData.xp, xpItems: null }; }
const statsOn = () => !!ms && !ms.done && game.mode === 'br';
// achievement pop-ups: at most two on screen, the rest wait their turn
const toastQ = []; let toastBusy = 0, toastGen = 0;
function achToast(a){ toastQ.push(a); pumpToasts(); }
function pumpToasts(){
  while (toastBusy < 2 && toastQ.length){
    const a = toastQ.shift(), gen = toastGen; toastBusy++;
    const el = document.createElement('div'); el.className = 'toast';
    const un = a.un || unlocksOf(a.id);
    el.innerHTML = `<span class="badge"></span><div><p class="te">${esc(a.te || 'Достижение')}</p><p class="tn">${esc(a.name)}</p><p class="td">${esc(a.desc)}</p>${un.length ? `<p class="td un">Новое в гардеробе: ${esc(un.join(', '))}</p>` : ''}</div>`;
    $('toasts').appendChild(el);
    requestAnimationFrame(() => requestAnimationFrame(() => el.classList.add('in')));
    [784, 988, 1175, 1568].forEach((f, i) => sTone(f, f, 0.22, 0.11, 'triangle', { at: i * 0.08, rev: 0.4, prio: true }));
    setTimeout(() => { el.classList.remove('in'); setTimeout(() => { el.remove(); if (gen === toastGen){ toastBusy--; pumpToasts(); } }, 450); }, 3400);
  }
}
function clearToasts(){ toastGen++; toastQ.length = 0; toastBusy = 0; $('toasts').innerHTML = ''; }
function unlock(id){
  if (profile.ach[id]) return;
  if (game.mode !== 'br' && id !== 'aim30' && id !== 'tut') return;
  const a = ACH.find(x => x.id === id); if (!a) return;
  profile.ach[id] = Date.now(); saveProfile();
  if (ms && !training.on) ms.newAch.push(a);
  achToast(a);
}
function statShot(hit){ if (!statsOn()) return; ms.shots++; if (hit) ms.hits++; }
function statDamage(amt, head){ if (!statsOn()) return; ms.damage += amt; questEvent('dmg', amt); if (head){ ms.heads++; questEvent('head', 1); if (ms.heads >= 10) unlock('heads10'); } }
function statKill(v, wname){
  if (!statsOn()) return;
  ms.kills++; ms.weapons[wname] = (ms.weapons[wname] || 0) + 1;
  const dist = player ? Math.round(player.pos.distanceTo(v.pos)) : 0;
  if (dist > ms.longest) ms.longest = dist;
  questEvent('kill', 1, { w: wname, dist });
  unlock('firstblood');
  if (ms.kills >= 5) unlock('k5');
  if (ms.kills >= 10) unlock('k10');
  if (dist >= 150) unlock('longshot');
  if (wname === 'Граната' || wname === 'Ракетница' || wname === 'Взрыв') unlock('explode');
  if (wname === 'Арбалет') unlock('silent');
  if (wname === 'Квадроцикл' || wname === 'Пикап') unlock('roadkill');
  if (skyNow.night > 0.5) unlock('nightkill');
}
function statBuild(){ if (!statsOn()) return; ms.builds++; questEvent('build', 1); if (ms.builds >= 100) unlock('builder'); }
function statMats(n){ if (!statsOn()) return; ms.mats += n; questEvent('mats', n); if (profile.stats.mats + ms.mats >= 500) unlock('lumber'); }
function statCrate(drop){ if (!statsOn()) return; ms.crates++; questEvent('crate', 1); if (drop){ ms.drops++; unlock('airdrop'); } if (profile.stats.crates + ms.crates >= 25) unlock('crates'); }
function statTick(dt){
  if (!statsOn() || !player || !player.alive || game.state !== 'play') return;
  const p = player;
  if (p.mode === 'walk' && p.pos.y - terrainH(p.pos.x, p.pos.z) >= 40) unlock('tower');
  if (p.mode === 'walk' && dxz(p.pos.x, p.pos.z, CAPE.lx, CAPE.lz) < 6 && p.pos.y > terrainH(CAPE.lx, CAPE.lz) + 19) unlock('keeper');
  if (game.time >= 300) unlock('survivor');
  questEvent('time', game.time / 60);
  const v = p.vehicle;
  if (v){
    ms.drive += Math.hypot(v.vel.x, v.vel.z) * dt; questEvent('drive', Math.hypot(v.vel.x, v.vel.z) * dt);
    if (!v.onGround){ v.airT = (v.airT || 0) + dt; if (v.airT >= 1.5) unlock('stunt'); } else v.airT = 0;
    ms.driveChk += dt; if (ms.driveChk > 1){ ms.driveChk = 0; if (profile.stats.drive + ms.drive >= 2000) unlock('driver'); }
  }
}
// adds the match to the career; `abandoned` = left to the menu mid-match (counters kept, no placement)
function finishMatch(win, place, abandoned){
  if (!ms || ms.done || game.mode !== 'br') return;
  if (!abandoned) questEvent('place', 1, { place });
  saveDaily();
  ms.done = true;
  const S = profile.stats;
  S.kills += ms.kills; S.damage += Math.round(ms.damage); S.heads += ms.heads; S.shots += ms.shots; S.hits += ms.hits;
  S.builds += ms.builds; S.mats += ms.mats; S.drive += ms.drive; S.crates += ms.crates; S.drops += ms.drops; S.time += game.time;
  for (const k in ms.weapons) profile.weapons[k] = (profile.weapons[k] || 0) + ms.weapons[k];
  if (!abandoned){
    const first = S.matches === 0;
    S.matches++; S.placeSum += place;
    if (win) S.wins++; else S.deaths++;
    if (place <= 5) S.top5++;
    if (place <= 10) S.top10++;
    if (!S.bestPlace || place < S.bestPlace){ if (!first) ms.records.push('лучшее место #' + place); S.bestPlace = place; }
    if (ms.kills > S.maxKills){ if (!first) ms.records.push(ms.kills + ' устранений за матч'); S.maxKills = ms.kills; }
    if (ms.longest > S.longest){ if (S.longest > 0) ms.records.push('устранение с ' + ms.longest + ' м'); S.longest = ms.longest; }
    profile.history.unshift({ d: Date.now(), place, total: game.total, kills: ms.kills, dmg: Math.round(ms.damage), time: Math.round(game.time), diff: settings.diff, win });
    profile.history = profile.history.slice(0, 20);
    if (win){ unlock('win1'); if (S.wins >= 5) unlock('win5'); if (player && player.hp < 20) unlock('clutch'); if (settings.diff === 2) unlock('pro'); }
    if (place <= 5 && ms.kills === 0) unlock('pacifist');
  }
  if (game.challenge && !abandoned) chFinish(win, place);
  ms.xpItems = matchXP(win, place, abandoned);
  addXP(ms.xpItems.reduce((s, x) => s + x[1], 0), true);   // level-ups are shown on the end screen
  saveProfile();
  // this week's numbers for the shared table, then refresh our row there (only if the player joined it)
  const W = weekNow(); if (!abandoned){ W.matches++; if (win) W.wins++; } W.kills += ms.kills; W.xp += Math.max(0, xpData.xp - ms.xpBefore);
  saveBoardLocal(); pushMyRow();
}
function fmtDur(s){ s = Math.round(s); const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60); return h ? h + ' ч ' + m + ' мин' : m + ' мин ' + (s % 60) + ' с'; }
const nf = (n) => Math.round(n).toLocaleString('ru-RU');
function renderProfile(){
  const S = profile.stats, M = S.matches;
  const LV = levelInfo(xpData.xp);
  const tiles = [
    ['Уровень', LV.level + ' · ' + rankOf(LV.level)], ['Опыт всего', nf(xpData.xp)],
    ['Матчи', nf(M)], ['Победы', nf(S.wins)], ['Процент побед', M ? Math.round(S.wins / M * 100) + '%' : '—'], ['В пятёрке', nf(S.top5)],
    ['Устранения', nf(S.kills)], ['Устранений за матч', M ? (S.kills / M).toFixed(1) : '—'], ['Урон', nf(S.damage)], ['Точность', S.shots ? Math.round(S.hits / S.shots * 100) + '%' : '—'],
    ['Попаданий в голову', nf(S.heads)], ['Лучшее место', S.bestPlace ? '#' + S.bestPlace : '—'], ['Среднее место', M ? '#' + (S.placeSum / M).toFixed(1) : '—'], ['Рекорд устранений', nf(S.maxKills)],
    ['Самое дальнее устранение', S.longest ? S.longest + ' м' : '—'], ['Время в матчах', fmtDur(S.time)], ['Постройки', nf(S.builds)], ['Материалы киркой', nf(S.mats)],
    ['За рулём', (S.drive / 1000).toFixed(1) + ' км'], ['Ящики', nf(S.crates) + (S.drops ? ' · сбросов ' + S.drops : '')],
  ];
  $('statGrid').innerHTML = tiles.map(([l, v]) => `<div class="tile"><span>${l}</span><b>${v}</b></div>`).join('');
  const w = Object.entries(profile.weapons).sort((a, b) => b[1] - a[1]), max = w.length ? w[0][1] : 1;
  $('weapBars').innerHTML = w.length ? w.map(([n, c]) => `<div class="wbar"><span>${esc(n)}</span><i style="--w:${(c / max * 100).toFixed(0)}%"></i><b>${c}</b></div>`).join('') : '<p class="hint">Пока нет ни одного устранения.</p>';
  let got = 0;
  $('achGrid').innerHTML = ACH.map(a => {
    const t = profile.ach[a.id]; if (t) got++;
    let extra = '';
    if (t) extra = `<small>Получено ${new Date(t).toLocaleDateString('ru-RU')}</small>`;
    else if (a.goal){ const v = Math.min(a.goal, Math.floor(a.prog(profile))); extra = `<span class="prog" style="--w:${(v / a.goal * 100).toFixed(0)}%"></span><small>${nf(v)} / ${nf(a.goal)}${a.unit || ''}</small>`; }
    const rw = unlocksOf(a.id);
    if (rw.length) extra += `<small class="rw">Награда в гардеробе: ${rw.join(', ')}</small>`;
    return `<div class="ach${t ? ' got' : ''}"><span class="badge"></span><div><p class="an">${a.name}</p><p class="ad">${a.desc}</p>${extra}</div></div>`;
  }).join('');
  $('achCount').textContent = got + '/' + ACH.length;
  const DN = ['Новички', 'Бойцы', 'Профи'];
  $('histBody').innerHTML = profile.history.length
    ? profile.history.map(h => { const d = new Date(h.d); return `<tr class="${h.win ? 'win' : ''}"><td>${d.toLocaleDateString('ru-RU', { day: 'numeric', month: 'short' })}, ${d.toLocaleTimeString('ru-RU', { hour: '2-digit', minute: '2-digit' })}</td><td>#${h.place} из ${h.total}</td><td>${h.kills}</td><td>${nf(h.dmg)}</td><td>${fmtTime(h.time)}</td><td>${DN[h.diff] || ''}</td></tr>`; }).join('')
    : '<tr><td colspan="6" class="hint">Сыграй первый матч, и он появится здесь.</td></tr>';
}
let profileFrom = 'menu';
function openProfile(from){ profileFrom = from; renderProfile(); $(from === 'end' ? 'end' : 'menu').hidden = true; $('profile').hidden = false; }
function showTab(name){ for (const [t, p] of [['tabStats', 'panStats'], ['tabAch', 'panAch'], ['tabHist', 'panHist']]){ const on = t === name; $(t).setAttribute('aria-selected', String(on)); $(p).hidden = !on; } }
$('profBtn').addEventListener('click', () => openProfile('menu'));
$('endProf').addEventListener('click', () => openProfile('end'));
$('profBack').addEventListener('click', () => { $('profile').hidden = true; $(profileFrom === 'end' && game.state === 'end' ? 'end' : 'menu').hidden = false; resetArm(); });
for (const t of ['tabStats', 'tabAch', 'tabHist']) $(t).addEventListener('click', () => showTab(t));
let resetArmed = 0;
function resetArm(){ resetArmed = 0; $('profReset').textContent = 'Сбросить статистику'; }
$('profReset').addEventListener('click', () => {
  if (Date.now() - resetArmed < 4000){ profile = blankProfile(); saveProfile(); renderProfile(); refreshNewDot(); resetArm(); $('profReset').textContent = 'Статистика сброшена'; setTimeout(resetArm, 2000); return; }
  resetArmed = Date.now(); $('profReset').textContent = 'Точно сбросить? Нажми ещё раз';
  setTimeout(() => { if (resetArmed && Date.now() - resetArmed >= 4000) resetArm(); }, 4100);
});

/* =================== daily quests =================== */
// Three quests a day, the same for the whole day (seeded by the date), progress kept in localStorage.
// Only battle-royale matches count. Completed quests add up and unlock wardrobe items (`q` in COSM).
const DAILY_KEY = 'ostrov-buri-daily';
const plural = (n, a, b, c) => { const m = n % 100, l = n % 10; return (m > 10 && m < 20) ? c : (l === 1 ? a : (l >= 2 && l <= 4 ? b : c)); };
const opp = (g) => g + ' ' + plural(g, 'соперника', 'соперников', 'соперников');
const wnames = (ks) => ks.map(k => WEAP[k].name);
const QT = [
  { id: 'kills', grp: 'kill', ev: 'kill', goals: [3, 4, 5], text: (q) => 'Устрани ' + opp(q.goal) },
  { id: 'shotgun', grp: 'kill', ev: 'kill', goals: [1, 2], names: wnames(['shotgun', 'dbl']), text: (q) => 'Устрани ' + opp(q.goal) + ' из дробовика или обреза' },
  { id: 'rifle', grp: 'kill', ev: 'kill', goals: [2, 3], names: wnames(['ar', 'smg', 'lmg', 'pistol']), text: (q) => 'Устрани ' + opp(q.goal) + ' из автомата, пулемёта или пистолета' },
  { id: 'sniper', grp: 'kill', ev: 'kill', goals: [1], names: wnames(['sniper', 'crossbow']), text: () => 'Устрани соперника из снайперской винтовки или арбалета' },
  { id: 'explode', grp: 'kill', ev: 'kill', goals: [1], names: ['Граната', WEAP.rocket.name, 'Взрыв'], text: () => 'Устрани соперника гранатой, ракетой или взрывом' },
  { id: 'long', grp: 'kill', ev: 'kill', args: [60, 90], text: (q) => 'Устрани соперника с ' + q.arg + ' м и дальше' },
  { id: 'damage', grp: 'fight', ev: 'dmg', goals: [500, 800, 1200], unit: '', text: (q) => 'Нанеси ' + q.goal + ' урона' },
  { id: 'heads', grp: 'fight', ev: 'head', goals: [5, 8, 12], text: (q) => 'Попади в голову ' + q.goal + ' ' + plural(q.goal, 'раз', 'раза', 'раз') },
  { id: 'drive', grp: 'move', ev: 'drive', goals: [400, 700, 1000], unit: ' м', text: (q) => 'Проедь за рулём ' + q.goal + ' м' },
  { id: 'crates', grp: 'loot', ev: 'crate', goals: [3, 5, 8], text: (q) => 'Открой ' + q.goal + ' ' + plural(q.goal, 'ящик', 'ящика', 'ящиков') + ' с припасами' },
  { id: 'builds', grp: 'build', ev: 'build', goals: [30, 50, 80], text: (q) => 'Поставь ' + q.goal + ' ' + plural(q.goal, 'постройку', 'постройки', 'построек') },
  { id: 'mats', grp: 'build', ev: 'mats', goals: [150, 250, 400], text: (q) => 'Добудь киркой ' + q.goal + ' материалов' },
  { id: 'top10', grp: 'place', ev: 'place', goals: [1, 2], text: (q) => q.goal > 1 ? 'Попади в десятку лучших ' + q.goal + ' раза' : 'Попади в десятку лучших' },
  { id: 'top5', grp: 'place', ev: 'place', goals: [1], text: () => 'Попади в пятёрку лучших' },
  { id: 'matches', grp: 'place', ev: 'place', goals: [2, 3], text: (q) => 'Сыграй ' + q.goal + ' матча до конца' },
  { id: 'survive', grp: 'place', ev: 'time', goals: [3, 5], max: true, unit: ' мин', text: (q) => 'Продержись в одном матче ' + q.goal + ' ' + plural(q.goal, 'минуту', 'минуты', 'минут') },
];
const QTM = {}; for (const t of QT) QTM[t.id] = t;
const dayKey = (d) => { d = d || new Date(); return d.getFullYear() + '-' + (d.getMonth() + 1) + '-' + d.getDate(); };
function hashStr(s){ let h = 2166136261; for (let i = 0; i < s.length; i++){ h ^= s.charCodeAt(i); h = Math.imul(h, 16777619); } return h >>> 0; }
function makeQuest(t, rnd){
  const q = { id: t.id, goal: 1, prog: 0, done: false };
  if (t.args) q.arg = t.args[Math.floor(rnd() * t.args.length)]; else q.goal = t.goals[Math.floor(rnd() * t.goals.length)];
  return q;
}
// at most one quest per group, so a day mixes fighting, moving, building and placing
function pickTemplate(rnd, taken){ const pool = QT.filter(t => !taken.some(q => QTM[q.id].grp === t.grp)); return pool.length ? pool[Math.floor(rnd() * pool.length)] : null; }
function genQuests(day){ const rnd = mulberry32(hashStr('ostrov:' + day)), out = []; while (out.length < 3){ const t = pickTemplate(rnd, out); if (!t) break; out.push(makeQuest(t, rnd)); } return out; }
let daily = { day: '', quests: [], rerolled: false, total: 0 };
try {
  const raw = JSON.parse(localStorage.getItem(DAILY_KEY) || 'null');
  if (raw && typeof raw === 'object'){
    daily.total = Math.max(0, raw.total | 0);
    if (typeof raw.day === 'string' && Array.isArray(raw.quests) && raw.quests.every(q => q && QTM[q.id])){
      daily.day = raw.day; daily.rerolled = !!raw.rerolled;
      daily.quests = raw.quests.map(q => ({ id: q.id, goal: Math.max(1, +q.goal || 1), arg: q.arg, prog: Math.max(0, +q.prog || 0), done: !!q.done }));
    }
  }
} catch (e) {}
function saveDaily(){ try { localStorage.setItem(DAILY_KEY, JSON.stringify({ day: daily.day, quests: daily.quests.map(q => ({ id: q.id, goal: q.goal, arg: q.arg, prog: Math.round(q.prog * 10) / 10, done: q.done })), rerolled: daily.rerolled, total: daily.total })); } catch (e) {} cloudDirty(); }
function ensureDay(){ const k = dayKey(); if (daily.day === k && daily.quests.length) return false; daily.day = k; daily.quests = genQuests(k); daily.rerolled = false; saveDaily(); return true; }
ensureDay();
const questText = (q) => QTM[q.id].text(q);
const questVal = (q) => { const u = QTM[q.id].unit || ''; return Math.floor(Math.min(q.prog, q.goal)) + ' / ' + q.goal + u; };
// wardrobe items that open at exactly `n` completed quests, and the next reward still ahead
function questUnlocksAt(n){ const out = []; for (const k in COSM) for (const o of COSM[k]) if (o.q === n) out.push(o.n); return out; }
function nextQuestReward(){ let best = null; for (const k in COSM) for (const o of COSM[k]) if (o.q && o.q > daily.total && (!best || o.q < best.q)) best = o; return best; }
function completeQuest(q){
  q.prog = q.goal; q.done = true; daily.total++; saveDaily();
  const un = questUnlocksAt(daily.total);
  achToast({ te: 'Задание дня выполнено', name: questText(q), desc: 'Всего выполнено: ' + daily.total + ' · +' + QUEST_XP + ' опыта', un });
  if (ms && !ms.done) ms.questXP += QUEST_XP;
  addXP(QUEST_XP);
}
function questEvent(ev, amt, info){
  if (!statsOn()) return;
  for (const q of daily.quests){
    if (q.done) continue;
    const T = QTM[q.id]; if (T.ev !== ev) continue;
    if (T.names && !(info && T.names.includes(info.w))) continue;
    if (T.id === 'long' && !(info && info.dist >= q.arg)) continue;
    if (T.id === 'top10' && !(info && info.place <= 10)) continue;
    if (T.id === 'top5' && !(info && info.place <= 5)) continue;
    if (T.max) q.prog = Math.max(q.prog, amt); else q.prog += amt;
    if (q.prog >= q.goal) completeQuest(q);
  }
}
function rerollQuest(i){
  const q = daily.quests[i]; if (!q || q.done || daily.rerolled) return;
  const others = daily.quests.filter((_, j) => j !== i);
  const pool = QT.filter(t => t.id !== q.id && !others.some(o => QTM[o.id].grp === t.grp));
  if (!pool.length) return;
  daily.quests[i] = makeQuest(pool[Math.floor(Math.random() * pool.length)], Math.random);
  daily.rerolled = true; saveDaily(); renderDaily();
}
function questRowsHTML(withReroll, delta){
  return daily.quests.map((q, i) => {
    const pct = Math.round(Math.min(1, q.prog / q.goal) * 100);
    const d = delta && q.p0 != null ? q.prog - q.p0 : 0;
    const plus = d >= 1 && !q.done ? ` <span class="qplus">+${Math.floor(d)}</span>` : (q.done && q.p0 != null && q.p0 < q.goal && delta ? ' <span class="qplus">готово!</span>' : '');
    const rr = withReroll && !q.done && !daily.rerolled ? `<button type="button" class="qr" data-qi="${i}">Заменить</button>` : '';
    const note = q.id === 'builds' && settings.noBuild && !q.done ? ' <span class="qnote">· только в матчах со стройкой</span>' : '';
    return `<div class="qrow${q.done ? ' done' : ''}"><span class="qck" aria-hidden="true"></span><div><p>${esc(questText(q))}${plus}${note}</p><span class="prog" style="--w:${pct}%"></span></div><b>${q.done ? 'готово' : questVal(q)}</b>${rr}</div>`;
  }).join('');
}
function untilMidnight(){ const n = new Date(), m = new Date(n); m.setHours(24, 0, 0, 0); const s = Math.max(0, Math.round((m - n) / 1000)); const h = Math.floor(s / 3600), mi = Math.floor((s % 3600) / 60); return h ? h + ' ч ' + mi + ' мин' : mi + ' мин'; }
function renderDaily(){
  ensureDay();
  $('dailyList').innerHTML = questRowsHTML(true, false);
  $('dailyTimer').textContent = 'новые через ' + untilMidnight();
  const nx = nextQuestReward();
  $('dailyReward').innerHTML = 'Выполнено заданий: <b>' + daily.total + '</b>' + (nx ? ' · следующая награда в гардеробе — «' + esc(nx.n) + '» за ' + nx.q : ' · все награды за задания получены');
}
$('dailyList').addEventListener('click', (e) => { const b = e.target.closest('[data-qi]'); if (b){ uiClick(); rerollQuest(+b.dataset.qi); } });
setInterval(() => { if (!$('menu').hidden) renderDaily(); }, 30000);

/* =================== player level =================== */
// Experience from battle-royale matches and daily quests; kept apart from the statistics (a stats reset keeps the level).
const LEVEL_KEY = 'ostrov-buri-level', QUEST_XP = 150;
let xpData = { xp: 0 };
try { const raw = JSON.parse(localStorage.getItem(LEVEL_KEY) || 'null'); if (raw && +raw.xp >= 0) xpData.xp = Math.floor(+raw.xp) || 0; } catch (e) {}
function saveXP(){ try { localStorage.setItem(LEVEL_KEY, JSON.stringify({ xp: xpData.xp })); } catch (e) {} cloudDirty(); }
const levelCost = (l) => 300 + 75 * (l - 1);   // experience from level l to l + 1
function levelInfo(xp){ let l = 1, rest = xp; while (rest >= levelCost(l)){ rest -= levelCost(l); l++; } return { level: l, into: rest, need: levelCost(l) }; }
const playerLevel = () => levelInfo(xpData.xp).level;
const RANKS = [[30, 'Повелитель бури'], [20, 'Легенда острова'], [15, 'Мастер бури'], [10, 'Ветеран'], [6, 'Боец'], [3, 'Искатель'], [1, 'Новичок']];
const rankOf = (l) => RANKS.find(r => l >= r[0])[1];
function levelUnlocks(from, to){ const out = []; for (const k in COSM) for (const o of COSM[k]) if (o.lvl > from && o.lvl <= to) out.push(o.n); return out; }
function nextLevelReward(){ const l = playerLevel(); let best = null; for (const k in COSM) for (const o of COSM[k]) if (o.lvl && o.lvl > l && (!best || o.lvl < best.lvl)) best = o; return best; }
function addXP(n, quiet){
  const before = playerLevel(); xpData.xp += Math.max(0, Math.round(n)); saveXP();
  const after = playerLevel();
  if (!quiet) for (let l = before + 1; l <= after; l++) achToast({ te: 'Новый уровень', name: 'Уровень ' + l + ' · ' + rankOf(l), desc: 'Опыт копится за матчи и задания дня', un: levelUnlocks(l - 1, l) });
  return after - before;
}
// what a finished (or abandoned) match is worth
function matchXP(win, place, abandoned){
  const it = [];
  if (!abandoned) it.push(['Матч сыгран', 50]);
  const surv = Math.min(180, Math.floor(game.time / 5)); if (!abandoned && surv) it.push(['Время в матче', surv]);
  if (ms.kills) it.push(['Устранения × ' + ms.kills, ms.kills * 40]);
  const dmg = Math.min(150, Math.floor(ms.damage / 20)); if (dmg) it.push(['Урон', dmg]);
  if (!abandoned){
    if (win) it.push(['Победа', 250]);
    else if (place <= 3) it.push(['Место #' + place, 120]);
    else if (place <= 5) it.push(['Место #' + place, 80]);
    else if (place <= 10) it.push(['Место #' + place, 40]);
  }
  if (ms.revives) it.push(['Поднял напарника × ' + ms.revives, ms.revives * 30]);
  if (game.challenge && !abandoned) it.push(['Вызов недели', 100]);
  return it;
}
function renderLevel(){
  const L = levelInfo(xpData.xp), nx = nextLevelReward();
  $('lvNum').textContent = L.level; $('lvRank').textContent = rankOf(L.level);
  $('lvProg').style.setProperty('--w', Math.round(L.into / L.need * 100) + '%');
  $('lvTxt').textContent = nf(L.into) + ' / ' + nf(L.need) + ' опыта до ' + (L.level + 1) + '-го уровня' + (nx ? ' · следующая награда — «' + nx.n + '» на ' + nx.lvl + '-м' : '');
}
function renderEndXP(){
  const show = !!(ms && ms.xpItems);
  $('endXp').hidden = !show; if (!show) return;
  const lines = ms.xpItems.slice(); if (ms.questXP) lines.push(['Задания дня', ms.questXP]); if (ms.treasureXP) lines.push(['Сокровище', ms.treasureXP]);
  const gained = xpData.xp - ms.xpBefore;
  $('endXpTot').textContent = '+' + nf(gained);
  $('endXpList').innerHTML = lines.map(([l, v]) => `<div><span>${esc(l)}</span><b>+${nf(v)}</b></div>`).join('');
  const A = levelInfo(ms.xpBefore), B = levelInfo(xpData.xp), up = B.level > A.level;
  $('endLv').textContent = B.level;
  const bar = $('endLvProg'); bar.classList.remove('fill');
  bar.style.setProperty('--w', (up ? 0 : Math.round(A.into / A.need * 100)) + '%');
  requestAnimationFrame(() => requestAnimationFrame(() => { bar.classList.add('fill'); bar.style.setProperty('--w', Math.round(B.into / B.need * 100) + '%'); }));
  const un = levelUnlocks(A.level, B.level);
  $('endLvTxt').innerHTML = up ? '<b>Новый уровень ' + B.level + ' · ' + esc(rankOf(B.level)) + '!</b>' + (un.length ? ' В гардеробе: ' + esc(un.join(', ')) + '.' : '') : nf(B.into) + ' / ' + nf(B.need) + ' опыта до ' + (B.level + 1) + '-го уровня';
  $('endXp').classList.toggle('up', up);
}

/* =================== leaderboard =================== */
// A table shared by everyone who opens this game: each player writes only their own row (`scores/<their id>`),
// everyone reads all rows. Joining is opt-in: nothing leaves this browser until the player adds themself.
const BOARD_KEY = 'ostrov-buri-board';
let boardLocal = { joined: false, week: { key: '', wins: 0, kills: 0, matches: 0, xp: 0 } };
try {
  const raw = JSON.parse(localStorage.getItem(BOARD_KEY) || 'null');
  if (raw && typeof raw === 'object'){
    boardLocal.joined = raw.joined === true;
    const w = raw.week; if (w && typeof w.key === 'string') boardLocal.week = { key: w.key, wins: w.wins | 0, kills: w.kills | 0, matches: w.matches | 0, xp: w.xp | 0 };
  }
} catch (e) {}
function saveBoardLocal(){ try { localStorage.setItem(BOARD_KEY, JSON.stringify(boardLocal)); } catch (e) {} cloudDirty(); }
function weekKey(d){ const t = new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate())); const day = t.getUTCDay() || 7; t.setUTCDate(t.getUTCDate() + 4 - day); const y = t.getUTCFullYear(); return y + '-W' + Math.ceil(((t - Date.UTC(y, 0, 1)) / 86400000 + 1) / 7); }
function weekNow(){ const k = weekKey(new Date()); if (boardLocal.week.key !== k) boardLocal.week = { key: k, wins: 0, kills: 0, matches: 0, xp: 0 }; return boardLocal.week; }
const board = { ready: null, db: null, user: null, uid: null, owner: false, rows: [], sub: null, loaded: false, slow: false, err: '', writeErr: '', writing: false, dirty: false, tab: 'all', sort: 'xp', armDel: '' };
// the claude.ai viewer provides the shared store; anywhere else (a saved copy, a preview) the table stays offline
function boardApi(){
  if (board.ready) return board.ready;
  board.ready = (async () => {
    const C = window.claude; if (!C || typeof C.use !== 'function') return null;
    try {
      const [db, user] = await Promise.all([C.use('db'), C.use('user')]);
      if (!db) return null;
      board.db = db; board.user = user;
      board.uid = user ? await user.id() : null;
      board.owner = user ? await user.isOwner() : false;
      return db;
    } catch (e) { return null; }
  })();
  return board.ready;
}
function myRow(){
  const L = levelInfo(xpData.xp), S = profile.stats, W = weekNow();
  return { v: 1, name: cleanName(wardrobe.name), level: L.level, xp: xpData.xp, wins: S.wins, kills: S.kills, matches: S.matches, top5: S.top5, bestKills: S.maxKills, bestPlace: S.bestPlace || 0,
    week: { key: W.key, wins: W.wins, kills: W.kills, matches: W.matches, xp: W.xp }, updatedAt: new Date().toISOString(),
    ch: (() => { const C = chNow(); return { key: C.week, id: C.id || weekChallenge().id, best: C.best, plays: C.plays, kills: C.kills, place: C.place }; })() };
}
// one write at a time for our row; a burst collapses into one more write afterwards
async function pushMyRow(){
  if (!boardLocal.joined) return;
  if (board.writing){ board.dirty = true; return; }
  const db = await boardApi(); if (!db || !board.uid) return;
  board.writing = true;
  for (let attempt = 0; attempt < 2; attempt++){
    try { await db.doc('scores/' + board.uid).set(myRow()); board.writeErr = ''; break; }
    catch (e){
      const c = e && e.code;
      board.writeErr = c === 'invalid_argument' ? 'readonly' : (c === 'quota_exceeded' ? 'quota' : 'error');
      if (c !== 'unavailable' || attempt) break;
      await new Promise(r => setTimeout(r, 800 + Math.random() * 1200));
    }
  }
  board.writing = false;
  if (board.dirty){ board.dirty = false; pushMyRow(); }
  if (!$('board').hidden) renderBoard();
}
async function leaveBoard(){
  boardLocal.joined = false; saveBoardLocal();
  const db = await boardApi();
  if (db && board.uid){ try { await db.doc('scores/' + board.uid).delete(); } catch (e) {} }
  renderBoard();
}
function subscribeBoard(){
  if (board.sub || !board.db) return;
  const t = setTimeout(() => { if (!board.loaded){ board.slow = true; renderBoard(); } }, 10000);
  board.sub = board.db.collection('scores').limit(500).onSnapshot(snap => {
    board.rows = snap.docs.filter(d => d.exists).map(d => ({ id: d.id, d: d.data() || {} }));
    if (!snap.metadata.fromCache){ board.loaded = true; board.slow = false; clearTimeout(t); }
    renderBoard();
  }, err => { clearTimeout(t); board.loaded = true; board.err = err && err.code === 'revoked' ? '' : 'Таблица сейчас недоступна.'; renderBoard(); });
}
const bnum = (v) => Math.max(0, Math.floor(+v || 0));
// shared rows come from other players: numbers are clamped, text only ever lands via esc()
function boardView(){
  const week = board.tab === 'week', wk = weekKey(new Date());
  if (board.tab === 'ch'){
    // the weekly challenge: best score of the week, then attempts
    return board.rows.map(r => {
      const d = r.d, c = d.ch && typeof d.ch === 'object' && d.ch.key === wk ? d.ch : null;
      return c ? { id: r.id, name: typeof d.name === 'string' ? d.name.slice(0, 16) : '', level: Math.max(1, bnum(d.level)), best: bnum(c.best), plays: bnum(c.plays), kills: bnum(c.kills), place: bnum(c.place) } : null;
    }).filter(r => r && r.plays > 0).sort((a, b) => (b.best - a.best) || (a.plays - b.plays));
  }
  const rows = board.rows.map(r => {
    const d = r.d, w = d.week && typeof d.week === 'object' && d.week.key === wk ? d.week : null;
    return { id: r.id, name: typeof d.name === 'string' ? d.name.slice(0, 16) : '', level: Math.max(1, bnum(d.level)), xp: bnum(week ? (w && w.xp) : d.xp),
      wins: bnum(week ? (w && w.wins) : d.wins), kills: bnum(week ? (w && w.kills) : d.kills), matches: bnum(week ? (w && w.matches) : d.matches), bestKills: bnum(d.bestKills), bestPlace: bnum(d.bestPlace) };
  }).filter(r => !week || r.matches > 0 || r.xp > 0);
  const key = board.sort;
  rows.sort((a, b) => (b[key] - a[key]) || (b.xp - a.xp) || (b.wins - a.wins) || (b.kills - a.kills));
  return rows;
}
async function renderBoard(){
  const db = await boardApi();
  for (const [id, t] of [['bdAll', 'all'], ['bdWeek', 'week'], ['bdCh', 'ch']]) $(id).setAttribute('aria-selected', String(board.tab === t));
  const chTab = board.tab === 'ch';
  $('bdSortRow').hidden = chTab;
  [['bdH1', 'Победы', 'Очки'], ['bdH2', 'Устранения', 'Попыток'], ['bdH3', 'Матчи', 'Устранения']].forEach(([id, a, b]) => { $(id).textContent = chTab ? b : a; });
  $('bdChInfo').hidden = !chTab;
  if (chTab){ const C = weekChallenge(); $('bdChInfo').textContent = 'Вызов этой недели: «' + C.name + '» — ' + C.desc + '. В зачёт идёт лучший матч.'; }
  for (const [id, s] of [['bsXp', 'xp'], ['bsWins', 'wins'], ['bsKills', 'kills']]) $(id).setAttribute('aria-checked', String(board.sort === s));
  $('bdXpHead').textContent = chTab ? 'Место' : (board.tab === 'week' ? 'Опыт за неделю' : 'Опыт');
  const nick = cleanName(wardrobe.name);
  let join = '';
  if (!db) join = '<p>Таблица работает в опубликованной игре на claude.ai, когда ты вошёл в аккаунт. Здесь она недоступна.</p>';
  else if (!board.uid) join = '<p>Чтобы попасть в таблицу, войди в аккаунт claude.ai.</p>';
  else if (!boardLocal.joined) join = '<p>Твои результаты пока видны только тебе. Добавь себя — и все, кто открывает эту игру, увидят твой ник' + (nick ? ' «<b>' + esc(nick) + '</b>»' : '') + ', уровень, победы и устранения.</p><button type="button" class="cta sm" id="bdJoinBtn">Добавить меня в таблицу</button>';
  else join = '<p>Ты в таблице' + (nick ? ' как «<b>' + esc(nick) + '</b>»' : '') + '. Строка обновляется после каждого матча.' + (nick ? '' : ' Ник можно задать в разделе «Персонаж».') + '</p><button type="button" class="ghost" id="bdLeaveBtn">Убрать меня из таблицы</button>';
  if (board.writeErr === 'readonly') join += '<p class="err">Не получилось сохранить: у тебя доступ к игре только для просмотра. Попроси владельца дать доступ «Участник».</p>';
  else if (board.writeErr === 'quota') join += '<p class="err">Таблица переполнена — новые строки сейчас не добавляются.</p>';
  else if (board.writeErr) join += '<p class="err">Не получилось сохранить результат. Попробуем после следующего матча.</p>';
  $('bdJoin').innerHTML = join;
  const body = $('bdBody');
  if (!db){ body.innerHTML = '<tr><td colspan="7" class="hint">Нет связи с общей таблицей.</td></tr>'; $('bdNote').textContent = ''; return; }
  subscribeBoard();
  const rows = boardView();
  // names: the nickname each player chose, else their account name as this viewer sees it
  const need = rows.filter(r => !r.name).map(r => r.id);
  const ps = need.length && board.user ? await board.user.profiles(need) : {};
  body.innerHTML = rows.length ? rows.slice(0, 100).map((r, i) => {
    const me = r.id === board.uid, nm = r.name || (ps[r.id] && ps[r.id].name) || 'Игрок';
    const del = board.owner && !me ? ` <button type="button" class="bdx" data-del="${esc(r.id)}">${board.armDel === r.id ? 'точно убрать?' : 'убрать'}</button>` : '';
    return `<tr class="${me ? 'me' : ''}${i < 3 ? ' top' : ''}"><td>${i + 1}</td><td class="bdn">${esc(nm)}${me ? ' <span class="you">ты</span>' : ''}${del}</td><td>${r.level}</td>${chTab ? `<td><b>${nf(r.best)}</b></td><td>${nf(r.plays)}</td><td>${nf(r.kills)}</td><td>${r.place ? '#' + r.place : '—'}</td>` : `<td>${nf(r.wins)}</td><td>${nf(r.kills)}</td><td>${nf(r.matches)}</td><td>${nf(r.xp)}</td>`}</tr>`;
  }).join('') : `<tr><td colspan="7" class="hint">${board.loaded || board.slow ? (chTab ? 'В этом вызове ещё никто не отметился. Прими вызов в меню!' : (board.tab === 'week' ? 'На этой неделе ещё никто не играл.' : 'В таблице пока никого. Стань первым!')) : 'Загружаю таблицу…'}</td></tr>`;
  $('bdNote').textContent = board.err || (board.slow && !board.loaded ? 'Таблица пока не загрузилась — возможно, нет связи. Данные могут быть неполными.' : (board.tab === 'week' ? 'Неделя считается с понедельника. ' : '') + 'В таблице только те, кто сам добавил себя.');
}
function openBoard(){ $('menu').hidden = true; $('board').hidden = false; renderBoard(); }
$('boardBtn').addEventListener('click', openBoard);
$('bdBack').addEventListener('click', () => { $('board').hidden = true; $('menu').hidden = false; board.armDel = ''; });
for (const [id, t] of [['bdAll', 'all'], ['bdWeek', 'week'], ['bdCh', 'ch']]) $(id).addEventListener('click', () => { board.tab = t; renderBoard(); });
for (const [id, s] of [['bsXp', 'xp'], ['bsWins', 'wins'], ['bsKills', 'kills']]) $(id).addEventListener('click', () => { board.sort = s; renderBoard(); });
$('board').addEventListener('click', async (e) => {
  const t = e.target;
  if (t.id === 'bdJoinBtn'){ uiClick(); boardLocal.joined = true; saveBoardLocal(); renderBoard(); await pushMyRow(); }
  else if (t.id === 'bdLeaveBtn'){ uiClick(); leaveBoard(); }
  else if (t.dataset && t.dataset.del){
    // owner moderation: two clicks remove someone else's row
    const id = t.dataset.del;
    if (board.armDel !== id){ board.armDel = id; renderBoard(); return; }
    board.armDel = ''; try { await board.db.doc('scores/' + id).delete(); } catch (err) {} renderBoard();
  }
});

/* =================== weekly challenge =================== */
// One set of conditions per week (picked from the ISO week), the same for everyone who opens the game.
// A challenge match scores points; the best score of the week goes to the shared table's "Вызов недели" tab.
const CHALLENGES = [
  { id: 'nightshot', name: 'Ночные дробовики', desc: 'Ночь и туман, только дробовики и обрезы, без стройки', set: { tod: 3, weather: 4, noBuild: true, duo: false, players: 20, diff: 1 }, weapons: ['shotgun', 'dbl'] },
  { id: 'stormduo', name: 'Дуэт в грозу', desc: 'Закат, гроза и напарник рядом; всё оружие, стройка есть', set: { tod: 2, weather: 3, noBuild: false, duo: true, players: 20, diff: 1 } },
  { id: 'snipers', name: 'Дальнобойщики', desc: 'Ясный день, только снайперские винтовки, арбалеты и пистолеты, без стройки', set: { tod: 1, weather: 1, noBuild: true, duo: false, players: 20, diff: 1 }, weapons: ['sniper', 'crossbow', 'pistol'] },
  { id: 'pros', name: 'Против профи', desc: '30 игроков, боты-профи, закат; всё оружие', set: { tod: 2, weather: 1, noBuild: false, duo: false, players: 30, diff: 2 } },
  { id: 'rainspray', name: 'Ливень и очереди', desc: 'Дождь, только автоматы, пистолеты-пулемёты и пулемёты', set: { tod: 1, weather: 2, noBuild: false, duo: false, players: 20, diff: 1 }, weapons: ['ar', 'smg', 'lmg'] },
  { id: 'darkduo', name: 'Тёмный дуэт', desc: 'Ночь, дуэт, без стройки', set: { tod: 3, weather: 1, noBuild: true, duo: true, players: 20, diff: 1 } },
  { id: 'boom', name: 'Взрывной день', desc: 'Только ракетницы и обрезы, гранат больше обычного; стройка есть', set: { tod: 1, weather: 1, noBuild: false, duo: false, players: 20, diff: 1 }, weapons: ['rocket', 'dbl'] },
];
const CH_KEY = 'ostrov-buri-chal';
let pendingChallenge = null;
const weekChallenge = () => CHALLENGES[hashStr('week:' + weekKey(new Date())) % CHALLENGES.length];
let chData = { week: '', id: '', best: 0, plays: 0, kills: 0, place: 0 };
try { const r = JSON.parse(localStorage.getItem(CH_KEY) || 'null'); if (r && typeof r.week === 'string') chData = { week: r.week, id: String(r.id || ''), best: Math.max(0, r.best | 0), plays: Math.max(0, r.plays | 0), kills: Math.max(0, r.kills | 0), place: Math.max(0, r.place | 0) }; } catch (e) {}
function chNow(){ const wk = weekKey(new Date()); if (chData.week !== wk) chData = { week: wk, id: weekChallenge().id, best: 0, plays: 0, kills: 0, place: 0 }; return chData; }
function saveCh(){ try { localStorage.setItem(CH_KEY, JSON.stringify(chData)); } catch (e) {} cloudDirty(); }
function applyChallengeSettings(C){ restoreChallengeSettings(); chBackup = {}; for (const k in C.set){ chBackup[k] = settings[k]; settings[k] = C.set[k]; } }
function restoreChallengeSettings(){ if (!chBackup) return; Object.assign(settings, chBackup); chBackup = null; }
function startChallenge(){ const C = weekChallenge(); applyChallengeSettings(C); pendingChallenge = C; startMatch(); }
// points for one challenge match
function chPoints(win, place, kills, time){
  const pl = win ? 100 : (place <= 3 ? 60 : (place <= 5 ? 40 : (place <= 10 ? 20 : 0)));
  return { kills: kills * 10, place: pl, time: Math.floor(time / 10), total: kills * 10 + pl + Math.floor(time / 10) };
}
function chFinish(win, place){
  const C = game.challenge, D = chNow();
  const P = chPoints(win, place, ms.kills, game.time);
  D.plays++; const rec = P.total > D.best;
  if (rec){ D.best = P.total; D.kills = ms.kills; D.place = place; }
  D.id = C.id; saveCh();
  ms.ch = { name: C.name, P, rec, best: D.best, place };
  unlock('weekly');
}
function daysLeftInWeek(){ const d = new Date(), day = d.getDay() || 7; return 8 - day; }
function renderChallenge(){
  const C = weekChallenge(), D = chNow();
  $('chName').textContent = C.name; $('chDesc').textContent = C.desc;
  const left = daysLeftInWeek();
  $('chStats').textContent = (D.plays ? 'Твой лучший счёт: ' + D.best + ' · попыток: ' + D.plays : 'Ты ещё не пробовал') + ' · до смены вызова ' + left + ' ' + plural(left, 'день', 'дня', 'дней');
  $('chReward').hidden = !!profile.ach.weekly;
}
function renderEndCh(){
  const show = !!(ms && ms.ch); $('endCh').hidden = !show; if (!show) return;
  const c = ms.ch, P = c.P;
  $('endChTot').textContent = '+' + P.total + ' ' + plural(P.total, 'очко', 'очка', 'очков');
  $('endChBody').innerHTML = `<p class="rcmain">${esc(c.name)}</p><div class="xplist"><div><span>Устранения × 10</span><b>${P.kills}</b></div><div><span>Место #${c.place}</span><b>${P.place}</b></div><div><span>Время в матче</span><b>${P.time}</b></div></div>`
    + `<p class="hint">${c.rec ? '<b class="chrec">Новый рекорд недели!</b> ' : ''}Лучший счёт недели: ${c.best}</p>`;
}
$('chBtn').addEventListener('click', startChallenge);

/* =================== cloud save =================== */
// Progress (stats, level, wardrobe, quests, tutorial, aim record, table membership) is mirrored into the player's
// own private part of the artifact's store — `data/users/<id>/save`, which nobody else can read — so it follows
// them to any device where they are signed in. Device settings (graphics, sensitivity) stay local.
// Each upload carries a `stamp`; this browser remembers the last stamp it saw and whether it has changes since.
var cloudOn = false;   // set at the end of this section; saves made earlier during start-up are not uploads
const SYNC_KEY = 'ostrov-buri-sync';
const sync = { last: '', dirty: false };
try { const r = JSON.parse(localStorage.getItem(SYNC_KEY) || 'null'); if (r){ sync.last = typeof r.last === 'string' ? r.last : ''; sync.dirty = r.dirty === true; } } catch (e) {}
const saveSync = () => { try { localStorage.setItem(SYNC_KEY, JSON.stringify(sync)); } catch (e) {} };
const cloud = { state: 'init', timer: 0, busy: false, again: false, at: 0, doc: null, applying: false, askLater: false };
function cloudDirty(){ if (!cloudOn || cloud.applying) return; sync.dirty = true; saveSync(); scheduleCloud(4000); }
function scheduleCloud(ms){ clearTimeout(cloud.timer); cloud.timer = setTimeout(cloudPush, ms); }
const saveRef = () => board.db.collection('data/users/' + board.uid).doc('save');
function hasLocalProgress(){ return xpData.xp > 0 || profile.stats.matches > 0 || Object.keys(profile.ach).length > 0 || daily.total > 0 || tutDone; }
function progressPayload(stamp){
  return { v: 1, stamp, savedAt: new Date().toISOString(), profile, xp: xpData.xp, tutDone, aimBest: training.best, board: boardLocal, chal: chData,
    wardrobe: { look: wardrobe.look, name: wardrobe.name, seen: wardrobe.seen },
    daily: { day: daily.day, quests: daily.quests.map(q => ({ id: q.id, goal: q.goal, arg: q.arg, prog: q.prog, done: q.done })), rerolled: daily.rerolled, total: daily.total } };
}
// bring a cloud copy into this browser (same checks as loading from localStorage)
function applyCloud(d){
  cloud.applying = true;
  try {
    if (d.profile && typeof d.profile === 'object'){ const b = blankProfile(), r = d.profile; profile = { v: 1, stats: Object.assign(b.stats, r.stats || {}), weapons: r.weapons || {}, ach: r.ach || {}, history: Array.isArray(r.history) ? r.history.slice(0, 20) : [] }; saveProfile(); }
    if (d.wardrobe && typeof d.wardrobe === 'object'){ wardrobe = { look: cleanLook(d.wardrobe.look), name: cleanName(d.wardrobe.name), seen: Array.isArray(d.wardrobe.seen) ? d.wardrobe.seen.filter(x => typeof x === 'string') : [] }; saveWardrobe(); }
    if (+d.xp >= 0){ xpData.xp = Math.floor(+d.xp) || 0; saveXP(); }
    const dq = d.daily;
    if (dq && typeof dq === 'object'){
      const total = Math.max(0, dq.total | 0);
      if (typeof dq.day === 'string' && Array.isArray(dq.quests) && dq.quests.every(q => q && QTM[q.id])) daily = { day: dq.day, quests: dq.quests.map(q => ({ id: q.id, goal: Math.max(1, +q.goal || 1), arg: q.arg, prog: Math.max(0, +q.prog || 0), done: !!q.done })), rerolled: !!dq.rerolled, total };
      else daily.total = total;
      ensureDay(); saveDaily();
    }
    tutDone = d.tutDone === true; try { if (tutDone) localStorage.setItem(TUT_KEY, '1'); else localStorage.removeItem(TUT_KEY); } catch (e) {}
    training.best = Math.max(0, d.aimBest | 0); try { localStorage.setItem('ostrov-buri-aim', String(training.best)); } catch (e) {}
    const ch = d.chal; if (ch && typeof ch.week === 'string'){ chData = { week: ch.week, id: String(ch.id || ''), best: Math.max(0, ch.best | 0), plays: Math.max(0, ch.plays | 0), kills: Math.max(0, ch.kills | 0), place: Math.max(0, ch.place | 0) }; saveCh(); }
    if (d.board && typeof d.board === 'object'){ boardLocal.joined = d.board.joined === true; const w = d.board.week; if (w && typeof w.key === 'string') boardLocal.week = { key: w.key, wins: w.wins | 0, kills: w.kills | 0, matches: w.matches | 0, xp: w.xp | 0 }; saveBoardLocal(); }
  } finally { cloud.applying = false; }
  renderLevel(); renderDaily(); refreshNewDot(); refreshTutBtn(); renderChallenge();
}
const newStamp = () => Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 8);
async function cloudPush(){
  if (cloud.busy){ cloud.again = true; return; }
  const db = await boardApi(); if (!db || !board.uid || !sync.dirty) return;
  if (cloud.state === 'conflict' || cloud.state === 'readonly') return;
  cloud.busy = true; cloud.state = 'saving'; renderCloud();
  try {
    // someone else (another device) saved since we last looked: let the player choose instead of overwriting
    const cur = await saveRef().get();
    if (cur.exists && (cur.data() || {}).stamp !== sync.last){ cloud.doc = cur.data() || {}; cloud.state = 'conflict'; cloud.busy = false; renderCloud(); showCloudChoice(); return; }
    const stamp = newStamp();
    await saveRef().set(JSON.parse(JSON.stringify(progressPayload(stamp))));
    sync.last = stamp; sync.dirty = false; saveSync(); cloud.state = 'ok'; cloud.at = Date.now();
  } catch (e){ cloud.state = e && e.code === 'invalid_argument' ? 'readonly' : 'error'; }
  cloud.busy = false; renderCloud();
  if (cloud.again){ cloud.again = false; if (sync.dirty) scheduleCloud(1500); }
}
async function cloudStart(){
  const db = await boardApi();
  if (!db || !board.uid){ cloud.state = 'off'; renderCloud(); return; }
  let snap;
  try { snap = await saveRef().get(); } catch (e){ cloud.state = 'error'; renderCloud(); return; }
  if (!snap.exists){
    cloud.state = 'ok'; renderCloud();
    if (hasLocalProgress()){ sync.dirty = true; saveSync(); cloudPush(); }   // first save from this browser
    return;
  }
  const d = snap.data() || {};
  cloud.at = Date.parse(d.savedAt) || 0;
  if (d.stamp === sync.last){ cloud.state = 'ok'; renderCloud(); if (sync.dirty) cloudPush(); return; }
  // the cloud changed elsewhere: take it quietly when this browser has nothing of its own to lose
  if (!hasLocalProgress() || (sync.last && !sync.dirty)){
    applyCloud(d); sync.last = d.stamp || ''; sync.dirty = false; saveSync(); cloud.state = 'ok'; renderCloud();
    if (hasLocalProgress()) centerMsg('', 'Прогресс загружен из облака', 2.5);
    return;
  }
  cloud.doc = d; cloud.state = 'conflict'; renderCloud(); showCloudChoice();
}
function agoText(t){ if (!t) return ''; const s = Math.max(0, (Date.now() - t) / 1000); if (s < 60) return 'только что'; if (s < 3600) return Math.floor(s / 60) + ' мин назад'; if (s < 86400) return Math.floor(s / 3600) + ' ч назад'; return Math.floor(s / 86400) + ' дн. назад'; }
function renderCloud(){
  const el = $('cloudStatus'); if (!el) return;
  const T = {
    init: 'Облако: подключаюсь…',
    off: 'Прогресс хранится в этом браузере. Облачное сохранение работает в опубликованной игре на claude.ai после входа в аккаунт.',
    readonly: 'Облачное сохранение недоступно: у тебя доступ к игре только для просмотра.',
    saving: 'Сохраняю в облако…',
    ok: 'Прогресс сохранён в облаке' + (cloud.at ? ' · ' + agoText(cloud.at) : '') + (sync.dirty ? ' · есть несохранённое' : ''),
    error: 'Нет связи с облаком — прогресс пока только в этом браузере, сохраню позже.',
    conflict: 'В облаке другой прогресс — выбери, какой оставить.',
  };
  el.textContent = T[cloud.state] || '';
  el.className = 'cloudst ' + cloud.state;
}
function progressSummary(xp, st){ const L = levelInfo(Math.max(0, +xp || 0)).level, m = Math.max(0, (st && st.matches) | 0), w = Math.max(0, (st && st.wins) | 0); return 'уровень ' + L + ' · ' + m + ' ' + plural(m, 'матч', 'матча', 'матчей') + ' · ' + w + ' ' + plural(w, 'победа', 'победы', 'побед'); }
function showCloudChoice(){
  if (game.state !== 'menu' || $('menu').hidden){ cloud.askLater = true; return; }
  cloud.askLater = false;
  const d = cloud.doc || {};
  $('cpCloud').textContent = progressSummary(d.xp, d.profile && d.profile.stats) + (d.savedAt ? ' · сохранён ' + agoText(Date.parse(d.savedAt)) : '');
  $('cpLocal').textContent = progressSummary(xpData.xp, profile.stats);
  $('menu').hidden = true; $('cloudPick').hidden = false;
}
$('cpTakeCloud').addEventListener('click', () => {
  const d = cloud.doc || {}; applyCloud(d); sync.last = d.stamp || ''; sync.dirty = false; saveSync();
  cloud.state = 'ok'; cloud.at = Date.parse(d.savedAt) || Date.now(); cloud.doc = null; renderCloud();
  $('cloudPick').hidden = true; $('menu').hidden = false; centerMsg('', 'Прогресс загружен из облака', 2);
});
$('cpKeepLocal').addEventListener('click', () => {
  const d = cloud.doc || {}; sync.last = d.stamp || ''; sync.dirty = true; saveSync();   // acknowledge the cloud copy, then replace it
  cloud.state = 'ok'; cloud.doc = null; $('cloudPick').hidden = true; $('menu').hidden = false; cloudPush();
});
// leaving the tab: push pending changes right away
document.addEventListener('visibilitychange', () => { if (document.hidden && cloudOn && sync.dirty && cloud.state !== 'conflict'){ clearTimeout(cloud.timer); cloudPush(); } });
cloudOn = true;

/* =================== character customisation =================== */
// The look and name live in this browser's localStorage; achievement-locked options can be tried on but not kept.
const LOOK_KEY = 'ostrov-buri-look';
const LOOK_COLS = { skin: SKINS, shirt: [0xff7a1a, ...SHIRTS], pants: [0x23324a, ...PANTS], acc: [0x16c6b4, ...ACCS], glider: GLIDERS };
function cleanLook(src){
  const L = Object.assign({}, DEFAULT_LOOK);
  if (!src || typeof src !== 'object') return L;
  for (const k in LOOK_COLS) if (LOOK_COLS[k].includes(src[k])) L[k] = src[k];
  for (const k in COSM){ const v = src[k]; if (Number.isInteger(v) && v >= 0 && v < COSM[k].length) L[k] = v; }
  return L;
}
const cleanName = (s) => String(s || '').replace(/[\u0000-\u001f<>]/g, '').replace(/\s+/g, ' ').trim().slice(0, 16);
let wardrobe = { look: Object.assign({}, DEFAULT_LOOK), name: '', seen: [] };
try {
  const raw = JSON.parse(localStorage.getItem(LOOK_KEY) || 'null');
  if (raw && raw.v === 1) wardrobe = { look: cleanLook(raw.look), name: cleanName(raw.name), seen: Array.isArray(raw.seen) ? raw.seen.filter(x => typeof x === 'string') : [] };
} catch (e) {}
function saveWardrobe(){ try { localStorage.setItem(LOOK_KEY, JSON.stringify({ v: 1, look: wardrobe.look, name: wardrobe.name, seen: wardrobe.seen })); } catch (e) {} cloudDirty(); }
const isOpen = (k, v) => { const o = COSM[k] && COSM[k][v]; return !o || ((!o.lock || !!profile.ach[o.lock]) && (!o.q || daily.total >= o.q) && (!o.lvl || playerLevel() >= o.lvl)); };
// what an item still needs, in words
function lockReason(o){
  if (o.lock && !profile.ach[o.lock]){ const a = ACH.find(x => x.id === o.lock); return 'Откроется за достижение «' + esc(a.name) + '»: ' + esc(a.desc) + '.'; }
  if (o.q && daily.total < o.q) return 'Откроется за ' + o.q + ' ' + plural(o.q, 'выполненное задание', 'выполненных задания', 'выполненных заданий') + ' дня (сейчас ' + daily.total + ').';
  if (o.lvl) return 'Откроется на ' + o.lvl + '-м уровне (сейчас ' + playerLevel() + '-й).';
  return '';
}
// keys for "new in the wardrobe": an achievement id, or "q<N>" for a quest-count reward
function freshKeys(){
  const out = [];
  for (const k in COSM) for (const o of COSM[k]){
    const key = o.lock ? o.lock : (o.q ? 'q' + o.q : (o.lvl ? 'l' + o.lvl : null)); if (!key || out.includes(key) || wardrobe.seen.includes(key)) continue;
    if (o.lock ? profile.ach[o.lock] : (o.q ? daily.total >= o.q : playerLevel() >= o.lvl)) out.push(key);
  }
  return out;
}
const keyItems = (key) => /^q\d+$/.test(key) ? questUnlocksAt(+key.slice(1)) : (/^l\d+$/.test(key) ? levelUnlocks(+key.slice(1) - 1, +key.slice(1)) : unlocksOf(key));
// what goes into a match: anything locked again (e.g. after a statistics reset) falls back to the basic option
function playerLook(){ const L = Object.assign({}, wardrobe.look); for (const k in COSM) if (!isOpen(k, L[k])) L[k] = 0; return L; }
const playerName = () => wardrobe.name || 'Ты';
function unlocksOf(achId){ const out = []; for (const k in COSM) for (const o of COSM[k]) if (o.lock === achId) out.push(o.n); return out; }
function lockIds(){ const s = []; for (const k in COSM) for (const o of COSM[k]) if (o.lock && !s.includes(o.lock)) s.push(o.lock); return s; }
function refreshNewDot(){
  const fresh = freshKeys().length > 0;
  $('custBtn').innerHTML = 'Персонаж' + (fresh ? '<span class="newdot">новое</span>' : '');
}
const CROWS = [
  { k: 'skin', l: 'Кожа', pan: 'Look' },
  { k: 'shirt', l: 'Куртка', pan: 'Look' },
  { k: 'pants', l: 'Штаны', pan: 'Look' },
  { k: 'acc', l: 'Акцент — шапка, пояс, рюкзак', pan: 'Look' },
  { k: 'hat', l: 'Головной убор', pan: 'Look' },
  { k: 'pack', l: 'Рюкзак', pan: 'Gear', pose: 0 },
  { k: 'pick', l: 'Кирка', pan: 'Gear', pose: 0 },
  { k: 'glider', l: 'Цвет планера', pan: 'Gear', pose: 1 },
  { k: 'gpat', l: 'Узор планера', pan: 'Gear', pose: 1 },
];
const hexCol = (c) => '#' + c.toString(16).padStart(6, '0');
// showroom spot on the south-west rim of the lighthouse plateau; the camera looks out to sea past it
const SHOW = { x: 62, z: -190, y: 0, cam: -0.6 };
const custom = { open: false, pose: 0, tryOn: null, mesh: null, ang: 0.55, drag: null };
function renderCustom(){
  for (const pan of ['Look', 'Gear']){
    $('cPan' + pan).innerHTML = CROWS.filter(r => r.pan === pan).map(r => {
      const id = 'cr-' + r.k;
      const opts = LOOK_COLS[r.k]
        ? `<div class="sws" role="radiogroup" aria-labelledby="${id}">` + LOOK_COLS[r.k].map((c, i) => `<button type="button" class="sw" role="radio" aria-label="Цвет ${i + 1}" style="--c:${hexCol(c)}" data-k="${r.k}" data-v="${c}"></button>`).join('') + '</div>'
        : `<div class="seg sm" role="radiogroup" aria-labelledby="${id}">` + COSM[r.k].map((o, i) => `<button type="button" role="radio" data-k="${r.k}" data-v="${i}">${o.n}</button>`).join('') + '</div>';
      return `<div class="crow"><span class="lbl" id="${id}">${r.l}</span>${opts}</div>`;
    }).join('');
  }
  syncCustom();
}
function syncCustom(){
  const L = wardrobe.look, T = custom.tryOn;
  document.querySelectorAll('#custom [data-k]').forEach(b => {
    const k = b.dataset.k, v = +b.dataset.v;
    b.setAttribute('aria-checked', String(L[k] === v));
    if (COSM[k]){
      const open = isOpen(k, v);
      b.classList.toggle('lock', !open); b.classList.toggle('try', !!T && T.k === k && T.v === v);
      if (open) b.removeAttribute('title'); else b.title = 'Закрыто: ' + lockReason(COSM[k][v]).replace(/&[^;]+;/g, '');
    }
  });
  for (let i = 0; i < 2; i++) $('cPose' + i).setAttribute('aria-checked', String(custom.pose === i));
}
const cHint = (html) => { $('cHint').innerHTML = html; };
function previewLook(){ const L = Object.assign({}, wardrobe.look); if (custom.tryOn) L[custom.tryOn.k] = custom.tryOn.v; return L; }
function disposePreview(){ const m = custom.mesh; if (!m) return; scene.remove(m.root); for (const k in m.M) m.M[k].dispose(); custom.mesh = null; }
function buildPreview(){
  disposePreview();
  const m = makeCharMesh(previewLook());
  m.gun.visible = false; custom.mesh = m;
  SHOW.y = terrainH(SHOW.x, SHOW.z);
}
function updatePreview(){
  const m = custom.mesh; if (!m) return;
  const t = wall, fly = custom.pose === 1;
  m.root.position.set(SHOW.x, SHOW.y + (fly ? 0.45 + Math.sin(t * 1.6) * 0.08 : 0), SHOW.z);
  m.root.rotation.set(0, SHOW.cam + PI + custom.ang, fly ? Math.sin(t * 0.9) * 0.05 : 0);
  m.glider.visible = fly; m.pick.visible = !fly; m.beam.visible = false;
  if (fly){
    m.armL.rotation.set(PI * 0.95, 0, 0.25); m.armR.rotation.set(PI * 0.95, 0, -0.25);
    m.legL.rotation.x = 0.3 + Math.sin(t * 1.6) * 0.12; m.legR.rotation.x = -0.1 - Math.sin(t * 1.6) * 0.12;
  } else {
    const br = Math.sin(t * 2.1) * 0.035;
    m.armR.rotation.set(0.35 + br, 0, -0.08); m.armL.rotation.set(-br, 0, 0.08);
    m.legL.rotation.x = 0; m.legR.rotation.x = 0;
  }
}
// frames the figure inside the free part of the screen: right of the panel on wide screens, above it on narrow ones
function showroomCamera(dt){
  if (!custom.drag) custom.ang += dt * 0.4;
  updatePreview();
  const W = window.innerWidth, H = window.innerHeight, wide = W >= 1000;
  const fov = 34, th = Math.tan(fov * PI / 360), aspect = W / H;
  let nx = 0, ny = 0.64, span = 10;
  if (wide){ const r = $('custom').querySelector('.slab').getBoundingClientRect().right; nx = Math.min(0.6, (r + W) / W - 1); ny = 0.02; span = 4.8; }
  let dist = span / 2 / th;
  const fitW = 3.4 / (2 * th * aspect * (wide ? 1 - nx : 1)); if (fitW > dist) dist = fitW;
  // in flight the glider hangs above the head, so frame higher and a little wider
  const fly = custom.pose === 1, cy = SHOW.y + (fly ? 2.15 : 1.55);
  if (fly) dist *= 1.12;
  camera.position.set(SHOW.x + Math.sin(SHOW.cam) * dist, cy + dist * (fly ? 0.05 : 0.14), SHOW.z + Math.cos(SHOW.cam) * dist);
  camera.lookAt(SHOW.x, cy, SHOW.z);
  if (camera.fov !== fov) camera.fov = fov;
  camera.setViewOffset(W, H, -nx * W / 2, ny * H / 2, W, H);
  previewLight.position.set(camera.position.x + Math.cos(SHOW.cam) * 3, cy + 3, camera.position.z - Math.sin(SHOW.cam) * 3);
  previewLight.intensity = lerp(0.35, 1.2, skyNow.night);
  updateSun(SHOW.x, SHOW.y, SHOW.z);
}
function openCustom(){
  custom.open = true; custom.tryOn = null; custom.ang = 0.55; custom.pose = 0; custom.nameAtOpen = wardrobe.name;
  const fresh = freshKeys();
  if (fresh.length){ wardrobe.seen.push(...fresh); saveWardrobe(); }
  refreshNewDot();
  renderCustom(); $('cName').value = wardrobe.name;
  cHint(fresh.length ? 'Новое в гардеробе: <b>' + esc(fresh.flatMap(keyItems).join(', ')) + '</b>' : 'Перетащи героя мышью, чтобы покрутить.');
  showCTab('cTabLook');
  $('menu').hidden = true; $('custom').hidden = false;
  buildPreview();
}
function closeCustom(){
  if (!custom.open) return;
  custom.open = false; custom.tryOn = null; custom.drag = null;
  disposePreview(); camera.clearViewOffset(); previewLight.intensity = 0;
  $('custom').hidden = true; if (game.state === 'menu') $('menu').hidden = false;
  if (boardLocal.joined && custom.nameAtOpen !== wardrobe.name) pushMyRow();   // a new nickname shows up in the table
}
function showCTab(name){ for (const [t, p] of [['cTabLook', 'cPanLook'], ['cTabGear', 'cPanGear']]){ const on = t === name; $(t).setAttribute('aria-selected', String(on)); $(p).hidden = !on; } }
$('custBtn').addEventListener('click', openCustom);
$('cDone').addEventListener('click', closeCustom);
for (const t of ['cTabLook', 'cTabGear']) $(t).addEventListener('click', () => showCTab(t));
for (let i = 0; i < 2; i++) $('cPose' + i).addEventListener('click', () => { custom.pose = i; syncCustom(); });
$('custom').addEventListener('click', (e) => {
  const b = e.target.closest('[data-k]'); if (!b) return;
  const k = b.dataset.k, v = +b.dataset.v, row = CROWS.find(r => r.k === k);
  if (row && row.pose != null) custom.pose = row.pose;
  if (COSM[k] && !isOpen(k, v)){
    const o = COSM[k][v];
    custom.tryOn = { k, v };
    cHint('Примерка: <b>' + esc(o.n) + '</b>. ' + lockReason(o));
  } else {
    custom.tryOn = null; wardrobe.look[k] = v; saveWardrobe(); cHint('');
  }
  uiClick(); syncCustom(); buildPreview();
});
$('cName').addEventListener('input', () => { wardrobe.name = cleanName($('cName').value); saveWardrobe(); });
$('cName').addEventListener('change', () => { $('cName').value = wardrobe.name; });
$('cRand').addEventListener('click', () => {
  const R = randomLook(); R.glider = pick(GLIDERS); R.shirt = pick(LOOK_COLS.shirt); R.acc = pick(LOOK_COLS.acc);
  for (const k in COSM){ const ok = COSM[k].map((_, i) => i).filter(i => isOpen(k, i)); R[k] = pick(ok); }
  wardrobe.look = cleanLook(R); custom.tryOn = null; saveWardrobe(); syncCustom(); buildPreview(); cHint('');
});
$('cReset').addEventListener('click', () => { wardrobe.look = Object.assign({}, DEFAULT_LOOK); custom.tryOn = null; saveWardrobe(); syncCustom(); buildPreview(); cHint(''); });
// drag on the empty part of the screen to turn the figure
$('custom').addEventListener('pointerdown', (e) => {
  if (e.target.closest('.slab') || e.button !== 0) return;
  custom.drag = { x: e.clientX, a: custom.ang, id: e.pointerId }; $('custom').classList.add('drag');
  try { $('custom').setPointerCapture(e.pointerId); } catch (err) {}
});
$('custom').addEventListener('pointermove', (e) => { const d = custom.drag; if (d && d.id === e.pointerId) custom.ang = d.a + (e.clientX - d.x) * 0.012; });
const endDrag = () => { custom.drag = null; $('custom').classList.remove('drag'); };
$('custom').addEventListener('pointerup', endDrag); $('custom').addEventListener('pointercancel', endDrag);
refreshNewDot(); refreshTutBtn(); renderDaily(); renderLevel(); renderCloud(); renderChallenge();
cloudStart();

/* =================== online duo =================== */
// «Дуэт с другом»: two people against bots on one island, through the artifact's room (presence only, ~15 updates a second).
// The host's game runs the world — bots, storm, match events, airdrops, cars nobody of us drives — and each player's own
// game owns that player: movement, health, inventory, the shots they fire. Both games build the same island from one seed.
// Presence fields: v version, r role (h/g), n nickname, lk look, st lobby|play, pv the host's settings, m match id,
// cfg match settings, s my player, w the world (host only), f recent shots, q events not yet acknowledged, a last event applied.
const NET_V = 1, NET_DT = 1000 / 15, NET_MODES = ['bus', 'sky', 'glide', 'walk', 'drive', 'down'], NET_WK = Object.keys(WEAP);
const NET_WORDS = ['veter', 'grom', 'volna', 'skala', 'mayak', 'chaika', 'priboi', 'tucha', 'kater', 'buran', 'shtorm', 'rif', 'laguna', 'bereg', 'parus', 'yakor'];
function r1(x){ return Math.round(x * 10) / 10; }
function r2(x){ return Math.round(x * 100) / 100; }
function r3(x){ return Math.round(x * 1000) / 1000; }
function netOwn(o, k){ return typeof k === 'string' && Object.prototype.hasOwnProperty.call(o, k); }
function netNum(x, d){ return typeof x === 'number' && Number.isFinite(x) ? x : (d || 0); }
function netGuest(){ return net.on && !net.host; }
// both games draw the island from one seed. Three.js also draws a random id for every mesh and material it makes,
// and how many it makes depends on what each browser has cached already — those draws must not eat the shared sequence.
function seeded(seed, fn){
  const keep = Math.random, gen = mulberry32(seed >>> 0), lim = Error.stackTraceLimit;
  Math.random = function(){
    const s = String(new Error().stack || '').split('\n').filter(l => l && !/^Error\b/.test(l));
    return s[1] && s[1].indexOf('three.min.js') >= 0 ? keep() : gen();
  };
  Error.stackTraceLimit = 4;
  try { return fn(); } finally { Math.random = keep; Error.stackTraceLimit = lim; }
}
// who is who inside messages: P — the sender's own player, Q — the sender's friend (so the reader's player), numbers — bots
function cid(c){ if (!c) return null; if (c === player) return 'P'; if (net.remote && c === net.remote) return 'Q'; return typeof c.nid === 'number' ? c.nid : null; }
function netChar(x){ if (x === 'P') return net.remote; if (x === 'Q') return player; if (typeof x === 'number') return net.byNid[x] || null; return null; }
function netAuth(c){ return c === player || (net.host && typeof c.nid === 'number'); }
function netEv(type, args){ if (net.on && net.mid) net.out.push([++net.seq, type].concat(args)); }
// control and invisible characters the room refuses in presence strings (built from code points so none sit in the source)
const NET_BAD = new RegExp('[' + [[0, 31], [127, 159], [173, 173], [0x200b, 0x200c], [0x200e, 0x200f], [0x2028, 0x202e], [0x2060, 0x206f], [0xfeff, 0xfeff]]
  .map(([a, b]) => '\\u' + a.toString(16).padStart(4, '0') + (b > a ? '-\\u' + b.toString(16).padStart(4, '0') : '')).join('') + ']', 'g');
function netSafe(s){ return String(s || '').replace(NET_BAD, '').slice(0, 16); }
// what someone holds, as one number: 0 pickaxe, 1 something that isn't a gun, 100+ a gun (kind × 10 + rarity)
function itemCode(c){ if (c.slot === 0) return 0; const it = c.item; return it && it.t === 'w' ? 100 + NET_WK.indexOf(it.kind) * 10 + it.rarity : 1; }
function netItem(c, code){
  if (c._ic === code) return; c._ic = code;
  c.inv = [null, null, null, null, null];
  const k = code >= 100 ? NET_WK[Math.floor((code - 100) / 10)] : null;
  if (k){ c.inv[0] = newWeapon(k, clamp(code % 10, 0, RAR.length - 1)); c.slot = 1; }
  else if (code === 1){ c.inv[0] = newCons('bandage', 1); c.slot = 1; }
  else c.slot = 0;
  refreshTool(c);
}
function netCleanItem(it){
  if (!it || typeof it !== 'object') return null;
  const n = clamp(netNum(it.n, 1) | 0, 1, 999);
  if (it.t === 'w' && netOwn(WEAP, it.kind)) return { t: 'w', kind: it.kind, rarity: clamp(netNum(it.rarity) | 0, 0, RAR.length - 1), mag: clamp(netNum(it.mag) | 0, 0, WEAP[it.kind].mag) };
  if (it.t === 'c' && netOwn(CONS, it.kind)) return newCons(it.kind, n);
  if (it.t === 't' && netOwn(THROW, it.kind)) return newThrow(it.kind, n);
  if (it.t === 'm') return { t: 'm', n };
  return null;
}
// a build piece from the friend, rebuilt from its numbers so the key always matches the grid
function netCleanBuild(t){
  if (!t || typeof t !== 'object') return null;
  const I = (x) => Number.isInteger(x) && Math.abs(x) < 400, L = t.L;
  if (!Number.isInteger(L) || L < -2 || L > 60) return null;
  if (t.type === 'wall' && (t.axis === 'x' || t.axis === 'z') && I(t.e) && I(t.c)) return { type: 'wall', axis: t.axis, e: t.e, c: t.c, L, key: t.axis === 'x' ? 'wx:' + t.e + ':' + t.c + ':' + L : 'wz:' + t.c + ':' + t.e + ':' + L };
  if (t.type === 'floor' && I(t.cx) && I(t.cz)) return { type: 'floor', cx: t.cx, cz: t.cz, L, key: 'f:' + t.cx + ':' + t.cz + ':' + L };
  if (t.type === 'ramp' && I(t.cx) && I(t.cz) && [-1, 0, 1].includes(t.ux) && [-1, 0, 1].includes(t.uz) && Math.abs(t.ux) + Math.abs(t.uz) === 1) return mkRamp(t.cx, t.cz, L, t.ux, t.uz);
  return null;
}
function netCleanCfg(c){
  if (!c || typeof c !== 'object') return null;
  return { s: (netNum(c.s, 1) >>> 0) || 1, p: [10, 20, 30].includes(c.p) ? c.p : 20, d: clamp(netNum(c.d, 1) | 0, 0, 2), nb: !!c.nb,
    tod: clamp(netNum(c.tod) | 0, 0, 3), wxs: clamp(netNum(c.wxs) | 0, 0, 4), wx: netOwn(WTYPES, c.wx) ? c.wx : 'clear', t: ((netNum(c.t, 0.35) % 1) + 1) % 1,
    mo: c.mo === 'duel' ? 'duel' : 'coop', nob: c.mo === 'duel' && !!c.nob };
}

// ---- shots: the last fraction of a second of everyone I simulate, so the friend sees tracers and hears guns
function netShot(ch, kind, x, y, z, proj){
  if (!net.mid || !netAuth(ch)) return;
  if (net.host && ch !== player && net.remote && dxz(ch.pos.x, ch.pos.z, net.remote.pos.x, net.remote.pos.z) > 260) return;
  net.shots.push({ at: performance.now(), e: [++net.shotSeq, cid(ch), NET_WK.indexOf(kind), r1(x), r1(y), r1(z), proj ? 1 : 0] });
  if (net.shots.length > 24) net.shots.shift();
}
function netRecentShots(){ const now = performance.now(); while (net.shots.length && now - net.shots[0].at > 400) net.shots.shift(); return net.shots.slice(-12).map(s => s.e); }
function netFire(e){
  const ch = netChar(e[1]), kind = NET_WK[e[2]];
  if (!ch || !ch.alive || ch.mode === 'bus' || !kind) return;
  const mz = muzzleWorld(ch), mx = mz.x, my = mz.y, mzz = mz.z, ex = netNum(e[3], mx), ey = netNum(e[4], my), ez = netNum(e[5], mzz);
  if (!e[6]){
    tracer(mx, my, mzz, ex, ey, ez, false);
    const dx = ex - mx, dy = ey - my, dz = ez - mzz, l = Math.hypot(dx, dy, dz) || 1;
    if (ch !== net.remote) checkWhiz(mx, my, mzz, dx / l, dy / l, dz / l, l);
  }
  flash(mz); sfxGun(kind, mx, my, mzz, false);
  const W = WEAP[kind]; ch.recoil = W.pel > 1 || W.scope ? 0.3 : 0.1;
  if (net.host) emitNoise(ch.pos.x, ch.pos.z, NOISE[kind], ch);
  if (player && ch.pos.distanceTo(player.pos) < 45) lastCombat = game.time;
}

// ---- my player and (host) the world, as sent ~15 times a second
function netMyState(){
  const p = player; if (!p) return null;
  const v = p.alive && p.mode === 'drive' ? p.vehicle : null;
  const s = [r2(game.time), r2(p.pos.x), r2(p.pos.y), r2(p.pos.z), r1(p.vel.x), r1(p.vel.z), r2(p.yaw), r2(p.pitch),
    p.alive ? Math.max(0, NET_MODES.indexOf(p.mode)) : 6, Math.ceil(p.hp), Math.ceil(p.sh), itemCode(p), (p.onGround ? 1 : 0) | (p.aiming ? 2 : 0),
    p.revive ? r2(p.revive.t) : 0, net.swing, v ? vehicles.indexOf(v) : -1];
  if (v) s.push(r2(v.pos.x), r2(v.pos.y), r2(v.pos.z), r2(v.yaw), r2(v.pitch), r2(v.roll), r2(v.steer), r1(v.speed));
  return s;
}
function netWorld(budget){
  const S = storm, w = { t: r2(game.time), bt: r2(bus.time), wx: WX.type, tod: r3(tod.t),
    st: [S.phase, S.stage === 'shrink' ? 1 : (S.stage === 'done' ? 2 : 0), r2(S.timer), r1(S.cx), r1(S.cz), r1(S.r), r1(S.tx), r1(S.tz), r1(S.tr), r1(S.sx), r1(S.sz), r1(S.sr), S.dmg],
    vh: [], b: [] };
  for (let i = 0; i < vehicles.length; i++){
    const v = vehicles[i]; if (!v.alive || v.netDriven || v.driver === player) continue;
    if (v.driver || Math.abs(v.speed) > 0.05 || !v.onGround || v.vel.lengthSq() > 0.01 || v._nhp !== v.hp){ v._nt = game.time + 1.5; v._nhp = v.hp; }
    if (!(v._nt > game.time)) continue;
    w.vh.push([i, r2(v.pos.x), r2(v.pos.y), r2(v.pos.z), r2(v.yaw), r2(v.pitch), r2(v.roll), r2(v.steer), r1(v.speed), Math.round(v.hp), cid(v.driver)]);
  }
  // bots nearest to the friend first, so a crowded island drops the far ones when the message gets full
  const R = net.remote, list = net.byNid.filter(b => b.alive && b.mode !== 'bus');
  if (R) list.sort((a, b) => dxz(a.pos.x, a.pos.z, R.pos.x, R.pos.z) - dxz(b.pos.x, b.pos.z, R.pos.x, R.pos.z));
  let used = JSON.stringify(w).length;
  for (const b of list){
    const e = [b.nid, r1(b.pos.x), r1(b.pos.y), r1(b.pos.z), r2(b.yaw), Math.max(0, NET_MODES.indexOf(b.mode)), itemCode(b), Math.ceil(b.hp), Math.ceil(b.sh), (b.onGround ? 1 : 0) | (b.aiming ? 2 : 0)];
    const l = JSON.stringify(e).length + 1; if (used + l > budget) break;
    used += l; w.b.push(e);
  }
  return w;
}
// sizes in UTF-8 bytes, as the room counts them (names and weapon names are Cyrillic: two bytes a letter)
const _te = new TextEncoder();
function jbytes(x){ return _te.encode(JSON.stringify(x)).length; }
function netQueue(max){ const q = []; let used = 2; for (const e of net.out){ const l = jbytes(e) + 1; if (used + l > max && q.length) break; q.push(e); used += l; } return q; }

// ---- applying what the friend sent
// a person driven by the network: where they should be; netTick glides them there every frame
function netPose(c, x, y, z, yaw, pitch, mode, item, hp, sh, fl){
  x = netNum(x, c.pos.x); y = netNum(y, c.pos.y); z = netNum(z, c.pos.z);
  let T = c.net; if (!T) T = c.net = { x, y, z, yaw: netNum(yaw), pitch: netNum(pitch), at: 0 };
  const now = performance.now();
  if (c.netPuppet && T.at && mode !== 'bus'){ const dtt = Math.max(0.04, (now - T.at) / 1000); c.vel.x += ((x - T.x) / dtt - c.vel.x) * 0.5; c.vel.z += ((z - T.z) / dtt - c.vel.z) * 0.5; }
  T.x = x; T.y = y; T.z = z; T.yaw = netNum(yaw); T.pitch = netNum(pitch); T.at = now;
  if (c.mode !== mode){ if (c.mode === 'bus' || !c.m.root.visible) c.pos.set(x, y, z); c.mode = mode; }
  c.m.root.visible = mode !== 'bus';
  if (c.netPuppet && mode !== 'drive' && c.vehicle){ if (c.vehicle.driver === c) c.vehicle.driver = null; c.vehicle = null; }
  hp = netNum(hp, c.hp); sh = netNum(sh, c.sh);
  if (hp < c.hp - 0.5) c.hurtT = 0.12;
  c.hp = hp; c.sh = sh; c.onGround = !!(fl & 1); c.aiming = !!(fl & 2);
  netItem(c, netNum(item) | 0);
}
function netUnseat(c){
  const v = c.vehicle; if (!v) return;
  if (v.driver === c) v.driver = null;
  v.netDriven = false; v.speed = 0; v.vel.set(0, 0, 0); v.m.hb.visible = false; c.vehicle = null;
}
function netVehTarget(v, x, y, z, yaw, pitch, roll, steer, speed){
  const T = v.net || (v.net = { on: false });
  x = netNum(x, v.pos.x); y = netNum(y, v.pos.y); z = netNum(z, v.pos.z); yaw = netNum(yaw, v.yaw);
  if (!T.on){ v.pos.set(x, y, z); v.yaw = yaw; }
  T.on = true; T.x = x; T.y = y; T.z = z; T.yaw = yaw; T.pitch = netNum(pitch); T.roll = netNum(roll); v.steer = netNum(steer); v.speed = netNum(speed);
}
function netApplyFriend(s){
  const c = net.remote; if (!c || !c.alive || !Array.isArray(s) || s.length < 16 || s[8] === 6) return;
  const mode = NET_MODES[s[8]] || 'walk';
  // their car follows their own game
  const v = mode === 'drive' && s[15] >= 0 ? vehicles[s[15]] : null;
  if (c.vehicle && c.vehicle !== v) netUnseat(c);
  if (v && v.alive && (!v.driver || v.driver === c)){
    v.driver = c; c.vehicle = v; v.netDriven = true; v.sleepT = 0;
    if (s.length >= 24) netVehTarget(v, s[16], s[17], s[18], s[19], s[20], s[21], s[22], s[23]);
  }
  netPose(c, s[1], s[2], s[3], s[6], s[7], mode, s[11], s[9], s[10], s[12]);
  c.vel.x = netNum(s[4]); c.vel.z = netNum(s[5]);
  c.revive = s[13] > 0 && player ? { tg: player, t: netNum(s[13]) } : null;
  if (c._sw !== s[14]){ if (c._sw !== undefined) c.swingAnim = 0.45; c._sw = s[14]; }
}
function netApplyWorld(w){
  if (!w || typeof w !== 'object') return;
  if (typeof w.t === 'number'){ const d = w.t - game.time; if (Math.abs(d) > 1.5) game.time = w.t; else game.time += d * 0.1; }
  if (typeof w.bt === 'number' && bus.mesh.visible && Math.abs(w.bt - bus.time) > 0.35) bus.time = w.bt;
  if (Array.isArray(w.b)) for (const e of w.b){
    if (!Array.isArray(e) || e.length < 10) continue;
    const b = net.byNid[e[0]]; if (!b || !b.alive) continue;
    netPose(b, e[1], e[2], e[3], e[4], 0, NET_MODES[e[5]] || 'walk', e[6], e[7], e[8], e[9]);
  }
  if (Array.isArray(w.vh)) for (const e of w.vh){
    if (!Array.isArray(e) || e.length < 11) continue;
    const v = vehicles[e[0]]; if (!v || !v.alive || v.driver === player || v.netDriven) continue;
    netVehTarget(v, e[1], e[2], e[3], e[4], e[5], e[6], e[7], e[8]);
    v.hp = netNum(e[9], v.hp);
    const d = e[10] == null ? null : netChar(e[10]), dd = d && d.alive && d !== player ? d : null;
    if (v.driver !== dd){ if (v.driver && v.driver.vehicle === v) v.driver.vehicle = null; v.driver = dd; if (dd) dd.vehicle = v; }
  }
  const st = w.st;
  if (Array.isArray(st) && st.length >= 13){
    // the guest's storm ticks on its own between updates; only ever move it forward
    const stages = ['wait', 'shrink', 'done'], ord = st[0] * 3 + st[1], my = storm.phase * 3 + Math.max(0, stages.indexOf(storm.stage));
    if (ord >= my){
      if (ord > my || Math.abs(storm.timer - st[2]) > 0.5) storm.timer = netNum(st[2], storm.timer);
      storm.phase = clamp(st[0] | 0, 0, PHASES.length); storm.stage = stages[st[1]] || 'wait';
      storm.tx = netNum(st[6], storm.tx); storm.tz = netNum(st[7], storm.tz); storm.tr = netNum(st[8], storm.tr);
      storm.sx = netNum(st[9], storm.sx); storm.sz = netNum(st[10], storm.sz); storm.sr = netNum(st[11], storm.sr); storm.dmg = clamp(netNum(st[12], 1), 0, 20);
      if (storm.stage !== 'shrink'){ storm.cx = netNum(st[3], storm.cx); storm.cz = netNum(st[4], storm.cz); storm.r = netNum(st[5], storm.r); }
    }
  }
  if (netOwn(WTYPES, w.wx) && w.wx !== WX.type) setWeather(w.wx, evt.cur !== 'fog' && WX.type !== 'fog' && w.wx !== 'fog', false);
  if (typeof w.tod === 'number' && !settings.tod && Math.abs(w.tod - tod.t) > 0.004) tod.t = w.tod;
}
// every frame: glide the friend, the guest's bots and other people's cars toward their latest positions
function netTick(dt){
  const k = 1 - Math.exp(-14 * dt);
  for (const v of vehicles){
    if (v.netDriven && (!v.driver || v.driver !== net.remote)) v.netDriven = false;   // the friend got out (or was thrown out)
    const T = v.net; if (!T || !T.on || !v.alive || v.driver === player) continue;
    if (!v.netDriven && !netGuest()){ T.on = false; continue; }   // the host takes a car back once the friend gets out
    const dx = T.x - v.pos.x, dy = T.y - v.pos.y, dz = T.z - v.pos.z;
    if (dx * dx + dy * dy + dz * dz > 225){ v.pos.set(T.x, T.y, T.z); v.yaw = T.yaw; }
    else { v.pos.x += dx * k; v.pos.y += dy * k; v.pos.z += dz * k; v.yaw = lerpAngle(v.yaw, T.yaw, k); }
    v.pitch += (T.pitch - v.pitch) * k; v.roll += (T.roll - v.roll) * k;
    v.wheelRot += v.speed * dt / v.m.wheelR;
    updateVehCol(v); placeVehMesh(v);
    v.m.hb.visible = !!v.driver && skyNow.night > 0.4;
  }
  for (const c of CHARS){
    const T = c.net; if (!T || !c.alive || c.mode === 'bus') continue;
    tickTimers(c, dt);
    if (c.mode === 'drive' && c.vehicle){ c.vehicle.m.seat.getWorldPosition(c.pos); continue; }
    const dx = T.x - c.pos.x, dy = T.y - c.pos.y, dz = T.z - c.pos.z;
    if (dx * dx + dy * dy + dz * dz > 100) c.pos.set(T.x, T.y, T.z);
    else { c.pos.x += dx * k; c.pos.y += dy * k; c.pos.z += dz * k; }
    c.yaw = lerpAngle(c.yaw, T.yaw, k); c.pitch += (T.pitch - c.pitch) * k;
    stepSfx(c, dt);
  }
  const R = net.remote; if (R && R.foe && R.tag) R.tag.visible = !!player && R.pos.distanceTo(player.pos) < 40;
}
// a duel ends the moment one of the two people is out: whoever lasted longer wins, whatever is left of the bots
function netDuelEnd(win, k){
  if (game.ended) return;
  const foe = net.remote;
  game.ended = true; game.killer = k && k !== player ? k : null; if (!player.alive) game.deathPos.copy(player.pos);
  buildMode = false; showGhost(null); showArc(null); player.grap = null;
  finishMatch(win, win ? 1 : 2, false);
  const fn = foe ? foe.name : 'Соперник';
  if (win) centerMsg('Дуэль твоя!', k === player ? fn + ' повержен' : fn + ' выбыл первым', 2.6, 'kill');
  else centerMsg('Дуэль проиграна', k && k === foe ? 'Тебя устранил ' + fn : fn + ' продержался дольше', 2.6);
  stinger(win);
  setTimeout(() => showEnd(win, win ? 1 : 2, k), 1800);
}

// ---- reliable events, applied in order
function netKill(a){
  const v = netChar(a[0]); if (!v || !v.alive) return;
  const k = a[1] == null ? null : netChar(a[1]), w = String(a[2] || '').slice(0, 30);
  if (v === player){ kill(player, k, w); return; }   // the friend's game says our team is out
  v.inv = [null, null, null, null, null]; v.mats = 0;   // whatever they carried was dropped in the other game and arrives as pickups
  net.applying = true;
  try { kill(v, k, w); } finally { net.applying = false; }
  if (k === player) hitMarker('kill');
}
function netStartEvent(a){
  const kind = a[0], E = netOwn(EVENTS, kind) ? EVENTS[kind] : null; if (!E) return;
  if (evt.cur) endEvent(true);
  for (const P of evt.plan) if (P.kind === kind){ P.done = true; P.warned = true; }
  evt.cur = kind; evt.curT = E.dur;
  centerMsg(E.name, kind === 'gold' ? 'Ящик падает — смотри на карту, там золотой квадрат' : E.warn, 3.5);
  if (kind === 'hunt' && a.length >= 5){
    const x = netNum(a[1]), y = netNum(a[2]), z = netNum(a[3]);
    evt.treasure = makeCrate(x, y, z, 'treasure', String(a[4]));
    evtFx.beam.position.set(x, y + 30, z); evtFx.beam.visible = true; sfxDropChime();
  } else if (kind === 'storm'){ evt.strikeT = 1e9; WX.flash = 1; sfxThunder(1); }
  else if (kind === 'fog') evt.fogPrev = WX.type === 'fog' ? 'clear' : WX.type;
}
function netHandle(type, a){
  switch (type){
    case 'p+': {
      const it = netCleanItem(a[1]); if (!it || net.pk.has(a[0])) break;
      net.applying = true; const pk = spawnPickup(it, netNum(a[2]), netNum(a[3]), netNum(a[4])); net.applying = false;
      pk.nid = String(a[0]); net.pk.set(pk.nid, pk); break;
    }
    case 'p-': { const pk = net.pk.get(a[0]); if (pk && pk.alive){ net.applying = true; removePickup(pk); } break; }
    case 'cr': { const cr = crates.find(c => c.nid === a[0]); if (cr && !cr.opened){ net.applying = true; openCrate(netChar(a[1]), cr); } break; }
    case 'bd': {
      const t = netCleanBuild(a[0]), o = netChar(a[1]) || net.remote; if (!t || !o || builds.has(t.key)) break;
      const m = o.mats; o.mats = 1e4; net.applying = true;
      try { placeBuild(o, t); } finally { o.mats = m; }
      break;
    }
    case 'bx': { const pc = builds.get(String(a[0])); if (pc){ net.applying = true; destroyBuild(pc); } break; }
    case 'tr': { const t = trees[a[0]]; if (t && t.alive){ net.applying = true; destroyTree(t); } break; }
    case 'rk': { const r = rocks[a[0]]; if (r && r.alive){ net.applying = true; destroyRock(r); } break; }
    case 'j': {
      if (!netOwn(PROJ, a[0])) break;
      net.applying = true;
      launchProj(a[0], netNum(a[1]), netNum(a[2]), netNum(a[3]), netNum(a[4]), netNum(a[5]), netNum(a[6]), netChar(a[7]), clamp(netNum(a[8], 1), 1, 2));
      break;
    }
    case 'h': { if (!net.host) break; const b = net.byNid[a[0]]; if (b && b.alive) damage(b, clamp(netNum(a[1]) | 0, 0, 300), netChar(a[4]) || net.remote, String(a[3] || '').slice(0, 30), !!a[2], false); break; }
    case 'd': { if (!player || !player.alive) break; damage(player, clamp(netNum(a[0]) | 0, 0, 300), netChar(a[3]), String(a[2] || '').slice(0, 30), !!a[1], !!a[4]); break; }
    case 'vh': { if (!net.host) break; const v = vehicles[a[0]]; if (v && v.alive) damageVehicle(v, clamp(netNum(a[1]), 0, 600), net.remote); break; }
    case 'vb': { const v = vehicles[a[0]]; if (v && v.alive){ net.applying = true; explodeVehicle(v, null); } break; }
    case 'k': netKill(a); break;
    case 'kd': { const c = netChar(a[0]); if (c && c.alive && c.mode !== 'down' && c.mode !== 'bus'){ net.applying = true; knockDown(c, netChar(a[1]), String(a[2] || '').slice(0, 30)); } break; }
    case 'rv': { const c = netChar(a[0]); if (c && c.alive && c.mode === 'down'){ net.applying = true; reviveChar(c); } break; }
    case 'ad': { if (net.host) break; net.applying = true; const d = spawnAirdrop(!!a[2], { x: netNum(a[0]), z: netNum(a[1]), nid: String(a[3]) }); if (a[2]) evt.drop = d; break; }
    case 'es': if (!net.host) netStartEvent(a); break;
    case 'ee': if (!net.host) endEvent(!!a[0]); break;
    case 'ls': {
      if (net.host) break;
      const s = { x: netNum(a[0]), y: netNum(a[1]), z: netNum(a[2]), t: 1.6 }; evt.strikes.push(s);
      if (player && player.alive && Math.hypot(s.x - player.pos.x, s.z - player.pos.z) < 6) sTone(1800, 2600, 0.25, 0.08, 'square', { lp: 4000, prio: true });
      break;
    }
    case 'pg': {
      const nm = esc(net.remote ? net.remote.name : 'Друг');
      if (a[0]){
        duoPing.on = true; duoPing.x = netNum(a[1]); duoPing.y = netNum(a[2]); duoPing.z = netNum(a[3]); duoPing.until = game.time + 30;
        pingMark.position.set(duoPing.x, duoPing.y, duoPing.z); pingMark.visible = true;
        feed(`<b class="mt">${nm}</b>: сюда!`, true); centerMsg('', (net.remote ? net.remote.name : 'Друг') + ' отметил место — смотри на метку', 2);
        sTone(660, 990, 0.12, 0.12, 'triangle', { prio: true });
      } else { duoPing.on = false; pingMark.visible = false; feed(`<b class="mt">${nm}</b>: за мной!`, true); sTone(880, 660, 0.12, 0.1, 'triangle', { prio: true }); }
      break;
    }
  }
}

// ---- the friend: a person in our team whose game is somewhere else
function netSetupFriend(enemies, duel){
  const fp = net.fp || {};
  const c = new Char(false, cleanName(fp.n) || 'Друг', cleanLook(fp.lk));
  // a teammate (blue tag, seen through walls), or in a duel an opponent of their own team (red tag, only up close and in sight)
  Object.assign(c, { isMate: !duel, isRemote: true, team: duel ? 99 : 0, mats: 0, foe: !!duel });
  const tag = duel ? textSprite(c.name, 256, 64, 'bold 38px "Russo One", Arial, sans-serif', 'rgba(90,12,24,0.82)', '#ffb3b3')
                   : textSprite(c.name, 256, 64, 'bold 38px "Russo One", Arial, sans-serif', 'rgba(10,40,80,0.82)', '#9fd8ff');
  tag.material.depthTest = !!duel; tag.renderOrder = 20; tag.scale.set(1.5, 0.375, 1); tag.position.y = 2.75; c.m.root.add(tag); c.tag = tag;
  CHARS.push(c); if (!duel) mate = c; net.remote = c; net.duel = !!duel;
  net.byNid = enemies.slice();
  if (!net.host) for (const b of enemies) b.netPuppet = true;   // the guest's bots just follow the host's
}
// someone left in the middle of a match
function netDropRemote(){
  const c = net.remote;
  net.on = false; net.mid = ''; net.out = [];
  if (c && c.alive && game.state === 'play'){
    if (c.vehicle) netUnseat(c);
    c.alive = false; c.m.root.visible = false; game.alive--;
    feed(`<b class="mt">${esc(c.name)}</b> <span class="w">покинул матч</span>`, true);
    centerMsg('Друг вышел из игры', 'Дальше ты один — боты остаются', 3);
    afterElimination(c, null);
  }
}
function netHostLeftMatch(){
  net.on = false; net.skipMid = net.mid; net.mid = '';
  if (game.state !== 'play') return;
  game.ended = true; game.paused = true;   // the island can't go on without the host's game
  if (document.pointerLockElement) document.exitPointerLock();
  centerMsg('Хозяин комнаты вышел', 'Матч закончен — возвращаемся в комнату', 3);
  setTimeout(() => { if (game.state === 'play'){ toMenu(); openOnline(); } }, 2600);
}
function netMatchOver(){
  net.skipMid = net.mid || net.skipMid;
  net.on = false; net.mid = ''; net.out = []; net.remote = null; net.byNid = []; net.pk.clear(); net.shots = []; net.stale = false;
  // back in the room (also after the friend left mid-match and the match went on solo)
  if (net.room && net.mine && net.mine.st !== 'lobby') netPresence({ st: 'lobby', s: null, w: null, q: null, f: null, a: 0 });
}
function netBegin(cfg, mid){
  const C = netCleanCfg(cfg); if (!C || !net.room) return;
  if (game.state === 'play' && game.mode === 'br' && ms && !ms.done) finishMatch(false, 0, true);
  if (custom.open) closeCustom();
  for (const id of ['online', 'menu', 'end', 'pause', 'profile', 'board', 'cloudPick']) $(id).hidden = true;
  if (game.replay){ game.replay = null; $('replayUI').hidden = true; }
  Object.assign(net, { on: true, cfg: C, mid, out: [], seq: 0, inSeq: 0, pn: 0, shots: [], shotSeq: 0, fSeq: 0, swing: 0, rxAt: performance.now(), stale: false, remote: null, byNid: [], duel: C.mo === 'duel' });
  net.pk.clear();
  if (!net.host) netPresence({ st: 'play', m: mid, q: [], a: 0, f: [], s: null });
  startMatch();
}
function netHostStart(){
  if (!net.room || !net.host || !net.peer) return;
  const cfg = { s: (Math.random() * 4294967295) >>> 0, p: settings.players, d: settings.diff, nb: settings.noBuild, tod: settings.tod, wxs: settings.weather,
    wx: WEATHER_SET[settings.weather] || pickWeather(true), t: r3(settings.tod ? TOD_PRESETS[settings.tod] : 0.31 + Math.random() * 0.1),
    mo: settings.olMode === 1 ? 'duel' : 'coop', nob: settings.olMode === 1 && !settings.olBots };
  const mid = 'm' + Date.now().toString(36);
  netPresence({ st: 'play', m: mid, cfg, q: [], a: 0, f: [], s: null, w: null });
  netBegin(cfg, mid);
}

// ---- the room: joining, presence, reading the friend
// rooms come from Claude (the artifact's room) or, when the game is served by its own server (ostrov-server), from that server
function netRoomApi(){
  if (!net.apiP) net.apiP = (async () => {
    let api = null;
    try { if (onClaude()) api = await window.claude.use('room'); } catch (e) {}
    if (!api && !onClaude()) api = await srvRoomApi();
    net.apiKind = api ? (api.srv ? 'server' : 'claude') : null;
    return api;
  })();
  return net.apiP;
}

// on claude.ai the page runs in a sandbox that refuses WebRTC and connections to other hosts: there only Claude's rooms work
function onClaude(){ return !!(window.claude && typeof window.claude.use === 'function'); }

// ---- our own server: the same rooms over a WebSocket, for a game opened from the server's own site
const SRV_ID = Array.from(crypto.getRandomValues(new Uint8Array(9)), b => (b % 36).toString(36)).join('');   // this page, across reconnects
async function srvRoomApi(){
  if (!/^https?:$/.test(location.protocol) || typeof WebSocket !== 'function') return null;
  try {
    const ctl = new AbortController(), t = setTimeout(() => ctl.abort(), 2500);
    const r = await fetch('/ob/health', { cache: 'no-store', signal: ctl.signal }); clearTimeout(t);
    const j = r.ok ? await r.json() : null;
    if (!j || j.ob !== 1) return null;
  } catch (e) { return null; }
  return { srv: true, join: srvJoin };
}
function srvJoin(name){
  return new Promise((resolve, reject) => {
    const id = SRV_ID, peerHs = [], connHs = [];
    const who = (peer) => ({ peer, by: null, isMe: peer === id, sameTab: peer === id, kind: 'viewer', guest: false });
    let ws = null, mine = {}, others = new Map(), snap = null, open = false, closed = false, retry = 0, settled = false, room = null;
    const build = () => {
      const list = [Object.freeze(Object.assign(who(id), { presence: Object.freeze(Object.assign({}, mine)), updatedAt: Date.now() }))];
      for (const [p, o] of others) list.push(Object.freeze(Object.assign(who(p), { presence: o.presence, updatedAt: o.at })));
      snap = Object.freeze(list);
    };
    const fire = () => { build(); for (const h of peerHs.slice()) try { h({ peers: snap, joined: [], left: [], updated: [] }); } catch (e) {} };
    const setOpen = (v) => { if (open === v) return; open = v; for (const h of connHs.slice()) try { h(v); } catch (e) {} };
    const send = (o) => { if (ws && ws.readyState === 1) try { ws.send(JSON.stringify(o)); } catch (e) {} };
    const fail = (code) => { if (settled) return; settled = true; closed = true; try { ws.close(); } catch (e) {} reject({ code }); };
    const merge = (base, patch) => { const n = Object.assign({}, base); for (const k in patch){ if (!netOwn(patch, k) || k === '__proto__') continue; if (patch[k] === null) delete n[k]; else n[k] = patch[k]; } return n; };
    const giveUp = setTimeout(() => fail('upstream_error'), 9000);
    function connect(){
      ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ob/ws');
      ws.onopen = () => { retry = 0; send({ t: 'join', room: name, id, p: mine }); };
      ws.onmessage = (e) => {
        let m; try { m = JSON.parse(e.data); } catch (err) { return; }
        if (!m || typeof m !== 'object') return;
        if (m.t === 'joined'){
          others = new Map();
          for (const q of Array.isArray(m.peers) ? m.peers : []) if (q && typeof q.id === 'string' && q.id !== id) others.set(q.id, { presence: Object.freeze(merge({}, q.p || {})), at: Date.now() });
          setOpen(true); fire();
          if (!settled){ settled = true; clearTimeout(giveUp); resolve(room); }
        } else if (m.t === 'full') fail('room_full');
        else if (m.t === 'peer' && typeof m.id === 'string'){ others.set(m.id, { presence: Object.freeze(merge({}, m.p || {})), at: Date.now() }); fire(); }
        else if (m.t === 'p' && typeof m.id === 'string' && m.patch && typeof m.patch === 'object'){ const o = others.get(m.id); others.set(m.id, { presence: Object.freeze(merge(o ? o.presence : {}, m.patch)), at: Date.now() }); fire(); }
        else if (m.t === 'gone' && typeof m.id === 'string'){ if (others.delete(m.id)) fire(); }
      };
      // a dropped connection comes back by itself; the server keeps our place for a few seconds
      ws.onclose = () => { setOpen(false); if (closed) return; if (!settled){ fail('upstream_error'); return; } setTimeout(() => { if (!closed) connect(); }, Math.min(5000, 400 * 2 ** retry++)); };
    }
    room = {
      name, srv: true,
      presence: async (patch) => { mine = merge(mine, patch); build(); send({ t: 'p', patch }); },
      peers: () => snap,
      onPeers: (h) => { peerHs.push(h); setTimeout(() => h({ peers: snap, joined: snap, left: [], updated: [] }), 0); return () => { const i = peerHs.indexOf(h); if (i >= 0) peerHs.splice(i, 1); }; },
      connected: () => open,
      onConnection: (h) => { connHs.push(h); setTimeout(() => h(open), 0); return () => { const i = connHs.indexOf(h); if (i >= 0) connHs.splice(i, 1); }; },
      leave: async () => { if (closed) return; closed = true; send({ t: 'leave' }); setTimeout(() => { try { ws.close(); } catch (e) {} }, 100); },
    };
    build(); connect();
  });
}
function netPresence(patch){
  if (!net.room) return;
  net.mine = net.mine || {};
  for (const k in patch){ if (patch[k] === null) delete net.mine[k]; else net.mine[k] = patch[k]; }
  let base = 0; for (const k of ['v', 'r', 'n', 'lk', 'st', 'pv', 'm', 'cfg']) if (net.mine[k] !== undefined) base += jbytes(net.mine[k]) + k.length + 4;
  net.base = base;
  net.room.presence(patch).catch(() => {});
}
function netPreview(){ return { p: settings.players, d: settings.diff, nb: settings.noBuild ? 1 : 0, mo: settings.olMode === 1 ? 'duel' : 'coop', nob: settings.olMode === 1 && !settings.olBots ? 1 : 0 }; }
// what the coming match will be, in words (the host's own settings, or the ones the host shared)
function netCfgText(pv){
  if (!pv || typeof pv !== 'object') return '';
  const bots = clamp(pv.p | 0, 2, 30) + ' игроков · боты: ' + (['новички', 'бойцы', 'профи'][pv.d | 0] || 'бойцы'), build = pv.nb ? ' · без стройки' : ' · со стройкой';
  if (pv.mo === 'duel') return 'Дуэль 1 на 1 · ' + (pv.nob ? 'без ботов, буря вдвое быстрее' : bots) + build;
  return 'Вместе против ботов · ' + bots + build;
}
async function netJoin(code, host){
  if (net.busy) return;
  net.busy = true; net.msg = 'Подключаемся…'; net.bad = false; renderLobby();
  const api = await netRoomApi();
  if (!api){ net.busy = false; net.apiOk = false; net.msg = 'Комнаты Claude в этом окне недоступны (нужен вход в claude.ai). Играйте напрямую: «Пригласить кодом».'; net.bad = true; renderLobby(); return; }
  netLeave(); dcReset();
  try {
    netAttach(await api.join('ob-' + code), code, host);
    net.msg = host ? 'Комната готова. Продиктуй код другу.' : 'Ты в комнате. Если друг не появляется — проверь код.';
  } catch (e) {
    const c = e && e.code;
    net.msg = c === 'room_full' ? 'В этой комнате уже играют двое — создай свою.' : c === 'not_permitted' ? 'Этот аккаунт или ссылка не может заходить в комнаты.' : c === 'invalid_argument' ? 'Такой код не подходит: латинские буквы, цифры и дефис.' : c === 'limit_reached' ? 'Сейчас слишком много комнат — попробуй через минуту.' : 'Не удалось подключиться. Попробуй ещё раз.';
    net.bad = true;
  }
  net.busy = false; renderLobby(); refreshOlBtn();
}
// step into a room: Claude's own (by code) or a direct link between the two browsers — both look the same from here on
function netAttach(room, code, host){
  Object.assign(net, { room, code, host, direct: !!room.direct, peer: null, fp: null, lastP: null, lastPeers: null, skipMid: null, mine: {}, connected: room.connected(), on: false, mid: '' });
  net.unsub = [
    room.onPeers(() => { netPoll(); renderLobbyIfOpen(); }, (e) => netRoomLost(e)),
    room.onConnection((c) => { net.connected = c; renderLobbyIfOpen(); }, (e) => netRoomLost(e)),
  ];
  netPresence({ v: NET_V, r: host ? 'h' : 'g', n: netSafe(wardrobe.name || 'Игрок') || 'Игрок', lk: playerLook(), st: 'lobby', pv: host ? netPreview() : null });
  refreshOlBtn();
}

// ---- direct connection: a peer-to-peer data channel set up by swapping two codes by hand —
// no accounts and no server of ours; public STUN servers only help the two browsers find a way to each other
const RTC_CFG = { iceServers: [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'] }, { urls: 'stun:stun.cloudflare.com:3478' }] };
async function dcPack(kind, sdp){
  let bytes = new TextEncoder().encode(JSON.stringify({ k: kind, s: sdp })), z = false;
  if (typeof CompressionStream === 'function'){
    try { bytes = new Uint8Array(await new Response(new Blob([bytes]).stream().pipeThrough(new CompressionStream('deflate-raw'))).arrayBuffer()); z = true; } catch (e) {}
  }
  let bin = ''; for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return 'OB' + (z ? 'Z' : 'P') + btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}
async function dcUnpack(text){
  const m = /OB([ZP])([A-Za-z0-9_-]{20,})/.exec(String(text || '').replace(/\s+/g, ''));   // whatever the messenger wrapped around it
  if (!m) return null;
  try {
    const bin = atob(m[2].replace(/-/g, '+').replace(/_/g, '/'));
    let bytes = new Uint8Array(bin.length); for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    if (m[1] === 'Z') bytes = new Uint8Array(await new Response(new Blob([bytes]).stream().pipeThrough(new DecompressionStream('deflate-raw'))).arrayBuffer());
    const o = JSON.parse(new TextDecoder().decode(bytes));
    return o && (o.k === 'o' || o.k === 'a') && typeof o.s === 'string' && o.s.length < 30000 ? o : null;
  } catch (e) { return null; }
}
// every way to the other browser goes into the code, so wait for the search to finish (or give it a few seconds)
function dcGathered(pc, ms){
  return new Promise((res) => {
    if (pc.iceGatheringState === 'complete') return res();
    const t = setTimeout(res, ms);
    pc.addEventListener('icegatheringstatechange', () => { if (pc.iceGatheringState === 'complete'){ clearTimeout(t); res(); } });
  });
}
// the data channel dressed up as a room with exactly two people, so the rest of the online code doesn't care
function dcRoom(pc, ch, host, onOpen){
  const meId = host ? 'direct-h' : 'direct-g', frId = host ? 'direct-g' : 'direct-h';
  const who = (peer) => ({ peer, by: null, isMe: peer === meId, sameTab: peer === meId, kind: 'viewer', guest: false });
  const peerHs = [], connHs = [];
  let mine = {}, theirs = null, theirsAt = 0, lastRx = performance.now(), open = false, closed = false, snap = null, room = null;
  const build = () => {
    const list = [Object.freeze(Object.assign(who(meId), { presence: Object.freeze(Object.assign({}, mine)), updatedAt: Date.now() }))];
    if (theirs) list.push(Object.freeze(Object.assign(who(frId), { presence: theirs, updatedAt: theirsAt })));
    snap = Object.freeze(list);
  };
  const fire = () => { build(); for (const h of peerHs.slice()) try { h({ peers: snap, joined: [], left: [], updated: [] }); } catch (e) {} };
  const setOpen = (v) => { if (open === v) return; open = v; for (const h of connHs.slice()) try { h(v); } catch (e) {} };
  const send = (o) => { if (ch.readyState === 'open') try { ch.send(JSON.stringify(o)); } catch (e) {} };
  const gone = () => { if (theirs){ theirs = null; fire(); } setOpen(false); };
  ch.onopen = () => { setOpen(true); send({ t: 'f', p: mine }); if (onOpen) onOpen(room); };
  ch.onmessage = (e) => {
    lastRx = performance.now();
    let m; try { m = JSON.parse(e.data); } catch (err) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'f' || m.t === 'p'){
      const next = m.t === 'f' || !theirs ? {} : Object.assign({}, theirs), p = m.p && typeof m.p === 'object' ? m.p : {};
      for (const k in p){ if (!netOwn(p, k)) continue; if (p[k] === null) delete next[k]; else next[k] = p[k]; }
      theirs = Object.freeze(next); theirsAt = Date.now(); fire();
    } else if (m.t === 'bye') gone();
  };
  ch.onclose = gone;
  pc.addEventListener('connectionstatechange', () => { if (pc.connectionState === 'failed' || pc.connectionState === 'closed') gone(); });
  const keep = setInterval(() => { if (closed) return; send({ t: 'k' }); if (open && performance.now() - lastRx > 20000) gone(); }, 2000);
  build();
  room = {
    name: 'direct', direct: true,
    presence: async (patch) => { for (const k in patch){ if (patch[k] === null) delete mine[k]; else mine[k] = patch[k]; } build(); send({ t: 'p', p: patch }); },
    peers: () => snap,
    onPeers: (h) => { peerHs.push(h); setTimeout(() => h({ peers: snap, joined: snap, left: [], updated: [] }), 0); return () => { const i = peerHs.indexOf(h); if (i >= 0) peerHs.splice(i, 1); }; },
    connected: () => open,
    onConnection: (h) => { connHs.push(h); setTimeout(() => h(open), 0); return () => { const i = connHs.indexOf(h); if (i >= 0) connHs.splice(i, 1); }; },
    leave: async () => { if (closed) return; closed = true; clearInterval(keep); send({ t: 'bye' }); setTimeout(() => { try { ch.close(); pc.close(); } catch (e) {} }, 150); },
  };
  return room;
}
function dcReset(){ const d = net.dc; net.dc = null; if (d && d.pc && !(net.room && net.room.direct)) try { d.pc.close(); } catch (e) {} clearTimeout(d && d.timer); }
function dcFail(text){ if (!net.dc) return; net.dc.stage = 'error'; net.msg = text; net.bad = true; renderLobby(); }
// the host's side: a code with an offer, then the friend's answer
async function dcHostStart(){
  netLeave(); dcReset(); net.msg = ''; net.bad = false;
  if (typeof RTCPeerConnection !== 'function'){ net.msg = 'Этот браузер не умеет прямое подключение — попробуй свежий Chrome, Edge, Firefox или Safari.'; net.bad = true; renderLobby(); return; }
  const pc = new RTCPeerConnection(RTC_CFG), ch = pc.createDataChannel('ob', { ordered: true }), d = net.dc = { pc, role: 'h', stage: 'making', code: '' };
  renderLobby();
  dcRoom(pc, ch, true, (room) => { if (net.dc !== d) return; clearTimeout(d.timer); d.stage = 'open'; netAttach(room, 'direct', true); net.msg = 'Связь есть! Выбери режим и начинай матч.'; net.bad = false; sTone(660, 990, 0.12, 0.1, 'triangle', { prio: true }); renderLobbyIfOpen(); });
  try {
    await pc.setLocalDescription(await pc.createOffer());
    await dcGathered(pc, 3500);
    if (net.dc !== d) return;
    d.code = await dcPack('o', pc.localDescription.sdp); d.stage = 'offer';
  } catch (e) { return dcFail('Не получилось подготовить код. Обнови страницу и попробуй ещё раз.'); }
  renderLobby();
}
async function dcHostAnswer(){
  const d = net.dc; if (!d || d.role !== 'h') return;
  const o = await dcUnpack($('dcIn').value);
  if (!o || o.k !== 'a'){ net.msg = o ? 'Это твой собственный код приглашения — нужен код ответа, который пришлёт друг.' : 'Не похоже на код ответа. Скопируй его из сообщения друга целиком.'; net.bad = true; renderLobby(); return; }
  try { await d.pc.setRemoteDescription({ type: 'answer', sdp: o.s }); }
  catch (e) { return dcFail('Этот код ответа не подходит к твоему приглашению. Нажми «Отмена» и начните заново.'); }
  d.stage = 'joining'; net.msg = ''; net.bad = false; renderLobby();
  d.timer = setTimeout(() => { if (net.dc === d && d.stage === 'joining') dcFail('Не удалось соединиться напрямую. Похоже, сеть одного из вас не пускает прямые подключения — попробуйте другую сеть (например, домашний Wi-Fi вместо мобильного интернета).'); }, 20000);
}
// the friend's side: read the invitation, answer with a code of their own
function dcGuestStart(){ netLeave(); dcReset(); net.dc = { role: 'g', stage: 'paste', code: '' }; net.msg = ''; net.bad = false; renderLobby(); setTimeout(() => $('dcIn').focus(), 0); }
async function dcGuestAccept(){
  const d0 = net.dc; if (!d0 || d0.role !== 'g') return;
  const o = await dcUnpack($('dcIn').value);
  if (!o || o.k !== 'o'){ net.msg = o ? 'Это код ответа, а нужен код приглашения от друга.' : 'Не похоже на код приглашения. Скопируй его из сообщения друга целиком.'; net.bad = true; renderLobby(); return; }
  if (typeof RTCPeerConnection !== 'function'){ net.msg = 'Этот браузер не умеет прямое подключение — попробуй свежий Chrome, Edge, Firefox или Safari.'; net.bad = true; renderLobby(); return; }
  const pc = new RTCPeerConnection(RTC_CFG), d = net.dc = { pc, role: 'g', stage: 'making', code: '' };
  net.msg = ''; net.bad = false; renderLobby();
  pc.ondatachannel = (e) => dcRoom(pc, e.channel, false, (room) => { if (net.dc !== d) return; clearTimeout(d.timer); d.stage = 'open'; netAttach(room, 'direct', false); net.msg = 'Связь есть! Матч начнёт друг.'; net.bad = false; sTone(660, 990, 0.12, 0.1, 'triangle', { prio: true }); renderLobbyIfOpen(); });
  try {
    await pc.setRemoteDescription({ type: 'offer', sdp: o.s });
    await pc.setLocalDescription(await pc.createAnswer());
    await dcGathered(pc, 3500);
    if (net.dc !== d) return;
    d.code = await dcPack('a', pc.localDescription.sdp); d.stage = 'answer';
  } catch (e) { return dcFail('Это приглашение не открылось. Попроси друга прислать новый код.'); }
  renderLobby();
  d.timer = setTimeout(() => { if (net.dc === d && d.stage === 'answer') { net.msg = 'Связи всё ещё нет. Если друг уже вставил твой код, значит, ваши сети не пускают прямое подключение — попробуйте другую сеть.'; net.bad = true; renderLobby(); } }, 90000);
}
// shows the code in a box and copies it; in a sandboxed page the clipboard may be closed, then the text stays selected
async function dcCopy(){
  const ta = $('dcOut'); ta.focus(); ta.select();
  let ok = false;
  try { if (navigator.clipboard && navigator.clipboard.writeText){ await navigator.clipboard.writeText(ta.value); ok = true; } } catch (e) {}
  if (!ok) try { ok = document.execCommand('copy'); } catch (e) {}
  $('dcCopied').textContent = ok ? 'Скопировано — отправь другу' : 'Код выделен: скопируй его сам (Ctrl+C или «Копировать»)';
}

function netLeave(){
  const room = net.room; if (!room) return;
  if (net.on || net.mid) netMatchOver();
  for (const u of net.unsub || []) try { u(); } catch (e) {}
  Object.assign(net, { unsub: null, room: null, peer: null, fp: null, lastP: null, lastPeers: null, code: '', connected: false, on: false, mid: '', mine: {} });
  room.leave().catch(() => {});
  refreshOlBtn();
}
function netRoomLost(e){
  if (!net.room) return;
  if (net.peer) netFriendGone();
  const room = net.room; net.room = null; Object.assign(net, { unsub: null, peer: null, fp: null, code: '', connected: false, on: false, mid: '' });
  try { room.leave().catch(() => {}); } catch (err) {}
  net.msg = 'Связь с комнатой потеряна' + (e && e.code === 'not_granted' ? ': этому окну онлайн недоступен.' : '. Попробуй зайти снова.'); net.bad = true;
  renderLobbyIfOpen();
}
// the friend is the other page in the room with the opposite role (a third visitor is ignored)
function netPoll(){
  const room = net.room; if (!room) return;
  let peers; try { peers = room.peers(); } catch (e) { return; }
  if (peers === net.lastPeers) return;   // the same frozen snapshot: nothing new
  net.lastPeers = peers;
  const want = net.host ? 'g' : 'h';
  let fr = null;
  for (const p of peers){
    if (p.sameTab || p.kind !== 'viewer') continue;
    const pr = p.presence || {};
    if (pr.v !== NET_V || pr.r !== want) continue;
    if (p.peer === net.peer){ fr = p; break; }
    if (!fr) fr = p;
  }
  if (!fr){ if (net.peer) netFriendGone(); return; }
  if (fr.peer !== net.peer){ if (net.peer) netFriendGone(); net.peer = fr.peer; net.lastP = null; netFriendCame(fr.presence); }
  if (fr.presence === net.lastP) return;
  net.lastP = fr.presence; net.fp = fr.presence; net.rxAt = performance.now();
  netRecv(fr.presence);
}
function netFriendCame(pr){
  net.fp = pr;
  if (!net.host && pr.st === 'play' && pr.m) net.skipMid = pr.m;   // a match already under way: wait for the next one
  net.msg = (cleanName(pr.n) || 'Друг') + (net.host ? ' зашёл в комнату' : ' на связи'); net.bad = false;
  if (game.state === 'menu') sTone(660, 990, 0.12, 0.1, 'triangle', { prio: true });
}
function netFriendGone(){
  const name = net.fp ? cleanName(net.fp.n) || 'Друг' : 'Друг';
  net.peer = null; net.fp = null; net.lastP = null;
  if (net.on && game.state === 'play'){ if (net.host) netDropRemote(); else netHostLeftMatch(); }
  else if (net.on || net.mid){ net.on = false; net.skipMid = net.mid; net.mid = ''; }
  net.msg = name + ' вышел из комнаты'; net.bad = false;
  // a direct link can't be reopened from one side: back to the start, a fresh pair of codes is needed
  if (net.room && net.room.direct){ netLeave(); dcReset(); net.msg = name + ' отключился. Чтобы сыграть снова, обменяйтесь кодами заново.'; }
  renderLobbyIfOpen();
}
function netRecv(pr){
  if (!net.host){
    if (pr.st === 'play' && typeof pr.m === 'string' && pr.m && pr.m !== net.mid && pr.m !== net.skipMid && pr.cfg){ netBegin(pr.cfg, pr.m); return; }
    if (pr.st === 'lobby' && net.on && pr.m === net.mid && game.state === 'play' && !game.ended){ netHostLeftMatch(); return; }
  }
  if (!net.on || !net.mid || pr.m !== net.mid){ renderLobbyIfOpen(); return; }
  // what they've applied of ours, then their events in order
  const a = netNum(pr.a) | 0; while (net.out.length && net.out[0][0] <= a) net.out.shift();
  if (Array.isArray(pr.q)) for (const e of pr.q){
    if (!Array.isArray(e) || typeof e[0] !== 'number' || e[0] <= net.inSeq) continue;
    if (e[0] !== net.inSeq + 1) break;
    net.inSeq = e[0];
    try { netHandle(e[1], e.slice(2)); } catch (err) { console.warn('online event', e[1], err); } finally { net.applying = false; }
    if (!net.on) return;
  }
  if (Array.isArray(pr.f)) for (const e of pr.f){ if (Array.isArray(e) && typeof e[0] === 'number' && e[0] > net.fSeq){ net.fSeq = e[0]; try { netFire(e); } catch (err) {} } }
  netApplyFriend(pr.s);
  if (!net.host) netApplyWorld(pr.w);
}
// once a frame: read the friend, and ~15 times a second tell them where we are
function netFrame(){
  const room = net.room; if (!room) return;
  netPoll();
  const now = performance.now();
  if (net.on && net.mid){
    const st = now - net.rxAt > 4000;
    if (st !== net.stale){ net.stale = st; if (st && game.state === 'play' && !game.ended) centerMsg('', 'Связь с другом прерывается…', 2.5); }
  }
  if (!net.on || !net.mid || now - net.sendAt < NET_DT) return;
  net.sendAt = now;
  const patch = { s: netMyState(), a: net.inSeq, f: netRecentShots(), q: netQueue(1100) };
  if (net.host) patch.w = netWorld(Math.max(500, 3750 - (net.base || 0) - jbytes(patch) - net.cut));
  room.presence(patch).catch((e) => { if (e && e.code === 'invalid_argument') net.cut = Math.min(2400, net.cut + 300); });
}
// a hidden or covered tab gets no animation frames: keep an online match running (and talking) on a slow timer
setInterval(() => {
  if (!net.room || performance.now() - loopAt < 250) return;
  const now = performance.now(); let el = Math.min(1, (now - last) / 1000); last = now;
  if (net.on && (game.state === 'play' || game.state === 'end')){ while (el > 0.0005){ const d = Math.min(0.05, el); update(d); el -= d; } }
  else netFrame();
}, 200);

// ---- the lobby screen
function refreshOlBtn(){ $('olBtn').textContent = net.room ? (net.direct ? 'Комната · напрямую' : 'Комната ' + net.code.toUpperCase()) : 'С другом'; }
function renderLobbyIfOpen(){ if (!$('online').hidden) renderLobby(); refreshOlBtn(); }
const OL_FOOT = $('olFoot').textContent;
// the code swap for a friend without Claude, step by step
function renderDirect(d){
  const host = d.role === 'h', st = d.stage, out = !!d.code && (st === 'offer' || st === 'joining' || st === 'answer');
  $('dcTitle').textContent = host ? 'Приглашение для друга без Claude' : 'Вход по коду приглашения';
  $('dcOutWrap').hidden = !out;
  if (out && $('dcOut').value !== d.code){ $('dcOut').value = d.code; $('dcCopied').textContent = ''; }
  $('dcInWrap').hidden = !((host && st === 'offer') || (!host && st === 'paste'));
  $('dcInLbl').textContent = host ? 'Код ответа от друга' : 'Код приглашения от друга';
  $('dcGo').textContent = host ? 'Подключить' : 'Принять приглашение';
  $('dcStep').textContent = st === 'making' ? (host ? 'Готовим код приглашения…' : 'Готовим код ответа…')
    : st === 'offer' ? '1. Скопируй код и отправь другу в любом мессенджере. 2. Друг открывает игру по обычной ссылке → «С другом» → «У меня есть код приглашения», вставляет код и присылает тебе код ответа. 3. Вставь код ответа ниже.'
    : st === 'joining' ? 'Соединяемся с другом…'
    : st === 'paste' ? 'Вставь код приглашения, который прислал друг.'
    : st === 'answer' ? 'Почти готово! Скопируй этот код ответа и отправь другу. Как только он вставит его у себя, вы окажетесь в одной комнате.'
    : st === 'error' ? 'Не получилось — подробности ниже.' : '';
}
function renderLobby(){
  const inRoom = !!net.room, d = !inRoom && net.dc;
  $('olStart').hidden = inRoom || !!d; $('olRoom').hidden = !inRoom; $('olDirect').hidden = !d;
  $('olClaude').hidden = net.apiOk === false;   // no Claude room in this window (signed out, or a public link): only the direct way
  $('dcHost').className = net.apiOk === false ? 'cta sm' : 'ghost';
  // served by our own server: rooms by code for everyone, so the direct code swap isn't needed
  const srv = net.apiKind === 'server';
  $('olClaudeLbl').textContent = srv ? 'Комната по коду — другу нужна только ссылка на эту игру' : 'Если у вас обоих есть аккаунт Claude — комната по коду';
  const cl = onClaude();
  $('olDirectStart').hidden = srv || cl;
  $('olNone').hidden = !(cl && net.apiOk === false);
  $('olFoot').textContent = srv ? 'Игра и комнаты работают через сервер этого сайта: без аккаунтов и в любой сети. Если сервер давно не открывали, первая загрузка может занять до минуты.'
    : cl ? 'Комнаты работают, когда оба вошли в claude.ai и друг приглашён в игру через «Поделиться». Для друга без аккаунта Claude игру можно запустить на своём сайте с сервером — тогда хватит ссылки и кода комнаты.'
    : OL_FOOT;
  $('olCreate').disabled = net.busy; $('olJoin').disabled = net.busy;
  if (d) renderDirect(d);
  const fp = net.fp;
  let msg = net.msg || '';
  if (inRoom){
    $('olCodeLbl').textContent = net.direct ? 'Прямое подключение — без аккаунтов' : 'Код комнаты — продиктуй его другу';
    $('olCodeTxt').textContent = net.direct ? 'Напрямую' : net.code.toUpperCase();
    const me = esc(cleanName(wardrobe.name) || 'Ты'), fr = fp ? esc(cleanName(fp.n) || 'Друг') : '';
    $('olPeople').innerHTML = `<li class="on"><b>${me}</b><span class="hint">это ты · ${net.host ? 'создал комнату' : 'гость'}</span></li>`
      + (fp ? `<li class="on"><b>${fr}</b><span class="hint">${net.host ? 'гость' : 'создал комнату'}${fp.st === 'play' ? ' · сейчас в матче' : ''}</span></li>`
            : `<li class="wait">${net.host ? 'Ждём друга — пусть откроет «С другом» и введёт код' : 'Ждём того, кто создал комнату…'}</li>`);
    const pv = net.host ? netPreview() : (fp && fp.pv);
    $('olCfg').textContent = pv ? netCfgText(pv) + (net.host ? '. Игроков, ботов и стройку меняй в главном меню' : '') : '';
    $('olOpts').hidden = !net.host;
    $('olm0').setAttribute('aria-checked', String(settings.olMode !== 1)); $('olm1').setAttribute('aria-checked', String(settings.olMode === 1));
    $('olBotsOpt').hidden = settings.olMode !== 1;
    $('olb1').setAttribute('aria-checked', String(settings.olBots)); $('olb0').setAttribute('aria-checked', String(!settings.olBots));
    const go = $('olGo'); go.hidden = !net.host; go.disabled = !net.host || !fp || !net.connected || net.on;
    if (!net.connected) msg = 'Подключаемся к комнате…';
    else if (!net.host && fp && fp.st === 'play' && fp.m === net.skipMid) msg = 'Друг сейчас в матче — подожди, пока он вернётся в комнату.';
    else if (!net.host && fp) msg = msg || 'Матч начнёт ' + (cleanName(fp.n) || 'друг') + '.';
  }
  const el = $('olMsg'); el.textContent = msg; el.classList.toggle('bad', !!net.bad && !!msg);
}
function openOnline(){
  for (const id of ['menu', 'end', 'pause']) $(id).hidden = true;
  $('online').hidden = false;
  if (net.room && net.host) netPresence({ pv: netPreview() });
  renderLobby(); refreshOlBtn();
  netRoomApi().then((api) => { const ok = !!api; if (net.apiOk !== ok){ net.apiOk = ok; renderLobbyIfOpen(); } });
}
function closeOnline(){ $('online').hidden = true; $('menu').hidden = false; refreshOlBtn(); }
function netNormCode(s){ return String(s || '').trim().toLowerCase().replace(/[\s_]+/g, '-').replace(/[^a-z0-9-]/g, '').replace(/^-+|-+$/g, '').slice(0, 20); }
$('olBtn').addEventListener('click', openOnline);
$('olBack').addEventListener('click', closeOnline);
$('olCreate').addEventListener('click', () => netJoin(pick(NET_WORDS) + '-' + (10 + Math.floor(Math.random() * 90)), true));
function olJoin(){
  const code = netNormCode($('olCode').value);
  if (!/^[a-z0-9][a-z0-9-]{1,19}$/.test(code)){ net.msg = 'Введи код, который назвал друг, например VETER-42.'; net.bad = true; renderLobby(); return; }
  netJoin(code, false);
}
$('olJoin').addEventListener('click', olJoin);
$('olCode').addEventListener('keydown', (e) => { if (e.key === 'Enter'){ e.preventDefault(); olJoin(); } });
$('olLeave').addEventListener('click', () => { netLeave(); dcReset(); net.msg = ''; net.bad = false; renderLobby(); });
$('dcHost').addEventListener('click', () => { $('dcIn').value = ''; dcHostStart(); });
$('dcGuest').addEventListener('click', () => { $('dcIn').value = ''; dcGuestStart(); });
$('dcGo').addEventListener('click', () => { if (net.dc && net.dc.role === 'h') dcHostAnswer(); else dcGuestAccept(); });
$('dcCopy').addEventListener('click', dcCopy);
$('dcCancel').addEventListener('click', () => { dcReset(); net.msg = ''; net.bad = false; renderLobby(); });
$('olGo').addEventListener('click', netHostStart);
// the host picks the kind of match; the guest sees it in the line under the names
function olSet(k, v){ settings[k] = v; saveSettings(); if (net.room && net.host) netPresence({ pv: netPreview() }); renderLobby(); }
$('olm0').addEventListener('click', () => olSet('olMode', 0));
$('olm1').addEventListener('click', () => olSet('olMode', 1));
$('olb1').addEventListener('click', () => olSet('olBots', true));
$('olb0').addEventListener('click', () => olSet('olBots', false));
addEventListener('pagehide', () => { if (net.room) try { net.room.leave(); } catch (e) {} });

/* =================== main loop =================== */
function update(dt){
  game.time += dt;
  updateBus(dt);
  if (game.state === 'play' && player.alive) updatePlayer(dt);
  updateAimAssist(dt);
  duoTick(dt);
  noBuildTick(dt);
  eventsTick(dt);
  recTick(dt);
  // online guest: the bots live in the host's game; here they only follow its updates
  const guest = netGuest();
  if (!guest) for (let i = 0; i < bots.length; i++) updateBot(bots[i], dt);
  for (let i = 0; i < vehicles.length; i++){ const v = vehicles[i]; if (net.on && (v.netDriven || (guest && v.driver !== player))) continue; updateVehicle(v, dt); }
  updateProjs(dt); updateSmokes(dt); gadgetsTick(dt); updateCrates(dt); updateDrops(dt);
  if (net.on) netTick(dt);
  for (let i = 0; i < CHARS.length; i++){
    const ch = CHARS[i];
    if (!ch.alive || ch.mode === 'bus' || ch.isRemote || ch.netPuppet) continue;
    tickTimers(ch, dt);
    if (ch.mode === 'drive' || ch.dummy || ch.popup) continue;
    physics(ch, dt); autoMats(ch); stepSfx(ch, dt);
  }
  updateStorm(dt);
  updatePickups(dt);
  updateBuildAnims(dt);
  for (let i = 0; i < CHARS.length; i++){ const ch = CHARS[i]; if (ch.alive && ch.mode !== 'bus') animChar(ch, dt); }
  updateTraining(dt);
  updateTutorial(dt);
  statTick(dt);
  jumpPressed = false;
  if (net.room) netFrame();
}
let last = performance.now(), wall = 0, loopAt = 0;
function loop(now){
  requestAnimationFrame(loop);
  loopAt = performance.now();
  let dt = (now - last) / 1000; last = now;
  const rawDt = dt;
  if (!(dt > 0)) dt = 0.001; if (dt > 0.05) dt = 0.05;
  wall += dt;
  if (game.replay) replayTick(dt);   // the world stays still while the last seconds play back
  else if ((game.state === 'play' && (!game.paused || net.on)) || game.state === 'end'){ update(dt); }   // an online match never pauses
  else if (net.room) netFrame();
  updateFx(dt);
  updateCamera(dt);
  updateRain(dt);
  if (game.state === 'play' && !game.paused && player && !game.replay) updateHUD(dt);
  if (touchMode || !tui.hidden) updateTouchUI();
  updateTutMarker();
  for (const w of windmills) w.rotation.z += dt * 0.6;
  for (const s of spinY) s.rotation.y += dt * 0.5;
  for (const c of clouds){ c.position.x += c.userData.v * dt; if (c.position.x > 460) c.position.x = -460; }
  updateStormMesh(wall);
  updateAudio(dt);
  const inStorm = game.state !== 'menu' && camera.position.distanceTo(_pv.set(storm.cx, camera.position.y, storm.cz)) > storm.r;
  if (settings.tod) tod.t = TOD_PRESETS[settings.tod];
  else if (game.state === 'menu') tod.t = (tod.t + dt / 300) % 1;
  else if (!game.paused) tod.t = (tod.t + dt / DAY_LEN) % 1;
  updateWeather(dt); updateSky(); updateLightFlashes(dt); updateFlashlight();
  if (game.state === 'play' && !game.paused && player && player.alive){
    if (skyNow.night > 0.5 && tod.lastNight <= 0.5) centerMsg('Наступает ночь', keyLbl('F — фонарик', 'Кнопка «Фонарь» — вверху слева') + '. Боты светят фонарями, но и тебя с фонарём видно издалека', 3.5);
    else if (skyNow.night < 0.5 && tod.lastNight >= 0.5) centerMsg('Рассвет', '', 2);
  }
  tod.lastNight = skyNow.night;
  skyDome.position.copy(camera.position); stars.position.copy(camera.position);
  skyUni.stormMix.value = lerp(skyUni.stormMix.value, inStorm ? 1 : 0, 1 - Math.exp(-4 * dt));
  const target = inStorm ? STORM_FOG : skyNow.fog;
  scene.fog.color.lerp(target, 1 - Math.exp(-4 * dt)); scene.background.copy(scene.fog.color);
  const Wc = WX.cur, fogBase = lerp(640, 470, skyNow.night) * gfxQ.view;
  const farT = inStorm ? 220 : lerp(lerp(fogBase, 240, Wc.rain * 0.85), 75, Wc.fog);
  const nearT = inStorm ? 40 : lerp(170 * gfxQ.view, 6, Math.max(Wc.fog, Wc.rain * 0.55));
  scene.fog.near = lerp(scene.fog.near, nearT, 1 - Math.exp(-3 * dt)); scene.fog.far = lerp(scene.fog.far, farT, 1 - Math.exp(-3 * dt));
  cullChunks();
  renderer.render(scene, camera);
  perfTick(rawDt);
}
window.addEventListener('resize', () => { renderer.setSize(window.innerWidth, window.innerHeight); camera.aspect = window.innerWidth / window.innerHeight; camera.updateProjectionMatrix(); if (game.state === 'play') sizeMini(); });
requestAnimationFrame(loop);

window.ostrovDebug = { net, netFrame, netPoll, netBegin, netJoin, netLeave, netHostStart, openOnline, netHandle, netWorld, netMyState, cid, netChar, toMenu, get remote(){ return net.remote; }, gadgets, deployGadget, GADGETS, domeBetween, traceShot, explodeAt, losBetween, randomSupply, botWantsPickup, get CHARS2(){ return CHARS; }, stormMesh, makeCharMesh, tod, evt, evtFx, startEvent, endEvent, planEvents, eventsTick, strike, pickStrike, CHALLENGES, weekChallenge, startChallenge, get chData(){ return chData; }, get chBackup(){ return chBackup; }, randomWeapon, replayTick, rec, startReplay, endReplay, replayFromEnd, recapHTML, cloud, sync, cloudStart, cloudPush, get xp(){ return xpData.xp; }, get wardrobeName(){ return wardrobe.name; }, board, boardLocal, pushMyRow, renderBoard, openBoard, finishMatch, cover, spawnCover, noBuild, xpData, addXP, levelInfo, renderLevel, get ms(){ return ms; }, get mate(){ return mate; }, duoCommand, duoPing, aliveTeams, knockDown, reviveChar, get daily(){ return daily; }, questEvent, genQuests, renderDaily, ensureDay, showEnd, updateCamera, updateHUD, tut, TUT, startTutorial, trees, get mapOpen2(){ return mapOpen; }, assist, updateAimAssist, aimVisible, get CHARS(){ return CHARS; }, renderer, scene, camera, sun, setTouch, TC, inputAxes, get buildMode(){ return buildMode; }, get mouseL(){ return mouseL; }, get mouseR(){ return mouseR; }, get mapOpen(){ return mapOpen; }, openCustom, closeCustom, custom, SHOW, get wardrobe(){ return wardrobe; }, playerLook, unlock, damage, openProfile, get profile(){ return profile; }, get ms(){ return ms; }, training, startTraining, startAim, spawnSparBot, fireWeapon, supportHeight, queryArea, WEAP, PROJ, crates, drops, projs, smokes, spawnAirdrop, launchProj, makeCrate, newWeapon, newThrow, newCons, placeBuild, buildTarget, enterVehicle, terrainH, vehicles, structs, settings, audio:() => ({ state: AC && AC.state, voices, music: MUS.on, mode: MUS.mode, bpm: MUS.bpm, prog: MUS.prog, lv: Object.assign({}, MUS.lv) }), game, storm, bus, get player(){ return player; }, get bots(){ return bots; }, startMatch, builds, pickups, update };
}

const hot = window.claude && window.claude.hot;
if (hot && hot.ready) hot.ready(boot); else boot((hot && hot.data) || {});
})();
</script>


