/* Рейд.io — минимальный WebSocket-сервер для онлайн-режима.
 * Запуск:  node server.js   (порт 8080)
 * Клиент автоматически подключается к ws://localhost:8080
 * Протокол (JSON):
 *   клиент -> сервер: join{name}, ready{v}, state{x,y,ang,hp,mode,band},
 *                     shot{x,y,a,own}, hit{id,dmg}, loot{tier}, extract{},
 *                     door{idx,open}, ping{}
 *   сервер -> клиент: joined{id,players}, state{players}, start{},
 *                     shot{id,x,y,a}, hit{id,by,dmg}, leave{id}, extract{id},
 *                     loot{id,tier}, door{idx,open}, pong{}
 */
'use strict';
const http = require('http');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 8080;
const HOST = process.env.HOST || '0.0.0.0';
const MAX_PLAYERS = 4;
const START_DELAY = 1500; // мс после того, как все нажали «ГОТОВ»

let idc = 0;
const clients = new Map(); // id -> {sock,name,ready,alive,x,y,ang,hp,mode,band,room}
const rooms = new Map();   // room -> Set(id)
let nextRoom = 1;

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const log = (...a) => console.log('[raid.io]', new Date().toISOString(), ...a);

/* ---------- WebSocket- framing (без внешних зависимостей) ---------- */
function wsSend(sock, obj) {
  if (sock.destroyed || sock.readyState !== 'open') return;
  try {
    const p = Buffer.from(JSON.stringify(obj));
    let head;
    if (p.length < 126) head = Buffer.from([0x81, p.length]);
    else if (p.length < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(p.length, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(p.length), 2); }
    sock.write(Buffer.concat([head, p]));
  } catch (e) { log('send error', e.message); }
}
function broadcast(obj, exceptId) {
  const raw = JSON.stringify(obj);
  for (const [id, c] of clients) {
    if (id === exceptId || c.sock.destroyed || c.sock.readyState !== 'open') continue;
    try {
      const p = Buffer.from(raw);
      const head = p.length < 126 ? Buffer.from([0x81, p.length]) : p.length < 65536
        ? (() => { const h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(p.length, 2); return h; })()
        : (() => { const h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(p.length), 2); return h; })();
      c.sock.write(Buffer.concat([head, p]));
    } catch (e) { /* клиент отвалился — закроется сам */ }
  }
}
function toRoom(room, obj, exceptId) {
  const set = rooms.get(room); if (!set) return;
  const raw = JSON.stringify(obj);
  for (const id of set) {
    if (id === exceptId) continue;
    const c = clients.get(id); if (!c || c.sock.destroyed) continue;
    try {
      const p = Buffer.from(raw);
      const head = p.length < 126 ? Buffer.from([0x81, p.length]) : (() => { const h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(p.length, 2); return h; })();
      c.sock.write(Buffer.concat([head, p]));
    } catch (e) {}
  }
}

/* ---------- список игроков ---------- */
function playerList(room) {
  const set = rooms.get(room);
  if (!set) return [];
  return [...set].map(id => {
    const c = clients.get(id);
    return c ? { id, name: c.name, ready: !!c.ready, hp: c.hp, mode: c.mode, x: c.x, y: c.y } : null;
  }).filter(Boolean);
}
function sendState(room) { toRoom(room, { t: 'state', players: playerList(room) }); }

/* ---------- запуск рейда, когда все готовы ---------- */
function maybeStart(room) {
  const set = rooms.get(room); if (!set || set.size < 2) return;
  const list = playerList(room);
  if (list.length >= 2 && list.every(p => p.ready)) {
    log('房间', room, '全部 готовы — старт через', START_DELAY, 'мс');
    toRoom(room, { t: 'start' });
  }
}

function pickRoom() {
  for (const [r, set] of rooms) {
    const alive = [...set].filter(id => { const c = clients.get(id); return c && c.alive !== false; });
    if (alive.length > 0 && alive.length < MAX_PLAYERS) return r;
  }
  const r = nextRoom++; rooms.set(r, new Set()); return r;
}

/* ---------- HTTP + upgrade ---------- */
const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ ok: true, players: clients.size, rooms: rooms.size })); return; }
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Рейд.io WS-сервер. Порт ' + PORT + '. Клиенты подключаются к ws://localhost:' + PORT + '\n');
});

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');

  const id = 'p' + (++idc);
  const c = { id, sock, name: 'Игрок', ready: false, room: 0, alive: true, x: 150, y: 150, ang: 0, hp: 100, mode: 0, band: 0 };
  clients.set(id, c);

  let buf = Buffer.alloc(0);
  function close() {
    if (!clients.has(id)) return;
    const room = c.room;
    clients.delete(id);
    if (room) { rooms.get(room)?.delete(id); broadcast({ t: 'leave', id }); sendState(room); if (!rooms.get(room)?.size) rooms.delete(room); }
    log('отключился', id, c.name);
  }
  sock.on('close', close);
  sock.on('error', close);

  sock.on('data', data => {
    buf = Buffer.concat([buf, data]);
    while (buf.length >= 2) {
      const opcode = buf[0] & 0x0f;
      let len = buf[1] & 127, off = 2;
      if (len === 126) { if (buf.length < 4) break; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (buf.length < 10) break; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      const masked = (buf[1] & 0x80) === 0x80;
      if (masked) off += 4;
      if (buf.length < off + len) break;
      if (opcode === 0x8) { close(); return; }   // close frame
      if (opcode === 0x9) {                      // ping -> pong
        const key = masked ? buf.slice(off - 4, off) : null;
        let p = Buffer.from(buf.slice(off, off + len));
        if (key) for (let i = 0; i < p.length; i++) p[i] ^= key[i & 3];
        const ph = p.length < 126 ? Buffer.from([0x8a, p.length]) : (() => { const h = Buffer.alloc(4); h[0] = 0x8a; h[1] = 126; h.writeUInt16BE(p.length, 2); return h; })();
        try { sock.write(Buffer.concat([ph, p])); } catch (e) {}
        buf = buf.slice(off + len);
        continue;
      }
      if (opcode === 0xA) { buf = buf.slice(off + len); continue; }
      if (opcode !== 0x1 && opcode !== 0x0) { buf = buf.slice(off + len); continue; }
      if (len > 1024 * 1024) { close(); return; }
      let payload = buf.slice(off, off + len).toString('utf8');
      if (masked) {
        const key = buf.slice(off - 4, off);
        const bytes = Buffer.from(payload, 'utf8');
        for (let i = 0; i < bytes.length; i++) bytes[i] ^= key[i & 3];
        payload = bytes.toString('utf8');
      }
      buf = buf.slice(off + len);
      let m; try { m = JSON.parse(payload); } catch (e) { continue; }
      handle(c, m);
    }
  });

  log('подключился', id, req.socket.remoteAddress);
});

function handle(c, m) {
  const { t } = m;
  if (t === 'join') {
    c.name = String(m.name || 'Игрок').slice(0, 16);
    const room = pickRoom();
    if (rooms.get(room).size >= MAX_PLAYERS) { wsSend(c.sock, { t: 'full' }); return; }
    c.room = room; rooms.get(room).add(c.id);
    wsSend(c.sock, { t: 'joined', id: c.id, players: playerList(room) });
    sendState(room);
    log(c.name, 'в комнате', room, 'игроков:', rooms.get(room).size);
    maybeStart(room);
  } else if (t === 'ready') {
    c.ready = !!m.v;
    if (c.room) { sendState(c.room); maybeStart(c.room); }
  } else if (t === 'state') {
    if (typeof m.x === 'number') c.x = m.x;
    if (typeof m.y === 'number') c.y = m.y;
    if (typeof m.ang === 'number') c.ang = m.ang;
    if (typeof m.hp === 'number') c.hp = m.hp;
    if (typeof m.mode === 'number') c.mode = m.mode;
    if (typeof m.band === 'number') c.band = m.band;
    c.alive = c.hp > 0;
    if (c.room) {
      // раз в ~100 мс рассылаем состояние, чтобы не забивать канал
      const now = Date.now();
      if (!c.lastState || now - c.lastState > 100) { c.lastState = now; sendState(c.room); }
    }
  } else if (t === 'shot') {
    if (!c.room) return;
    toRoom(c.room, { t: 'shot', id: c.id, x: m.x, y: m.y, a: m.a, own: 0 }, c.id);
  } else if (t === 'hit') {
    if (!c.room) return;
    const victim = clients.get(m.id);
    if (!victim || victim.room !== c.room) return;
    victim.hp = Math.max(0, (victim.hp || 100) - (Number(m.dmg) || 0));
    toRoom(c.room, { t: 'hit', id: victim.id, by: c.id, dmg: Number(m.dmg) || 0, hp: victim.hp });
  } else if (t === 'extract') {
    if (!c.room) return;
    c.ready = false; c.hp = 100;
    toRoom(c.room, { t: 'extract', id: c.id });
    sendState(c.room);
  } else if (t === 'loot') {
    if (c.room) toRoom(c.room, { t: 'loot', id: c.id, tier: m.tier }, c.id);
  } else if (t === 'door') {
    if (c.room) toRoom(c.room, { t: 'door', idx: m.idx, open: !!m.open }, c.id);
  } else if (t === 'ping') {
    wsSend(c.sock, { t: 'pong', v: m.v });
  }
}
server.listen(PORT, HOST, () => {
  log('готов v2. ws://localhost:' + PORT + '  health: http://localhost:' + PORT + '/health');
});
