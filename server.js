// Сервер игры «Гонки на выбывание»: отдаёт страницу и пересылает сообщения внутри комнат.
const crypto = require('crypto');
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const MAX_CARS = 8, STALL_MS = 6000;
const AWAY_MS = 5 * 60 * 1000;                     // столько место в комнате ждёт того, кто свернул игру
const page = fs.readFileSync(path.join(__dirname, 'index.html'));

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') return res.end('ok');
  if (url !== '/') { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  res.end(page);
});
const wss = new WebSocketServer({ server, maxPayload: 8192 });
const rooms = new Map();
let nextId = 1;

const send = (ws, m) => { if (ws.readyState === 1) ws.send(typeof m === 'string' ? m : JSON.stringify(m)); };
const cast = (room, m, except) => { const s = JSON.stringify(m); for (const p of room.players) if (p !== except) send(p.ws, s); };
const int = (v, max) => Number.isInteger(v) && v >= 0 && v <= max ? v : 0;
const cleanName = v => (typeof v === 'string' ? v : '').replace(/[\p{C}<>]/gu, '').trim().slice(0, 14) || 'Игрок';
const isRow = r => Array.isArray(r) && r.length === 11 && typeof r[0] === 'string' && r.slice(1).every(Number.isFinite);
const isTile = r => Array.isArray(r) && r.length === 2 && r.every(n => Number.isInteger(n) && n >= 0 && n < 1000);

const hostOf = room => room.players.find(p => !p.away) || room.players[0];
function lobby(room) {
  const players = room.players.map(p => ({ id: p.id, name: p.name, car: p.car, col: p.col, away: !!p.away }));
  for (const p of room.players) send(p.ws, { t: 'room', code: room.code, you: p.id, key: p.key, host: hostOf(room).id, playing: !!room.game, players });
}
function setLook(p, m) { p.name = cleanName(m.name); p.car = int(m.car, 99); p.col = int(m.col, 6); }
function start(room, bots) {
  const host = hostOf(room), cars = room.players.filter(p => !p.away).map(p => ({ id: p.id, own: p.id, name: p.name, car: p.car, col: p.col }));
  bots = Math.min(int(bots, 7), MAX_CARS - cars.length);
  for (let i = 0; i < bots; i++) cars.push({ id: 'b' + i, own: host.id, bot: 1, name: 'Бот ' + (i + 1), car: Math.floor(Math.random() * 100), col: Math.floor(Math.random() * 7) });
  if (cars.length < 2) return send(host.ws, { t: 'err', m: 'Нужен хотя бы один друг или бот' });
  room.round++;
  room.game = { alive: new Map(cars.map(c => [c.id, c.own])), dead: [] };
  const now = Date.now(); room.players.forEach(p => { p.seen = now; });
  cast(room, { t: 'go', seed: Math.floor(Math.random() * 1e9), round: room.round, cars });
}
function kill(room, id) {
  const g = room.game;
  if (!g || !g.alive.delete(id)) return;
  g.dead.unshift(id);
  cast(room, { t: 'd', id });
  if (g.alive.size <= 1) {
    room.game = null;
    cast(room, { t: 'over', rank: [...g.alive.keys(), ...g.dead] });
    lobby(room);
  }
}
function killOwned(room, owner) { if (room.game) for (const [id, own] of [...room.game.alive]) if (own === owner) kill(room, id); }
function leave(p) {
  const room = p.room; if (!room) return;
  p.room = null; room.players = room.players.filter(q => q !== p);
  if (!room.players.length) return rooms.delete(room.code);
  killOwned(room, p.id); lobby(room);
}
function enter(p, room, m) { leave(p); setLook(p, m); p.room = room; room.players.push(p); lobby(room); }

// Связь пропала: место держим, машинки в текущей гонке выбывают
function away(p) {
  const room = p.room; if (!room) return;
  p.away = Date.now(); killOwned(room, p.id); lobby(room);
}

wss.on('connection', ws => {
  let p = { id: 'p' + nextId++, key: crypto.randomBytes(12).toString('hex'), away: 0, ws, room: null, seen: 0, n: 0, bad: 0 };
  ws.ok = true;
  ws.on('pong', () => { ws.ok = true; });
  ws.on('error', () => {});
  ws.on('close', () => { if (p.ws === ws) away(p); });
  ws.on('message', raw => {
    if (++p.n > 120) return;                       // защита от спама: 120 сообщений в секунду
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    const room = p.room, g = room && room.game;
    switch (m.t) {
      case 'back': {                                // вернуться на своё место по секретному ключу
        const r = rooms.get(String(m.code)), old = r && r.players.find(q => q.key === m.key);
        if (!old) { if (++p.bad > 20) ws.close(); return send(ws, { t: 'gone' }); }
        if (old !== p) { leave(p); const prev = old.ws; old.ws = ws; p = ws.player = old; if (prev !== ws) prev.terminate(); }
        p.away = 0; p.seen = Date.now(); lobby(r); break;
      }
      case 'create': {
        if (rooms.size >= 5000) return send(ws, { t: 'err', m: 'Сервер переполнен' });
        let code; do code = String(1000 + Math.floor(Math.random() * 9000)); while (rooms.has(code));
        const r = { code, players: [], game: null, round: 0 }; rooms.set(code, r); enter(p, r, m); break;
      }
      case 'join': {
        const r = rooms.get(String(m.code));
        if (!r) { if (++p.bad > 20) ws.close(); return send(ws, { t: 'err', m: 'Такой комнаты нет' }); }
        if (r === room) return;
        if (r.players.length >= MAX_CARS) return send(ws, { t: 'err', m: 'Комната заполнена' });
        enter(p, r, m); break;
      }
      case 'me': if (room) { setLook(p, m); lobby(room); } break;
      case 'leave': leave(p); break;
      case 'start': if (room && !g && hostOf(room) === p) start(room, m.bots); break;
      case 's':                                     // положение своих машинок
        if (!g || !Array.isArray(m.c)) return;
        p.seen = Date.now();
        { const c = m.c.slice(0, MAX_CARS).filter(r => isRow(r) && g.alive.get(r[0]) === p.id);
          const k = Array.isArray(m.k) ? m.k.slice(0, 100).filter(isTile) : [];
          if (c.length || k.length) cast(room, { t: 's', c, k }, p); }
        break;
      case 'd': if (g && g.alive.get(m.id) === p.id) kill(room, m.id); break;
    }
  });
  ws.player = p;
});
setInterval(() => { for (const ws of wss.clients) ws.player.n = 0; }, 1000);
setInterval(() => { for (const ws of wss.clients) { if (!ws.ok) { ws.terminate(); continue; } ws.ok = false; ws.ping(); } }, 20000);
setInterval(() => {                                 // кто свернул игру, тот выбывает
  const now = Date.now();
  for (const room of rooms.values()) if (room.game) for (const p of room.players) if (now - p.seen > STALL_MS) killOwned(room, p.id);
}, 1000);
setInterval(() => {                                 // долго нет: освобождаем место
  const now = Date.now();
  for (const room of [...rooms.values()]) for (const p of [...room.players]) if (p.away && now - p.away > AWAY_MS) leave(p);
}, 10000);
server.listen(PORT, () => console.log('Игра запущена: http://localhost:' + PORT));
