// RollingCraft online server: tai khoan, ban be, phong choi chung, chat, report, ban/kick, game da dang
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = +process.env.PORT || 3000;
const DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DEV = (process.env.DEV_USER || 'rat').toLowerCase(), DEV_PASS = process.env.DEV_PASS || '';
fs.mkdirSync(DIR, { recursive: true });
const FILE = path.join(DIR, 'data.json');
const nul = o => Object.assign(Object.create(null), o || {});
let DB = { users: {}, tokens: {}, games: {}, reports: [] };
try { DB = Object.assign(DB, JSON.parse(fs.readFileSync(FILE, 'utf8'))); } catch {}
DB.users = nul(DB.users); DB.tokens = nul(DB.tokens); DB.games = nul(DB.games);
let dirty = false;
const save = () => { dirty = true; };
const flush = () => { if (!dirty) return; dirty = false; try { fs.writeFileSync(FILE + '.tmp', JSON.stringify(DB)); fs.renameSync(FILE + '.tmp', FILE); } catch (e) { console.error('save fail', e.message); } };
setInterval(flush, 2000);
['SIGINT', 'SIGTERM'].forEach(s => process.on(s, () => { flush(); process.exit(0); }));

const NAME = /^[a-z0-9_]{3,20}$/;
const hashPass = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
const clamp = (v, a, b) => Math.max(a, Math.min(b, +v || 0));
const str = (v, m) => String(v == null ? '' : v).slice(0, m);
function mkUser(name, pass) {
  const salt = crypto.randomBytes(12).toString('hex');
  return { name, salt, pw: hashPass(pass, salt), created: Date.now(), xoaipt: 100, totalCoins: 0, owned: [], equipped: {}, skin: '#F5D0A9', settings: { sound: true, fps: false, quality: 'high' }, friends: [], ban: null };
}
if (DEV_PASS) { const u = DB.users[DEV] || mkUser(DEV, DEV_PASS); const salt = crypto.randomBytes(12).toString('hex'); u.salt = salt; u.pw = hashPass(DEV_PASS, salt); u.ban = null; DB.users[DEV] = u; save(); }
const profile = u => ({ username: u.name, xoaipt: u.xoaipt, totalCoins: u.totalCoins, owned: u.owned, equipped: u.equipped, skin: u.skin, settings: u.settings, friends: u.friends, dev: u.name === DEV && !!DEV_PASS });
const banText = u => !u.ban ? '' : (u.ban.until && Date.now() > u.ban.until) ? '' : (u.ban.until ? 'Tài khoản bị khóa đến ' + new Date(u.ban.until).toLocaleString('vi-VN') + '. Lý do: ' + u.ban.reason : 'Tài khoản bị khóa vĩnh viễn. Lý do: ' + u.ban.reason);

// ---------- online / phong ----------
const clients = new Map();           // name -> ws
const rooms = new Map();             // roomId -> Map(name -> player)
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
function leaveRoom(name) {
  const ws = clients.get(name); if (!ws || !ws.room) return;
  const r = rooms.get(ws.room); if (r) { r.delete(name); r.forEach((_, n) => send(clients.get(n), { t: 'leave', n: name })); if (!r.size) rooms.delete(ws.room); }
  ws.room = null;
}
function kickUser(name, reason, type) { const ws = clients.get(name); if (ws) { send(ws, { t: type || 'kick', reason }); setTimeout(() => ws.close(), 200); } }
const cleanEq = e => { const o = {}; if (e && typeof e == 'object') for (const k of ['hat', 'face', 'body', 'legs', 'back', 'pet']) if (typeof e[k] == 'string') o[k] = e[k].slice(0, 24); return o; };
setInterval(() => {      // gui vi tri theo lo, ~12 lan/giay
  rooms.forEach(r => {
    const d = []; r.forEach(p => { if (p.dirty) { p.dirty = false; d.push([p.n, p.x, p.y, p.z, p.r, p.v]); } });
    if (d.length) r.forEach((_, n) => send(clients.get(n), { t: 's', p: d }));
  });
}, 80);

// ---------- http ----------
const rate = new Map();
const limited = (ip, k, max) => { const key = ip + k, now = Date.now(), r = rate.get(key) || { n: 0, t: now }; if (now - r.t > 60000) { r.n = 0; r.t = now; } r.n++; rate.set(key, r); return r.n > max; };
setInterval(() => rate.clear(), 600000);
const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type, Authorization', 'Access-Control-Allow-Methods': 'GET,POST,PUT,DELETE,OPTIONS' };
const reply = (res, code, o) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', ...CORS }); res.end(JSON.stringify(o)); };
const fail = (res, code, error, msg) => reply(res, code, { error, msg });
const body = req => new Promise((ok, no) => { let b = '', n = 0; req.on('data', c => { n += c.length; if (n > 700000) { no(new Error('big')); req.destroy(); } else b += c; }); req.on('end', () => { try { ok(b ? JSON.parse(b) : {}); } catch { no(new Error('json')); } }); });
const userOf = req => { const t = (req.headers.authorization || '').replace('Bearer ', ''), n = DB.tokens[t]; return n && DB.users[n] ? { u: DB.users[n], t } : null; };
const newToken = name => { const t = crypto.randomBytes(24).toString('hex'); DB.tokens[t] = name; save(); return t; };
const dropTokens = name => { for (const t in DB.tokens) if (DB.tokens[t] === name) delete DB.tokens[t]; save(); };
const friendList = u => u.friends.map(n => ({ name: n, online: clients.has(n), room: clients.has(n) ? (clients.get(n).room || null) : null }));
const gameMeta = g => ({ id: g.id, name: g.name, author: g.author, desc: g.desc, t: g.t });

const server = http.createServer(async (req, res) => {
  if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
  const url = new URL(req.url, 'http://x'), p = url.pathname, ip = req.socket.remoteAddress || '';
  try {
    if (p === '/' ) return reply(res, 200, { ok: true, name: 'RollingCraft server', online: clients.size });
    if (req.method === 'POST' && (p === '/register' || p === '/login')) {
      if (limited(ip, p, 15)) return fail(res, 429, 'rate', 'Thử quá nhiều lần, hãy đợi một phút.');
      const b = await body(req), name = str(b.name, 30).trim().toLowerCase(), pass = str(b.pass, 100);
      if (p === '/register') {
        if (!NAME.test(name) || ['__proto__', 'constructor', 'prototype'].includes(name)) return fail(res, 400, 'name', 'Tên chỉ dùng a-z, 0-9, dấu _ (3-20 ký tự).');
        if (pass.trim().length < 4) return fail(res, 400, 'pass', 'Mật khẩu ít nhất 4 ký tự.');
        if (name === DEV) return fail(res, 403, 'reserved', 'Tên này được dành riêng.');
        if (DB.users[name]) return fail(res, 409, 'exists', 'Tên này đã có người dùng, hãy chọn tên khác!');
        const u = DB.users[name] = mkUser(name, pass.trim()); save();
        return reply(res, 200, { token: newToken(name), profile: profile(u) });
      }
      const u = DB.users[name];
      if (!u) return fail(res, 404, 'noname', 'Tài khoản không tồn tại, hãy kiểm tra lại tên!');
      const ok = [pass, pass.trim()].some(x => hashPass(x, u.salt) === u.pw);
      if (!ok) return fail(res, 401, 'pass', 'Sai mật khẩu, hãy thử lại!');
      const bt = banText(u); if (bt) return fail(res, 403, 'ban', bt);
      return reply(res, 200, { token: newToken(name), profile: profile(u) });
    }
    const a = userOf(req);
    if (!a) return fail(res, 401, 'auth', 'Hết phiên đăng nhập, hãy đăng nhập lại.');
    const { u } = a;
    const bt = banText(u); if (bt) return fail(res, 403, 'ban', bt);
    if (req.method === 'POST' && p === '/logout') { delete DB.tokens[a.t]; save(); return reply(res, 200, { ok: true }); }
    if (req.method === 'DELETE' && p === '/account') {
      if (u.name === DEV) return fail(res, 403, 'dev', 'Không thể xoá tài khoản dev.');
      kickUser(u.name, 'Tài khoản đã bị xoá.'); dropTokens(u.name);
      for (const n in DB.users) DB.users[n].friends = DB.users[n].friends.filter(x => x !== u.name);
      for (const id in DB.games) if (DB.games[id].owner === u.name) delete DB.games[id];
      delete DB.users[u.name]; save(); return reply(res, 200, { ok: true });
    }
    if (req.method === 'GET' && p === '/me') return reply(res, 200, { profile: profile(u) });
    if (req.method === 'PUT' && p === '/profile') {
      const b = await body(req);
      if (b.xoaipt != null) u.xoaipt = clamp(b.xoaipt, 0, 1e9);
      if (b.totalCoins != null) u.totalCoins = clamp(b.totalCoins, 0, 1e12);
      if (Array.isArray(b.owned)) u.owned = b.owned.slice(0, 100).map(x => str(x, 24));
      if (b.equipped && typeof b.equipped == 'object') u.equipped = cleanEq(b.equipped);
      if (/^#[0-9a-f]{6}$/i.test(b.skin)) u.skin = b.skin;
      if (b.settings && typeof b.settings == 'object') u.settings = { sound: b.settings.sound !== false, fps: !!b.settings.fps, quality: ['low', 'medium', 'high'].includes(b.settings.quality) ? b.settings.quality : 'high', sens: clamp(b.settings.sens || 1, .5, 2) };
      save(); return reply(res, 200, { ok: true });
    }
    if (req.method === 'GET' && p === '/friends') return reply(res, 200, { friends: friendList(u) });
    if (req.method === 'GET' && p === '/users') {
      const q = str(url.searchParams.get('q'), 20).toLowerCase(); if (!q) return reply(res, 200, { users: [] });
      const r = []; for (const n in DB.users) { if (n !== u.name && n.startsWith(q)) { r.push({ name: n, online: clients.has(n) }); if (r.length >= 8) break; } }
      return reply(res, 200, { users: r });
    }
    if (req.method === 'POST' && (p === '/friends/add' || p === '/friends/remove')) {
      const n = str((await body(req)).name, 30).trim().toLowerCase(), o = DB.users[n];
      if (p === '/friends/add') {
        if (n === u.name) return fail(res, 400, 'self', 'Không thể tự kết bạn!');
        if (!o) return fail(res, 404, 'noname', 'Không tìm thấy người chơi này!');
        if (u.friends.length >= 200) return fail(res, 400, 'full', 'Danh sách bạn bè đã đầy.');
        if (!u.friends.includes(n)) u.friends.push(n);
        if (!o.friends.includes(u.name)) o.friends.push(u.name);
      } else { u.friends = u.friends.filter(x => x !== n); if (o) o.friends = o.friends.filter(x => x !== u.name); }
      save(); return reply(res, 200, { friends: friendList(u) });
    }
    // ----- game -----
    if (req.method === 'GET' && p === '/games') return reply(res, 200, { games: Object.values(DB.games).filter(g => g.pub).sort((x, y) => y.t - x.t).slice(0, 60).map(gameMeta) });
    if (req.method === 'GET' && p === '/mygames') return reply(res, 200, { games: Object.values(DB.games).filter(g => g.owner === u.name) });
    let m = p.match(/^\/games\/([a-z0-9]{4,20})$/);
    if (m) {
      const g = DB.games[m[1]], dev = u.name === DEV && DEV_PASS;
      if (req.method === 'GET') return g && (g.pub || g.owner === u.name || dev) ? reply(res, 200, { game: g }) : fail(res, 404, 'nogame', 'Không tìm thấy game.');
      if (req.method === 'PUT') {
        if (g && g.owner !== u.name && !dev) return fail(res, 403, 'owner', 'Đây không phải game của bạn.');
        if (!g && Object.values(DB.games).filter(x => x.owner === u.name).length >= 50) return fail(res, 400, 'full', 'Bạn có quá nhiều game (tối đa 50).');
        const b = (await body(req)).game || {};
        DB.games[m[1]] = { id: m[1], owner: g ? g.owner : u.name, name: str(b.name, 30), desc: str(b.desc, 200), author: str(g ? g.author : u.name, 20), ws: Array.isArray(b.ws) ? b.ws.slice(0, 400) : [], gui: Array.isArray(b.gui) ? b.gui.slice(0, 50) : [], cnt: clamp(b.cnt, 0, 9999), pub: !!b.pub, custom: true, t: Date.now() };
        save(); return reply(res, 200, { ok: true });
      }
      if (req.method === 'DELETE') { if (g && (g.owner === u.name || dev)) { delete DB.games[m[1]]; save(); } return reply(res, 200, { ok: true }); }
    }
    // ----- dev -----
    if (p.startsWith('/dev/')) {
      if (!(u.name === DEV && DEV_PASS)) return fail(res, 403, 'dev', 'Chỉ dev mới dùng được.');
      if (req.method === 'GET' && p === '/dev/reports') return reply(res, 200, { reports: DB.reports.filter(r => !r.done).slice(-100).reverse() });
      if (req.method === 'GET' && p === '/dev/users') return reply(res, 200, { users: Object.keys(DB.users).filter(n => n !== DEV).slice(0, 2000) });
      if (req.method === 'GET' && p === '/dev/bans') return reply(res, 200, { bans: Object.values(DB.users).filter(x => banText(x)).map(x => ({ name: x.name, msg: banText(x) })) });
      const b = await body(req), n = str(b.name, 30).toLowerCase(), t = DB.users[n];
      if (p === '/dev/done') { DB.reports.forEach(r => { if (r.id == b.id) r.done = true; }); save(); return reply(res, 200, { ok: true }); }
      if (!t || n === DEV) return fail(res, 404, 'noname', 'Không có tài khoản này.');
      const why = str(b.reason, 120).trim(); if (p !== '/dev/unban' && !why) return fail(res, 400, 'reason', 'Phải ghi lý do!');
      if (p === '/dev/ban') { const ms = clamp(b.ms, 0, 3.2e11); t.ban = { reason: why, at: Date.now(), until: ms ? Date.now() + ms : 0 }; dropTokens(n); save(); kickUser(n, banText(t), 'ban'); return reply(res, 200, { ok: true }); }
      if (p === '/dev/unban') { t.ban = null; save(); return reply(res, 200, { ok: true }); }
      if (p === '/dev/kick') { kickUser(n, why); return reply(res, 200, { ok: true, online: clients.has(n) }); }
    }
    fail(res, 404, 'nf', 'Không tìm thấy.');
  } catch (e) { fail(res, 400, 'bad', e.message === 'big' ? 'Dữ liệu quá lớn.' : 'Yêu cầu không hợp lệ.'); }
});

// ---------- websocket ----------
const wss = new WebSocketServer({ noServer: true, maxPayload: 8192 });
server.on('upgrade', (req, sock, head) => {
  const url = new URL(req.url, 'http://x'); if (url.pathname !== '/ws') return sock.destroy();
  const n = DB.tokens[url.searchParams.get('token')], u = n && DB.users[n];
  if (!u || banText(u)) return sock.destroy();
  wss.handleUpgrade(req, sock, head, ws => { ws.user = u.name; wss.emit('connection', ws, req); });
});
wss.on('connection', ws => {
  const name = ws.user, old = clients.get(name);
  if (old) { send(old, { t: 'dup' }); leaveRoom(name); old.close(); }
  clients.set(name, ws); ws.alive = true; ws.room = null; ws.lastChat = 0; ws.lastMsg = 0; ws.cnt = 0;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    const now = Date.now(); if (now - ws.lastMsg > 1000) { ws.lastMsg = now; ws.cnt = 0; } if (++ws.cnt > 40) return;
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join') {
      const id = str(m.room, 40); if (!/^[a-z0-9:_-]{1,40}$/.test(id)) return;
      leaveRoom(name);
      const r = rooms.get(id) || new Map(); if (r.size >= 30 && !r.has(name)) return send(ws, { t: 'full' });
      const p = { n: name, eq: cleanEq(m.eq), sk: /^#[0-9a-f]{6}$/i.test(m.sk) ? m.sk : '#F5D0A9', x: 0, y: 1, z: 0, r: 0, v: 0, dirty: false };
      rooms.set(id, r); ws.room = id;
      send(ws, { t: 'room', room: id, players: [...r.values()].map(q => ({ n: q.n, eq: q.eq, sk: q.sk, x: q.x, y: q.y, z: q.z, r: q.r })) });
      r.set(name, p); r.forEach((_, n) => { if (n !== name) send(clients.get(n), { t: 'join', p: { n: name, eq: p.eq, sk: p.sk } }); });
    } else if (m.t === 'leave') leaveRoom(name);
    else if (m.t === 'pos' && ws.room) {
      const p = rooms.get(ws.room) && rooms.get(ws.room).get(name); if (!p) return;
      p.x = clamp(m.x, -3000, 3000); p.y = clamp(m.y, -500, 3000); p.z = clamp(m.z, -3000, 3000); p.r = clamp(m.r, -7, 7); p.v = clamp(m.v, 0, 60); p.dirty = true;
    } else if (m.t === 'chat' && ws.room) {
      const text = str(m.text, 100).trim(); if (!text || now - ws.lastChat < 600) return; ws.lastChat = now;
      rooms.get(ws.room).forEach((_, n) => { if (n !== name) send(clients.get(n), { t: 'chat', n: name, text }); });
    } else if (m.t === 'report' && ws.room) {
      const t = str(m.target, 30), r = rooms.get(ws.room);
      if (!r || !r.has(t) || t === name) return send(ws, { t: 'sys', text: 'Người này không ở trong phòng của bạn.' });
      const detail = str(m.detail, 300).trim(), reason = str(m.reason, 40);
      if (!reason || detail.length < 5) return;
      DB.reports.push({ id: now, time: now, from: name, target: t, reason, detail, room: ws.room, done: false }); if (DB.reports.length > 1000) DB.reports.shift(); save();
      send(ws, { t: 'sys', text: 'Đã gửi report. Cảm ơn bạn!' });
    }
  });
  ws.on('close', () => { if (clients.get(name) === ws) { leaveRoom(name); clients.delete(name); } });
  send(ws, { t: 'hello' });
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); }), 25000);
server.listen(PORT, () => console.log('RollingCraft server dang chay o cong ' + PORT + (DEV_PASS ? ' | dev: ' + DEV : ' | chua dat DEV_PASS (khong co dev)')));
