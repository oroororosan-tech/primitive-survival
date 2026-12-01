'use strict';
/* 原始サバイバル マルチプレイサーバー（依存パッケージなし / Node.js 16+）
   - HTTP: ゲーム本体(index.html)の配信 + /healthz
   - WebSocket: ルーム管理・参加コード・位置同期・ワールド状態保存・再接続復元
   起動: node server.js   (環境変数 PORT, MAXP=最大人数, DATA=保存先) */
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path');
const PORT = +process.env.PORT || 3000, MAXP = +process.env.MAXP || 5, DATA = process.env.DATA || path.join(__dirname, 'data');
const PUBLIC = process.env.WORLD_CODE || 'MAIN';
const WORLD = 700, ITEMS = ['wood', 'stone', 'iron', 'meat', 'cooked', 'hide', 'arrow'];
fs.mkdirSync(DATA, { recursive: true });

/* ---------------- WebSocket (RFC6455 最小実装) ---------------- */
function accept(key) { return crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64'); }
function frame(op, payload) {
  const b = Buffer.isBuffer(payload) ? payload : Buffer.from(payload), n = b.length;
  const h = n < 126 ? Buffer.from([0x80 | op, n]) : n < 65536 ? Buffer.from([0x80 | op, 126, n >> 8, n & 255]) :
    (() => { const x = Buffer.alloc(10); x[0] = 0x80 | op; x[1] = 127; x.writeBigUInt64BE(BigInt(n), 2); return x; })();
  return Buffer.concat([h, b]);
}
class Conn {
  constructor(sock, onmsg, onclose) { this.s = sock; this.buf = Buffer.alloc(0); this.onmsg = onmsg; this.onclose = onclose; this.alive = true; this.tok = 60; this.tt = Date.now(); this.closed = false;
    sock.on('data', d => this.data(d)); sock.on('close', () => this.end()); sock.on('error', () => this.end()); }
  data(d) {
    this.buf = Buffer.concat([this.buf, d]);
    if (this.buf.length > 1 << 20) return this.close();
    for (;;) {
      const b = this.buf; if (b.length < 2) return;
      const op = b[0] & 15, masked = !!(b[1] & 128); let len = b[1] & 127, o = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); o = 4; }
      else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); o = 10; }
      if (len > 1 << 20) return this.close();
      if (b.length < o + (masked ? 4 : 0) + len) return;
      let p = b.subarray(o + (masked ? 4 : 0), o + (masked ? 4 : 0) + len);
      if (masked) { const m = b.subarray(o, o + 4); p = Buffer.from(p); for (let i = 0; i < p.length; i++) p[i] ^= m[i & 3]; }
      this.buf = b.subarray(o + (masked ? 4 : 0) + len);
      if (op === 8) return this.close();
      if (op === 9) { this.s.write(frame(10, p)); continue; }
      if (op === 10) { this.alive = true; continue; }
      if (op === 1) {
        const now = Date.now(); this.tok = Math.min(80, this.tok + (now - this.tt) / 1000 * 60); this.tt = now;   // レート制限 60msg/s
        if (this.tok < 1) { if (this.tok < -200) return this.close(); this.tok--; continue; }
        this.tok--; this.onmsg(p.toString('utf8'));
      }
    }
  }
  send(o) { if (this.closed) return; try { this.s.write(frame(1, typeof o === 'string' ? o : JSON.stringify(o))); } catch (e) { } }
  ping() { if (!this.alive) return this.close(); this.alive = false; try { this.s.write(frame(9, '')); } catch (e) { } }
  close() { try { this.s.write(frame(8, '')); this.s.end(); } catch (e) { } this.end(); }
  end() { if (this.closed) return; this.closed = true; this.onclose(); }
}

/* ---------------- ルーム ---------------- */
const rooms = new Map();
const CH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const genCode = () => { let c; do { c = ''; for (let i = 0; i < 5; i++) c += CH[crypto.randomInt(CH.length)]; } while (rooms.has(c)); return c; };
const file = c => path.join(DATA, 'room_' + c + '.json');
function load() {
  for (const f of fs.readdirSync(DATA)) if (/^room_[A-Z0-9]{5}\.json$/.test(f)) {
    try { const d = JSON.parse(fs.readFileSync(path.join(DATA, f), 'utf8')); rooms.set(d.code, { code: d.code, seed: d.seed, hostTok: d.hostTok, players: new Map(), world: d.world || { res: {}, houses: {} }, profs: d.profs || {}, fires: [], dirty: false, save: false }); } catch (e) { console.warn('load fail', f); }
  }
  console.log('rooms loaded:', rooms.size);
}
function saveRoom(r) {
  r.save = false;
  const profs = {}; for (const [t, p] of Object.entries(r.profs)) profs[t] = p;
  fs.writeFile(file(r.code), JSON.stringify({ code: r.code, seed: r.seed, hostTok: r.hostTok, world: r.world, profs }), () => { });
}
const markSave = r => { r.save = true; };
setInterval(() => { for (const r of rooms.values()) if (r.save) saveRoom(r); }, 2000);

const clampN = (v, a, b, d) => (typeof v === 'number' && isFinite(v)) ? Math.max(a, Math.min(b, v)) : d;
const PRES_KEYS = new Set(['n', 'f', 'x', 'y', 'z', 'r', 'e', 'ar', 'tc', 'sw', 'jp', 'mv', 'sp', 'hs', 'hx', 'hd', 'hi', 'rq', 'al', 'kq', 'kd', 'rc','an','hf','vx','vz']);

function peersFor(r, me) {
  const list = [];
  for (const p of r.players.values()) list.push({ peer: p.id, kind: 'viewer', isMe: p === me, sameTab: p === me, presence: p.pres, ping: p.ping || 0, host: p.tok === r.hostTok });
  return list;
}
function worldView(r) {   // 参加者に送るワールド状態（復活済みの採集物は除外）
  const res = {}, now = Date.now();
  for (const [k, v] of Object.entries(r.world.res)) { const age = (now - (v.t || now)) / 1000; if (!v.al && age > 90) { delete r.world.res[k]; continue; } res[k] = { hp: v.hp, al: v.al, age }; }
  return { res, houses: r.world.houses };
}
function liveFires(r) { const now = Date.now(); r.fires = (r.fires || []).filter(f => f.exp > now); return r.fires.map(f => ({ x: f.x, z: f.z, rem: Math.round((f.exp - now) / 1000) })); }
function bcast(r, o, except) { const s = JSON.stringify(o); for (const p of r.players.values()) if (p !== except) p.c.send(s); }
function hostOf(r) { for (const p of r.players.values()) if (p.tok === r.hostTok) return p; return null; }
setInterval(() => { for (const r of rooms.values()) if (r.dirty) { r.dirty = false; for (const p of r.players.values()) p.c.send({ t: 'peers', list: peersFor(r, p) }); } }, 50);
setInterval(() => { for (const r of rooms.values()) for (const p of r.players.values()) p.c.ping(); }, 20000);

function handle(c, st, raw) {
  let m; try { m = JSON.parse(raw); } catch (e) { return; }
  if (!m || typeof m.t !== 'string') return;
  if (m.t === 'ping') return c.send({ t: 'pong', ts: m.ts });
  if (!st.p) {   // まだ入室していない
    if (m.t !== 'create' && m.t !== 'join') return;
    const name = String(m.name || '原始人').slice(0, 16), tok = String(m.token || crypto.randomUUID()).slice(0, 64);
    // 全員が同じ1つの公開ワールド(MAIN)に入る。参加コードは不要。
    let r = rooms.get(PUBLIC);
    if (!r) { r = { code: PUBLIC, seed: 20260101, hostTok: tok, players: new Map(), world: { res: {}, houses: {} }, profs: {}, fires: [], dirty: true, save: true }; rooms.set(PUBLIC, r); }
    // 同じトークンの古い接続は置き換える（再接続）
    for (const o of r.players.values()) if (o.tok === tok) { o.c.send({ t: 'err', m: '別の接続に置き換えられました' }); r.players.delete(o.id); o.c.s.destroy(); }
    if (r.players.size >= MAXP) return c.send({ t: 'err', m: 'ワールドは満員です (' + MAXP + '人まで)' });
    if (!r.hostTok || r.players.size === 0) r.hostTok = tok;
    const id = 'p' + crypto.createHash('sha1').update(tok).digest('hex').slice(0, 6), prof = r.profs[tok] || null;   // トークン由来の固定ID（再接続しても同じ）
    const me = { id, tok, name, c, pres: { n: name, rc: r.code }, last: { x: 0, z: 0, t: Date.now() }, ping: 0 };
    if (prof && prof.pos) { me.pres.x = prof.pos.x; me.pres.z = prof.pos.z; me.last = { x: prof.pos.x, z: prof.pos.z, t: Date.now() }; }
    r.players.set(id, me); st.p = me; st.r = r;
    c.send({ t: 'welcome', id, code: r.code, host: tok === r.hostTok, max: MAXP, seed: r.seed, now: Date.now(), world: worldView(r), fires: liveFires(r), prof: prof && prof.d || null, pos: prof && prof.pos || null, token: tok });
    bcast(r, { t: 'ev', m: name + ' が参加しました' }, me); r.dirty = true; markSave(r);
    console.log(`[${r.code}] join ${name} (${r.players.size}/${MAXP}) host=${tok === r.hostTok}`);
    return;
  }
  const r = st.r, me = st.p;
  switch (m.t) {
    case 'pres': {  // プレゼンス更新（位置・アニメ状態・同盟/PvP情報）
      const pt = m.p; if (!pt || typeof pt !== 'object') return;
      for (const k of Object.keys(pt)) {
        if (!PRES_KEYS.has(k)) continue; const v = pt[k];
        if (k === 'x' || k === 'z' || k === 'y' || k === 'r') { me.pres[k] = clampN(v, k === 'y' ? -30 : k === 'r' ? -50 : -WORLD - 5, k === 'y' ? 300 : k === 'r' ? 50 : WORLD + 5, me.pres[k] || 0); }
        else if (k === 'hd') me.pres.hd = clampN(v, 0, 6000, 0);
        else if (k === 'al') me.pres.al = Array.isArray(v) ? v.slice(0, 4).map(x => String(x).slice(0, 12)) : [];
        else if (v === null || typeof v === 'number' || typeof v === 'boolean') me.pres[k] = v;
        else if (typeof v === 'string') me.pres[k] = v.slice(0, 32);
        else if (k === 'hs' && v && typeof v === 'object') me.pres.hs = { x: clampN(v.x, -WORLD, WORLD, 0), z: clampN(v.z, -WORLD, WORLD, 0), ry: clampN(v.ry, -10, 10, 0), hp: clampN(v.hp, 0, 3, 3) };
      }
      me.pres.rc = r.code;
      // 不正移動検知: 速度が極端な場合は直前の位置に戻す
      const now = Date.now(), dt = Math.max(.02, (now - me.last.t) / 1000), dx = (me.pres.x || 0) - me.last.x, dz = (me.pres.z || 0) - me.last.z, sp = Math.hypot(dx, dz) / dt;
      if (sp > 160 && me.last.t && now - me.last.t < 2000) { me.pres.x = me.last.x; me.pres.z = me.last.z; c.send({ t: 'fix', x: me.last.x, z: me.last.z }); }
      else me.last = { x: me.pres.x || 0, z: me.pres.z || 0, t: now };
      r.dirty = true; return;
    }
    case 'prof': {  // プレイヤー別インベントリ保存
      const d = m.d; if (!d || typeof d !== 'object' || JSON.stringify(d).length > 20000) return;
      r.profs[me.tok] = { d, pos: { x: me.pres.x || 0, z: me.pres.z || 0 }, name: me.name }; markSave(r); return;
    }
    case 'res': {   // 採集物の状態（木・岩・鉄の伐採/採掘）
      if (typeof m.id !== 'string' || m.id.length > 12) return;
      const dist = Math.hypot((me.pres.x || 0) - clampN(m.x, -WORLD, WORLD, 1e9), (me.pres.z || 0) - clampN(m.z, -WORLD, WORLD, 1e9));
      if (dist > 25) return;    // 遠すぎる採集は無効
      const cur = r.world.res[m.id] || { hp: clampN(m.max, 1, 20, 10), al: true };
      cur.hp = Math.min(cur.hp, clampN(m.hp, 0, 20, cur.hp)); cur.al = cur.hp > 0; cur.t = Date.now();
      r.world.res[m.id] = cur; markSave(r); bcast(r, { t: 'res', id: m.id, hp: cur.hp, al: cur.al, by: me.id }, me); return;
    }
    case 'resp': { if (typeof m.id === 'string' && r.world.res[m.id]) { delete r.world.res[m.id]; markSave(r); bcast(r, { t: 'res', id: m.id, hp: m.max || 10, al: true, by: me.id }, me); } return; }
    case 'house': { // 建築物の設置・破壊
      if (m.op === 'add') { r.world.houses[me.tok] = { x: clampN(m.x, -WORLD, WORLD, 0), z: clampN(m.z, -WORLD, WORLD, 0), ry: clampN(m.ry, -10, 10, 0), owner: me.id, name: me.name, hp: 3 }; }
      else if (m.op === 'del') { const h = m.owner === me.id ? me.tok : Object.keys(r.world.houses).find(t => r.world.houses[t].owner === m.owner); if (h) delete r.world.houses[h]; }
      markSave(r); bcast(r, { t: 'house', op: m.op, owner: m.owner || me.id, x: m.x, z: m.z, ry: m.ry, from: me.id }, me); return;
    }
    case 'fire': {   // 焚き火の設置（120秒で消える）。遠すぎる設置・連打は無効
      const x = clampN(m.x, -WORLD, WORLD, 1e9), z = clampN(m.z, -WORLD, WORLD, 1e9);
      if (Math.hypot((me.pres.x || 0) - x, (me.pres.z || 0) - z) > 30) return;
      liveFires(r); if (r.fires.length >= 24 || Date.now() - (me.lastFire || 0) < 3000) return; me.lastFire = Date.now();
      r.fires.push({ x, z, exp: Date.now() + 120000 }); bcast(r, { t: 'fire', x, z, by: me.id }, me); return;
    }
    case 'hh': {   // 家への攻撃: サーバーでHPを管理し全員に通知
      const tk = Object.keys(r.world.houses).find(t => r.world.houses[t].owner === m.owner); if (!tk) return;
      const h = r.world.houses[tk]; if (Math.hypot((me.pres.x || 0) - h.x, (me.pres.z || 0) - h.z) > 16) return;
      h.hp = (h.hp || 3) - 1; const hp = Math.max(0, h.hp); if (hp <= 0) delete r.world.houses[tk];
      markSave(r); bcast(r, { t: 'hh', owner: m.owner, hp }); return;
    }
    case 'mobs': { if (me.tok !== r.hostTok) return; const s = JSON.stringify({ t: 'mobs', d: m.d, u: m.u, bt: m.bt }); if (s.length > 200000) return; for (const p of r.players.values()) if (p !== me) p.c.send(s); return; }
    case 'hitM': { const h = hostOf(r); if (h && h !== me) h.c.send({ t: 'hitM', from: me.id, i: m.i | 0, d: clampN(m.d, 0, 100000, 0) }); return; }
    case 'loot': case 'dmg': { if (me.tok !== r.hostTok) return; const o = r.players.get(m.to); if (o) { m.from = me.id; o.c.send(m); } return; }
    case 'give': {  // アイテム受け渡し（サーバー保存のインベントリで残高検証）
      const o = r.players.get(m.to), n = m.n | 0, item = m.item; if (!o || o === me || !ITEMS.includes(item) || n < 1 || n > 1000) return;
      const a = (r.profs[me.tok] || {}).d, b = (r.profs[o.tok] || {}).d; if (!a || !a.inv || (a.inv[item] || 0) < n) return c.send({ t: 'err', m: '所持数が足りません' });
      a.inv[item] -= n; if (b && b.inv) b.inv[item] = (b.inv[item] || 0) + n; markSave(r);
      c.send({ t: 'take', item, n }); o.c.send({ t: 'give', from: me.id, name: me.name, item, n }); return;
    }
  }
}

/* ---------------- HTTP ---------------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.json': 'application/json' };
const GAME = [path.join(__dirname, 'index.html'), path.join(__dirname, '..', 'primitive_survival.html'), path.join(__dirname, 'primitive_survival.html')].find(f => fs.existsSync(f));
const server = http.createServer((req, res) => {
  if (req.url.startsWith('/healthz')) { res.writeHead(200); return res.end('ok rooms=' + rooms.size); }
  if (!GAME) { res.writeHead(404); return res.end('index.html (ゲーム本体) を server.js と同じフォルダに置いてください'); }
  res.writeHead(200, { 'Content-Type': MIME['.html'], 'Cache-Control': 'no-store' }); fs.createReadStream(GAME).pipe(res);
});
server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key']; if (!key) return sock.destroy();
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept(key) + '\r\n\r\n');
  sock.setNoDelay(true);
  const st = {}; const c = new Conn(sock, raw => handle(c, st, raw), () => {
    if (!st.p) return; const { r, p } = st; r.players.delete(p.id); r.dirty = true; markSave(r);
    bcast(r, { t: 'ev', m: p.name + ' が退出しました' });
    if (p.tok === r.hostTok && r.players.size) { const n = r.players.values().next().value; r.hostTok = n.tok; n.c.send({ t: 'host', host: true }); bcast(r, { t: 'ev', m: n.name + ' が新しいホストになりました' }, n); }
    console.log(`[${r.code}] leave ${p.name} (${r.players.size}/${MAXP})`);
  });
});
load();
for (const sg of ['SIGINT', 'SIGTERM']) process.on(sg, () => { for (const r of rooms.values()) saveRoom(r); setTimeout(() => process.exit(0), 300); });
server.listen(PORT, () => console.log(`原始サバイバル マルチサーバー: http://localhost:${PORT}  (最大${MAXP}人/ルーム, 保存先 ${DATA})`));
