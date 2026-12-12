// POLYSIEGE online server (cloud version, Node.js, no packages needed).
// Runs online custom matches (lobby, teams, rounds, score) for up to 12 players per lobby,
// and serves the game page at / when POLYSIEGE.html sits next to this file.
'use strict';
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path'), zlib = require('zlib');

const PORT = process.env.PORT || 8080;
const HTML = fs.existsSync(path.join(__dirname, 'POLYSIEGE.html')) ? path.join(__dirname, 'POLYSIEGE.html') : path.join(__dirname, 'CROSSWALL.html');
const ROUNDS = [1, 3, 5, 7, 9], PREP = [15, 30, 45, 60, 90], ACTION = [120, 180, 240, 300], SECURE = [5, 8, 12];
const MAXTEAM = 6, INTER = 30;
// the admin code is checked here, never in the page: only its SHA-256 is stored (set ADMIN_HASH on the host to change it)
const ADMIN_HASH = process.env.ADMIN_HASH || '344da7fd677d274db368fd69e91f3e520a7d124d91d29d46f7ceadeb3ead01b4';
const BADGE_OK = ['bronze', 'silver', 'gold', 'plat', 'diamond', 'champ', 'sgt'];
const clients = new Set(), parties = new Map();
let nextId = 1;
const log = s => console.log(new Date().toISOString().slice(11, 19) + '  ' + s);
const rnd = n => Math.floor(Math.random() * n);

/* ------------------------------------------------ HTTP */
let page = null, pageGz = null, pageStamp = 0;
function loadPage() {
  try { const st = fs.statSync(HTML); if (!page || st.mtimeMs !== pageStamp) { page = fs.readFileSync(HTML); pageGz = zlib.gzipSync(page, { level: 9 }); pageStamp = st.mtimeMs; } return true; }
  catch (e) { return !!page; }
}
const server = http.createServer((req, res) => {
  const u = (req.url || '/').split('?')[0].toLowerCase();
  const cors = { 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-cache' };
  if (u === '/health') { res.writeHead(200, { ...cors, 'Content-Type': 'text/plain' }); res.end('ok ' + clients.size); return; }
  if (u === '/' || u === '/index.html' || u === '/crosswall.html' || u === '/polysiege.html') {
    if (!loadPage()) { res.writeHead(200, { ...cors, 'Content-Type': 'text/plain; charset=utf-8' }); res.end('POLYSIEGE server is running. Open your POLYSIEGE.html file and press GO ONLINE.'); return; }
    const gz = /gzip/.test(req.headers['accept-encoding'] || '');
    res.writeHead(200, { ...cors, 'Content-Type': 'text/html; charset=utf-8', ...(gz ? { 'Content-Encoding': 'gzip' } : {}) });
    res.end(gz ? pageGz : page); return;
  }
  res.writeHead(404, { ...cors, 'Content-Type': 'text/plain' }); res.end('Not found');
});

/* ------------------------------------------------ WebSocket */
function frame(payload, op) {
  const n = payload.length; let h;
  if (n < 126) h = Buffer.from([op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, payload]);
}
const textFrame = s => frame(Buffer.from(s, 'utf8'), 0x81);
function enq(c, f, droppable) {
  if (!c.open) return;
  if (droppable && c.sock.writableLength > 512 * 1024) return;   // slow connection: skip position updates rather than pile them up
  try { c.sock.write(f); } catch (e) {}
}
const send = (c, o) => enq(c, textFrame(JSON.stringify(o)), false);
function castFrame(m, f, except, droppable) { for (const p of m.players) if (p !== except) enq(p, f, droppable); }
const cast = (m, o) => castFrame(m, textFrame(JSON.stringify(o)), null, false);

server.on('upgrade', (req, sock) => {
  const u = (req.url || '').split('?')[0];
  const key = req.headers['sec-websocket-key'];
  if (u !== '/cw' || !key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket') { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { id: 'p' + (nextId++) + (100 + rnd(900)), name: 'Player', team: 'A', op: null, party: null, inMatch: false, admin: false, badge: null, lvl: 0, adminTries: 0, alive: false, inSite: false, ready: false, entry: 0, site: 0, sock, open: true };
  clients.add(c); log('player connected (' + clients.size + ' online)');
  let buf = Buffer.alloc(0), frag = [], fragLen = 0;
  const close = () => {
    if (!c.open) return; c.open = false; try { sock.destroy(); } catch (e) {}
    clients.delete(c); try { leaveParty(c); } catch (e) { log('leave error: ' + e.message); }
    log(c.name + ' disconnected (' + clients.size + ' online)');
  };
  sock.on('data', d => {
    buf = buf.length ? Buffer.concat([buf, d]) : d;
    while (buf.length >= 2) {
      const fin = (buf[0] & 0x80) !== 0, op = buf[0] & 15, masked = (buf[1] & 0x80) !== 0; let len = buf[1] & 127, o = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); o = 4; }
      else if (len === 127) { if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); o = 10; }
      if (len > (1 << 20)) { close(); return; }
      const need = o + (masked ? 4 : 0) + len; if (buf.length < need) return;
      let p = Buffer.from(buf.subarray(o + (masked ? 4 : 0), need));
      if (masked) { const mk = buf.subarray(o, o + 4); for (let i = 0; i < p.length; i++) p[i] ^= mk[i & 3]; }
      buf = buf.subarray(need);
      if (op === 8) { close(); return; }
      if (op === 9) { enq(c, frame(p, 0x8A), false); continue; }
      if (op === 10) continue;
      frag.push(p); fragLen += p.length; if (fragLen > (1 << 20)) { close(); return; }
      if (fin) { const str = Buffer.concat(frag).toString('utf8'); frag = []; fragLen = 0; try { onMsg(c, str); } catch (e) { log('bad message: ' + e.message); } }
    }
  });
  sock.on('close', close); sock.on('error', close); sock.on('end', close);
});

/* ------------------------------------------------ helpers */
const str = (m, k) => (m && typeof m[k] === 'string') ? m[k] : null;
const num = (m, k, def) => (m && typeof m[k] === 'number' && isFinite(m[k])) ? m[k] : def;
const bool = (m, k) => !!(m && m[k] === true);
function clean(s, max) { if (typeof s !== 'string') return ''; let r = ''; for (const ch of s) { const cc = ch.codePointAt(0); if (cc >= 32 && cc !== 127) r += ch; } r = r.trim(); return r.length > max ? r.slice(0, max) : r; }
function randCode() { const a = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let c; do { c = ''; for (let i = 0; i < 6; i++) c += a[rnd(a.length)]; } while (parties.has(c)); return c; }
/* relay a client's own message with the sender's id appended last, so it can't be faked */
function withId(s, id) { s = s.trimEnd(); const e = s.lastIndexOf('}'); if (e < 0) return null; return textFrame(s.slice(0, e) + ',"id":"' + id + '"}'); }

/* ------------------------------------------------ lobby */
function pushParty(p) {
  const list = p.members.map(x => ({ id: x.id, name: x.name, team: x.team, admin: !!x.admin, badge: x.badge || null, lvl: x.lvl || 0 }));
  const set = { rounds: p.rounds, prep: p.prep, action: p.action, secure: p.secure, swap: p.swap, ff: p.ff !== false, night: p.night || 'day', outage: p.outage !== false };
  for (const x of p.members) send(x, { t: 'party', you: x.id, host: p.host.id, members: list, code: p.code, public: p.public, settings: set, playing: !!p.match, waiting: !!(p.match && !x.inMatch) });
}
function join(c, code) {
  if (c.party && c.party.code === code) { pushParty(c.party); return; }
  let p = parties.get(code);

  if (p && p.members.length >= MAXTEAM * 2) { send(c, { t: 'full' }); return; }
  leaveParty(c);
  if (!p) { p = { code, host: null, members: [], public: true, ff: true, rounds: 5, prep: 45, action: 180, secure: 8, swap: 'round', night: 'day', outage: true, match: null }; parties.set(code, p); }
  const a = p.members.filter(x => x.team === 'A').length; c.team = a <= p.members.length - a ? 'A' : 'B';
  p.members.push(c); c.party = p; if (!p.host) p.host = c;
  log(c.name + ' joined lobby ' + code + ' (' + p.members.length + ' in lobby)');
  pushParty(p);
}
function leaveParty(c) {
  const p = c.party; if (!p) return;
  if (p.match && c.inMatch) matchDrop(p, c);
  p.members = p.members.filter(x => x !== c); c.party = null;
  if (!p.members.length) { parties.delete(p.code); return; }
  if (p.host === c) p.host = p.members[0];
  pushParty(p);
}

function onMsg(c, s) {
  let m; try { m = JSON.parse(s); } catch (e) { return; } if (!m || typeof m !== 'object') return;
  const p = c.party, mt = p ? p.match : null, live = !!(mt && c.inMatch && (mt.state === 'prep' || mt.state === 'action'));
  switch (str(m, 't')) {
    case 'party': {
      const nm = clean(str(m, 'name'), 16); c.name = nm.length ? nm : 'Player';
      const code = clean(str(m, 'code'), 8).toUpperCase().replace(/[^A-Z0-9]/g, '');
      join(c, code.length >= 3 ? code : randCode()); break; }
    case 'list': {
      const list = []; for (const x of parties.values()) if (x.public && x.host) list.push({ code: x.code, host: x.host.name, n: x.members.length, max: MAXTEAM * 2, playing: !!x.match, rounds: x.rounds, night: x.night || 'day' });
      list.sort((a, b) => (a.playing - b.playing) || (b.n - a.n));
      let admins = 0; for (const x of clients) if (x.admin) admins++;
      send(c, { t: 'list', parties: list.slice(0, 60), online: clients.size, lobbies: parties.size, admins }); break; }
    case 'name': { const nm = clean(str(m, 'name'), 16); if (nm.length) { c.name = nm; if (p) pushParty(p); } break; }
    case 'create': join(c, randCode()); break;
    case 'admin': {   // at most 8 tries per connection
      if ((c.adminTries = c.adminTries + 1) > 8) break; const code = clean(str(m, 'code'), 40);
      const ok = !!code && crypto.createHash('sha256').update(code).digest('hex') === ADMIN_HASH; if (ok) { c.admin = true; log(c.name + ' is an admin'); }
      send(c, { t: 'admin', ok }); if (p) pushParty(p); break; }
    case 'badge': { const b = clean(str(m, 'k'), 10).replace(/[^a-z]/g, ''); c.badge = BADGE_OK.includes(b) ? b : null; c.lvl = Math.max(0, Math.min(999, Math.trunc(num(m, 'lvl', c.lvl || 0)))); if (p) pushParty(p); if (mt) pushReady(mt); break; }
    case 'pick': {   // live site vote / entry choice during the intermission, shown to teammates
      if (!mt || !c.inMatch || mt.state !== 'inter' || c.ready) break; const pk = (m.pick && typeof m.pick === 'object') ? m.pick : {};
      c.entry = Math.max(0, Math.min(2, Math.trunc(num(pk, 'entry', 0)))); c.site = Math.max(0, Math.min(3, Math.trunc(num(pk, 'site', 0)))); pushReady(mt); break; }
    case 'chat': {   // lobby and match chat, at most about two messages a second per player
      if (!p) break; const now = Date.now(); if (now - (c.chatT || 0) < 450) break; c.chatT = now;
      const text = clean(str(m, 'text'), 120); if (!text) break;
      for (const x of p.members) send(x, { t: 'chat', id: c.id, name: c.name, team: c.team, text }); break; }
    case 'team': {
      if (!p || mt) break; let tg = c; const id = str(m, 'id');
      if (id && id !== c.id) { if (p.host !== c) break; tg = p.members.find(x => x.id === id); if (!tg) break; }
      const nt = tg.team === 'A' ? 'B' : 'A'; if (p.members.filter(x => x.team === nt).length >= MAXTEAM) break; tg.team = nt; pushParty(p); break; }
    case 'kick': {
      if (!p || p.host !== c) break; const tg = p.members.find(x => x.id === str(m, 'id')); if (!tg || tg === c) break;
      send(tg, { t: 'kicked' }); leaveParty(tg); join(tg, randCode()); break; }
    case 'settings': {
      if (!p || p.host !== c || mt) break; const so = m.s; if (!so || typeof so !== 'object') break;
      let v = num(so, 'rounds', -1); if (ROUNDS.includes(v)) p.rounds = v;
      v = num(so, 'prep', -1); if (PREP.includes(v)) p.prep = v;
      v = num(so, 'action', -1); if (ACTION.includes(v)) p.action = v;
      v = num(so, 'secure', -1); if (SECURE.includes(v)) p.secure = v;
      const sw = str(so, 'swap'); if (sw === 'round' || sw === 'half') p.swap = sw;
      if (typeof so.ff === 'boolean') p.ff = so.ff;
      const nt = str(so, 'night'); if (nt === 'day' || nt === 'night' || nt === 'rand') p.night = nt;
      if (typeof so.outage === 'boolean') p.outage = so.outage;
      pushParty(p); break; }
    case 'public': if (p && p.host === c) { p.public = bool(m, 'v'); pushParty(p); } break;
    case 'start':
      if (p && p.host === c && !mt && p.members.some(x => x.team === 'A') && p.members.some(x => x.team === 'B')) startMatch(p); break;
    case 'ready': {
      if (!mt || !c.inMatch || mt.state !== 'inter') break; const pk = (m.pick && typeof m.pick === 'object') ? m.pick : {};
      c.entry = Math.max(0, Math.min(2, Math.trunc(num(pk, 'entry', 0)))); c.site = Math.max(0, Math.min(3, Math.trunc(num(pk, 'site', 0))));
      const op = clean(str(pk, 'op'), 20).replace(/[^A-Za-z0-9]/g, ''); c.op = op.length ? op : null; c.ready = true; pushReady(mt);
      if (mt.players.every(x => x.ready)) startRound(p); break; }
    case 'st': {   // keep only the latest position; the bundler below sends it out every 0.1 s
      if (!mt || !c.inMatch || mt.state === 'inter') break; delete m.t; m.id = c.id; c.st = JSON.stringify(m); break; }
    case 'shot': case 'w': {
      if (!mt || !c.inMatch || mt.state === 'inter') break; const f = withId(s, c.id); if (f) castFrame(mt, f, c, str(m, 't') === 'st'); break; }
    case 'hit': {
      if (!live || !c.alive) break; const tg = mt.players.find(x => x.id === str(m, 'to')); if (!tg || !tg.alive || tg === c || (tg.team === c.team && p.ff === false)) break;
      send(tg, { t: 'hit', id: c.id, dmg: Math.max(0, Math.min(300, Math.round(num(m, 'dmg', 0)))), head: bool(m, 'head') }); break; }
    case 'dead': {
      if (!live || !c.alive) break; c.alive = false; c.inSite = false;
      cast(mt, { t: 'dead', id: c.id, head: bool(m, 'head'), dir: Array.isArray(m.dir) ? m.dir.slice(0, 3) : null, by: str(m, 'by') }); break; }
    case 'insite': if (live && c.alive) c.inSite = bool(m, 'v'); break;
    case 'plant': {   // an attacker finished planting the defuser (7 s of typing on their side)
      if (!live || !c.alive || mt.state !== 'action' || side(mt, c) !== 'atk' || mt.plant) break;
      const pp = Array.isArray(m.p) ? m.p.slice(0, 3).map(v => Number.isFinite(+v) ? +v : 0) : [0, 0, 0];
      mt.plant = { p: pp, left: DFZ_RUN, by: c.id, t: 0 }; cast(mt, { t: 'planted', id: c.id, p: pp, left: DFZ_RUN });
      log('lobby ' + p.code + ': defuser planted by ' + c.name); break; }
    case 'disable': {   // a defender finished disabling it
      if (!live || !c.alive || mt.state !== 'action' || !mt.plant || side(mt, c) !== 'def') break;
      endRound(p, 'def', 'Defuser disabled by ' + c.name + '.'); break; }
    case 'leave': if (mt && c.inMatch) matchDrop(p, c); break;
  }
}

/* ------------------------------------------------ match */
function sideOf(m, team, round) { const aAtk = m.swap === 'half' ? round <= Math.max(1, Math.floor(m.rounds / 2)) : round % 2 === 1; return (team === 'A') === aAtk ? 'atk' : 'def'; }
const side = (m, c) => sideOf(m, c.team, m.round);
function startMatch(p) {
  const m = { round: 0, scoreA: 0, scoreB: 0, rounds: p.rounds, prep: p.prep, action: p.action, secure: p.secure, swap: p.swap, need: Math.floor(p.rounds / 2) + 1,
    state: null, endWinner: null, left: 0, secureT: 0, wait: 0, secT: 0, overtime: false, players: [] };
  for (const x of p.members) { x.inMatch = true; m.players.push(x); }
  m.night = p.night === 'night' || (p.night === 'rand' && rnd(2) === 0); m.outage = p.outage !== false;   // night is decided once per match
  p.match = m; log('match started in lobby ' + p.code + ' with ' + m.players.length + ' players');
  nextInter(p);
}
function pushReady(m) {
  for (const x of m.players) send(x, { t: 'readyState', list: m.players.filter(y => y.team === x.team).map(y => ({ id: y.id, name: y.name, ready: !!y.ready, op: y.ready ? y.op : null, badge: y.badge || null, admin: !!y.admin, lvl: y.lvl || 0, site: y.site, entry: y.entry })) });
}
function nextInter(p) {
  const m = p.match; m.round++; m.state = 'inter'; m.wait = INTER + 1.5;
  for (const x of p.members) if (!x.inMatch) { x.inMatch = true; x.alive = false; m.players.push(x); log(x.name + ' joins the match in progress'); }   // people who joined mid-match come in now
  const sd = {}, names = {}, teams = {};
  for (const x of m.players) { sd[x.id] = side(m, x); names[x.id] = x.name; teams[x.id] = x.team; x.ready = false; x.alive = false; x.inSite = false; x.st = null; x.entry = 0; x.site = 0; x.op = null; }
  cast(m, { t: 'inter', side: sd, names, teams, score: { A: m.scoreA, B: m.scoreB }, round: m.round, rounds: m.rounds, t2: INTER });
  pushReady(m); pushParty(p);
}
function startRound(p) {
  const m = p.match, votes = [0, 0, 0, 0]; let any = false;
  for (const x of m.players) if (side(m, x) === 'def') { votes[x.site]++; any = true; }   // every defender's vote counts, ready or not
  let site = 0; if (any) { for (let i = 1; i < 4; i++) if (votes[i] > votes[site]) site = i; } else site = rnd(4);
  const sd = {}, entries = {}, picks = {};
  for (const x of m.players) { sd[x.id] = side(m, x); if (side(m, x) === 'atk') entries[x.id] = x.entry; if (x.op) picks[x.id] = { op: x.op }; x.alive = true; x.inSite = false; }
  m.state = 'prep'; m.left = m.prep; m.secureT = 0; m.overtime = false; m.plant = null;
  const pw = m.outage && rnd(100) < 15 ? 25 + rnd(Math.max(10, m.action - 85)) : 0;   // rare power outage, seconds into the action phase
  cast(m, { t: 'round', side: sd, site, entries, picks, prep: m.prep, action: m.action, secure: m.secure, night: m.night ? 1 : 0, pw });
  log('lobby ' + p.code + ': round ' + m.round + ' started');
}
function checkElim(p) {
  const m = p.match, atk = m.players.filter(x => x.alive && side(m, x) === 'atk').length, def = m.players.filter(x => x.alive && side(m, x) === 'def').length;
  if (!atk && !m.plant) { endRound(p, 'def', 'All attackers eliminated.'); return true; }   // a running defuser keeps the round going
  if (!def) { endRound(p, 'atk', 'All defenders eliminated.'); return true; }
  return false;
}
function endRound(p, winSide, why) {
  const m = p.match, wt = sideOf(m, 'A', m.round) === winSide ? 'A' : 'B';
  if (wt === 'A') m.scoreA++; else m.scoreB++;
  m.state = 'between'; m.wait = 6;
  cast(m, { t: 'roundEnd', winnerTeam: wt, score: { A: m.scoreA, B: m.scoreB }, why, round: m.round });
  log('lobby ' + p.code + ': round ' + m.round + ' to team ' + wt + ' (' + m.scoreA + '-' + m.scoreB + ')');
  m.endWinner = (m.scoreA >= m.need || m.scoreB >= m.need) ? wt : null; if (m.endWinner) m.wait = 4.5;
}
function endMatch(p, winner, why) {
  const m = p.match; cast(m, { t: 'matchEnd', winnerTeam: winner, why });
  for (const x of m.players) { x.inMatch = false; x.alive = false; x.st = null; }
  p.match = null; log('lobby ' + p.code + ': match over. ' + why); pushParty(p);
}
function matchDrop(p, c) {
  const m = p.match; c.inMatch = false; c.alive = false; c.inSite = false; m.players = m.players.filter(x => x !== c);
  cast(m, { t: 'left', id: c.id, name: c.name });
  const a = m.players.some(x => x.team === 'A'), b = m.players.some(x => x.team === 'B');
  if (!a || !b) { endMatch(p, a ? 'A' : b ? 'B' : null, 'The other team left the match.'); return; }
  if (m.state === 'inter' && m.players.every(x => x.ready)) startRound(p);
}

const DFZ_RUN = 45;
let last = Date.now(), pingT = 0;
/* position bundler: one message per player per 0.1 s holding everyone else's latest position */
setInterval(() => {
  for (const p of parties.values()) {
    const mt = p.match; if (!mt || mt.state === 'inter') continue;
    const fresh = mt.players.filter(x => x.st); if (!fresh.length) continue;
    for (const r of mt.players) { const a = fresh.filter(x => x !== r).map(x => x.st); if (a.length) enq(r, textFrame('{"t":"sts","a":[' + a.join(',') + ']}'), true); }
    for (const x of fresh) x.st = null;
  }
}, 100);

setInterval(() => {
  const now = Date.now(), dt = (now - last) / 1000; last = now;
  try {
    if ((pingT += dt) > 20) { pingT = 0; const f = frame(Buffer.alloc(0), 0x89); for (const c of clients) enq(c, f, true); }
    for (const p of [...parties.values()]) {
      const m = p.match; if (!m) continue;
      if (m.state === 'inter') { if ((m.wait -= dt) <= 0) startRound(p); }
      else if (m.state === 'between') { if ((m.wait -= dt) <= 0) { if (m.endWinner) endMatch(p, m.endWinner, 'Team ' + m.endWinner + ' wins ' + Math.max(m.scoreA, m.scoreB) + ' - ' + Math.min(m.scoreA, m.scoreB) + '.'); else nextInter(p); } }
      else if (m.state === 'prep') { if (checkElim(p)) continue; if ((m.left -= dt) <= 0) { m.state = 'action'; m.left = m.action; cast(m, { t: 'phase', phase: 'action', left: m.action }); } }
      else if (m.state === 'action') {
        if (checkElim(p)) continue;
        /* defuser: once planted it runs DFZ_RUN seconds; it finishing wins for the attackers, a defender disabling it ('disable') wins for the defenders */
        if (m.plant) { m.plant.left -= dt; if ((m.plant.t += dt) >= 1) { m.plant.t = 0; cast(m, { t: 'dfz', left: Math.max(0, Math.round(m.plant.left * 10) / 10) }); }
          if (m.plant.left <= 0) { endRound(p, 'atk', 'The defuser finished its job.'); continue; } }
        if ((m.left -= dt) <= 0) { m.left = 0; if (!m.plant) { endRound(p, 'def', 'Time ran out.'); continue; } }
      }
    }
  } catch (e) { log('tick error: ' + e.message); }
}, 100);

server.listen(PORT, () => log('POLYSIEGE server listening on port ' + PORT));
