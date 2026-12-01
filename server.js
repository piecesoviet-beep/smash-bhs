// SUPER SMASH BHS server: serves the game page, runs the LAN lobby (grouped by Wi-Fi) and relays matches.
// Run it on one computer (npm start), then everyone on the same Wi-Fi opens one of the addresses it prints.
// If you host it online instead (e.g. Render), players are still grouped by their network, so only people
// on the same Wi-Fi / router see each other in the LAN lobby.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), zlib = require('zlib'), os = require('os');
const { WebSocketServer } = require('ws');
// The page is ~5 MB: read it once, hash it for ETag (returning players get a tiny 304), and pre-compress it in the background (gzip + brotli).
const PAGE = path.join(__dirname, 'public', 'index.html'); let page = null;
try { const raw = fs.readFileSync(PAGE); page = { raw, etag: '"' + crypto.createHash('md5').update(raw).digest('hex') + '"', gz: null, br: null };
  zlib.gzip(raw, { level: 9 }, (e, b) => { if (!e) page.gz = b; });
  zlib.brotliCompress(raw, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 6, [zlib.constants.BROTLI_PARAM_SIZE_HINT]: raw.length } }, (e, b) => { if (!e) page.br = b; }); } catch (e) {}
const srv = http.createServer((q, r) => {
  if (q.url === '/health') return r.end('ok');
  if (!page) { r.statusCode = 404; return r.end('Put SuperSmashBHS.html in server/public/index.html'); }
  const h = { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', etag: page.etag, vary: 'accept-encoding' };
  if (q.headers['if-none-match'] === page.etag) { r.writeHead(304, h); return r.end(); }
  const ae = String(q.headers['accept-encoding'] || ''); let body = page.raw;
  if (page.br && /\bbr\b/.test(ae)) { body = page.br; h['content-encoding'] = 'br'; } else if (page.gz && /\bgzip\b/.test(ae)) { body = page.gz; h['content-encoding'] = 'gzip'; }
  h['content-length'] = body.length; r.writeHead(200, h); r.end(q.method === 'HEAD' ? undefined : body);
});
srv.on('connection', sk => sk.setNoDelay(true));   // no Nagle: small input/snapshot packets go out immediately
const wss = new WebSocketServer({ server: srv, perMessageDeflate: false, maxPayload: 65536 });

/* ---- which "Wi-Fi" is this player on? ----
   Devices on one Wi-Fi share a router, so they either reach this server from private addresses (server on your own LAN: everyone is "local")
   or from the same public address (server hosted online: group by that address; IPv6 by its /64 prefix). */
const PRIV4 = /^(10\.|127\.|192\.168\.|169\.254\.|172\.(1[6-9]|2\d|3[01])\.)/;
function v6prefix(ip) { const [h, t = ''] = ip.split('::'), a = h ? h.split(':') : [], b = t ? t.split(':') : []; const full = ip.includes('::') ? [...a, ...Array(Math.max(0, 8 - a.length - b.length)).fill('0'), ...b] : a; return full.slice(0, 4).map(x => x.padStart(4, '0')).join(':'); }
function netOf(req) {
  let ip = String(req.headers['x-forwarded-for'] || '').split(',')[0].trim() || (req.socket && req.socket.remoteAddress) || '';
  ip = ip.replace(/%.*$/, '').replace(/^::ffff:/i, '').toLowerCase();
  if (!ip || ip === '::1' || ip === '::' || PRIV4.test(ip) || /^f[cd]/.test(ip) || /^fe80/.test(ip)) return 'local';
  return ip.includes(':') ? 'v6:' + v6prefix(ip) : ip;
}
const cleanName = n => String(n == null ? '' : n).replace(/[^A-Za-z0-9_ \-]/g, '').replace(/ {2,}/g, ' ').trim().slice(0, 16);   // custom names: letters, numbers, _ - and spaces

const on = new Map(), matches = new Map(), invs = new Map(); let mid = 1;   // on: key -> {ws, n, g, status, match}; key = group|name
const key = (g, n) => g + '|' + String(n || '').trim().toLowerCase();
const tx = (w, o) => { if (w && w.readyState === 1) w.send(JSON.stringify(o)); };
const to = (k, o) => { const c = on.get(k); if (c) tx(c.ws, o); };
const bcast = g => { const l = [...on.values()].filter(c => c.g === g).map(c => ({ n: c.n, s: c.match ? 'match' : c.status })); on.forEach(c => { if (c.g === g) tx(c.ws, { t: 'players', l }); }); };
function endFor(k) {   // leave current match; the opponent is told
  const c = on.get(k); if (!c || !c.match) return; const m = matches.get(c.match); c.match = null; if (!m) return;
  matches.delete(m.id); const o = m.a === k ? m.b : m.a, oc = on.get(o); if (oc && oc.match === m.id) oc.match = null;
  to(o, { t: 'opp_left' }); bcast(c.g);
}
wss.on('connection', (ws, req) => {
  let me = null; const g = netOf(req); ws.alive = true;
  ws.on('error', () => {}); ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    ws.alive = true;
    // FAST PATH: in-match relay ({"t":"rel",...} ~120 msgs/s) is forwarded as-is: no JSON.parse / re-stringify, which keeps small instances from stalling
    if (me && raw.length > 10 && raw.length < 8192 && raw.toString('latin1', 0, 10) === '{"t":"rel"') {
      const c0 = on.get(me); if (!c0 || c0.ws !== ws) return; const mt0 = matches.get(c0.match);
      if (mt0) { const oc = on.get(mt0.a === me ? mt0.b : mt0.a); if (oc && oc.ws.readyState === 1) oc.ws.send(raw, { binary: false }); }
      return;
    }
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'lan') {   // join the LAN lobby with any custom name (no account)
      if (me) return;
      const base = cleanName(m.name);
      if (!base) return tx(ws, { t: 'lan', ok: 0, err: 'Pick a name: letters, numbers and spaces (1-16)' });
      if ([...on.values()].filter(c => c.g === g).length >= 32) return tx(ws, { t: 'lan', ok: 0, err: 'This Wi-Fi lobby is full' });
      let n = base, i = 2; while (on.has(key(g, n)) && i < 100) n = base.slice(0, 14) + i++;
      if (on.has(key(g, n))) return tx(ws, { t: 'lan', ok: 0, err: 'That name is taken, try another' });
      me = key(g, n); on.set(me, { ws, n, g, status: 'menu', match: null });
      tx(ws, { t: 'lan', ok: 1, n }); bcast(g); return;
    }
    if (!me) return; const c = on.get(me); if (!c || c.ws !== ws) return;
    if (m.t === 'status') { if (m.s === 'menu' || m.s === 'bot') { c.status = m.s; bcast(g); } }
    else if (m.t === 'invite') {   // always delivered, even if the target is mid-match or fighting a bot
      const t = key(g, m.to); if (t === me || !on.has(t)) return tx(ws, { t: 'err', msg: 'Player is offline' });
      const id = me + '>' + t; clearTimeout((invs.get(id) || {}).tm);
      invs.set(id, { tm: setTimeout(() => { invs.delete(id); to(t, { t: 'invite_gone', from: c.n }); }, 30000) });
      to(t, { t: 'invited', from: c.n });
    } else if (m.t === 'invite_reply') {
      const f = key(g, m.from), id = f + '>' + me, iv = invs.get(id); if (!iv || !on.has(f)) return;
      clearTimeout(iv.tm); invs.delete(id);
      if (!m.accept) return to(f, { t: 'declined', n: c.n });
      endFor(me); endFor(f); const mt = { id: mid++, a: f, b: me }; matches.set(mt.id, mt); c.match = on.get(f).match = mt.id;
      to(f, { t: 'match_start', id: mt.id, host: 1, opp: c.n }); to(me, { t: 'match_start', id: mt.id, host: 0, opp: on.get(f).n }); bcast(g);
    } else if (m.t === 'rel') {
      const mt = matches.get(c.match); if (mt) to(mt.a === me ? mt.b : mt.a, { t: 'rel', d: m.d });
    } else if (m.t === 'leave') endFor(me);
    // 'started' / 'result' / 'ping': nothing to record, LAN matches don't touch any leaderboard
  });
  ws.on('close', () => {
    if (!me || !on.get(me) || on.get(me).ws !== ws) return;
    const c = on.get(me); endFor(me); on.delete(me);
    for (const [id, iv] of invs) if (id.startsWith(me + '>')) { clearTimeout(iv.tm); invs.delete(id); to(id.split('>')[1], { t: 'invite_gone', from: c.n }); }
    bcast(g);
  });
});
// drop dead sockets (closed laptops, dropped wifi) so ghost players don't stay in the lobby, and keep idle connections warm through proxies
setInterval(() => wss.clients.forEach(w => { if (!w.alive) return w.terminate(); w.alive = false; try { w.ping(); } catch (e) {} }), 30000);
const PORT = process.env.PORT || 3000;
srv.listen(PORT, () => {
  console.log('SUPER SMASH BHS listening on port ' + PORT);
  const ips = []; for (const l of Object.values(os.networkInterfaces())) for (const i of l || []) if ((i.family === 'IPv4' || i.family === 4) && !i.internal) ips.push(i.address);
  if (ips.length) { console.log('LAN play: everyone on the same Wi-Fi opens one of these in their browser:'); ips.forEach(a => console.log('   http://' + a + ':' + PORT)); }
});
