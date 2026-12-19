// Online play for the website version: friends join from a link, no account needed.
// Browsers talk directly (WebRTC; the free PeerJS service introduces them). If that path is blocked, relay.js carries the same data.
// Each player keeps publishing one "latest state" object, so lost messages heal on their own.
import { openRelay } from './relay.js';
const PEERJS = 'https://cdn.jsdelivr.net/npm/peerjs@1.5.4/dist/peerjs.min.js', PREFIX = 'roommate-party-';
const STUN = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] }]; // helps laptops find a direct path to each other
export const uid = () => Array.from(crypto.getRandomValues(new Uint8Array(6)), b => 'abcdefghjkmnpqrstuvwxyz23456789'[b % 31]).join('');
export const newCode = () => uid();
export const params = new URLSearchParams(location.search);

// cb: { state(id, obj), leave(id), lost(message) }
export async function connect(code, host, me, cb) {
  const k = 'peer', seen = new Map(); // id -> last time heard
  const got = s => { if (!s || typeof s !== 'object' || s.v !== 1 || typeof s.id !== 'string' || s.id.length > 12 || s.id === me) return; seen.set(s.id, performance.now()); cb.state(s.id, s); };
  const gone = id => { onGone?.(id); if (seen.delete(id)) cb.leave(id); };
  const sweep = setInterval(() => { const t = performance.now(); for (const [id, at] of [...seen]) if (t - at > 9000) gone(id); }, 1000);
  let send, close, onGone = null, how = () => k;

  {
    const conns = new Map(), route = new Map(), heard = []; // conns: direct lines (host: line -> player id). route: player id -> the line or relay they use
    let peer = null, relay = null, line = -1, lastRelay = 0, done = false; // line: the relay server a guest settled on
    const isOpen = c => c.open && (c.dataChannel?.bufferedAmount || 0) < 60000;
    const busy = i => performance.now() - (heard[i] || -1e9) < 12000; // is anybody using this relay server?
    const left = new Map(), paced = new Map(); // left: who just went, so a late echo does not bring them back
    const spread = (s, from) => { for (const c of conns.keys()) if (c !== from && isOpen(c)) c.send(s); const t = performance.now(); if (!relay || (!s.bye && t - (paced.get(s.id) || 0) < 70)) return; paced.set(s.id, t); for (let i = 0; i < relay.count; i++) if (i !== from && busy(i)) relay.send(i, s); };
    const part = id => { if (!route.has(id)) return; const from = route.get(id); route.delete(id); gone(id); spread({ bye: id }, from); };
    const hostTake = (s, from) => { // host: accept each player on one line only, then pass it to everyone on the others
      if (!s || typeof s !== 'object') return; const id = s.bye || s.id; if (typeof id !== 'string' || id === me || s.h) return;
      if (s.bye) { if (route.get(id) === from) part(id); return; }
      if (!route.has(id)) { if (route.size >= 7 || performance.now() - (left.get(id) ?? -1e9) < 3000) return; route.set(id, from); if (typeof from !== 'number') conns.set(from, id); }
      if (route.get(id) !== from) return; spread(s, from); got(s);
    };
    const direct = async () => {
      if (!window.Peer) await new Promise((ok, no) => { const s = document.createElement('script'); s.src = PEERJS; s.onload = ok; s.onerror = () => no(new Error('Could not load the connection library. Check your internet.')); document.head.append(s); });
      const opt = { config: { iceServers: STUN } }; peer = host ? new window.Peer(PREFIX + code, opt) : new window.Peer(opt);
      await new Promise((ok, no) => {
        const t = setTimeout(() => no(new Error('blocked')), host ? 12000 : 7000), yes = () => { clearTimeout(t); ok(); };
        peer.on('error', e => { clearTimeout(t); no(new Error(e.type === 'peer-unavailable' ? 'No room with that code. Ask the host to check it.' : e.type === 'unavailable-id' ? 'That code is taken. Try again.' : 'blocked')); });
        peer.on('disconnected', () => { try { if (!peer.destroyed) peer.reconnect(); } catch (e) {} });
        if (host) { peer.on('open', yes); peer.on('connection', c => { if (conns.size >= 7) { c.on('open', () => c.close()); return; } conns.set(c, null); c.on('data', s => hostTake(s, c)); c.on('close', () => { const id = conns.get(c); conns.delete(c); if (id) part(id); }); }); }
        else peer.on('open', () => { const c = peer.connect(PREFIX + code, { serialization: 'json', reliable: true }); conns.set(c, null); c.on('open', yes); c.on('data', s => { if (s?.bye) gone(s.bye); else got(s); }); c.on('close', () => done && cb.lost('The connection to the host was lost, or the host closed the room.')); });
      });
    };
    const dropPeer = () => { const p = peer; peer = null; conns.clear(); try { p?.destroy(); } catch (e) {} };
    const viaRelay = async () => { // guest: knock on every relay server until the host answers on one
      let found; const answer = new Promise(r => { found = r; });
      relay = await openRelay(code, (i, s) => { if (line < 0 && s?.h === 1) { line = i; found(true); } if (i !== line) return; if (s?.bye) { if (s.bye !== me) gone(s.bye); } else got(s); });
      const knock = setInterval(() => { for (let i = 0; i < relay.count; i++) relay.send(i, { hi: 1 }); }, 400);
      const ok = await Promise.race([answer, new Promise(r => setTimeout(() => r(false), 14000))]); clearInterval(knock); if (!ok) { relay.close(); relay = null; } return ok;
    };
    try {
      if (host) {
        const back = openRelay(code, (i, s) => { if (!s || typeof s !== 'object') return; if (s.hi) heard[i] = performance.now(); else if (s.id !== me && (!route.has(s.id) || route.get(s.id) === i)) { if (!s.bye) heard[i] = performance.now(); hostTake(s, i); } }).then(r => { relay = r; }).catch(() => {});
        try { await direct(); } catch (e) { if (e.message !== 'blocked') throw e; await back; for (let i = 0; i < 16 && !(relay?.up(0) || relay?.up(1)); i++) await new Promise(r => setTimeout(r, 500)); if (!(relay?.up(0) || relay?.up(1))) throw new Error('Could not go online. Check your internet connection.'); }
      } else {
        let why = 'blocked'; try { if (params.has('relay')) throw new Error('blocked'); await direct(); why = ''; } catch (e) { why = e.message; }
        if (why) { dropPeer(); cb.status?.('Direct connection blocked. Trying the backup route…'); if (!await viaRelay()) throw new Error(why === 'blocked' ? 'Could not reach that room. Make sure the host still has the game open, then both refresh the page and try a new room.' : why); }
      }
    } catch (e) { clearInterval(sweep); dropPeer(); relay?.close(); throw e; }
    done = true;
    const slowly = () => { const t = performance.now(); if (t - lastRelay < 70) return false; lastRelay = t; return true; }; // the relay is a free shared service: about 13 messages a second
    send = s => { for (const c of conns.keys()) if (isOpen(c)) c.send(s); if (relay && slowly()) { if (host) { for (let i = 0; i < relay.count; i++) if (busy(i)) relay.send(i, s); } else relay.send(line, s); } };
    close = () => { done = false; const r = relay; relay = null; if (r) { for (let i = 0; i < r.count; i++) if (host ? busy(i) : i === line) r.send(i, { bye: me }); setTimeout(() => r.close(), 400); } dropPeer(); };
    onGone = id => { route.delete(id); paced.delete(id); left.set(id, performance.now()); }; how = () => line >= 0 ? 'relay' : 'direct';
  }
  return { kind: k, how, code, send, close() { clearInterval(sweep); close(); } };
}

// The same calls as the room on claude.ai (peers, presence, onPeers, leave), so the game does not care which one it has.
export async function webRoom(code, host, onStatus) {
  const me = uid(), all = new Map(), fail = new Set(); let mine = {}, q = 0, burst = 0, beat = 0, hostId = host ? me : '', over = false, list = null;
  const set = (id, presence) => { all.set(id, Object.freeze({ peer: id, sameTab: id === me, kind: 'viewer', presence: Object.freeze(presence) })); list = null; };
  set(me, {}); const last = new Map();
  const end = () => { if (over) return; over = true; fail.forEach(f => f()); };
  const link = await connect(code, host, me, {
    state(id, s) { if (!(s.q > (last.get(id) ?? -1)) || !s.p || typeof s.p !== 'object') return; last.set(id, s.q); if (s.h === 1 && !host) hostId ||= id; set(id, s.p); },
    leave(id) { all.delete(id); last.delete(id); list = null; }, lost: end, status: onStatus,
  });
  const timer = setInterval(() => { if (burst > 0 || ++beat >= 10) { if (burst > 0) burst--; beat = 0; link.send({ v: 1, id: me, h: host ? 1 : 0, q: ++q, p: mine }); } }, 45);
  return {
    name: code, how: link.how, hostId: () => hostId, peers: () => list ||= Object.freeze([...all.values()]),
    async presence(p) { mine = { ...mine, ...p }; set(me, mine); burst = 4; },
    onPeers(f, onError) { if (onError) fail.add(onError); return () => fail.delete(onError); },
    async leave() { over = true; clearInterval(timer); link.close(); },
  };
}
