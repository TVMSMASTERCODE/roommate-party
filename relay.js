// Backup route for laptops that cannot reach each other directly (strict Wi-Fi, campus networks).
// Messages pass through free public MQTT servers over normal secure web traffic. Those servers are open to anyone,
// so the room code picks a hashed topic and an encryption key: outsiders see only scrambled data.
const SERVERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
const enc = new TextEncoder(), dec = new TextDecoder();
const str = s => { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
function packet(type, ...parts) {
  let n = parts.reduce((a, p) => a + p.length, 0); const head = [type]; do { let b = n & 127; n >>= 7; if (n) b |= 128; head.push(b); } while (n);
  const all = [head, ...parts], out = new Uint8Array(all.reduce((a, p) => a + p.length, 0)); let o = 0; for (const p of all) { out.set(p, o); o += p.length; } return out;
}
async function secrets(code) {
  const base = await crypto.subtle.importKey('raw', enc.encode(code), 'PBKDF2', false, ['deriveBits', 'deriveKey']), how = salt => ({ name: 'PBKDF2', hash: 'SHA-256', iterations: 200000, salt: enc.encode(salt) });
  const bits = new Uint8Array(await crypto.subtle.deriveBits(how('roommate-party topic'), base, 128));
  return { topic: 'roommateparty/' + Array.from(bits, b => b.toString(16).padStart(2, '0')).join(''), key: await crypto.subtle.deriveKey(how('roommate-party key'), base, { name: 'AES-GCM', length: 256 }, false, ['encrypt', 'decrypt']) };
}
// onMessage(serverIndex, object). Returns { send(serverIndex, object), up(serverIndex), close() }.
export async function openRelay(code, onMessage) {
  const { topic, key } = await secrets(code), lines = []; let shut = false;
  const dial = i => {
    if (shut) return; const w = new WebSocket(SERVERS[i], 'mqtt'), L = lines[i] = { w, ready: false }; w.binaryType = 'arraybuffer'; let buf = new Uint8Array(0), ping;
    w.onopen = () => w.send(packet(0x10, str('MQTT'), [4, 2, 0, 30], str('rp' + Array.from(crypto.getRandomValues(new Uint8Array(8)), b => b.toString(16)).join(''))));
    w.onmessage = e => {
      const d = new Uint8Array(e.data), j = new Uint8Array(buf.length + d.length); j.set(buf); j.set(d, buf.length); buf = j; if (buf.length > 200000) return w.close();
      for (;;) {
        let n = 0, m = 0, p = 1, b; do { if (p >= buf.length) return; b = buf[p++]; n |= (b & 127) << m; m += 7; } while (b & 128 && m < 28);
        if (buf.length < p + n) return; const t = buf[0] >> 4, body = buf.slice(p, p + n); buf = buf.slice(p + n);
        if (t === 2) { if (body[1]) return w.close(); w.send(packet(0x82, [0, 1], str(topic), [0])); ping = setInterval(() => w.readyState === 1 && w.send(packet(0xC0)), 20000); }
        else if (t === 9) L.ready = true;
        else if (t === 3) { const skip = 2 + (body[0] << 8 | body[1]), data = body.slice(skip); if (data.length < 29 || data.length > 8000) continue; crypto.subtle.decrypt({ name: 'AES-GCM', iv: data.slice(0, 12) }, key, data.slice(12)).then(x => { if (!shut) onMessage(i, JSON.parse(dec.decode(x))); }).catch(() => {}); }
      }
    };
    w.onclose = () => { clearInterval(ping); L.ready = false; if (!shut) setTimeout(() => dial(i), 2000); }; w.onerror = () => {};
  };
  const send = async (i, o) => {
    const L = lines[i]; if (!L?.ready || L.w.readyState !== 1 || L.w.bufferedAmount > 60000) return;
    const iv = crypto.getRandomValues(new Uint8Array(12)), c = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, enc.encode(JSON.stringify(o)))); if (L.w.readyState === 1) L.w.send(packet(0x30, str(topic), iv, c));
  };
  SERVERS.forEach((_, i) => dial(i));
  return { count: SERVERS.length, send, up: i => !!lines[i]?.ready, close() { shut = true; for (const L of lines) try { L.w.close(); } catch (e) {} } };
}
