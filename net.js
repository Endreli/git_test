// Kobler mobilene sammen uten konto: krypterte meldinger over åpne MQTT-releer.
// Romkoden ligger etter # i lenken og sendes aldri til releet. Emnet er en hash av koden, innholdet er AES-GCM.
(() => {
  const BROKERS = window.__brokers || ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  const LS = { get: (k) => { try { return localStorage.getItem(k); } catch (e) { return null; } }, set: (k, v) => { try { localStorage.setItem(k, v); } catch (e) { /* ignorer */ } } };
  const HOST = 'hytte-host-code', LAST = 'hytte-last-code', ROLE = 'hytte-role-v1';
  const rnd = (n) => [...crypto.getRandomValues(new Uint8Array(n))].map((b) => 'abcdefghjkmnpqrstuvwxyz23456789'[b % 31]).join('');
  let code = (location.hash || '').slice(1).toLowerCase().replace(/[^a-z0-9]/g, '');
  if (code.length < 12) code = LS.get(HOST) || rnd(14);
  const known = LS.get(HOST) === code;
  if (!known && location.hash.length < 12) LS.set(HOST, code);
  const isHost = LS.get(HOST) === code;
  if (isHost) LS.set(ROLE, 'null');
  else if (LS.get(LAST) !== code || !/"player"/.test(LS.get(ROLE) || '')) LS.set(ROLE, JSON.stringify({ role: 'player', pid: null }));
  LS.set(LAST, code);
  history.replaceState(null, '', '#' + code);
  addEventListener('hashchange', () => location.reload());
  window.__standalone = true;
  window.__shareUrl = location.origin + location.pathname + '#' + code;

  const me = rnd(10), docs = new Map(), mine = new Map(), docL = new Map(), peers = new Map();
  let queries = [], peerL = [], myPresence = {}, clients = [], key, topic, lastPeers = '';
  const freeze = (d) => JSON.parse(JSON.stringify(d));
  const coll = (p) => p.split('/').slice(0, -1).join('/');
  const meta = { fromCache: false, hasPendingWrites: false };
  const snap = (p) => { const d = docs.get(p); return { id: p.split('/').pop(), exists: !!d, data: () => (d ? freeze(d.d) : undefined), metadata: meta }; };
  const run = (q) => ({ docs: [...docs.keys()].filter((p) => coll(p) === q.c && q.f.every(([f, v]) => docs.get(p).d[f] === v)).map(snap), metadata: meta });
  const apply = (p, v, d) => {
    const cur = docs.get(p);
    if (cur && cur.v >= v) return;
    docs.set(p, { v, d });
    (docL.get(p) || []).forEach((cb) => cb(snap(p)));
    queries.forEach((q) => { if (q.c === coll(p)) q.cb(run(q)); });
  };
  const tellPeers = () => {
    const now = Date.now();
    for (const [id, x] of peers) if (now - x.at > 13000) peers.delete(id);
    const list = [{ peer: me, sameTab: true, isMe: true, presence: myPresence }, ...[...peers].map(([id, x]) => ({ peer: id, sameTab: false, isMe: false, presence: x.p }))];
    const sig = JSON.stringify(list);
    if (sig !== lastPeers) { lastPeers = sig; peerL.forEach((cb) => cb({ peers: list })); }
  };

  const enc = new TextEncoder(), dec = new TextDecoder();
  const hash = async (s) => new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(s)));
  const send = async (m) => {
    const up = clients.filter((c) => c.connected);
    if (!key || !up.length) return false;
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const ct = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, enc.encode(JSON.stringify({ from: me, ...m }))));
    const out = new Uint8Array(12 + ct.length); out.set(iv); out.set(ct, 12);
    up.forEach((c) => c.publish(topic, out, { qos: 0 }));
    return true;
  };
  const beat = () => send({ t: 'hi', p: myPresence, have: Object.fromEntries([...mine].slice(-6).map(([p]) => [p, docs.get(p).v])) });
  const sendDoc = (p) => send({ t: 'doc', path: p, v: docs.get(p).v, d: docs.get(p).d });
  const asked = new Map();
  const onMsg = async (raw) => {
    let m;
    try { const b = new Uint8Array(raw); m = JSON.parse(dec.decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: b.slice(0, 12) }, key, b.slice(12)))); } catch (e) { return; }
    if (!m || m.from === me) return;
    if (m.t === 'doc') apply(m.path, m.v, m.d);
    else if (m.t === 'want' && m.to === me) (m.paths || []).forEach((p) => { if (mine.has(p)) sendDoc(p); });
    else if (m.t === 'bye') { peers.delete(m.from); tellPeers(); }
    else if (m.t === 'hi') {
      const fresh = !peers.has(m.from);
      peers.set(m.from, { at: Date.now(), p: m.p || {} });
      tellPeers();
      if (fresh) beat();
      // Mangler vi noe den andre har skrevet? Be om det på nytt.
      const need = Object.entries(m.have || {}).filter(([p, v]) => (docs.get(p) || { v: 0 }).v < v && Date.now() - (asked.get(p + v) || 0) > 900).map(([p, v]) => { asked.set(p + v, Date.now()); return p; });
      if (need.length) send({ t: 'want', to: m.from, paths: need });
    }
  };

  const docRef = (p) => ({
    get: async () => snap(p),
    set: async (d) => {
      const v = Math.max(Date.now(), ((docs.get(p) || {}).v || 0) + 1);
      apply(p, v, freeze(d));
      if (p === 'hytte/state') return; // hele lagringen blir på mobilen som styrer
      mine.delete(p); mine.set(p, 1);
      await sendDoc(p); beat();
    },
    onSnapshot: (cb) => { if (!docL.has(p)) docL.set(p, []); docL.get(p).push(cb); if (docs.has(p)) setTimeout(() => cb(snap(p)), 0); else setTimeout(() => { if (!docs.has(p)) cb(snap(p)); }, 2500); return () => docL.set(p, docL.get(p).filter((x) => x !== cb)); },
  });
  const query = (c, f) => ({ where: (a, op, v) => query(c, [...f, [a, v]]), onSnapshot: (cb) => { const q = { c, f, cb }; queries.push(q); setTimeout(() => cb(run(q)), 0); return () => { queries = queries.filter((x) => x !== q); }; } });
  const caps = {
    db: { doc: docRef, collection: (c) => ({ ...query(c, []), doc: (id) => docRef(c + '/' + id) }) },
    room: { presence: async (x) => { myPresence = { ...myPresence, ...x }; tellPeers(); beat(); }, onPeers: (cb) => { peerL.push(cb); lastPeers = ''; setTimeout(tellPeers, 0); return () => { peerL = peerL.filter((x) => x !== cb); }; } },
    user: { can: async () => true },
  };

  const ready = (async () => {
    key = await crypto.subtle.importKey('raw', await hash('nokkel:' + code), 'AES-GCM', false, ['encrypt', 'decrypt']);
    topic = 'hytte-cup/' + [...(await hash('emne:' + code))].slice(0, 12).map((b) => b.toString(16).padStart(2, '0')).join('');
    clients = BROKERS.map((url) => {
      const c = mqtt.connect(url, { clientId: 'hc_' + rnd(16), keepalive: 20, reconnectPeriod: 2500, connectTimeout: 8000, clean: true, resubscribe: false });
      c.on('connect', () => c.subscribe(topic, { qos: 0 }, () => { beat(); [...mine.keys()].slice(-6).forEach(sendDoc); }));
      c.on('message', (t, raw) => onMsg(raw));
      c.on('error', () => {});
      return c;
    });
  })();
  window.claude = { use: async (n) => { await ready; return caps[n] || null; } };

  setInterval(() => { beat(); tellPeers(); }, 3000);
  const wake = () => { if (document.visibilityState === 'visible') { clients.forEach((c) => { if (!c.connected) c.reconnect(); }); beat(); } };
  document.addEventListener('visibilitychange', wake); addEventListener('online', wake);
  addEventListener('pagehide', () => { send({ t: 'bye' }); });
  let bad = Date.now();
  setInterval(() => {
    if (clients.some((c) => c.connected)) bad = Date.now();
    let bar = document.getElementById('net-bar');
    const show = Date.now() - bad > 6000;
    if (show && !bar) { bar = document.createElement('div'); bar.id = 'net-bar'; bar.setAttribute('role', 'status'); bar.textContent = 'Ingen kontakt med de andre mobilene. Prøver igjen …'; document.body.appendChild(bar); }
    if (!show && bar) bar.remove();
  }, 1000);
})();
