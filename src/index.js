// PepyDrift server: relay (una stanza = un Durable Object) + bacheca matchmaking.
// Protocollo relay identico a quello gia' usato dal gioco (reg/con/d/x/p).

const ID_RE = /^[A-Za-z0-9_-]{1,64}$/;
const MODE_RE = /^[A-Za-z0-9_-]{1,16}$/;
const LOBBY_TTL = 20000;      // una stanza in bacheca scade dopo 20s senza battito
const MAX_PEERS = 12;         // 8 piloti + margine
const MAX_MSG = 16384;        // byte massimi per messaggio
const IDLE_MS = 40000;        // socket muto da 40s = chiuso
const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET,POST,PUT,DELETE,OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type",
  "Access-Control-Max-Age": "86400",
};
const json = (o, status = 200) =>
  new Response(JSON.stringify(o), { status, headers: { "Content-Type": "application/json", "Cache-Control": "no-store", ...CORS } });

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });

    // Diagnosi: se un binding manca, risponde con un messaggio chiaro invece dell'errore 1101.
    const missing = ["ROOM", "BOARD", "LOBBY"].filter((k) => !env || !env[k]);
    if (url.pathname === "/health") return json({ ok: missing.length === 0, missing, social: !!(env && env.SOCIAL) });
    if (missing.length && url.pathname !== "/") {
      return json({ error: "binding-missing", missing, hint: "Workers > Settings > Bindings: ROOM->Room, BOARD->Board, LOBBY->Lobby" }, 503);
    }

    if (req.headers.get("Upgrade") === "websocket") {
      let room = url.searchParams.get("room") || "main";
      if (!ID_RE.test(room)) room = "main";
      return env.ROOM.get(env.ROOM.idFromName(room)).fetch(req);
    }
    const guard = async (f) => { try { return await f(); } catch (e) { return json({ error: "durable-object-failed", message: String((e && e.message) || e) }, 500); } };
    if (url.pathname.startsWith("/board")) {
      const h = new Headers(req.headers);
      const c = String((req.cf && req.cf.country) || "").toUpperCase();
      h.set("x-country", /^[A-Z]{2}$/.test(c) && c !== "T1" ? c : "XX"); // sovrascritto sempre: il client non puo' falsificarlo
      return guard(() => env.BOARD.get(env.BOARD.idFromName("main")).fetch(new Request(req, { headers: h })));
    }
    if (url.pathname.startsWith("/db/")) {
      if (!env.SOCIAL) return json({ error: "binding-missing", missing: ["SOCIAL"], hint: "Workers > Settings > Bindings: SOCIAL->Social" }, 503);
      return guard(() => env.SOCIAL.get(env.SOCIAL.idFromName("main")).fetch(req));
    }
    if (url.pathname.startsWith("/lobbies")) {
      return guard(() => env.LOBBY.get(env.LOBBY.idFromName("main")).fetch(req));
    }
    return json({ ok: true, service: "pepydrift" });
  },
};

// ---------------------------------------------------------------- relay
export class Room {
  constructor(state) {
    this.state = state;
    this.peers = new Map();  // id -> socket
    this.conns = new Map();  // g -> {a: socket, b: socket}
    this.g = 0;
  }

  async fetch() {
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();
    this.attach(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  send(ws, o) { try { ws.send(JSON.stringify(o)); } catch (e) {} }

  attach(ws) {
    ws.pid = null;
    ws.seen = Date.now();
    ws.addEventListener("message", (ev) => this.onMsg(ws, ev));
    ws.addEventListener("close", () => this.drop(ws));
    ws.addEventListener("error", () => this.drop(ws));
    this.arm();
  }

  onMsg(ws, ev) {
    ws.seen = Date.now();
    if (typeof ev.data !== "string" || ev.data.length > MAX_MSG) return;
    let m;
    try { m = JSON.parse(ev.data); } catch (e) { return; }
    if (!m || typeof m !== "object") return;

    switch (m.t) {
      case "p": return this.send(ws, { t: "p" });

      case "reg": {
        if (ws.pid) return;
        let id = typeof m.id === "string" && ID_RE.test(m.id) ? m.id : null;
        if (m.id != null && !id) return this.send(ws, { t: "err", e: "invalid-id" });
        if (!id) { do { id = "g" + Math.random().toString(36).slice(2, 10); } while (this.peers.has(id)); }
        if (this.peers.has(id) || this.peers.size >= MAX_PEERS) return this.send(ws, { t: "err", e: "unavailable-id" });
        ws.pid = id;
        this.peers.set(id, ws);
        return this.send(ws, { t: "open", id });
      }

      case "con": {
        if (!ws.pid) return;
        const target = this.peers.get(m.to);
        if (!target || target === ws) return this.send(ws, { t: "err", e: "peer-unavailable", cid: m.cid });
        const g = ++this.g;
        this.conns.set(g, { a: ws, b: target });
        this.send(ws, { t: "opn", cid: m.cid, g });
        this.send(target, { t: "inc", from: ws.pid, g });
        return;
      }

      case "d": {
        const c = this.conns.get(m.g);
        if (!c) return;
        const to = c.a === ws ? c.b : c.b === ws ? c.a : null;
        if (to) this.send(to, { t: "d", g: m.g, m: m.m });
        return;
      }

      case "x": {
        const c = this.conns.get(m.g);
        if (!c || (c.a !== ws && c.b !== ws)) return;
        this.conns.delete(m.g);
        this.send(c.a === ws ? c.b : c.a, { t: "x", g: m.g });
        return;
      }
    }
  }

  drop(ws) {
    if (ws.dead) return;
    ws.dead = true;
    if (ws.pid && this.peers.get(ws.pid) === ws) this.peers.delete(ws.pid);
    for (const [g, c] of this.conns) {
      if (c.a === ws || c.b === ws) {
        this.conns.delete(g);
        this.send(c.a === ws ? c.b : c.a, { t: "x", g });
      }
    }
    try { ws.close(); } catch (e) {}
  }

  // pulizia dei socket "fantasma" (telefono spento senza chiudere)
  arm() {
    if (this.armed) return;
    this.armed = true;
    this.timer = setInterval(() => {
      const now = Date.now();
      const all = new Set(this.peers.values());
      for (const c of this.conns.values()) { all.add(c.a); all.add(c.b); }
      for (const ws of all) if (now - ws.seen > IDLE_MS) this.drop(ws);
      if (this.peers.size === 0) { clearInterval(this.timer); this.armed = false; }
    }, 10000);
  }
}

// Classe del vecchio relay: autonoma (non estende nessuna classe). Resta esportata perche'
// Cloudflare l'ha gia' registrata; il nuovo server non la usa.
export class Hub {
  constructor(state, env) { this.state = state; this.env = env; }
  async fetch() { return json({ ok: true, legacy: "hub" }); }
}

// ---------------------------------------------------------------- bacheca
// Stessa forma dell'API REST di Firebase usata dal gioco:
//   GET    /lobbies.json
//   PUT    /lobbies/<modalita>/<id>.json   body {n,t,lk,lv}
//   DELETE /lobbies/<modalita>/<id>.json
// Tutto in memoria: le stanze durano pochi secondi, non serve un database.
export class Lobby {
  constructor() { this.modes = new Map(); }

  sweep() {
    const now = Date.now();
    for (const [mode, rooms] of this.modes) {
      for (const [id, v] of rooms) if (now - v.at > LOBBY_TTL) rooms.delete(id);
      if (!rooms.size) this.modes.delete(mode);
    }
  }

  async fetch(req) {
    const url = new URL(req.url);
    const path = url.pathname.replace(/\.json$/, "").replace(/\/+$/, "");
    const parts = path.split("/").filter(Boolean); // ["lobbies", mode?, id?]
    this.sweep();

    if (req.method === "GET" && parts.length === 1) {
      const out = {};
      const now = Date.now();
      for (const [mode, rooms] of this.modes) {
        out[mode] = {};
        for (const [id, v] of rooms) out[mode][id] = { n: v.n, lk: v.lk, lv: v.lv, t: now };
      }
      return json(out);
    }

    if (parts.length === 3 && MODE_RE.test(parts[1]) && ID_RE.test(parts[2])) {
      const [, mode, id] = parts;
      if (req.method === "PUT") {
        let b;
        try { b = await req.json(); } catch (e) { return json({ error: "bad json" }, 400); }
        const n = Number(b && b.n);
        if (!(n >= 1 && n <= 8)) return json({ error: "bad n" }, 400);
        let rooms = this.modes.get(mode);
        if (!rooms) { rooms = new Map(); this.modes.set(mode, rooms); }
        if (rooms.size >= 500 && !rooms.has(id)) return json({ error: "full" }, 429);
        const lv = Number(b.lv);
        const v = { n: Math.floor(n), lk: b.lk ? 1 : 0, lv: Number.isFinite(lv) ? lv : 0, at: Date.now() };
        rooms.set(id, v);
        return json({ n: v.n, lk: v.lk, lv: v.lv });
      }
      if (req.method === "DELETE") {
        const rooms = this.modes.get(mode);
        if (rooms) rooms.delete(id);
        return json(null);
      }
    }
    return json({ error: "not found" }, 404);
  }
}

// ---------------------------------------------------------------- classifica
// Un record per giocatore (il suo miglior tempo), salvato in SQLite dentro il
// Durable Object. La top 10 e' una "foto" che si rinnova al massimo ogni 5 minuti.
//   POST /board/score   {uid, name, t}      -> salva se e' il tuo nuovo migliore
//   GET  /board/top?uid=...&c=IT            -> mondiale (senza c) o di un paese: {at,next,mc,rows,me}
const SNAP_MS = 2000; // piccola cache anti-flood: la classifica e' praticamente in tempo reale
const TOP_N = 10;
const T_MIN = 5, T_MAX = 1800;   // secondi: fuori da questo intervallo = scartato

export class Scores {
  constructor(state) {
    this.sql = state.storage.sql;
    this.snaps = new Map(); // 'ambito' -> {at, rows}
    this.last = new Map(); // uid -> ultimo invio (anti-spam)
    state.blockConcurrencyWhile(async () => {
      this.sql.exec("CREATE TABLE IF NOT EXISTS scores (uid TEXT PRIMARY KEY, n TEXT NOT NULL, t REAL NOT NULL, ts INTEGER NOT NULL)");
      this.sql.exec("CREATE INDEX IF NOT EXISTS scores_t ON scores (t)");
      try { this.sql.exec("ALTER TABLE scores ADD COLUMN c TEXT"); } catch (e) {}
      this.sql.exec("CREATE INDEX IF NOT EXISTS scores_ct ON scores (c, t)");
    });
  }

  async fetch(req) {
    const url = new URL(req.url);
    if (req.method === "POST" && url.pathname === "/board/score") return this.submit(req);
    if (req.method === "GET" && url.pathname === "/board/top") {
      const c = (url.searchParams.get("c") || "").toUpperCase();
      return this.top(url.searchParams.get("uid"), /^[A-Z]{2}$/.test(c) ? c : null, req.headers.get("x-country"));
    }
    return json({ error: "not found" }, 404);
  }

  async submit(req) {
    let b;
    try { b = await req.json(); } catch (e) { return json({ error: "bad json" }, 400); }
    const uid = b && typeof b.uid === "string" && ID_RE.test(b.uid) ? b.uid : null;
    const t = Number(b && b.t);
    const name = String((b && b.name) || "").replace(/[\u0000-\u001f\u007f<>]/g, "").trim().slice(0, 14);
    if (!uid || name.length < 2 || !(t >= T_MIN && t <= T_MAX)) return json({ error: "invalid" }, 400);

    const now = Date.now();
    if (now - (this.last.get(uid) || 0) < 3000) return json({ error: "slow down" }, 429);
    this.last.set(uid, now);
    if (this.last.size > 5000) this.last.clear();

    const cc = String(req.headers.get("x-country") || "");
    const country = /^[A-Z]{2}$/.test(cc) && cc !== "XX" ? cc : null;
    const row = this.sql.exec("SELECT t FROM scores WHERE uid = ?", uid).toArray()[0];
    if (!row) {
      this.sql.exec("INSERT INTO scores (uid, n, t, ts, c) VALUES (?, ?, ?, ?, ?)", uid, name, t, now, country);
    } else if (t < row.t) {
      this.sql.exec("UPDATE scores SET n = ?, t = ?, ts = ?, c = ? WHERE uid = ?", name, t, now, country, uid);
    } else {
      this.sql.exec("UPDATE scores SET n = ?, c = ? WHERE uid = ?", name, country, uid); // aggiorna nome e paese
    }
    return json({ ok: true });
  }

  top(uid, scope, mc) {
    const now = Date.now();
    const key = scope || "*";
    let snap = this.snaps.get(key);
    if (!snap || now - snap.at >= SNAP_MS) {
      const rows = scope
        ? this.sql.exec("SELECT uid, n, t, ts FROM scores WHERE c = ? ORDER BY t ASC, ts ASC LIMIT ?", scope, TOP_N).toArray()
        : this.sql.exec("SELECT uid, n, t, ts FROM scores ORDER BY t ASC, ts ASC LIMIT ?", TOP_N).toArray();
      snap = { at: now, rows };
      if (this.snaps.size > 300) this.snaps.clear();
      this.snaps.set(key, snap);
    }
    const rows = snap.rows.map((r) => ({ n: r.n, t: r.t, ts: r.ts, mine: !!uid && r.uid === uid }));
    let me = null;
    if (uid && ID_RE.test(uid)) {
      const m = this.sql.exec("SELECT t, c FROM scores WHERE uid = ?", uid).toArray()[0];
      if (m && (!scope || m.c === scope)) {
        const c = scope
          ? this.sql.exec("SELECT COUNT(*) AS c FROM scores WHERE c = ? AND t < ?", scope, m.t).toArray()[0].c
          : this.sql.exec("SELECT COUNT(*) AS c FROM scores WHERE t < ?", m.t).toArray()[0].c;
        me = { rank: c + 1, t: m.t };
      }
    }
    const cc = /^[A-Z]{2}$/.test(mc || "") && mc !== "XX" ? mc : null;
    return json({ at: snap.at, next: snap.at + SNAP_MS, scope: scope || null, mc: cc, rows, me });
  }
}

// Classe precedente della classifica: resta esportata perche' Cloudflare l'ha gia' registrata.
export class Board {
  constructor(state, env) { this.state = state; this.env = env; }
  async fetch() { return json({ ok: true, legacy: "board" }); }
}

// ---------------------------------------------------------------- amici (nomi + richieste)
// Sostituisce Firebase. Stessa forma dell'API REST usata dal gioco:
//   GET/PUT/DELETE /db/names/<chiave>.json                    -> registro dei nomi
//   GET            /db/fr/<ID>.json                           -> {req:{..},acc:{..},dec:{..}}
//   PUT/DELETE     /db/fr/<ID>/<req|acc|dec>/<ID2>.json       -> richieste di amicizia
const SEG_RE = /^[A-Za-z0-9_-]{1,64}$/;
const FID_RE = /^[A-Z2-9]{6}$/;
const NAME_TTL = 30 * 864e5, FR_TTL = 14 * 864e5;

export class Social {
  constructor(state) {
    this.sql = state.storage.sql;
    this.swept = 0;
    state.blockConcurrencyWhile(async () => {
      this.sql.exec("CREATE TABLE IF NOT EXISTS kv (p TEXT PRIMARY KEY, v TEXT NOT NULL, ts INTEGER NOT NULL)");
    });
  }

  sweep(now) {
    if (now - this.swept < 3600000) return;
    this.swept = now;
    this.sql.exec("DELETE FROM kv WHERE p LIKE 'names/%' AND ts < ?", now - NAME_TTL);
    this.sql.exec("DELETE FROM kv WHERE p LIKE 'fr/%' AND ts < ?", now - FR_TTL);
  }

  async fetch(req) {
    const url = new URL(req.url);
    const segs = url.pathname.replace(/^\/db\//, "").replace(/\.json$/, "").split("/").filter(Boolean);
    if (!segs.length || !segs.every((x) => SEG_RE.test(x))) return json({ error: "bad path" }, 400);
    const root = segs[0], now = Date.now();
    this.sweep(now);
    const path = segs.join("/");

    if (req.method === "GET") {
      if (root !== "names" && root !== "fr") return json({ error: "bad path" }, 400);
      const exact = this.sql.exec("SELECT v FROM kv WHERE p = ?", path).toArray()[0];
      if (exact) return json(JSON.parse(exact.v));
      const rows = this.sql.exec("SELECT p, v FROM kv WHERE p LIKE ? ESCAPE '!' LIMIT 300", path.replace(/[%_!]/g, "!$&") + "/%").toArray();
      if (!rows.length) return json(null);
      const out = {};
      for (const r of rows) {
        const rel = r.p.slice(path.length + 1).split("/");
        let o = out;
        for (let i = 0; i < rel.length - 1; i++) o = o[rel[i]] || (o[rel[i]] = {});
        o[rel[rel.length - 1]] = JSON.parse(r.v);
      }
      return json(out);
    }

    if (req.method === "DELETE") {
      if (!((root === "names" && segs.length === 2) || (root === "fr" && segs.length === 4))) return json({ error: "bad path" }, 400);
      this.sql.exec("DELETE FROM kv WHERE p = ?", path);
      return json(null);
    }

    if (req.method === "PUT") {
      const isName = root === "names" && segs.length === 2;
      const isReq = root === "fr" && segs.length === 4 && ["req", "acc", "dec"].includes(segs[2]) && FID_RE.test(segs[1]) && FID_RE.test(segs[3]);
      if (!isName && !isReq) return json({ error: "bad path" }, 400);
      let b;
      try { const txt = await req.text(); if (txt.length > 600) return json({ error: "too big" }, 413); b = JSON.parse(txt); } catch (e) { return json({ error: "bad json" }, 400); }
      if (!b || typeof b !== "object") return json({ error: "bad value" }, 400);
      const t = Number(b.t);
      const v = { t: Number.isFinite(t) ? t : now };
      if (typeof b.nm === "string") v.nm = b.nm.replace(/[^\p{L}\p{N} _.\-]/gu, "").trim().slice(0, 14);
      if (isName) {
        if (typeof b.f !== "string" || !FID_RE.test(b.f)) return json({ error: "bad id" }, 400);
        v.f = b.f;
        const old = this.sql.exec("SELECT v FROM kv WHERE p = ?", path).toArray()[0];
        if (old) { const o = JSON.parse(old.v); if (o.f !== v.f && now - (+o.t || 0) < NAME_TTL) return json({ error: "name taken" }, 409); }
      } else {
        const cnt = this.sql.exec("SELECT COUNT(*) AS c FROM kv WHERE p LIKE ?", "fr/" + segs[1] + "/" + segs[2] + "/%").toArray()[0].c;
        const has = this.sql.exec("SELECT 1 AS x FROM kv WHERE p = ?", path).toArray()[0];
        if (cnt >= 60 && !has) return json({ error: "too many" }, 429);
      }
      this.sql.exec("INSERT INTO kv (p, v, ts) VALUES (?, ?, ?) ON CONFLICT(p) DO UPDATE SET v = excluded.v, ts = excluded.ts", path, JSON.stringify(v), now);
      return json(v);
    }
    return json({ error: "not found" }, 404);
  }
}
