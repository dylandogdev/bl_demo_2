'use strict';

/**
 * Ticker Tape — Mutability vs. Immutability
 *
 * A simulated real-time market data cache. Three interchangeable cache
 * strategies, hot-swappable at runtime:
 *
 *   ACT 1  "mutable"     shared mutable state    -> real torn reads
 *   ACT 2  "cow"         naive copy-on-write     -> correct, expensive
 *   ACT 3  "structural"  Immer + sharded tree    -> correct, cheap
 *
 * Nothing here is faked. The inconsistency counter comes from an actual
 * validate-then-serve race on the event loop (see performRead below).
 */

const path = require('path');
const express = require('express');
const { produce, setAutoFreeze } = require('immer');

// Auto-freeze must stay ON. Immer's finalize() uses Object.isFrozen as its
// memo: it stops descending as soon as it meets a frozen subtree. With freezing
// disabled it re-walks the entire state tree on every produce(), which turns
// structural sharing back into an O(n) write (measured: 12us -> 433us at n=1000,
// and growing linearly). This one line is the difference between Act 3 working
// and Act 3 being slower than Act 2.
setAutoFreeze(true);

// ───────────────────────────────────────────────────────────── config ─────

const PORT = Number(process.env.PORT) || 3000;

// Feed cadence drives the corruption rate. A read tears when a write lands
// during its await window, so what matters is *distinct write instants* per
// symbol, not writes per second — six updates inside one synchronous block is
// still only one chance to interleave. Hence a fast tick, one update per hot
// symbol, rather than a slow tick with a burst.
const FEED_INTERVAL_MS = 12; // ~83 updates/sec on every featured symbol
const METRICS_INTERVAL_MS = 500; // SSE push

// Universe size is chosen deliberately. V8 keeps objects in fast mode up to
// 1024 properties; past that they go dictionary-mode and { ...map } falls off a
// cliff (measured: 1.8us at 1000 keys, 171us at 1024, 276us at 1600). Sitting
// above the cliff is what makes Act 2's O(n) write cost real and visible.
const UNIVERSE_SIZE = 1500; // symbols held in cache
const COLD_BATCH = 2; // non-featured symbols refreshed per feed tick
const TTL_MS = 15000; // cache entry freshness window

// Point-in-time audit history: a replay buffer of past snapshots, the kind any
// trading system keeps so it can answer "what did the cache say at 10:31:04?".
// It is also the honest way to show the cost of a strategy. Copies that are
// dropped immediately never show up in heapUsed — the scavenger eats them. What
// separates copy-on-write from structural sharing is what it costs to *retain*
// many versions at once, which is the entire reason structural sharing exists.
const AUDIT_SAMPLES = 1000; // retained snapshots
const AUDIT_EVERY_MS = 24; // ~24s of history
const READ_DELAY_MIN_MS = 1; // simulated I/O — this is the race window
const READ_DELAY_MAX_MS = 5;
const FEATURED_READ_BIAS = 0.85; // reads concentrate on hot symbols (Zipf-ish)
const CLIENT_THINK_MIN_MS = 10;
const CLIENT_THINK_MAX_MS = 50;
const MAX_CLIENTS = 2000;
const WARMUP_MS = 1000; // metrics ignored right after a mode switch
const TICKER_DEPTH = 20;

const FEATURED = [
  'AAPL', 'MSFT', 'NVDA', 'AMZN', 'GOOGL', 'META', 'TSLA', 'BRK.B', 'JPM', 'V',
  'UNH', 'XOM', 'JNJ', 'WMT', 'MA', 'PG', 'AVGO', 'HD', 'CVX', 'LLY',
];

// ────────────────────────────────────────────────────────────── utils ─────

const rand = (lo, hi) => lo + Math.random() * (hi - lo);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const round2 = (n) => Math.round(n * 100) / 100;

/** FNV-1a — stable symbol -> shard path, computed once at boot. */
function shardPath(sym) {
  let h = 2166136261;
  for (let i = 0; i < sym.length; i++) {
    h ^= sym.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  h >>>= 0;
  return [(h & 0xf).toString(16), ((h >>> 4) & 0xf).toString(16)];
}

function buildUniverse() {
  const A = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ';
  const out = [...FEATURED];
  const seen = new Set(out);
  outer: for (let a = 0; a < 26; a++) {
    for (let b = 0; b < 26; b++) {
      for (let c = 0; c < 26; c++) {
        const s = A[a] + A[b] + A[c];
        if (seen.has(s)) continue;
        seen.add(s);
        out.push(s);
        if (out.length >= UNIVERSE_SIZE) break outer;
      }
    }
  }
  return out;
}

const SYMBOLS = buildUniverse();
const FEATURED_SET = new Set(FEATURED);
const SHARD = Object.fromEntries(SYMBOLS.map((s) => [s, shardPath(s)]));

/** One cache entry. Small, but there are UNIVERSE_SIZE of them. */
function seedRecord(sym, i) {
  const price = round2(rand(20, 600));
  return {
    sym,
    price,
    prev: price,
    bid: round2(price - 0.01),
    ask: round2(price + 0.01),
    vol: 1000 + i,
    seq: 0,
    ts: Date.now(),
  };
}

function seedFlat() {
  const flat = Object.create(null);
  SYMBOLS.forEach((s, i) => {
    flat[s] = seedRecord(s, i);
  });
  return flat;
}

/** Next record values for a tick. Pure — each strategy applies it its own way. */
function tickValues(rec, now) {
  const drift = (Math.random() - 0.5) * rec.price * 0.0008;
  const price = Math.max(0.01, round2(rec.price + drift));
  const half = Math.max(0.01, round2(price * 0.0002));
  return {
    price,
    prev: rec.price,
    bid: round2(price - half),
    ask: round2(price + half),
    vol: rec.vol + 1,
    seq: rec.seq + 1,
    ts: now,
  };
}

// ═══════════════════════════════════════════════════ cache strategies ═════
//
// Every strategy exposes the same four-method interface. The read path in
// performRead() is byte-for-byte identical across all three — the only thing
// that changes is what snapshot() hands back and what update() does to it.
//
//   snapshot()          what a reader captures at the start of its read
//   lookup(snap, sym)   resolve a record out of a captured snapshot
//   update(sym, now)    apply one feed tick
//   exportFlat()        drain to a plain map, for hot-swapping strategies

// ── ACT 1 ── mutable ──────────────────────────────────────────────────────
// One state object. update() reaches in and mutates it. Readers who captured
// a reference before the write see the write land underneath them.
function makeMutable(flat) {
  let state = { prices: flat, timestamp: Date.now(), version: 0 };

  return {
    id: 'mutable',
    label: 'Mutable',
    writeBigO: 'O(1)',
    readBigO: 'O(1)',
    note: 'in-place mutation of shared state',
    safe: false,

    snapshot: () => state, // <- the live object. Not a snapshot at all.
    lookup: (snap, sym) => snap.prices[sym],

    update(sym, now) {
      const rec = state.prices[sym];
      if (!rec) return null;
      const next = tickValues(rec, now);
      // Mutation in place: every reader holding `rec` sees these fields change.
      rec.prev = next.prev;
      rec.price = next.price;
      rec.bid = next.bid;
      rec.ask = next.ask;
      rec.vol = next.vol;
      rec.seq = next.seq;
      rec.ts = next.ts;
      state.timestamp = now;
      state.version++;
      return next.price;
    },

    exportFlat() {
      const out = Object.create(null);
      for (const s of SYMBOLS) out[s] = { ...state.prices[s] };
      return out;
    },
  };
}

// ── ACT 2 ── copy-on-write ────────────────────────────────────────────────
// Textbook immutable update: spread the world, swap the root. Readers holding
// the old root are untouchable. Correct — and it copies UNIVERSE_SIZE
// references on every single write.
function makeCow(flat) {
  let state = { prices: flat, timestamp: Date.now(), version: 0 };

  return {
    id: 'cow',
    label: 'Copy-on-Write',
    writeBigO: 'O(n)',
    readBigO: 'O(1)',
    note: 'shallow copy of the full price map per write',
    safe: true,

    snapshot: () => state, // frozen in time: rebinding below never touches it
    lookup: (snap, sym) => snap.prices[sym],

    update(sym, now) {
      const rec = state.prices[sym];
      if (!rec) return null;
      const next = { ...rec, ...tickValues(rec, now) };
      state = {
        ...state,
        prices: { ...state.prices, [sym]: next }, // <- O(n), every write
        timestamp: now,
        version: state.version + 1,
      };
      return next.price;
    },

    exportFlat() {
      const out = Object.create(null);
      for (const s of SYMBOLS) out[s] = { ...state.prices[s] };
      return out;
    },
  };
}

// ── ACT 3 ── structural sharing ───────────────────────────────────────────
// Same immutability guarantee, but the tree is sharded 16x16 and Immer only
// copies the nodes on the path to the change. Everything else is shared by
// reference with the previous version.
//
// The sharding matters. Immer over a *flat* UNIVERSE_SIZE-key map would still
// copy every reference in it, because that map is the changed key's parent.
// sharing only pays off when the tree has depth. See README.
function makeStructural(flat) {
  const shards = Object.create(null);
  for (let a = 0; a < 16; a++) {
    const ka = a.toString(16);
    shards[ka] = Object.create(null);
    for (let b = 0; b < 16; b++) shards[ka][b.toString(16)] = Object.create(null);
  }
  for (const s of SYMBOLS) {
    const [a, b] = SHARD[s];
    shards[a][b][s] = flat[s];
  }
  let state = { shards, timestamp: Date.now(), version: 0 };

  return {
    id: 'structural',
    label: 'Structural Sharing',
    writeBigO: 'O(log n)',
    readBigO: 'O(1)',
    note: 'Immer copies only the changed path (~40 refs)',
    safe: true,

    snapshot: () => state,
    lookup: (snap, sym) => {
      const [a, b] = SHARD[sym];
      return snap.shards[a][b][sym];
    },

    update(sym, now) {
      const [a, b] = SHARD[sym];
      let price = null;
      state = produce(state, (draft) => {
        const rec = draft.shards[a][b][sym];
        if (!rec) return;
        const next = tickValues(rec, now);
        Object.assign(rec, next);
        draft.timestamp = now;
        draft.version++;
        price = next.price;
      });
      return price;
    },

    exportFlat() {
      const out = Object.create(null);
      for (const s of SYMBOLS) {
        const [a, b] = SHARD[s];
        out[s] = { ...state.shards[a][b][s] };
      }
      return out;
    },
  };
}

const STRATEGIES = {
  mutable: makeMutable,
  cow: makeCow,
  structural: makeStructural,
};

// ═══════════════════════════════════════════════════════════ the cache ════

let strategy = makeMutable(seedFlat());
let warmupUntil = Date.now() + WARMUP_MS;

/**
 * Ring of retained point-in-time snapshots.
 *
 * Under `mutable` this retains one object a thousand times over, so it costs
 * nothing — and every entry in it reports today's price. The audit trail is a
 * lie. Under `cow` each entry pins a whole 1500-key map. Under `structural`
 * each entry pins only the nodes that actually changed.
 */
const audit = [];
function sampleAudit() {
  audit.push({ t: Date.now(), snap: strategy.snapshot() });
  if (audit.length > AUDIT_SAMPLES) audit.shift();
}

function swapStrategy(id) {
  if (!STRATEGIES[id]) throw new Error(`unknown strategy: ${id}`);
  if (id === strategy.id) return strategy;
  const flat = strategy.exportFlat(); // carry prices + seq across the swap
  strategy = STRATEGIES[id](flat);
  audit.length = 0; // old snapshots belong to the old representation
  resetMetrics();
  warmupUntil = Date.now() + WARMUP_MS;
  // Start each act from a clean heap so the memory chart compares acts, not
  // leftover garbage from the previous one. Requires --expose-gc (npm start).
  if (typeof global.gc === 'function') global.gc();
  return strategy;
}

// ═════════════════════════════════════════════════════════════ metrics ════

let cumulativeTorn = 0;
let window_ = null;
function resetMetrics() {
  cumulativeTorn = 0;
  window_ = { reads: 0, hits: 0, torn: 0, latSum: 0, writes: 0 };
}
resetMetrics();

// ══════════════════════════════════════════════════════════ read path ═════
//
// THE HOT SPOT. Identical for all three strategies.
//
// A reader captures a snapshot, validates the entry against the TTL, awaits
// simulated I/O, then re-reads through the snapshot it captured and serves.
// The correctness invariant it checks is the one every cache makes implicitly:
//
//     the entry I validated is the entry I served.
//
// Under `mutable`, snapshot() hands back the live object, so a feed tick that
// lands during the await rewrites the record out from under the reader and the
// invariant breaks — a torn read. Under `cow` and `structural`, the snapshot is
// a value that no longer changes, so it cannot break. Nothing is simulated
// here; the counter is the invariant check itself.

async function performRead(sym) {
  const t0 = performance.now();

  const snap = strategy.snapshot();
  const before = strategy.lookup(snap, sym);
  if (!before) return null;

  // Copied out by value at validation time.
  const seqAtValidate = before.seq;
  const priceAtValidate = before.price;
  const tsAtValidate = before.ts;
  const freshAtValidate = Date.now() - tsAtValidate <= TTL_MS;

  await sleep(rand(READ_DELAY_MIN_MS, READ_DELAY_MAX_MS));

  // Re-resolve through the *same* snapshot to build the response.
  const after = strategy.lookup(snap, sym);
  const served = {
    symbol: sym,
    price: after.price,
    bid: after.bid,
    ask: after.ask,
    mid: round2((after.bid + after.ask) / 2),
    seq: after.seq,
    ts: after.ts,
  };

  const torn = after.seq !== seqAtValidate || after.price !== priceAtValidate;
  const hit = freshAtValidate && !torn;
  const latency = performance.now() - t0;

  if (Date.now() >= warmupUntil) {
    window_.reads++;
    window_.latSum += latency;
    if (hit) window_.hits++;
    if (torn) {
      window_.torn++;
      cumulativeTorn++;
    }
  }

  served.stale = !freshAtValidate;
  served.consistent = !torn;
  return served;
}

// ══════════════════════════════════════════════════════════ price feed ════

const tickerTape = []; // last TICKER_DEPTH featured updates, newest last

class PriceFeed {
  constructor(intervalMs) {
    this.intervalMs = intervalMs;
    this.cursor = 0;
    this.timer = null;
  }

  start() {
    if (this.timer) return;
    this.timer = setInterval(() => this.tick(), this.intervalMs);
  }

  stop() {
    clearInterval(this.timer);
    this.timer = null;
  }

  tick() {
    const now = Date.now();
    let writes = 0;

    // Every featured symbol prints on every tick, the way a liquid name does.
    const snap = strategy.snapshot();
    for (const sym of FEATURED) {
      const before = strategy.lookup(snap, sym).price;
      const price = strategy.update(sym, now);
      writes++;
      if (price != null) {
        tickerTape.push({ sym, price, dir: Math.sign(price - before) });
        if (tickerTape.length > TICKER_DEPTH) tickerTape.shift();
      }
    }

    // The long tail sweeps round-robin, refreshing every symbol inside the TTL.
    for (let i = 0; i < COLD_BATCH; i++) {
      const sym = SYMBOLS[this.cursor];
      this.cursor = (this.cursor + 1) % SYMBOLS.length;
      if (FEATURED_SET.has(sym)) continue;
      strategy.update(sym, now);
      writes++;
    }

    if (Date.now() >= warmupUntil) window_.writes += writes;
  }
}

// ═══════════════════════════════════════════════════ traffic simulator ════
//
// N virtual clients, each looping: pick a symbol, read it, think, repeat.
// They call performRead() directly rather than looping back over HTTP — the
// race lives in the cache, not in the socket, and this keeps 2000 concurrent
// clients from exhausting file descriptors mid-demo. /api/prices/:symbol runs
// the exact same function.

class TrafficSimulator {
  constructor(read) {
    this.read = read;
    this.target = 0;
    this.live = new Set();
    setInterval(() => this.reconcile(), 250).unref();
  }

  setTarget(n) {
    this.target = Math.max(0, Math.min(MAX_CLIENTS, Math.floor(n)));
    this.reconcile();
  }

  reconcile() {
    while (this.live.size < this.target) this.spawn();
  }

  pickSymbol() {
    if (Math.random() < FEATURED_READ_BIAS) {
      return FEATURED[(Math.random() * FEATURED.length) | 0];
    }
    return SYMBOLS[(Math.random() * SYMBOLS.length) | 0];
  }

  async spawn() {
    const token = {};
    this.live.add(token);
    try {
      while (this.live.size <= this.target && this.live.has(token)) {
        try {
          await this.read(this.pickSymbol());
        } catch {
          /* a virtual client dropping a request shouldn't kill the loop */
        }
        await sleep(rand(CLIENT_THINK_MIN_MS, CLIENT_THINK_MAX_MS));
      }
    } finally {
      this.live.delete(token);
    }
  }
}

const feed = new PriceFeed(FEED_INTERVAL_MS);
const traffic = new TrafficSimulator((sym) => performRead(sym));

// ═════════════════════════════════════════════════════════════ the app ════

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

app.get('/api/prices/:symbol', async (req, res) => {
  const sym = String(req.params.symbol).toUpperCase();
  const out = await performRead(sym);
  if (!out) return res.status(404).json({ error: `unknown symbol ${sym}` });
  res.json(out);
});

/**
 * "What was this symbol worth `ago` ms in the past?"
 *
 * Run this in mutable mode and every point in history reports the live price,
 * because every retained snapshot is the same object. Run it again in cow or
 * structural mode and the history is real.
 */
app.get('/api/audit/:symbol', (req, res) => {
  const sym = String(req.params.symbol).toUpperCase();
  const ago = Number(req.query.ago ?? 5000);
  if (!audit.length) return res.status(503).json({ error: 'no history retained yet' });

  const target = Date.now() - ago;
  let best = audit[0];
  for (const entry of audit) {
    if (Math.abs(entry.t - target) < Math.abs(best.t - target)) best = entry;
  }
  const then = strategy.lookup(best.snap, sym);
  const now = strategy.lookup(strategy.snapshot(), sym);
  if (!then || !now) return res.status(404).json({ error: `unknown symbol ${sym}` });

  res.json({
    symbol: sym,
    strategy: strategy.id,
    retained: audit.length,
    then: { price: then.price, seq: then.seq, ts: then.ts, agoMs: Date.now() - best.t },
    now: { price: now.price, seq: now.seq, ts: now.ts },
    historyIsReal: then.seq !== now.seq,
  });
});

app.post('/api/traffic', (req, res) => {
  const n = Number(req.body?.clients);
  if (!Number.isFinite(n) || n < 0) {
    return res.status(400).json({ error: 'clients must be a non-negative number' });
  }
  traffic.setTarget(n);
  res.json({ clients: traffic.target });
});

app.post('/api/mode', (req, res) => {
  const id = String(req.body?.strategy || '');
  if (!STRATEGIES[id]) {
    return res.status(400).json({ error: 'strategy must be mutable | cow | structural' });
  }
  swapStrategy(id);
  res.json(modeInfo());
});

app.get('/api/mode', (_req, res) => res.json(modeInfo()));

function modeInfo() {
  return {
    strategy: strategy.id,
    label: strategy.label,
    writeBigO: strategy.writeBigO,
    readBigO: strategy.readBigO,
    note: strategy.note,
    safe: strategy.safe,
    bigOLabel: `${strategy.writeBigO} write / ${strategy.readBigO} read — ${
      strategy.safe ? 'correct' : 'but incorrect'
    }`,
  };
}

// ─────────────────────────────────────────────────────────── SSE stream ───

const sseClients = new Set();

app.get('/api/metrics', (req, res) => {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  res.write(`retry: 1000\n\n`);
  sseClients.add(res);
  res.write(`data: ${JSON.stringify(sample())}\n\n`);
  req.on('close', () => sseClients.delete(res));
});

function sample() {
  const w = window_;
  const perSec = 1000 / METRICS_INTERVAL_MS;
  const payload = {
    t: Date.now(),
    ...modeInfo(),
    warmup: Date.now() < warmupUntil,
    clients: traffic.target,
    reads: w.reads,
    hitRate: w.reads ? (w.hits / w.reads) * 100 : 100,
    torn: w.torn,
    tornTotal: cumulativeTorn,
    tornPerSec: Math.round(w.torn * perSec),
    tornRatePct: w.reads ? (w.torn / w.reads) * 100 : 0,
    avgLatency: w.reads ? w.latSum / w.reads : 0,
    heapMB: process.memoryUsage().heapUsed / (1024 * 1024),
    writesPerSec: Math.round(w.writes * perSec),
    retained: audit.length,
    ticker: tickerTape.slice(),
  };
  window_ = { reads: 0, hits: 0, torn: 0, latSum: 0, writes: 0 };
  return payload;
}

setInterval(() => {
  if (!sseClients.size) {
    sample(); // keep the window rolling even with nobody watching
    return;
  }
  const frame = `data: ${JSON.stringify(sample())}\n\n`;
  for (const res of sseClients) {
    try {
      res.write(frame);
    } catch {
      sseClients.delete(res);
    }
  }
}, METRICS_INTERVAL_MS);

feed.start();
setInterval(sampleAudit, AUDIT_EVERY_MS).unref();

app.listen(PORT, () => {
  console.log(`\n  Ticker Tape  ->  http://localhost:${PORT}`);
  console.log(`  universe: ${SYMBOLS.length} symbols  |  featured: ${FEATURED.length}`);
  console.log(`  strategy: ${strategy.id}  |  gc exposed: ${typeof global.gc === 'function'}\n`);
});

module.exports = { app, performRead, swapStrategy, traffic, feed, SYMBOLS, FEATURED };
