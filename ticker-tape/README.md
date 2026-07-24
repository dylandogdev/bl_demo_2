# Ticker Tape — Mutability vs. Immutability

A live demo of what shared mutable state does to a real-time market data cache,
and what it costs to fix it. Three cache strategies, hot-swappable from the UI
while traffic is running.

```bash
npm install
npm start          # http://localhost:3000
```

Node 18+. No build step, no bundler, no TypeScript. `npm start` passes
`--expose-gc` so each act can start from a clean heap; `npm run start:nogc`
works too, the memory chart is just noisier.

---

## The three acts

| | Act 1 · Mutable | Act 2 · Copy-on-Write | Act 3 · Structural Sharing |
|---|---|---|---|
| Write | `O(1)` | `O(n)` | `O(log n)` |
| Read | `O(1)` | `O(1)` | `O(1)` |
| Correct | ✗ | ✓ | ✓ |
| Inconsistent reads | **~21%** | 0 | 0 |
| Cache hit rate | ~79% | 100% | 100% |
| Avg read latency | 2.9 ms | 4.5 ms | 3.1 ms |
| Heap | ~22 MB | ~59 MB | ~33 MB |

Measured at 2000 simulated clients on an M-series Mac. Your absolute numbers
will differ; the relationships hold.

**Suggested running order.** Open the page, push the slider to ~800, and let
Act 1 run for thirty seconds so the red line establishes itself. Click **CoW** —
inconsistent reads fall to zero on the same timeline while the memory chart
starts climbing. Let the memory chart climb for a good while; it is the setup
for the punchline. Click **Structural** — memory falls off a cliff and latency
returns to baseline. Neither chart clears on a mode switch, so the whole story
stays on one screen.

---

## The bug is real

The corruption counter is not simulated. It is an invariant check, and the
invariant is the one every cache makes implicitly:

> the entry I validated is the entry I served.

Every read, in all three modes, runs the identical code path (`performRead` in
`server.js`):

```js
const snap  = strategy.snapshot();      // capture
const before = strategy.lookup(snap, sym);
const seqAtValidate = before.seq;       // copied out by value
const freshAtValidate = Date.now() - before.ts <= TTL_MS;

await sleep(rand(1, 5));                // simulated I/O — the race window

const after = strategy.lookup(snap, sym);   // re-resolve through the SAME snapshot
const torn  = after.seq !== seqAtValidate || after.price !== priceAtValidate;
```

Under `mutable`, `snapshot()` hands back the live state object, so a feed tick
landing during the `await` rewrites the record underneath the reader and the
invariant breaks. Under `cow` and `structural`, `snapshot()` hands back a value
that can no longer change, so it cannot break. Nothing counts a tear except the
comparison itself.

The hit rate degrades for the same reason and is derived, not assigned: a read
counts as a hit only if the entry was fresh at validation **and** the entry it
served is the one it validated.

### The audit trail is a lie

The cache retains the last ~1000 snapshots as a point-in-time replay buffer.
There is an endpoint for querying it:

```bash
curl 'localhost:3000/api/audit/AAPL?ago=4000'
```

```jsonc
// mutable    — every retained snapshot is the same object
{"then":{"price":364.4,"seq":10784}, "now":{"price":364.4,"seq":10784}, "historyIsReal":false}
// cow / structural
{"then":{"price":364.11,"seq":10947},"now":{"price":363.46,"seq":11271},"historyIsReal":true}
```

Worth running live. "Your compliance replay buffer has twenty-four seconds of
history in it and every entry reports the current price" tends to land harder
than a percentage.

---

## Things a sharp audience will ask

These are the non-obvious findings from building it. Several were measured, not
assumed, and two of them contradict the intuitive answer.

**1. `setAutoFreeze(false)` destroys Immer's structural sharing.**
It looks like a fair-comparison tweak — don't pay for deep-freezing when you're
measuring copying. It is actually load-bearing. Immer's `finalize()` uses
`Object.isFrozen` as its memo and stops descending the moment it meets a frozen
subtree. With freezing off, nothing is ever frozen, so every `produce()`
re-walks the *entire* state tree and the write silently degrades to `O(n)`:

| n | autoFreeze on | autoFreeze off |
|---|---|---|
| 1,000 | 12.6 µs | 433 µs |
| 4,000 | 15.0 µs | 1,584 µs |
| 16,000 | 29.2 µs | 7,718 µs |

Freezing is what makes it fast. This one line is the difference between Act 3
working and Act 3 being slower than Act 2.

**2. `{ ...map }` falls off a cliff at exactly 1024 keys.**
V8 keeps objects in fast mode up to 1024 properties; past that they go
dictionary-mode and spreading becomes a hash insert per key:

| keys | 1000 | **1024** | 1600 | 3000 |
|---|---|---|---|---|
| µs/write | 1.8 | **171.7** | 276.1 | 626.2 |

A 95× jump for one extra key. `UNIVERSE_SIZE` is 1500 specifically to sit above
this cliff, which is what makes Act 2's `O(n)` cost visible rather than
theoretical.

**3. Immer over a flat map is not `O(log n)`.**
Structural sharing only pays off if the tree has depth. Immer copies every node
on the path to the change — *including the changed key's parent*. Over a flat
1500-key map that parent is the whole map, so you pay the same `O(n)` as the
spread. Act 3 therefore shards the universe into a 16×16 tree, so a write copies
root + 16 + 16 + ~6 + the record ≈ 40 references instead of 1500.

The `O(log n)` label follows the usual convention for structural sharing, but
the honest statement is `O(depth × branching factor)` — genuinely logarithmic
only for a HAMT-backed persistent map (Immutable.js). The demo's win is real and
measured; the asymptotic label is a convenience.

**4. Corruption tracks *distinct write instants*, not writes per second.**
A read tears if a write lands during its await window. Six updates inside one
synchronous block is still only **one** chance to interleave. An early build
raised writes/sec 10× by bursting updates and the tear rate barely moved —
predicted 21%, measured 5.9%, because the burst rate hadn't changed. Hence a
fast feed tick (12 ms) with one update per hot symbol rather than a slow tick
with a burst. Tear rate ≈ (write instants/sec) × (read window), which at 83/s ×
3 ms lands at ~25%.

**5. Why the memory difference needs retained snapshots.**
Without the audit ring, CoW's copies die immediately and the scavenger reclaims
them before they ever appear in `heapUsed` — an early build showed CoW and
structural at 28 MB vs 30 MB, essentially identical. Allocation *churn* is not
what separates these strategies. What separates them is the cost of **retaining
many versions at once**, which is the entire reason structural sharing exists;
if you never hold more than one version you don't need it, you could just
mutate. The replay buffer is what makes that cost real and measurable.

**6. Staleness is not corruption.**
A snapshot read legitimately returns a value that is a few milliseconds old.
That is correct behaviour, and it is *not* what the counter measures — a naive
"does this match the feed's latest value" check would report false positives in
all three modes, including the correct ones. The response carries `stale` and
`consistent` as separate flags for exactly this reason.

**7. The traffic simulator does not go over HTTP.**
Virtual clients call `performRead()` directly. The race lives in the cache, not
in the socket, and 2000 in-process HTTP clients invite `EMFILE` mid-demo.
`/api/prices/:symbol` calls the identical function.

**8. Act 2's latency gets worse, and that is the point.**
CoW is correct but costs ~55% more read latency at load, because `O(n)` writes
compete with reads for the same event loop. Act 3 gets correctness *and*
latency back. If Act 2 looked free, Act 3 would have no reason to exist.

---

## API

| | |
|---|---|
| `GET /api/prices/:symbol` | Read through the cache. Returns `price`, `seq`, `ts`, `stale`, `consistent`. |
| `GET /api/metrics` | SSE, one frame per 500 ms: hit rate, inconsistent reads, latency, heap MB, writes/sec, Big-O labels. |
| `POST /api/mode` | `{ "strategy": "mutable" \| "cow" \| "structural" }` — hot-swaps the cache, migrating live prices across representations. |
| `POST /api/traffic` | `{ "clients": 0–2000 }` |
| `GET /api/mode` | Current strategy and its complexity labels. |
| `GET /api/audit/:symbol?ago=<ms>` | Point-in-time read from the replay buffer. |

Metrics are suppressed for a 1 s warm-up after each mode switch, and the heap is
collected on swap (when `--expose-gc` is available) so each act starts clean.

## Layout

```
server.js            all backend logic — feed, three strategies, read path, simulator, SSE
public/index.html    single-file frontend, vanilla JS + inline CSS, Chart.js via CDN
```

The three strategies sit adjacent in `server.js` under `ACT 1` / `ACT 2` /
`ACT 3` banners, so the diff between them can be read on screen. Tuning
constants are at the top of the file — `FEED_INTERVAL_MS` and `UNIVERSE_SIZE`
are the two that move the numbers most.
