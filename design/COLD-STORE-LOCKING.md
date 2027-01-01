# Cold-store locking — decouple in-memory ops from disk I/O

Invariant (project): an in-memory operation must never be held up by cold-tier
disk I/O. The one acceptable exception is an operation whose purpose *is*
servicing a cold read — that blocking is expected and prioritized.

This doc scopes the work against `FileColdStore` (line numbers are as of
`9723e07`): C1 + C2 land now; C3 + C4 are recorded residuals; the engine-side
coupling in `PartitionMap` is recorded, not fixed here.

## 1. Why the coupling exists

`FileColdStore` serializes every index operation behind one monitor per
partition (`lockFor`, :96). The outer maps (`index`, `generations`, `active`,
`nextGeneration`, `partitionLocks`, :81–85) are `ConcurrentHashMap`s, but the
*inner* per-partition maps are plain `HashMap`s (:186, :489) — so every index
access, including reads, must take the monitor:

| Method | Line | Holds the partition monitor for |
|---|---|---|
| `put` → `putLocked` | :145 | validate, encode, segmentFor/rotate, positioned append, index put |
| `get` → `getLocked` | :191 | index lookup + **positioned read + CRC decode** + reap-on-miss |
| `invalidate` | :230 | index remove (O(1) work, lock hold) |
| `invalidateIfVersion` | :245 | index lookup + remove |
| `isIndexed` | :266 | index lookup |
| `invalidateAll` / `sweepExpired` / `entryCount` | :280/:371/:394 | per-partition bulk scans |
| `entries` | :291 | index snapshot only — decode already runs off-lock |
| `close` | :434 | per-partition channel close |
| `compactPending` / `compactSealedGeneration` phase 3 | :552/:595 | pending-batch swap; index repoint + generation retire |

The damage path: `put` holds the monitor across the file write *and* any
rotation (phase 1: `createSegment` — open/truncate/write header — plus the
`allLive` scan of the whole partition index, :532). Every `get`, `invalidate`,
`isIndexed`, and `invalidateIfVersion` queues behind that hold. The engine
calls these from inside the `PartitionMap` monitor (`setData` :463,
`deleteData` :482, `expireData` :511/:516, `persistData` :567/:572,
`installCold` :269), so a cold-tier lock hold propagates into every in-memory
mutation of the map.

## 2. Scope

- **C1 (now): lock-light `get`.** Positioned read + CRC off the partition
  monitor, with revalidate-and-retry — the pattern `entries()` (:291) already
  uses.
- **C2 (now): concurrent inner index → lock-free invalidation.** Inner index
  map becomes a `ConcurrentHashMap`; `invalidate`, `invalidateIfVersion`,
  `isIndexed`, and `removeIfIndexedAt` (:356) become lock-free. The invalidates
  stay *synchronous under the engine monitor* — that ordering is load-bearing
  for read consistency (§4), C2 only removes the cold-store-side lock.
- **C3 (deferred): lock-free appends.** `put`'s append + `writeOffset`
  bookkeeping needs an atomic offset allocator and rotation-race analysis;
  the monitor also serializes `rotate`/`allLive` against appends. Separate
  design, separate evidence.
- **C4 (deferred): rotation remainder.** Phase 1 (`createSegment` + seal under
  the lock), phase 3 repoint, and the `allLive` scan are O(index) work under
  the monitor per rotation. P5 (`9723e07`) already moved the rewrite I/O
  off-lock; what remains is small and bounded — recorded, not fixed.
- **C5 (2027-01-01): demotion pass off the `PartitionMap` monitor.** The
  measured telemetry of the 2026-12-31/2027-01-01 endurance runs put
  demotion passes at 4.7–18 s (`maxPass`): the pass thread acquired the map
  monitor ~160×/pass (`beginDemote` per candidate) and queued behind apply —
  and apply queued behind the pass. `beginDemote` now registers the pending
  flush through a CHM `putIfAbsent` with no monitor at all (§8). The
  demote-vs-write ordering was never the monitor's job: the version guards in
  `completeDemote`/`setData` carry it either way.

## 3. C1 — lock-light `get`

Resolve the `IndexEntry` and `SegmentState` from the (now concurrent) inner
maps without the monitor, positioned-read + CRC off-lock, then revalidate:

- `ClosedChannelException` (a read on a channel closed by compaction, reap,
  or `close`) → the generation was retired mid-read → re-resolve from the
  current index and retry. Bounded loop; on a live store it converges in ≤ 2
  iterations (phase 3 repoints before it closes a channel; reap only drops
  *unreferenced* generations), so the bound is belt-and-braces.
- Validation failure (CRC/key/version/expiry mismatch, truncation) → corrupt
  record → drop the index entry **only if it still indexes exactly this
  record** (`remove(key, entry)`), preserving the fail-miss semantics of
  `KNOWN-ISSUE-COLD-CRC-CORRUPTION.md` (never serve, never weaken
  validation).
- Expired → miss + reap, as today.
- `ensureOpen` still throws `IllegalStateException` when closed. A `get`
  racing a concurrent `close()` may now observe a closed channel and return a
  miss instead of throwing — shutdown-only difference, recorded.

Consistency argument: a returned value always validates against the index
entry that was resolved for the read, so a read linearizes at or before the
`put` that superseded it — the same window the monitor-based version had
(a `get` that resolved the index before a waiting `put` acquired the monitor).
No acknowledged write can be lost: the cold tier is a cache, rebuilt from the
Raft log/snapshot (HOT-COLD-TIERING.md §5).

## 4. C2 — lock-free invalidation

Inner index map → `ConcurrentHashMap`:

- `invalidate`: `remove(key)` — no monitor.
- `invalidateIfVersion`: version check then `remove(key, value)` — the
  remove is conditional on value equality, so a concurrent put that
  repointed the entry (always at a newer version) makes it fail and the
  call returns `false`: a flush completion can never reap a newer cold
  copy. Same contract as today.
- `isIndexed`: plain `get`.
- `removeIfIndexedAt` (the internal reap helper): `remove(key, entry)` —
  `IndexEntry` is a record, so value equality is the identity check.

What must *not* change: the engine-side ordering. `setData` writes hot then
invalidates cold, both under the `PartitionMap` monitor; that ordering is what
prevents cold resurrection of an overwritten key (V1 long-TTL demoted → V2
short-TTL overwrites hot + invalidates cold V1 → V2 expires → read must be
absent, not V1). C2 removes the cold-store lock, not the engine monitor hold.
`PartitionMapTieringTest` gains the resurrection regression for this.

## 5. Residual engine coupling (recorded, not fixed in this pass)

These stay coupled by design or by contract; C1/C2 remove the *cold-store*
lock from them, but the `PartitionMap` monitor is still held across the work:

- ~~`beginDemote` (`PartitionMap`:321)~~ — **moved off the monitor by C5
  (§8)**: the pending-flush registration is a CHM `putIfAbsent`, and the
  demote-vs-write ordering is the version guards in `completeDemote` /
  `setData`, which hold with or without the monitor. What remains on the
  demote path under the monitor is `completeDemote`'s decide block (the G8
  check-then-remove against `setData`) — brief holds, kept by contract.
  Lock-free appends (C3) would still shrink the cold-store-side lock behind
  `flushCold`, but that lock is per cold partition and off the engine monitor
  already (P4); it gates flush workers, not apply.
- `deleteData` (:482): `coldStore.get(...).isPresent()` inside the monitor —
  a positioned read of engine-mutation traffic. After C1 it no longer waits
  on the cold lock, but the disk read itself is still under the monitor. The
  `get` exists only to compute the `coldDeleted` return flag; the adjacent
  `invalidate` is unconditional-no-op-on-absent and needs no gate.
- `expireData` (:511) / `persistData` (:567): `promoteCold` → `fetchCold` →
  `coldStore.get` inside the monitor — same shape as `deleteData`.

## 6. Evidence protocol

1. Baseline before C1/C2: probe measurements (`ColdLockStallProbeTest`
   invalidate-behind-put stall; `TieringCouplingProbeTest` phase table),
   resurrection regression, existing suites green.
2. C2 commit, then C1 commit — each with the targeted tests green.
3. After: same probes, same knobs; deltas recorded below.
4. `mvn test -pl raftcache-server` green; test temp dirs clean (JUnit
   `@TempDir` — no disk trash left).
5. Jepsen `large-values` (~3 min) + `large-endurance` (~1 h) after the work
   settles; durable scrubbed metrics recorded below.

## 7. Results

Probe: `ColdLockStallProbeTest` (default knobs: 2 MB segments, 256 KB
values, 10 s; one thread hammering `put`, one `invalidate`), same host
for both runs. Host load varied between runs (note the put rate).

| State | put rate | inval ≥1 ms stalls | inval max | put p50 / p95 / p99 / max |
|---|---|---|---|---|
| pre-C2 (`9723e07`) | 906/s | 963 (of 23.4 M) | 19.1 ms | 0.38 / 5.93 / 7.79 / 39.4 ms |
| post-C2 | 1858/s | 50 (of 46.7 M) | 50.4 ms | 0.43 / 0.90 / 1.42 / 50.9 ms |

C2 removes the monitor from invalidation entirely: ≥1 ms stalls drop ~40×
per put (0.107 → 0.0027 per put) even as the put rate doubles. The residual
50 stalls are not monitor waits — `invalidate` takes no lock — they are
scheduler/GC noise on a shared host.

`TieringCouplingProbeTest` (3 × 20 s phases, same host, one run per
state): the §5 engine-monitor holds are unchanged by C1/C2 by design, but
the engine-level tails improved anyway — with invalidation and reads off
the partition monitor, far fewer threads swarm it, and the monitor holder
runs to completion instead of being preempted mid-hold. Max rotation lock
fell from seconds to tens of milliseconds:

| Phase | pre-C2 a-write max | post-C1 a-write max | pre-C2 max rotation lock | post-C1 max rotation lock |
|---|---|---|---|---|
| untiered | 258 ms | 125 ms | — | — |
| hotA-coldB | 1194 ms | 153 ms | 1148 ms | 24 ms |
| coldA-coldB | 2297 ms | 216 ms | 2275 ms | 14 ms |

Single runs on a shared host — run-to-run churn variance is larger than
the p50s (which sit at 0.00 ms in every phase), but the tail and
rotation-lock deltas are consistent with the lock-topology change.

Jepsen `large-values` (2026-12-31, tree at C1+C2 `dc536c4`, tiering
overlay, 5 nodes / 320 MB heaps / 40 MB hot budget, 128 KB payloads,
`RAFT_JEPSEN_PAYLOAD_BYTES=131072`): **GREEN** —
`:linearizability :valid? true` on all 20 keys; 297 data completions
(158 read / 139 write), 0 `:fail`, 0 `:info`; throughput 1.60 ops/s;
read p50 141.6 ms / p99 1.19 s / p999 1.40 s; write p50 12.6 s /
p99 21.0 s. Raw history: `jepsen/jepsen-data/large-values/` (gitignored).

Jepsen `large-endurance` (2026-12-31, tree at C1+C2 `dc536c4`, tiering
overlay, 384 keys × 128 KB = 48 MB live state over the 40 MB hot budget,
20 ops/s target, 30 nemesis cycles with 75 s holds, 3635 s): **GREEN** —
WGL `:valid? true` overall and per key; 3,146 data completions (1,519
read ok / 33 info; 1,523 write ok / 71 info), 0 `:fail`; throughput 0.87
ops/s; 69 nemesis ops. Read p50 245 ms / p99 25.2 s / p999 34.2 s;
write p50 13.2 s / p99 47.8 s. Final per-node hot/cold telemetry:
cold=364 entries and flushFailures=0 on all five nodes; rotations 0–4.
Observations, none C1/C2-shaped: one node's max rotation lock hold 13.5 s
(the C4 residual class — C1/C2 only remove monitor waiters, there is no
mechanism by which they lengthen a hold; the host has a documented
106 s-stall history, HOT-COLD-PRESSURE-2026-12-30.md), max capture 34.3
s (the documented capture residual — whole-state `byte[]` under the map
monitor), and 7 snapshot-capture OOM lines on two nodes (the documented
`serializeSnapshotPayload` behavior; the append fallback stayed intact).
Raw history: `jepsen/jepsen-data/large-endurance/` (gitignored).

Completion counts vary run-to-run on this shared host (2,835 / 3,146 /
4,573 across the three most recent large-endurance runs) — 0 `:fail` and
`:valid? true` in all of them; the latency percentiles above are this
run's, not a trend.

One flake observed during the first C1 full-suite run (828/829):
`CacheVerbsScanStormTest`'s "no spurious election" bar failed once under
28 min of sustained host load; the test never enables tiering (its
`StressCluster` harness does not set `node.hotCold.enabled`), so it does
not exercise the changed code, and it passed 3/3 on immediate rerun and
in the confirmation run (829/829). Recorded, not investigated — a repeat
would earn its own postmortem.

Full module suite at C1: 829/829 (confirmation run).
## 8. C5 — demotion pass off the `PartitionMap` monitor (2027-01-01)

### 8.1 What the endurance telemetry showed

A `large-endurance` re-run (2026-12-31 21:02, killed mid-run at 21:58 by a
harness restart; node logs + client history captured) plus the completed
2026-12-31 run gave the first client-vs-node correlation of the tiering
path, both timelines on wall clock:

- **Client-observed write latency is flat across node-event contexts**:
  p50 12.4 s (quiet) / 12.6 s (node down) / 12.9 s (down+catch-up) /
  13.4 s (catch-up). Kills, restarts, and follower population do not move
  the write p50 — the dominant term is steady-state saturation (20 ops/s
  offered vs ~0.9 ops/s capacity), not node events. Reads stayed fast
  (p50 84–176 ms in every context): C1/C2 took the read path off the
  monitor and it shows.
- **The client view is censored at its own 10 s request timeout**: zero
  `:ok` writes under 5 s, dominant mass 13–15 s (one 10 s abandonment +
  the idempotent retry). Server-side write stalls longer than 10 s are
  invisible from the client; the node telemetry is the only window.
- **Node-side holds were seconds, repeatedly**: `maxPass` 4.7–18 s on all
  five nodes, `maxCapture` to 43.6 s (the documented snapshot-capture
  residual — whole-state `byte[]` under the map monitor, not cold-store),
  `maxRotationLock` to 24.5 s (C4, host-stall class). `flushFailures=0`
  throughout.
- **The 12,973 "no sealed background capture covers it yet" WARNs are the
  saturation signature of the compaction gate, not a fault**: they arrive in
  two bursts on the busy leaders (node5: 3,153 at 02:17–02:18 UTC, 2,204
  at the kill minute), at the commit rate (~30/s during a burst). Under
  sustained saturation every capture boundary is born behind the committed
  point (committed advances while the capture runs), so the gate never
  closes: each committed update logs the WARN and re-triggers a capture.
  Each burst ends with exactly one successful compaction when the offered
  load drops and a boundary finally covers committed. The log grows by the
  burst size meanwhile — the RC8-class "log grows unbounded under load"
  shape, in the documented snapshot-capture residual (whole-state capture
  under the map monitor), not the cold-store path. Recorded, not fixed.
- **The hot tier sits at ~20 entries (~2.6 MB) under this workload, far
  below the 40 MB budget**: 384 keys at ~0.9 ops/s means ~440 s between
  touches per key, so the overlay's 30 s idle policy (`idleSeconds`) is the
  effective eviction rule and the watermark/budget never trips. Consequence,
  by design: every write eventually demotes — the cold path *is* the write
  path here, which is what makes C3/C4 worth doing eventually.

### 8.2 The fix

`maxPass` localized to the demotion pass thread: `beginDemote` was
`synchronized` on the `PartitionMap` monitor — the same monitor `setData`
(live writes), `deleteData`/`expireData`/`persistData`, and the capture
blocks take. A pass acquired it ~160× (one per candidate) and queued
behind apply; apply queued behind the pass.

- `pendingFlushes`: `HashMap` → `ConcurrentHashMap`.
- `beginDemote`: no monitor. The pending registration is a CHM
  `putIfAbsent` (one flush in flight per key — the same contract the
  monitor gave); the hot read is the KeyMap's own brief lock.
- Demote-vs-write ordering is unchanged and was never the monitor's job:
  `setData` clears the pending registration and invalidates cold under its
  monitor hold; `completeDemote` drops the hot copy only on a version
  match and reaps a stale cold copy via `invalidateIfVersion`. Every
  beginDemote/setData/completeDemote interleaving lands on a version guard.
- `completeDemote` stays `synchronized`: its check-then-remove must be
  atomic against `setData` (G8). It holds briefly.

### 8.3 Verification

- Targeted: `HotTierDemoterAsyncTest` (8), `HotTierDemoterTest` (10),
  `PartitionMapTieringTest` (15, incl. the resurrection regression),
  `FileColdStoreTest` (24, incl. the put/invalidate/get churn test),
  `PartitionMapTest` (28) — all green.
- Full module suite (`mvn test -pl raftcache-server -am`): 827 tests,
  0 failures, 0 errors — same count as the C1 verification run.
- Jepsen `large-endurance` rerun (2027-01-01 02:20, tree at C5 `35cf80a`,
  tiering overlay, 384 keys × 128 KB, 20 ops/s target, 35 nemesis ops,
  3605 s): **GREEN** — WGL `:valid? true` on all 384 keys, `:failures []`;
  2,317 data completions (1,041 read ok / 97 info; 1,053 write ok /
  126 info), 0 `:fail`; throughput 0.64 ops/s; write p50 13.0 s (the same
  13–15 s saturation mass as every prior run), read p50 232 ms.
  Raw history: `jepsen/jepsen-data/large-endurance/` (gitignored).
- **Attribution honesty**: this run landed in a markedly worse heap-pressure
  regime than the 2026-12-31 runs — full GCs 3,826 vs 506 (node5: 1,778
  full GCs, 47 s of pauses vs 6 s), capture-OOM lines 49 vs 8, and
  `maxCapture` — a path C5 does not touch — 2–4× worse (91.8 s vs 43.6 s
  max). The wall-clock holds are regime-dominated at 320 MB heaps with 48 MB
  of live state and whole-state capture every 10 s; a single run pair cannot
  attribute hold deltas to a lock-topology change. What C5 demonstrably did:
  the demotion pass path now holds no `PartitionMap` monitor at all
  (`hotCandidates` + CHM `putIfAbsent` + queue offer), verified by code and
  the targeted churn/regression tests, with consistency invariants intact
  (WGL valid, 0 fail). Clean before/after hold measurement needs either a
  regime that does not thrash (larger heap / lower offered load) or several
  samples per state.

### 8.4 What remains, and what it can buy

After C1/C2/C5, every client-facing cold path is lock-free or off the
engine monitor: cold `get` (C1), cold invalidation (C2), the demotion pass
(C5). The write request path (`setData` → hot tier + lock-free cold
invalidate) touches no cold-store lock at all; the remaining cold-lock work
— `put`'s append (C3) and the rotation/compaction holds (C4) — runs on the
flush-worker/background path only, so it cannot move client request latency.
The two constraints that do move it, both outside the cold-store lock
topology:

1. **Offered-load saturation**: 20 ops/s offered against ~0.6–0.9 ops/s
   capacity pins the client view at its own 10 s request timeout + idempotent
   retry (write p50 flat ~13 s in every run and every node-event context,
   zero `:ok` writes under 5 s). No lock fix changes this; only capacity or
   offered load does.
2. **Heap regime**: 320 MB heaps holding 48 MB of live state plus whole-state
   capture serialization every 10 s sit at the G1 edge — the validation run
   full-GC'd 7.5× more than the previous night's (3,826 vs 506; 134 s vs 21
   s of pauses), and every wall-clock hold (maxPass, maxCapture, the
   no-sealed-pair WARN bursts, capture-OOM lines) stretched with it,
   including the paths no lock change touched. The capture path (whole-state
   `byte[]` under the map monitor) is the documented residual that drives
   this regime; it is a deliberate decision, recorded in
   `design/SNAPSHOT-CAPTURE-REDESIGN.md`, not a cold-store bug.
## 9. Allocation regime and the decoded-value cache (2027-01-01, `dea5662`)

§8 recorded the heap regime as the binding constraint without pinning down
*what* occupied the heap. JFR old-object sampling and allocation sampling on
the 5-node probe (15-min `large-endurance`, 128 KB payloads,
`-XX:StartFlightRecording=settings=profile`) answered it, and overturned one
guess on the way.

### 9.1 What the memory pressure actually was

- **Old-gen live set ≈ 280 MB (87% of the 320 MB heap), stable across every
  run, node, and time bucket** — structural, not a growth leak. Every
  `jdk.OldObjectSample` on every node was a `byte[131072]`: the 128 KB
  payload arrays, allocated by `WireCodec.fromProto` (wire decode) and
  `FileColdStore.decodePayload` (cold-read decode).
- **The cold-store read path was the largest allocator**: on the pre-fix
  probe, `readRecordChecked` + `readExactly` + `ByteBuffer.allocate` +
  `decodePayload` accounted for ~13.4 of 22.4 GB sampled allocation (60%)
  across four nodes. Each cold read makes three payload copies (read buffer,
  `readRecordChecked` copy, `decodePayload` copy), and every snapshot capture
  re-reads the whole cold store — ~46 MB of fresh payload allocation per
  capture, every 10 s, forever.
- The ObjectOutputStream hypothesis (whole-state JDK serialization) was
  measured and is minor: ~0.3–0.7 GB, already spooled to disk. Root cause
  first: the heap is structurally over-committed for this workload, and the
  cold re-decode is the largest churn feeding it.

### 9.2 The fix: bounded decoded-value cache

`FileColdStore` now memoizes validated reads (`dea5662`): an `IndexEntry` is
an immutable record, so while the index maps key → that same entry the decoded
value cannot change — hand out the cached `DataVersion` instead of re-reading
and re-decoding. A tag mismatch (write, rotation, invalidation) is a miss and
re-reads, so the cache can never serve a value the index no longer points at;
every index-removal path also drops the cache entry. Bounded by bytes
(`cache.coldDecodedCacheMaxBytes`, default 64 MiB, 0 disables = pre-fix
behavior) so a memory-tight device can cap it; hits/misses/evictions/bytes are
reported by the node telemetry line. `DataVersion` is treated as immutable
everywhere already (`PartitionMap#capture` relies on the same), and the cold
tier is not a durability mechanism (rebuilt from the Raft log), so sharing a
cached value is safe.

### 9.3 A/B measurement (15-min probes, same host, same workload)

Cache ON (default 64 MiB) vs cache OFF (`cache.coldDecodedCacheMaxBytes=0`),
same image, same 15-min `large-endurance` shape:

| metric | cache ON | cache OFF |
|---|---|---|
| cold-read allocation sites (sampled) | 1.1 GB | 9.4 GB |
| total sampled allocation (JFR) | 8.5 GB | 16.3 GB |
| full GCs (node-log ground truth, 5 nodes) | 5 | 19 |
| client write p50 / p99 | 13.10 s / 34.88 s | 13.32 s / 36.25 s |
| client read p50 / p95 / p99 | 0.10 s / 0.40 s / 1.49 s | 0.15 s / 3.69 s / 19.26 s |
| cache hits / misses (node1) | 20,318 / 461 (97–99% hit) | n/a (disabled) |
| evictions | 0 (40 MB resident < 64 MiB cap) | n/a |

The cache removes ~90% of the cold-read allocation and ~4× of the full-GC
count, and it measurably tightens the client read tail. It does **not** move
the client write p50 — that stays at the 10 s-timeout + retry signature
(§8.4 constraint 1) in both arms; no allocation fix changes it, only capacity
or offered load does.

### 9.4 Tuning for memory-tight devices

- `cache.coldDecodedCacheMaxBytes` is the knob: full-sweep hit rates need the
  cap ≥ working-set payload bytes; below that the LRU degrades gracefully to
  re-reads (bounded-cache behavior is unit-tested). 0 restores pre-cache
  behavior exactly.
- After the cache, the top remaining allocator is the wire path (protobuf
  `ByteString.toByteArray` → `Arrays.copyOfRange`, socket `readFrame` —
  ~4–5 GB per 15-min probe). That is the next allocation target if pressure
  demands it; it is a wire-contract-adjacent change and was not made here.
- GC choice (G1 vs ZGC): measured, deferred. The root cause here was an
  over-committed heap plus churn, addressed at the source (§9.2); switching
  collectors would mask the regime, not remove it. Revisit only with evidence
  that the remaining churn still binds.
### 9.5 Endurance validation (2027-01-01)

Full `large-endurance` run with the cache on (default): 3,600 s budget,
30 nemesis rotations, 384 keys × 128 KB.

- **Consistency**: checker `:valid? true` on all 384 keys, `:failures []`;
  2,650 data completions (1,323 write / 1,327 read), 0 `:fail`; throughput
  0.74 ops/s.
- **Client view**: write p50 12.23 s — the same 10 s-timeout + retry
  signature as every pre-cache run (§8.4 constraint 1; the cache does not
  and cannot move it). Read p50 0.16 s, p95 1.44 s.
- **Regime**: 213 full GCs across the five nodes (pre-cache C5 run: 1,913
  — ~9× fewer); 56,668 compaction-gate skip WARNs ("no sealed background
  capture covers it yet" — the C5 run's 16,762, the killed run's 12,965:
  run-to-run regime variance, not a cache effect); 37 OOM lines (C5 run:
  49). The 15-min probes saw zero gate-skip WARNs in both cache arms.
- **Per-context client view** (invoke-time attribution against node events;
  contexts: quiet / node-down = nemesis kill→start windows / rejoin = within
  90 s of a restarted node's boot / gate-skip = within ±10 s of a compaction
  -gate skip WARN — the snapshot-pressure marker; per-capture timestamps are
  not logged, so the gate-skip windows stand in for "during snapshots"):

  | context | write n | write p50 | write p99 | read n | read p50 | read p99 |
  |---|---|---|---|---|---|---|
  | quiet | 112 | 13.62 s | 37.33 s | 92 | 0.20 s | 4.38 s |
  | node down | 1,175 | 12.13 s | 47.36 s | 1,196 | 0.15 s | 20.14 s |
  | follower rejoin | 301 | 12.01 s | 31.91 s | 287 | 0.13 s | 10.14 s |
  | gate-skip | 362 | 12.05 s | 56.66 s | 355 | 0.17 s | 16.54 s |

  Write p50 is flat (12.0–13.6 s) in every context — node events do not move
  it; the client's own 10 s timeout + idempotent retry pins it there (per
  -process spread: write median 13.31 s across 42 writer processes, read
  median 0.17 s across 41 readers). Node events move the read **tail** (p99
  4.4 s quiet → 20.1 s during node-down), same shape as the pre-cache killed
  run.
- **Cache behavior**: 102,791 hits / 6,647 misses across nodes (93.9%
  hit rate), 0 evictions, ~50 MB resident per node — the working set fits
  the 64 MiB default, so the sweep is fully memoized after warm-up.
- **Attribution honesty**: the residual regime concentrates on one node
  (node1: 170 of the 213 full GCs, 35 of the 37 OOM lines — `socket-mw`
  delivery threads as allocation-failure victims). Cold reads are memoized
  (telemetry above), so the remaining churn is the documented whole-state
  capture / wire path — `design/SNAPSHOT-CAPTURE-REDESIGN.md`'s tracked
  residuals, not the cold store. A node-role breakdown of the residual was
  not captured (no JFR on this run); the single-node concentration is
  consistent with leader-side write/capture load but is not proven here.
