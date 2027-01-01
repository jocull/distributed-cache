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

- `beginDemote` (`PartitionMap`:321) → `coldStore.put` (:350): the
  flush-on-evict contract requires `put` to return before the hot copy is
  dropped, so the append (and any rotation) happens under the engine monitor.
  Lock-free appends (C3) would shrink this but not remove it — the monitor
  hold is the contract, not the lock.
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