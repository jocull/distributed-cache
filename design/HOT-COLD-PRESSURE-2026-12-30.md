# Hot/cold pressure campaign — 2026-12-30

Tiering under sustained 128 KB–1 MB pressure (`TieredPressureTest`:
concurrent fill past an 8 MB hot budget under a running demoter,
concurrent verified reads while a snapshotter repeatedly captures and
installs into a follower, then a generation-1 rewrite sweep). The
harness reports latency quantiles, GC/heap deltas, demoter pass
durations, flush-queue high-water mark, and cold rotation counts
(`HotTierDemoter`/`FileColdStore`/`PartitionMap` now record
last/max durations for passes, rotations, and captures).

Host: 4 CPU / 7.9 GiB, eMMC storage, shared with unrelated workloads.
Numbers are evidence from this host, not product SLAs.

## Results

| Volume | Fill | Read p50 / p95 / max | Capture max | Max pass | Max rotation | Queue high-water | Flush failures |
|---|---|---|---|---|---|---|---|
| 32 MB | 0.15 s, 236 MB/s | 1.7 / 66 / 68 ms | 67 ms | 65 ms | 85 ms | 19 | 0 |
| 256 MB (paced 48 MB/s) | 5.4 s, 48 MB/s | 3.0 / 28 / 627 ms | 604 ms | 551 ms | 7.9 s* | 256 | 0 |
| 3 GB (paced 48 MB/s, `-Xmx6g`) | 254 s, 12.1 MB/s | 33 / 1.7 s / 106 s† | 106 s† | 106 s† | 19.1 s | 256 | 0 |

All volumes: every read byte-exact (FNV-1a), every snapshot install
verified into the follower, hot tier re-converged under budget, zero
flush failures. The 3 GB fill rate was flush-I/O-bound on the eMMC
(~12 MB/s), not lock-bound.

## Defects found and fixed

1. **Unbounded hot growth under write bursts.** The first 3 GB run
   OOM'd in ~16 s: one flush thread fsync'd every record
   (`FileColdStore.putLocked` called `channel.force` per record), the
   bounded queue saturated, demotion paused by design, and the hot tier
   grew at the fill rate. Fixes: no per-record force (the cold tier is
   non-durable — discarded on open, rebuilt from the Raft log), 4
   parallel flush workers (partitions lock independently; keys never
   double-flush), demote batch fraction 0.1 → 0.5 (passes only enqueue;
   disk work is off-thread). `77acf8c`.
2. **Flush-completion convoy.** `PartitionMap.completeDemote` called
   `coldStore.invalidate` while holding the map monitor; a rotation
   holding a partition lock for seconds stalled every flush completion,
   hence every write/read/capture. Decision now happens under the
   monitor, invalidation after releasing it, and it is
   version-conditional (`ColdStore.invalidateIfVersion`) so a deferred
   cleanup cannot reap a newer cold copy. `77acf8c`.
3. **Rotation stalls.** Rotation forced every new generation and the
   directory, holding a partition lock for 1–4 s (256 MB fill ran at
   6.8 MB/s); and it rewrote all-live segments wholesale. Fixes: no
   forces in rotation (the atomic move protects readers), and an
   all-live fast path that just rolls to a fresh generation. Rotation
   max at 32 MB: 1.19 s → 85 ms; at 256 MB passes 10.9 s → 551 ms.
   `66c922c`, `96749e7`.

## Observations (not fixed — recorded)

- **One 106 s stall at 3 GB.** Capture, demote-pass, and read maxima
  coincide at ~106 s and the worst rotation is 19 s. Single sample on
  a shared eMMC host; cause undetermined (disk-level stall is the
  leading hypothesis). Captures at GB scale also inherently materialize
  a full second copy of the state (cold decode) under the map monitor,
  so a slow disk directly stalls all traffic. A streaming/lock-free
  capture is a design change, not a pressure-test fix.
- **Flush queue pegs at 256/256** whenever fill outruns flush I/O.
  Demotion pauses rather than blocking apply (P4, deliberate). The
  hot budget is therefore soft under sustained bursts — recorded, not
  "fixed" by adding write backpressure.
- **Snapshot memory cliff (pre-existing, not tiering).** Snapshot
  serialization holds one full `byte[]` of the state
  (`RaftNodeBehaviorLeader.serializeSnapshotPayload`), and capture
  materializes another copy. GB-scale state cannot snapshot into a
  320 MB node heap with or without tiering; the `large-values` Jepsen
  suite sizes live state (keys × payload ≤ 20 MB) and stresses bytes
  *moved* instead.
- **GC.** At 3 GB the test JVM ran 147 collections / 13.4 s of GC time
  (G1, `-Xmx6g`); heap peaked at 3.8 GB (hot promotions + one capture
  transient). Humongous-block behavior at node scale is measured via
  `-Xlog:gc*=info,gc+age=trace` on the tiered Jepsen overlay, not
  here.

## Jepsen tiered runs (2026-12-30)

`large-values` against `docker-compose.jepsen.tiering.yml` (5 nodes,
320 MB heap, 40 MB hot budget, container-local cold, GC logging on):
**both GREEN** — `:linearizability :valid? true`, all 20 keys.

- 128 KB payloads (`RAFT_JEPSEN_PAYLOAD_BYTES=131072`): 180 s, 20 keys,
  2 chaos rotations with 30 s holds (forced snapshot installs).
- 1 MB payloads (`RAFT_JEPSEN_PAYLOAD_BYTES=1048576`): same shape;
  ~1.8 GB of writes moved through Raft + hot/cold promotion.
- Node GC logs show normal G1 young pauses under load; no OOM kills,
  no `:fail` data ops. Raw histories are gitignored
  (`jepsen/jepsen-data/large-values/`).

## `large-endurance` under tiering (2026-12-30)

384 keys × 128 KB payload (48 MB live state over the 40 MB hot budget),
20 ops/s target, 30 chaos cycles with 75 s holds, 3606 s. **GREEN**:
WGL `:valid? true` on all 192 keys, 4,573 data completions, 0 `:fail`
(12 read `:info`, 91 write `:info` — chaos-window retries),
throughput 1.27 ops/s (128 KB payloads through Raft replication are
slow), read p999 26.2 s.

Telemetry/GC from node logs: 17 compactions, 44 snapshot installs;
final per-node hot/cold telemetry up to `cold=335 entries,
demotions=600, maxPass=1123 ms, maxQueue=154, flushFailures=0,
rotations=4, maxRotation=328 ms, maxCapture=851 ms`; 6,715 young
pauses (p50 18.5 ms, max 1.81 s) and 1,942 full GCs (p50 109 ms,
max 1.46 s) — heap pressure is the cost of 128 KB entries in log +
state + snapshot transients at a 320 MB cap.

Two sizing/defect findings from this run:

- **256 KB variant OOM'd the nodes** (192 keys × 256 KB, attempted
  first): the 512-entry compaction trigger retains 128 MB of log
  payloads, followers lag seconds behind replication, so the
  all-live-witnesses-at-committed compaction gate never fired
  (0 compactions, 15 OOMs in 22 min). The 128 KB variant halves the
  trigger envelope to 64 MB and compactions fire.
- **Snapshot serialization OOMs degrade to appends.** 162
  `OutOfMemoryError` lines: `serializeSnapshotPayload` allocates a
  whole-state `byte[]` while the leader already holds log + state,
  and `try`-with-resources masked the OOM with
  `IllegalArgumentException` (self-suppression). Fixed: manual close,
  `Throwable` wrapped in `IllegalStateException` so the appends
  fallback is intentional and the cause stays visible
  (`RaftNodeBehaviorSerializeSnapshotTest`). The whole-state `byte[]`
  itself is a SNAPSHOTS.md design item, not fixed here.

## Spool re-run (stage 9, 2026-12-30)

Same `large-endurance` shape with spool-file snapshot streaming
(SNAPSHOTS.md stage 9): **GREEN** again — WGL `:valid? true`,
3,052 data completions, 0 `:fail` (118 read `:info`, 235 write
`:info`), throughput 0.84 ops/s. The fix's evidence:

| Metric | Before (in-memory `byte[]`) | After (spool files) |
|---|---|---|
| `OutOfMemoryError` lines | 162 | **0** |
| Snapshot capture failures | 162 | **0** |
| Compactions / installs | 17 / 44 | 6 / 24 |
| Full GCs | 1,942 | **108** |
| Young pauses | 6,715 | 3,175 |
| Final telemetry | `cold=335, demotions=600` | `cold=332, demotions=423, flushFailures=0` |

Trade-off: throughput fell 1.27 → 0.84 ops/s — spooling serializes
to the shared eMMC instead of memory. Correctness is unchanged and
the heap cliff is gone; if spool I/O ever dominates, the spool
directory can move to tmpfs (the cost returns as memory, bounded by
the number of concurrent transfers).

## The 106 s stall, attributed (2026-12-30)

Re-run at 1 GB with a new cold-share split in `PartitionMap.capture()`:

| Phase | Result |
|---|---|
| Fill | 1,026 MB in 44 s (23.3 MB/s) |
| Read + snapshot | GC +57 collections / **2.0 s**; worst GC pause **284 ms**, 0 full GCs |
| Capture | max 10,995 ms inside `captureState()`, of which **cold share 10,991 ms** (99.96%) |
| Read / pass / write maxima | 24.6 s / 24.6 s / 18.7 s — all waiting on the same monitor |
| Cold rotations | max 18,671 ms |

Attribution: the stall is **cold decode under the `PartitionMap`
monitor**, not GC and not a lock bug. `capture()` reads every cold
record from disk and decodes it into fresh `DataVersion`s while
holding the monitor, so writes, reads, and demote passes queue
behind it. Rotations amplify it: a rotation holds a partition lock
for seconds of disk I/O, and `entries()` waits on that lock while
holding the monitor. At 3 GB this compounds (four partitions, queue
saturated) into the single 106 s sample.

**Decision: do not decouple capture.** `captureState()` must be
atomic with the applied position and token records — a snapshot
pinned to a boundary must reflect exactly that state — and the
fetch-then-install pattern used for single-key reads cannot
revalidate a whole-state capture without reintroducing the torn-
capture window BUG-3/G8 closed. The cost is also bounded by
deployability: a snapshot of state larger than the heap cannot be
serialized anyway (see the memory-cliff note above), so a 3 GB
capture is outside any legal configuration — at the 48 MB state of
the endurance runs, `maxCapture` was 851 ms. Two-phase rotation
(lock release during rewrite) was considered and rejected for the
same reason: it changes the index-swap atomicity the rotation
currently gets for free, for a stall that only manifests at
non-deployable volumes.

**Annotated 2026-12-31:** the two-phase rotation was later
implemented as P5 (`SNAPSHOT-CAPTURE-REDESIGN.md` §4), user-approved
after that scope doc postdated this rejection. The index-swap
atomicity concern is addressed rather than traded away: the swap is
generation-guarded (a repoint only repoints entries still pointing at
the sealed generation; overwrites during the window move entries to
the fresh active generation and win), the sealed generation stays
readable until the repoint lands, and a phase-3 reap keeps the cold
directory bounded under overwrite churn. Capture stayed coupled (the
decision above stands); P5 caps the rotation lock-holds independently.
