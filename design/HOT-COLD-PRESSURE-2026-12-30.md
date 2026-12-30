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

## Next

- A full 1–2 h endurance run under tiering (e.g. `endurance-hot` on the
  tiering overlay) remains unattempted — hours-long exclusive window.
- The 106 s stall sample needs a second data point on an uncontended
  host before it can be attributed.
