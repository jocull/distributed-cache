# Hot/cold stress validation — 2026-12-29

Volume/stress evidence for HOT-COLD tiering P1–P4 (`TieredLargeValueStressTest`,
`-Dtiering.stress.totalMB`, values cycling 128 KB / 256 KB / 512 KB / 1 MB,
hash-verified reads). Hot budget bounded (4 MB, 16 MB at 256 MB+).

| Volume | Entries | Write | Hot after drain | Demoted | Cold first-touch median | Hot median |
|---|---|---|---|---|---|---|
| 32 MB | 69 | 1.3 s (25 MB/s) | 3.93 MB / 4 MB | 46 | 969 µs | 15 µs |
| 256 MB | 548 | 72 s (3.6 MB/s) | 16.5 MB / 16 MB | 517 | 61 ms | 21 µs |
| 1 GB | 2,186 | 262 s (3.9 MB/s) | 6.3 MB / 16 MB | 2,173 | 46 ms | 16 µs |

All reads byte-exact (FNV-1a over the payload), every first-touch read
promoted, hot tier converged under budget at every volume. The 256 MB and
1 GB runs first failed/slowed on a real defect (below); both are green
after the fix (157 s and 523 s end-to-end).

## Defects found and fixed

1. **Rotation storm** (256 MB: 0.2 MB/s, 17 min). `FileColdStore.rotate`
   rewrote the *entire partition's* live set into one segment; once live
   bytes passed the cap, every append rotated again and rewrote
   everything. Fix: rotation packs only the segment being rotated across
   as many ≤cap generations as needed, other generations untouched
   (`d883c6b`). Regression pin: `liveSetBeyondTheSegmentCap_spreadsAcrossBoundedSegments`.
2. **Cold TTL sweep gap.** `PartitionMap.sweepExpired()` swept only hot
   KeyMaps; expired cold entries stayed indexed until a read or rotation.
   Fix: `ColdStore.sweepExpired` + `PartitionMap.sweepExpired` reaps both
   tiers (`e323b66`); stress pin: 8 × 256 KB cold entries expire off disk
   in one sweep.
3. **Sync demote vs async flush race.** `PartitionMap.demote()` bypassed
   the P4 pending-flush registration. Fix: it now goes through
   begin/flush/complete (`438e0dd`).

## Other observations

- Cold first-touch latency grows with volume (1 ms → ~50 ms): page-cache
  residency and the flush thread's `ColdStore` monitor during the drain.
  Correctness is unaffected; revisit if cold reads become the bottleneck.
- Concurrent writers (4 threads × 8 keys × 20 generations, 64 KB values,
  demoter running): no acknowledged write lost, final generations exact.
- Single entry larger than the whole hot budget demotes in one pass.
- Jepsen: `docker-compose.jepsen.tiering.yml` adds tiering to the
  battery (40 MB budget, container-local `/app/data`, no volumes —
  cold data dies with the container, per §5). Verified live: image built,
  all 5 nodes up with `hot/cold tiering ENABLED`, torn down cleanly. A
  full Jepsen battery (hours) was not run in this pass.
