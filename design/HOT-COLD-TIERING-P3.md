# Hot/cold tiering P3 — the background demoter (spec)

**Status:** P3 implementation. Parents: `HOT-COLD-TIERING.md` (§10–§11),
`HOT-COLD-TIERING-P1.md` (store), `HOT-COLD-TIERING-P2.md` (wiring).
P3 turns the P2 `demote(key)` primitive into a policy. Still flag-gated,
default OFF (same `-Dnode.hotCold.*` opt-in as P2).

**One-line scope.** `HotTierDemoter`: byte-budgeted, watermarked,
idle-first largest-first batch demotion on a daemon thread, driven by
last-access stamps and byte estimates on `KeyValue`.

## 1. Decisions

- **Budget in estimated bytes, not counts.** `KeyValue` carries
  `lastAccessedMillis` (stamped on set/update-expiration/restore, and on
  live `KeyMap.getEntry` reads — internal capture/liveKeys/sweep reads
  do not stamp) and `estimatedBytes` (key + field name/value bytes + 64
  per entry). `PartitionMap.hotCandidates()` / `hotBytes()` /
  `hotEntryCount()` scan the live hot tier for the demoter; the hot path
  does no accounting.
- **Pass rules.** Eligible = over the high watermark (all entries) or,
  below it, idle only (age ≥ `idleMillis`). Sort: idle first, largest
  first, then least-recently-touched, then key (deterministic). Over
  budget: demote until the batch cap (`batchFraction` of the budget) is
  spent or remaining bytes reach the low watermark. Under budget: idle
  only, batch-capped. A flush failure (`PartitionMap.demote` propagates)
  stops the pass — the entry stays hot and retries next pass.
- **Background only.** `start(interval)` runs passes on a daemon
  `raftcache-demote` thread (the TTL sweeper's shape); a throwing pass is
  logged and the cadence continues. `demotePass()` is public for tests
  against a pinned clock.
- **Node flags.** Budget: `-Dnode.hotCold.budgetBytes` (explicit) else
  55% of `-Xmx` (the §10 proposal; Jepsen's 320 MB heap → ~176 MB).
  Watermarks fixed at 0.8/0.6, batch 0.1; `-Dnode.hotCold.idleSeconds`
  (default 60) and `-Dnode.hotCold.demoteIntervalSeconds` (default 10).
  The demoter closes in teardown before the cold store.
- **Metrics (P3 slice).** Demoter counters: `passes`, `demotions`,
  `highWatermarkTrips`, `flushFailures`. Hot bytes/entries come from
  `PartitionMap`; cold count from `coldEntryCount()`. Flush-queue depth
  and promotion rate have no queue/promotion counter yet — see §2.

## 2. Deferred

- **Bounded flush queue (§10).** Demotion still calls the forced
  `ColdStore.put` synchronously under `PartitionMap`'s monitor (the P2
  contract). The queue will decouple flush from the monitor and batch
  fsyncs; until then a slow disk stalls apply by one fsync per entry,
  batch-capped per pass. Tracked as P4, not silently dropped.
- **Promotion-rate metric** and a per-partition rotation policy — both
  ride the queue/metrics pass.
