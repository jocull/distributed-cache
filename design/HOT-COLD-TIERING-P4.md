# Hot/cold tiering P4 — bounded flush queue (spec)

**Status:** P4 implementation. Parents: `HOT-COLD-TIERING.md` (§10–§11),
`HOT-COLD-TIERING-P3.md` (demoter). Completes the §10 background-only
requirement: flushing no longer runs under `PartitionMap`'s monitor.

**One-line scope.** `HotTierDemoter` gains a bounded flush queue
(default capacity 256) and a dedicated `raftcache-flush` thread;
demotion becomes two-phase (`beginDemote` → `flushCold` → `completeDemote`)
so a slow disk never stalls apply or reads. Synchronous `PartitionMap.demote`
and pre-`start()` passes are unchanged.

## 1. Decisions

- **Pending-flush registration.** `beginDemote` snapshots the live hot
  entry and records `key -> version` in `pendingFlushes` (guarded by the
  map monitor). `setData`/`deleteData`/`expireData`/`persistData`/
  `flush`/`restore` clear it, so a completion that finds no registration
  knows the entry moved on. A second `beginDemote` for a pending key is
  refused.
- **Completion is version-checked.** `completeDemote` drops the hot copy
  only if it still holds exactly the flushed version; otherwise it
  invalidates the just-landed cold copy (so a write/delete during the
  flush cannot be resurrected by a stale cold record) and returns false.
  `failDemote` clears the registration after a flush failure so the next
  pass retries; the entry stays hot.
- **Queue is the pressure valve.** `enqueueDemote` uses a non-blocking
  `offer`; a full queue rolls back the registration and stops the pass.
  `queueDepth()` / `lastFlushAgeMillis()` expose the §10 queue metrics,
  and `PartitionMap.promotions()` counts cold reads.
- **Two modes, one pass shape.** Started: passes enqueue; the flush
  thread forces writes off the monitor and completes them. Not started:
  passes demote synchronously (the P2/P3 deterministic mode tests drive).
- **Lifecycle.** `start` launches the flush thread before the scheduler;
  `close` stops the flush thread first (bounded join), then the scheduler.
  Pending entries at close stay hot — the cold tier is discarded on
  termination anyway (parent §5).

## 2. Tests — `HotTierDemoterAsyncTest` (7)

Unchanged-entry completion; write-during-flush keeps the new version and
invalidates the stale cold copy; delete-during-flush does not resurrect;
`failDemote` allows a retry; duplicate pending refused; promotion
counting; async pass enqueues and the flush thread drains (low-watermark
batch, queue depth 0, all keys readable via promotion).
