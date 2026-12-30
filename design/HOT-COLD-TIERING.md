# Hot/cold tiered storage — design intent

Status: **DESIGN INTENT (2026-12-29) — P1–P4 landed.** Cold store,
`PartitionMap` wiring, background byte-budget demoter, and the bounded
flush queue (`design/HOT-COLD-TIERING-P4.md`) are in; all flag-gated,
default OFF (`-Dnode.hotCold.*`). Live 3-node smoke with tiering on:
demotion wrote cold segments on all nodes, reads promoted, rewrites
served correctly. §12 open questions remain open (read-promote is
always-promote; idle window is a node flag). Records the
clarified model so the tiered store is not mistaken for a durable
backing database. Follow-up #2 (durable Raft log, F2) is a separate
concern; see §4.

## 1. The model

`PartitionMap` entries live in one of two tiers:

- **Hot (memory).** Current and authoritative. Hot items are the fast path:
  every read/write that touches an entry pays memory latency.
- **Cold (disk).** A cache tier holding flushed copies of entries that
  have gone quiet. Disk storage **may be stale**: it is the version as of
  last flush, not necessarily the latest committed state.

The purpose is twofold: expand effective capacity beyond memory, and keep
actively worked-on items very fast. It is **not** a durability mechanism
and not 100% authoritative storage.

## 2. Promotion and demotion

- **Touch promotes.** A read or write against a cold entry fetches it from
  disk (slower first operation), installs it in memory, and serves from
  memory thereafter — the entry is *warm*. A write always allocates in the
  hot tier; writes never go to cold disk only.
- **Idle demotes.** An entry that stops being used (idle threshold) or
  when a capacity threshold is hit is migrated back out of memory to
  disk. Demotion flushes the current version first (flush-on-evict), so
  the cold copy is current as of eviction.

## 3. The staleness invariant

Because disk may lag memory, a cold read must never serve a stale value:

- Promotion-on-touch means a cold entry receives no writes while cold;
  any write re-promotes it to hot first.
- The only staleness window is an async flush racing a write. Disk
  records therefore carry the entry's version stamp, and a read that
  finds a disk copy behind the last committed version must not serve it
  (it should not happen under write-promote + flush-on-evict; the stamp
  is the guard, not the mechanism).
- Eviction of an entry whose flush has not landed is forbidden: the
  memory copy is the only current copy until the flush completes.

## 4. Relationship to F2 (durable Raft log)

Separate concerns, one shared seam:

- F2 guarantees an acked/committed entry survives a restart (WAL +
  snapshot). Tiering guarantees capacity and hot-path speed. Eviction
  is safe *because* the log/snapshot can reconstruct state — it is not
  itself a durability mechanism.
- Snapshot capture (`StateMachineBridge.getSnapshot()`) and adopt must
  read through **both** tiers; a snapshot built from hot memory alone
  would silently drop cold entries.
- Disk substrate (framing, fsync discipline) may be shared with the F2
  P1 WAL store, but the invariants differ: WAL is append-time ack
  durability; flush is capacity-driven and best-effort.

## 5. Node termination and rebuild

A terminated node loses its *complete* state — hot memory and the local
disk tier alike. The disk tier is per-node local storage, never shared or
replicated; nothing on a dead node's disk is a recovery source.

Rebuild is unchanged: the node restarts empty and reconstructs from
another machine (the leader) by log replication, or by snapshot install
when the leader has compacted past the join point. Tiering does not
alter that flow — the cold entries on the dead node are simply gone and
are re-derived from the log/snapshot like everything else. (This is the
same reason the tier is not a durability mechanism: see §4.)

## 6. Snapshot handling and placement

Tiering is an internal detail of the state machine; the protocol does
not change — no new wire types, no payload format change (the
`InstallSnapshot` payload stays the JDK-serialized `Snapshot`).

- **Capture (leader).** `getSnapshot()` must read through **both**
  tiers: hot memory plus cold disk. Total transfer size is unchanged —
  a snapshot is a full state dump, not a delta, and tiering does not
  compress it. Only capture latency changes (cold entries are fetched
  from disk while capturing). The capture-coordinate invariant
  (payload reflects the state at `lastIncludedIndex`/`lastIncludedTerm`)
  must hold regardless of which tier each entry came from.
- **Placement (follower).** Adopt installs the payload into the
  follower's `PartitionMap` as today; tiering sits below that API, so
  adopt sees a normal map install. Recommended placement: land entries
  in the **hot** tier and let the ordinary idle/capacity demotion rules
  age them out — cold-first placement would defer promotion cost but
  complicates adopt's atomicity guarantees. Recorded as a decision to
  confirm at implementation time, not assumed.

## 7. Reads are leader-only

No direct follower reads exist: a `CacheReadRequest` to a follower
replies `NOT_LEADER` (with a leader hint); only the leader serves
reads, after read-index quorum confirmation. Consequences:

- A follower's cold tier is never on a read path — it only affects
  apply/catch-up and snapshot capture if that node later becomes
  leader.
- The only read-latency concern is the **leader's** hot tier: a cold
  miss on the leader pays a disk fetch on first touch, then memory
  speed. Hot/cold is therefore a leader-internal performance matter,
  not a protocol or consistency one.

## 9. Storage on disk (proposed shape, not frozen)

Per-partition, append-only segment files — one segment set per
`KeyMap` partition, so flush/load work is naturally sharded and never
touches another partition's files:

- **Record**: key, version stamp, `expiresAt`, length-prefixed field
  payload (the `DataVersion` shape). Length-prefixed framing like the
  wire, but node-local only — no wire types, no `Snapshot` payload
  format. Reuse the F2 P1 WAL store's framing/fsync discipline if it
  lands first; otherwise a minimal length-prefixed encoding is enough.
- **Cold index**: an in-memory `key → (partition, segment, offset,
  version, size)` map for cold entries only. It is a *hint*, not
  authoritative state: it starts empty on every node start (the cold
  tier is discarded on termination, §5) and is rebuilt as entries
  flush. A read that finds no index entry is a miss, never an error.
- **Read path**: hot miss → cold-index lookup → read the record at its
  offset → check version and expiry (§3) → promote to hot. Writes
  invalidate the index entry (the disk record is now superseded) and
  allocate hot only.
- **Segment rotation**: when a segment exceeds a size (or age) cap,
  rewrite only live records (not superseded by a newer hot version,
  not expired) into a new segment and delete the old one. Without
  rotation, overwrites grow the cold tier without bound.
- **Flush durability**: a record is considered flushed once its
  `write()` has landed in the OS page cache — **no `force()`/fsync at
  all** (decided during pressure validation, 2026-12-30). The cold
  tier is not a durability mechanism: the index is in-memory and the
  constructor discards pre-existing segments on open, so an OS crash
  can only lose cold records that are re-derived from the Raft log,
  and a torn tail reads back as a CRC/length miss. A process kill
  keeps the page cache. An entry is never evicted before its flush
  is confirmed (§3).

## 10. Eviction tuning: stay under the memory ceiling

The hot tier is budgeted in **bytes, not entry count** (values are
`byte[]` maps of arbitrary size; count-based budgets overflow on a
storm of large items). Track an estimated hot size — key + payload
bytes plus a fixed per-entry overhead — and keep the budget at a
fraction of the heap (e.g. 50–60% of `-Xmx`, a node flag; Jepsen runs
at 320 MB heap, so the default must be safe there).

- **Watermarks, not thresholds**: demote in batches when hot size
  crosses a high watermark (~80% of budget), stop at a low watermark
  (~60%). Hysteresis avoids thrashing entries in and out on every
  access.
- **Candidate selection**: prefer idle entries (no touch within the
  idle window), largest first — byte-weighted LRU. A storm of large
  items should shed large idle entries fastest. Track last-accessed
  (read or write) per entry; the hot path already synchronizes per
  `KeyValue`, so an access stamp costs no new lock.
- **Background only**: demotion and flushing run on a dedicated
  background thread (like the existing TTL sweep), never on the node
  executor or the read path. Flushes go through a bounded queue
  (e.g. 256 records); if the queue backs up, demotion pauses rather
  than blocking apply or reads.
- **Correctness first**: a committed write is never rejected or
  delayed for tiering. If the budget is exceeded even while demoting,
  demotion accelerates; the budget exists so GC never has to rescue
  the hot tier. An entry whose flush fails stays hot and retries —
  eviction without a confirmed flush is forbidden (§3).
- **Metrics**: hot bytes/entries, cold-index size, flush lag and
  queue depth, promotion rate, demotion rate, high-watermark trips.

## 11. Storm of large items: rotate in and out, stay alive

A sudden burst of large writes must not grow the hot tier unboundedly
or stall the leader's apply path:

- Large entries are demote-first candidates (size-weighted selection,
  §10), so a storm sheds its own bulk quickly rather than evicting
  small hot entries one by one.
- Demotion runs in **batches** (e.g. 5–10% of budget per pass), each
  pass flushing only as far as the bounded flush queue allows; the
  high watermark re-triggers the next pass. Rotation speed is bounded
  by disk write throughput, not by the apply thread.
- Promotion is synchronous but single-entry: a cold read pays one
  disk fetch and then runs at memory speed. Reads never wait on the
  flush queue.
- If the flush queue stays full, demotion pauses and hot size may
  ride above the high watermark — that is the intended pressure valve.
  The failure mode to avoid is GC thrash from an unbounded hot tier,
  not a transiently hot one.

## 12. Open questions (undecided)

- Idle threshold and capacity trigger: absolute entry count, heap
  fraction, or a node flag? (§10 proposes a heap-fraction budget;
  the idle window is still open.)
- Read-promote: always promote on cold read, or read-through without
  promoting until a write touches it?
- Interaction with TTL/expiry: does a cold expired entry get reaped on
  load, or only on sweep?
