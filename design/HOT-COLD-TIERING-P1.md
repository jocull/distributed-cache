# Hot/cold tiering P1 — the cold store (spec)

**Status:** P1 implementation. Parent: `HOT-COLD-TIERING.md` (design intent,
§§9–11 proposed shape). P1 is the store only: inert until a later phase wires
it, so it introduces **no production behavior change** — no `PartitionMap`
change, no flag, no `NodeMain` change, no wire change. The in-JVM suite stays
hermetic; tests write only to JUnit `@TempDir`.

**One-line scope.** A `ColdStore` interface + a `FileColdStore` that appends
version-stamped `DataVersion` records to per-partition segment files, serves
them through an ephemeral in-memory cold index, and rotates segments —
plus `FileColdStoreTest`. No promotion, no demotion, no eviction policy.

## 1. What P1 is / is not

**Is:** the disk tier of `HOT-COLD-TIERING.md` §9 — the place a demoted entry
will land, and the place a cold read will fetch from. Entry-oriented: the
caller (`PartitionMap`/`KeyMap`, in a later phase) already holds a
`DataVersion`, so the store takes one and hands one back, rather than the
byte-oriented shape `SnapshotStore`/`WALStore` use for opaque payloads.

**Is not (hard scope):**
- Not wired into `PartitionMap`, `KeyMap`, `StateMachineBridge`, or
  `DistributedCache`. Nothing in the live path calls it.
- Not a durability mechanism (`HOT-COLD-TIERING.md` §1/§4/§5): the cold
  index starts empty on every open and segment files are discarded on open.
  A terminated node loses its cold tier exactly like its hot memory; state
  is re-derived from the Raft log/snapshot.
- No eviction policy: no byte budget, watermarks, idle window, flush queue,
  or background thread (§10–§11). Those are P2/P3 wiring decisions, still
  open in the parent doc.
- No fsync batching: `put` forces its segment before returning (see §4), so
  "put returned" *is* the flush confirmation §3 requires. Grouped flushes
  arrive with the queue, if they arrive.

## 2. API — `ColdStore`

```java
public interface ColdStore extends AutoCloseable {
    void put(int partition, String key, DataVersion value);      // append + force; then indexed
    Optional<DataVersion> get(int partition, String key);        // hot-miss -> cold lookup; version/expiry checked
    void invalidate(int partition, String key);                  // write/delete: disk record superseded
    void invalidateAll();                                        // FLUSHALL: every index entry superseded
    Map<String, DataVersion> entries(int partition);             // live cold entries of one partition (capture)
    int entryCount();                                            // indexed cold entries, all partitions
    @Override void close();                                      // force + release segment files
}
```

- `put` is the flush-on-evict seam: the record is durable in the OS-visible
  file (forced) and indexed **only after** the write lands. An entry is
  never considered flushed before its `put` returns (§3 of the parent doc).
- `get` returns the stored `DataVersion` (data, version stamp, absolute
  expiry) only when the record at the indexed offset passes the CRC, names
  the requested key, carries the indexed version, and is unexpired. Any
  failure is a miss (`Optional.empty()`), never an exception and never a
  stale serve; the index entry is dropped. A read that finds no index entry
  is a miss too (§9).
- `invalidate` drops only the index entry; the on-disk record becomes
  superseded garbage, reclaimed by the next rotation. Writes allocate hot
  only and invalidate — they never update a cold record in place.
- `entries` is the capture seam: snapshot capture reads through both tiers,
  so it needs the cold half per partition. Expired/corrupt records are
  reaped during the scan, like on `get`.
- Argument validation like the sibling stores: null key/value, negative
  partition, or a negative version is `IllegalArgumentException`. Use after
  `close()` is `IllegalStateException`.

## 3. File layout — `<dir>/cold-<partition>-<generation>.seg`

Per-partition segment sets, so flush/load work never touches another
partition's files (§9). The generation increments on rotation; a partition
may hold several live generations (rotation packs the rotated segment
across bounded generations — see `HOT-COLD-STRESS-2026-12-29.md`).

**Header** (offset 0): 8-byte magic `RAFTCLD1` + 1 version byte (`1`),
written when a segment is created. It is a format marker only: never read
back, because records are addressed by offset from the in-memory index,
which is built solely by this process's `put`s, and open discards
pre-existing files — a foreign or misparsed file can never be indexed.

**Record** (repeated, append-ordered), big-endian:

```
u32  payloadLen
byte payload       (layout below)
u32  crc32         CRC-32 over payload
```

```
payload:
u32  keyLen        utf-8 key bytes
i64  version       the DataVersion version stamp
i64  expiresAt     absolute epoch millis (DataVersion.NO_EXPIRY if none)
u32  fieldCount    then per field:
u32  nameLen       utf-8 field name
u32  valueLen      value bytes
```

The framing mirrors the F2 P1 WAL store (length prefix + CRC-32, torn tail
stops the scan); the payload is the `DataVersion` shape, node-local only —
no wire types, no `Snapshot` payload format (§9).

**Cold index:** `partition -> key -> (generation, offset, version, size,
expiresAt)`, in memory only, built solely by `put` (and rebuilt by
rotation). It is a hint, not authoritative state (§9): it starts empty on
every open.

**Open discards the tier.** The constructor deletes any pre-existing
`cold-*.seg` files and starts with an empty index. That is §5 of the parent
doc made literal: the cold tier is per-node local storage that a terminated
node loses wholesale, and an index rebuilt from stale files would resurrect
versions the log no longer backs. (This is also why `get` after a reopen
is a miss, by design — not a bug to "fix" by replaying segments.)

**Rotation:** when appending a record would push the live segment past
`maxSegmentBytes` (default 16 MiB; a single oversized record still lands,
alone, rather than looping), rewrite only live records — those still
indexed for the partition, unexpired, CRC-valid — into a new generation
(temp file + force + atomic rename), delete the old file, and rebuild the
index offsets. Superseded and expired records are dropped, so overwrites
do not grow the tier without bound (§9). A failed rotation leaves the old
segment and index intact and propagates `IllegalStateException`; the
caller keeps the entry hot and retries (§10: eviction without a confirmed
flush is forbidden).

## 4. Behavior

- `put` — validate, encode, append at the segment's write offset, `force`
  the channel, then index. Order matters: indexing before the force would
  let a reader see a record that never landed.
- `get` — index lookup, then a positioned read of the record, CRC/key/
  version/expiry checks (§2). Reads never wait on anything else: the
  store has one monitor, held only for the read itself.
- Thread-safety — all methods `synchronized` on the store (the
  `FileWALStore` P1 decision). The demotion thread and the read path share
  the one lock in a later phase; correctness first, contention measured
  when that wiring lands.
- `close` — force and close every open segment channel; idempotent.

## 5. What writes to disk, and when

| Actor | Writes to disk under P1? | Where |
|---|---|---|
| Live production node | **No** (store not wired; zero new writes) | — |
| `FileColdStoreTest` | **Yes** (put/rotate/close) | `@TempDir` (hermetic) |
| In-JVM suite (other tests) | **No** (no `PartitionMap` change) | — |

## 6. Tests — `FileColdStoreTest`

1. put + get round-trip: data (multi-field), version, and expiry preserved.
2. get on a missing key / partition / fresh store: empty, no exception.
3. overwrite: latest `put` wins; `entryCount` stays 1; older record superseded.
4. expired entry: `get` returns empty and reaps the index entry.
5. invalidate: `get` misses afterwards; a later `put` of the same key hits.
6. invalidateAll: every partition misses.
7. entries: returns only the partition's live entries; expired excluded.
8. rotation: small `maxSegmentBytes` forces a new generation; all live
   entries still hit with correct bytes/versions; superseded records are
   gone (rewriting after rotation does not resurrect an older version).
9. reopen discards: close, reopen the same directory, `get` misses and
   `entryCount` is 0 (§5 discard, by design).
10. torn/corrupt record: corrupting a byte in the segment makes `get` miss
    (not throw, not serve bad bytes) and drops the index entry.
11. argument validation: null key/value, negative partition, negative
    version, null directory, non-positive `maxSegmentBytes`.
12. use after close: `IllegalStateException`; double close is a no-op.

## 7. Deferred (P2+)

- **Wiring into `PartitionMap`/`KeyMap`**: hot-miss cold lookup + promotion,
  write-promote + invalidate, expire/persist/delete/flush through both
  tiers, capture/install through both tiers (§§4/§6 of the parent doc).
  Flag-gated, default OFF until gated on.
- **Demotion**: byte budget, high/low watermarks, idle/size-weighted
  candidate selection, bounded flush queue, background thread (§10–§11).
  P1's synchronous, forced `put` is the flush confirmation that machinery
  will call (through the queue).
- **Open questions still open** (parent §12): idle window, read-promote
  always vs. read-through, segment cap default. P1 freezes only what the
  store needs: expired cold entries are reaped on load (`get`/`entries`),
  not left for a sweep.
