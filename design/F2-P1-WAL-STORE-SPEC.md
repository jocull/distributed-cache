# F2 P1 — the durable Raft-log store (spec)

**Status:** SPEC — detail spec for **F2 phase P1 (the store)**. Parent:
`FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md` (§5.1 the store, §6 P1). Not started;
**no code written** — this is the plan for review. P1 is the store only: inert
until P4 wires it, so it introduces **no new production disk writes**.

**One-line scope.** A `WALStore` interface + a `FileWALStore` that appends
records to one file, replays them in order, and truncates atomically — plus
`FileWALStoreTest`. No wiring, no entry-content encoding, no `core` change, no
production behavior change.

## 1. What P1 is / is not

**Is:** a durable, ordered log of records on one file. Each record is a
**type** (ENTRY / COMMIT) + an **opaque payload** that is the **frozen
`RaftLog` / `TermIndex` protobuf** (parent §5.1 — reused, no new message,
oneof 1–24 stays frozen). The store round-trips these bytes, reads a record's
*position* (for truncation / ordered replay), and stops replay at a torn tail.

**Is not (hard scope):**
- Not wired into `RaftNodeImpl` / `RaftNodeBehavior*` — dead until P4, exactly
  like `setSnapshotStore` today.
- Not the entry-content encoding: the store treats the payload's *content*
  (the entry) as opaque. Encoding POJO→protobuf is the write path's job (P2)
  and needs the `WireCodec` seam; the store only reads the position (a protobuf
  built-in, `getTermIndex()`), which needs no seam.
- Not a `core` change: the store *uses* core's protobuf classes (a normal
  server→core dependency) but adds no method and no wire field.
- Not a change to in-JVM test defaults: the store is opt-in (parent §5.5); the
  in-JVM suite stays hermetic / non-persistent.
- No fsync: `flush()` is to the OS page cache; `force()` is a P2 flag, default
  OFF (parent §5.1, §8).

## 2. API — `WALStore`

```java
public interface WALStore {
    void appendEntry(byte[] payload);       // one ENTRY record (payload = the frozen RaftLog protobuf)
    void recordCommit(byte[] commit);       // one COMMIT record (payload = the frozen TermIndex protobuf)
    void flush();                            // durable to the OS page cache; P2 calls it before the dependent ack
    void truncateBefore(TermIndex boundary); // discard records with position.index <= boundary.index; atomic
    void replay(RecordConsumer consumer);    // stream valid records in file order; stop at the torn tail
    void close();                            // flush + release the file

    interface RecordConsumer {
        void onEntry(byte[] payload);    // the RaftLog protobuf (the caller decodes the content)
        void onCommit(byte[] commit);    // the TermIndex protobuf (the caller reads the position)
    }
}
```

- **Byte-oriented, mirroring `SnapshotStore`** (the parent's own stated
  precedent): the store stores/returns opaque payload bytes and never decodes
  the entry *content*. `SnapshotStore` hands back `(TermIndex, byte[])`;
  `WALStore` hands back the payload bytes and the caller reads the position
  from them.
- **Position lives in the payload** (the frozen protobuf carries `term_index`),
  per the parent §5.1 framing — kept. The store reads it (protobuf built-in)
  for truncation and ordered replay; it never decodes the entry content.
- **Streaming `replay(RecordConsumer)`** (parent §5.3: "replay is streaming …
  no bulk load") — the store reads one record, hands it to the consumer,
  advances; no bulk list.
- Argument validation (null/empty payload, negative boundary index) like
  `SnapshotStore.Stored`.

## 3. File layout — `<dataDir>/raft-wal.log`

**Header** (offset 0): 8-byte magic `RAFTWAL1` + 1 version byte (`1`). A
mismatched magic or an unknown version is **refused** on replay — fail-closed,
never a silent misparse (parent §8: "the file-local header … makes a future
format change detectable").

**Record** (repeated, append-ordered), all multi-byte ints big-endian (parent
§5.1):
```
u8   type          1 = ENTRY, 2 = COMMIT
u32  payloadLen
byte payload       payloadLen bytes (ENTRY = the RaftLog protobuf; COMMIT = the TermIndex protobuf)
u32  crc32         CRC-32 over [type .. payload]   (everything in the record except this field)
```
- The **position is in the payload** (the frozen protobuf carries
  `term_index`), not in the framing — the parent's framing, kept. The store
  reads it (protobuf built-in) for truncation / ordered replay; it never decodes
  the entry content.
- **Torn tail** (parent §5.1): replay reads records sequentially and stops at
  the first bad CRC or a record whose `payloadLen` / CRC runs past EOF. It loses
  at most the last (incomplete) record — an unacked proposed entry (safe) or a
  commit record (safe: flushed before the dependent ack, so the client was never
  ack'd — fail-closed by ordering, parent §5.1 / D5).

## 4. Behavior
- **appendEntry / recordCommit** — validate the payload (well-formed protobuf
  with a position, fail-fast), serialize the record, append (buffered). Not
  durable until `flush()`.
- **flush()** — push the buffered bytes to the OS page cache. This is the
  durability point; P2 flushes before the dependent ack (parent §3 invariant:
  "an acked entry is durable in the acker"). `force()` (fsync to stable
  storage) is a P2 flag, **default OFF** — the documented scope is *survives
  process/container restart*, not host crash (parent §5.1, §8).
- **replay(consumer)** — verify the header (magic + version), then read valid
  records in order, handing each to the consumer; stop at the torn tail. No
  bulk load (streaming).
- **truncateBefore(boundary)** — keep records with `position.index >
  boundary.index`; discard the rest (including any COMMIT at/below the boundary
  — the surviving latest COMMIT, if any, is the new floor). Rewrite header +
  survivors to a temp file in the same dir, then atomic rename (the
  `FileSnapshotStore` precedent). A crash mid-truncation leaves the old or the
  new file, never a torn one. A failed truncation keeps the old WAL
  (liveness-neutral no-op, parent §5.4).
- **close()** — flush + close the file handle.
- **Thread-safety** — methods `synchronized` (the Raft log layer is the sole
  caller and already `synchronized`; the store's own lock makes it safe
  regardless).
- **§8.6** — the commit record is *replay data* (a floor), **not** a persistent
  refusal frontier. The store only supplies it; it never uses it to refuse or
  lock (parent §5.6).

## 5. What writes to disk, and when (the live-write answer)

**P1, as it lands now — the live node writes nothing new.**
- The `FileWALStore` component *can* write to a file — that's its job (append
  → buffered; `flush()` → OS page cache; truncation → temp file + rename).
- But P1 is **not wired into the node**. Nothing in the live path calls the
  store. So the **running production node performs zero new disk writes because
  of P1**. It is inert until P4.
- The **tests** (`FileWALStoreTest`) do write to disk — but to a JUnit
  `@TempDir` (hermetic, the `FileSnapshotStoreTest` precedent), never the real
  data dir.

| Actor | Writes to disk under P1? | Where |
|---|---|---|
| Live production node | **No** (store not wired; zero new writes) | — |
| `FileWALStoreTest` | **Yes** (append/flush/truncate) | `@TempDir` (hermetic) |
| In-JVM suite (other tests) | **No** (store opt-in off; hermetic / non-persistent) | — |
| Node with `dataDir` unset | **No** (persists nothing — today's behavior) | — |

**Once wired (P2–P4), the live node writes to the WAL when:**

| Event (phase) | Write | Durability |
|---|---|---|
| Follower acks an entry (P2) | append batch + `flush()` | page cache (before the ack) |
| Leader submits an entry (P2) | append + `flush()` | page cache (before the entry counts) |
| Commit advances, either role (P2) | commit record + `flush()` | page cache (before the commit is acked) |
| Compaction / adopt (P3/P4) | truncate: suffix rewrite (temp + rename) | atomic |

**What never writes:** strongly-consistent **reads** (read-only); the
**in-JVM suite** (hermetic); a node with `dataDir` **unset**; the **snapshot
store** (untouched by P1; wired in P4).

**Flush vs. fsync (the durability nuance).** `flush()` lands in the **OS page
cache** at memory speed — that is the durability point before ack. `force()`
(fsync to stable storage) is **default OFF**; the physical writeback is
background and asynchronous, **not on the hot path**. So the hot path does cheap
page-cache writes; the physical disk writes are deferred and opt-in. Durability
scope: survives process/container restart (`docker kill`, whose host page cache
survives), **not** a host crash (parent §5.1, §5.9, §8).

## 6. Tests — `FileWALStoreTest`
JUnit `@TempDir` (the `FileSnapshotStoreTest` precedent; hermetic, dodges the
shared-cwd surefire hazard). Payloads are **valid frozen protobufs** (a
`RaftLog` with a position, or a `TermIndex`), constructed directly with
core's protobuf classes — no `WireCodec` seam needed, so the test exercises the
store (framing/CRC/torn-tail/truncation), not the entry encoding.
1. append + flush + close + reopen + replay round-trip: same records in order,
   byte-for-byte payloads, same commit.
2. empty WAL: replay → zero records, no commit.
3. header: bad magic → refuse; unknown version → refuse (fail-closed).
4. torn tail (bad CRC / short record): replay returns the valid prefix, stops,
   no exception.
5. torn commit record: valid entry prefix + torn COMMIT → the *previous* commit,
   not the torn one.
6. truncation (atomic): entries [1..10], `truncateBefore(5)` → entries [6..10],
   file rewritten, survivors intact.
7. truncation keeps the latest commit: commits at 4 and 8, `truncateBefore(5)`
   → watermark = 8.
8. truncation to empty: `truncateBefore` above the max → zero records, no commit.
9. argument validation: null/empty payload, negative boundary index →
   `IllegalArgumentException`.
10. append after flush: flush mid-stream, append more, replay sees all in order.

## 7. Edge cases
- **Torn commit → fail-closed**: a torn COMMIT is dropped; the watermark is the
  last *valid* COMMIT, so replay is never ahead of a torn commit (D5).
- **Empty payload**: `appendEntry` / `recordCommit` reject it (like
  `SnapshotStore` rejects an empty payload) — a record with no bytes is a
  contract violation.
- **EPOCH position**: a record at `TermIndex.EPOCH` (0,0) is stored/returned
  as-is (no special-casing); in practice entries start at index ≥ 1.
- **Atomic truncation**: temp + rename in the same dir (same filesystem → atomic
  rename), the `FileSnapshotStore` precedent.
- **Position in the payload**: the store reads it (protobuf built-in) for
  truncation / ordered replay; it never decodes the entry content (opaque). A
  payload that is not a well-formed `RaftLog`/`TermIndex` is refused on append
  (fail-fast).

## 8. Files touched (P1)
- New: `raftcache-server/.../lib/raft/WALStore.java`, `FileWALStore.java`,
  `FileWALStoreTest.java`.
- No changes: `core` (the store *uses* core's protobuf classes — a normal
  dependency — but adds no method/field), `wire.proto`, `RaftLogs`,
  `RaftNodeImpl`, `SnapshotStore`, `FileSnapshotStore`.

## 9. Deferred (P2–P4)
- **Entry-content encoding + the `WireCodec` seam** (POJO↔protobuf `RaftLog`
  oneof, wrapping the private `toProto`/`fromProto`) — the write path's job.
  **P2.** (Additive, no wire change.)
- **Write path** (append on ack/commit, `flush()` before the dependent ack,
  `force()` flag default OFF) — **P2.**
- **Replay at startup + truncation on compaction/adopt + the defect-#7
  RED→GREEN discriminator (D1–D5)** — **P3.**
- **Production wiring** (`node.dataDir` opt-in, WAL + `FileSnapshotStore`
  together, compose `-Dnode.dataDir=/app/data`) — **P4.**
- **Gates A1–A6** — closeout.

## 10. Decisions to confirm
1. **Byte-oriented store** (my reading of the parent's "mirroring the
   `SnapshotStore` shape") vs. entry-oriented (`append(RaftLogEntry)`, the
   parent §5.1 method sketch). Byte-oriented keeps P1 **server-only** (no
   `core` change) and testable with plain protobuf payloads; entry-oriented
   would push the `WireCodec` seam into P1. I'd go byte-oriented.
2. **Position in the payload** (the parent §5.1 framing, kept) vs. in the
   framing (a refinement that decouples the store from the protobuf but
   duplicates the position). I'd keep the parent's framing for consistency.
3. **Streaming `replay(RecordConsumer)`** (the parent §5.3 "no bulk load") vs.
   a returned list. I'd keep streaming.
