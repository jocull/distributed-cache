# FLUSHALL — a replicated, Raft-committed flush

Status: **LANDED** (2026-12-07). Adds the one cache-management verb the wire
contract was missing: `FLUSHALL`, as a replicated log entry — not a local clear.

Companion files: `src/main/proto/wire.proto` (variants 7 and 22),
`WireCodec.java` (the codec seams), `PartitionMap.java` (the apply),
`RemoteCacheClient.java` (`flush()`), `RedisCliMain.java` (the `FLUSHALL` verb),
and the flush tests in `ClientBWireServiceTest`, `RaftNodeTest`, `RedisCliMainTest`.

## 1. Purpose

Operators today have no way to reset the keyspace except `docker compose down/up`,
which reboots every node, re-runs the election, and — by the documented startup
window — reopens the split-brain exposure audited and closed in
`HARDENING-PLAN.md` ("Split-brain chase — the onVoteRequest up-to-date rule",
2026-12-07: the rule is term-first and the real-vote path now pins it). A
`FLUSHALL` that the cluster **commits and replicates** is the surgical reset:
no re-election, no log re-anchoring, the same data path a `DEL` already uses,
applied at its log index on every node.

## 2. Design decision: a log entry, not a local clear

Two candidate mechanisms:

1. **Local clear** — the node empties its own map on request, no log.
2. **Replicated entry** — the leader appends a flush entry, commits it by quorum,
   and each node applies it at its index (`StateMachineBridge.applyLog`).

**Chosen: (2), the replicated entry.** Option 1 reintroduces exactly the
divergence class the whole design exists to prevent: a local clear on one node
leaves the log (and the other nodes' state machines) naming keys that this node
no longer has — the next snapshot, or the next leader re-anchor, resurfaces
"deleted" data. That is a user-triggerable split brain. Option 2 cannot
diverge: every node applies the same entry at the same index, and the entry is
idempotent (clearing an already-empty state machine is a no-op), so replay and
crash-recovery are safe under Raft.

## 3. Wire contract (append-only, per `wire.proto` compatibility rules)

- `KeyDataFlushInput {}` — a flat, empty marker payload. The state machine needs
  nothing to clear itself; there is no key, no data, no TTL to serialize.
- `RaftLog.oneof`: **`key_data_flush = 7`** (next unused; 1–6 frozen).
- `CacheFlushRequest { request_id = 1; KeyDataFlushInput payload = 2; }` —
  modeled exactly on `CacheDeleteRequest` (request base + flat payload).
- `WireMessage.oneof`: **`cache_flush_request = 22`** (next unused; 1–21 frozen).

No existing field number or variant moves. A flush entry in an
`AppendEntries` batch round-trips the codec both directions, so followers
replay it through the same `applyLog` as the leader — replication of a flush
entry crashes nothing.

## 4. Apply semantics

`PartitionMap.flush()` clears every partition's entries. Two invariants:

- **`globalVersion` is left monotonic** (no reset). It is a single shared
  `AtomicLong` across partitions; a new PUT after the flush gets a version
  strictly greater than any pre-flush version, so a client holding a
  pre-flush version never observes it "come back" on a different key.
- **No bulk data events.** `SetDataEvent`/`DeleteDataEvent` have no production
  subscribers outside `lib.data`; emitting one per cleared key would be noise
  with no consumer, and emitting nothing keeps the flush a pure state-machine
  transition.

Ordering against concurrent writes holds by Raft alone: a PUT committed after
the flush index is applied after it and survives; a PUT committed before it
does not.

## 5. Server path

`RaftNodeBehaviorLeader.onCacheFlush` → `self.submit(new KeyDataFlushInput())`
(the log entry) → quorum commit → reply `CacheWriteResponse(OK)` — the exact
put/delete/expire shape, so the client code path is shared. A non-leader
refuses with the typed `NOT_LEADER` reply and leader hint, like every other
write (the client re-targets and retries). `NodeCommunicationReceiver`/
`Sender` gain `onCacheFlush`/`sendCacheFlush`; the dispatch in
`NodeConnectionOutboundImpl` routes the new frame.

## 6. Client and CLI

- `RemoteCacheClient.flush()` → `write(new CacheFlushRequest(new
  KeyDataFlushInput()))` — leader routing, per-request budget, and the typed
  error set are all inherited from the write path.
- `RedisCliMain` gains `FLUSHALL` (case-insensitive like the other verbs,
  no arguments): reply `(status) OK`; exit 0 on success, 1 on
  no-leader/timeout (the retryable class), 2 on configuration error.

## 7. Evidence

- Codec: a flush entry round-trips `serialize`/`deserialize` in both the
  `RaftLog` entry position (AppendEntries entries list) and the
  `CacheFlushRequest` frame position — `ClientBWireServiceTest` style.
- Leader commits: a `flush()` on the leader appends, replicates, commits, and
  the followers' state machines are empty at the flush index; a PUT committed
  after the flush survives cluster-wide — `RaftNodeTest` and `ClientBWireServiceTest`
  (c6) style.
- Non-leader: a flush to a follower is a typed `NOT_LEADER` (leader hint) and
  empties nothing anywhere — `ClientBWireServiceTest` c7, the same shared
  refusal path c5 pins for PUT.
- Apply: `flush()` empties a multi-partition map, leaves `globalVersion`
  monotonic, and a put-after-flush survives its own version ordering.
- CLI: `FLUSHALL` in one-shot mode (exit codes) and in the piped-stdin REPL
  script (`RedisCliMainTest`, port block 42961–42963).

## 8. Non-goals

No per-partition or key-pattern flush (the wire carries none, and the state
machine is a single shard); no `FLUSHDB` distinction (one database); no
event emission on flush; no new response type (the shared
`CacheWriteResponse` suffices).
