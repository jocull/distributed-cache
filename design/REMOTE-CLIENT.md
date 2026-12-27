# Remote Client Access — Orientation & Options (B chosen & implemented / A rejected / C decided (redirect) & implemented)

> **Status:** B is **implemented** (stages B1→B4, commits `5efb315` → `9f84a39`, 2026-11-25;
> acceptance green — `SCOPE.md` Test evidence) and C is **decided & implemented** (Redirect,
> variant 2 — commit `23e8f20`; the C spec keeps the full record). These specs remain as the
> design record, deliberately *under-specified* where implementation discovered details and
> *concrete* where the answer was already fixed by the code.
> **State of the choice:** **B is the chosen design — implemented.**
> A was considered and is **rejected (archived).** C was **decided 2026-11-25**: when a client
> write lands on a non-leader node, the cluster **redirects** — it replies with a typed
> "not leader — leader is X" error and the client re-targets and retries (Redis-style; variant
> in-cluster **forward** deferred).
> Read this file first; it links the three option specs and lays out the shared ground truth.

---

## 1. The problem (one paragraph)

Today the only way to use the cache is the in-process facade
`raftcache-server/src/main/java/com/github/jocull/raftcache/lib/cache/DistributedCache.java`
(`put` / `delete` / `expire` / `get`). It requires live `RaftNode` Java objects in the **same
JVM** and — for writes — that the caller is co-located with the leader
(`RaftNode#submit` refuses anything but a leader). The Phase 3 network work delivered a real
socket transport, but it only moves **node↔node Raft messages** (vote, append-entries,
snapshot, `StateRequest`). There is **no wire protocol for cache client operations**, and
therefore **no way to leverage the cluster from another Java server today.** These three
options are ways to get there. A and B were the two endpoints of the solution space; C is one
orthogonal follow-up. **The choice is B** — that is the project this folder points at. A was
considered and is **rejected and archived** (its file is kept so a reviewer can see *why the
project does not take the "central cache-server JVM" route*). C is **deferred**, and is reframed
from "a small enabler" to a *pending decision*: what a non-leader node does with a received write
— **forward** it in-cluster to the leader vs **redirect** to the leader with an error
(Redis-style). Neither is chosen; B ships without C (its first-cut non-leader path is a typed,
retryable "not leader" error the client resolves by re-discovering the leader).

---

## 2. Shared ground truth (all three options rely on this)

These are facts about the current tree, not proposals. Cite them when implementing.

- **Client facade** — `DistributedCache`. `put/delete/expire` route to the in-JVM leader and
  return `CompletableFuture<RaftLog<…>>`; `get` reads the local `PartitionMap` synchronously.
  Leader selection: `findLeaderNode()` walks the in-JVM `nodes` list, calls `getNodeState()`,
  and *refuses* if zero or more-than-one leader is reported.
- **Write durability (already built, keep it)** — leader `submit` → `AppendEntries` to
  followers → `AcknowledgeEntries` → `updateCommittedIndex()` at majority → **apply-then-
  acknowledge**: `RaftLogs#commit()` returns logs *without* acking; the node publishes
  `LogsCommitted`; `StateMachineBridge` applies to the `PartitionMap` (synchronous); **only
  then** `RaftLogs#notifyCommitted()` completes the client future. A client never sees its own
  write committed before it has taken effect on the leader's state machine.
- **Read consistency (the current state, honestly stated)** — **remote** reads are
  **leader-committed and linearizable by default** (the authoritative description is
  `design/JEPSEN.md` §6): a non-leader answers NOT_LEADER with a leader hint (never serving
  local), and the leader serves the read by a fresh quorum-confirmation round + local committed
  state (read-index, `design/READ-INDEX-SPEC.md`, landed as the default 2026-12-19 — no
  per-read log entry, no clock assumption); on the minority side of a partition the read fails
  (never serves stale). The reads-via-Raft log-entry path (landed 2026-12-09: the leader commits
  a read-only log entry by quorum and serves the value pinned at that entry's position) is
  retained as the per-node opt-out (`-Dnode.readIndex=false`) and is still strictly linearizable.
  In-JVM `get` (the `DistributedCache` facade) reads the local `PartitionMap`, fed from that
  node's own committed log as it advances (reads never return uncommitted data — Raft safety
  floor). The lease candidate was rejected for its post-partition stale window
  (READ-INDEX-SPEC.md §4).
- **Wire frame** — 4-byte big-endian length + one `java.io.Serializable` payload per frame
  (`NETWORKING.md` §2.1). Closed surface; zero-dependency policy (SCOPE decision #9 / D8 —
  *no dependency may be added*, JDK `Serializable` is the codec, hand-rolled codec is the
  escape valve). **Consequence for any wire option: every type that crosses the wire must be
  `Serializable`.**
- **Transport** — `ChannelMiddleware` → `ChannelSide` (open/setReceiver/send/close).
  `SocketChannelMiddleware` = real sockets; `PassThruChannelSide` = in-memory test.
- **Dispatch (the main integration seam for wire changes)** —
  `NodeConnectionOutboundImpl#receive(Object)` is a hard-coded `instanceof` chain with an
  in-code `// TODO: Initial lazy version, not very maintainable with growing number of
  message types`. It is two-phase: **pre-introduction** (`Introduction`,
  `AnnounceClusterTopology`, `StateRequest`/`StateResponse`) vs **post-introduction**
  (everything else requires `remoteNodeId != null`). Adding a message type means touching this
  chain, plus `NodeCommunicationSender` (add a `sendX`), plus `NodeCommunicationReceiver`
  (add an `onX`), with `RaftNodeBehavior` (Leader/Follower/Candidate) providing the handlers.
- **Request/response correlation (already generic, reuse it)** — `Request` carries a `UUID
  requestId`; `Response(Request)` echoes it back. `NodeRequests#getRequestFuture(req,
  respClass)` + `completeRequest(resp)` is a generic pending-future registry keyed by
  `requestId` (currently a **5 s** timeout — in-code TODO "Is this timeout appropriate?").
  `sendStateRequest` is the working example. Any new client request can reuse this verbatim.
- **Cache operation payloads (already exist, all `Serializable`)** — `KeyDataInput`,
  `KeyDataDeleteInput`, `KeyDataExpireInput` (these are the log entries submitted). **Note:**
  the *read* payload `KeyDataOutput` is **not** `Serializable` — a wire option must fix this
  or introduce a serializable read-response type (see open questions).
- **Leader discovery (already exists, in-JVM)** — `RaftNode#getLeader()` →
  `getClusterNodeStates()` → `StateRequest` to every active peer → pick `LEADER` at max term.
  A remote client will want a networked form of this.
- **State machine / apply path** — `PartitionMap` (`getData(key) → Optional<KeyDataOutput>`),
  `StateMachineBridge` (subscribes `LogsCommitted`, replays into the map), and the
  `DistributedCache` constructor wiring a snapshot supplier onto the node the facade owns.

### Two in-code `// TODO`s these designs should respect (do not silently "fix")
- `RaftNodeImpl.java:164` — `// TODO: MEGA WEIRD!!!` — **leave intact** (standing instruction).
- `NodeConnectionOutboundImpl.java:77` — message-type-chain maintainability — *relevant* to B
  (optionally the refactor moment), but **not required** by any option.

---

## 3. The options at a glance (state of the choice)

| | **A — Embedded shim** | **B — Client RPC on the wire** | **C — Non-leader writes: forward or redirect?** |
|---|---|---|---|
| **Status** | ⛔ **REJECTED — archived.** Not being pursued; the file remains as the record of *why* there is no central "cache server" JVM. | ✅ **CHOSEN — IMPLEMENTED** (B1→B4, commits `5efb315` → `9f84a39`). | ✅ **DECIDED — IMPLEMENTED** (2026-11-25: variant 2, redirect/fast-path — commit `23e8f20`; variant 1, in-cluster forward, deferred). |
| What | Run the cluster in one "cache server" JVM; add a thin outer API (HTTP/JSON or JDK-socket) that delegates to the in-JVM `DistributedCache` | Add cache-client message types to the existing wire protocol + a thin `RemoteCacheClient` that discovers the leader and routes ops; any node accepts clients | What a **non-leader** node does with a received client write: **forward** the entry to the current leader in-cluster and relay the leader's commit result back (variant 1), or reply with a typed **"not leader — leader is X"** error and let the client re-target its connection and retry (variant 2, Redis-style) |
| Why that state | A central write entry point: if the server JVM dies, external writes are down **even when** the Raft quorum is alive elsewhere. B achieves the same goal without the center of gravity. | It *is* the stated goal: the cluster as a genuinely externally-reachable distributed service; zero new dependencies; any surviving node is a valid entry point. | B is **correct without C** (client re-discovers the leader and retries). C is the later decision of *who fixes* that second hop — the cluster (forward) or the client (redirect) — and should be made once B is running, when the first-cut error cost is measurable. |
| Effort / risk (had it proceeded) | **Low** / low (isolated) | **High** / medium-high (touches dispatch chain) | Variant 1: **Low–medium** (one message pair + two handlers, acyclicity guard). Variant 2: **low** (one typed error on B's wire + a client re-target loop) |

**Why B and not A:** both reach the stated goal, but B does so without a central write entry
point, without a second API surface, and without a permanent extra protocol layer. A's record of
the rejection stays in its file. **Why not C yet:** B's first-cut non-leader write path is a
*typed, retryable "not leader" error* resolved by the client re-discovering the leader; C is the
follow-up choice of who does the second hop — cluster-side forwarding vs client-side
redirect-with-leader-address — and it is deliberately left open. Each spec states its own
dependencies and current state.

---

## 4. Cross-cutting open questions (apply to more than one option)

These are **decisions, not code** — flag them, do not silently decide them in an option spec:

1. **Read consistency policy.** Reads are **linearizable by default** (leader-committed —
   `design/JEPSEN.md` §6): served by the leader's fresh quorum-confirmation round + local
   committed state (read-index, `design/READ-INDEX-SPEC.md`, landed as the default 2026-12-19 —
   no per-read log entry, no clock assumption); a non-leader answers NOT_LEADER. The
   reads-via-Raft log-entry path (landed 2026-12-09) is the per-node opt-out
   (`-Dnode.readIndex=false`) and is still strictly linearizable (the lease candidate was
   rejected for its post-partition stale window). Still **orthogonal** to B and to both C
   variants; do **not** fold it into one option by default.
2. **Authentication / authorization.** Closed 2026-12-26: a single static password, checked
   server-side in the `Handshake` (additive field 3), with optional JDK TLS on every
   surface (`--tls`/`--password`, generated self-signed cert or `--keystore` identity).
   Still no per-client identity, roles, or mutual TLS — see `OPERATIONS.md` §1b.
3. **Zero-dependency policy.** B stays zero-dep by construction (it reuses the existing
   `Serializable` wire); so does C, under **both** variants. (A's transport question — JDK
   `com.sun.net.httpserver` + JSON vs gRPC — is moot with A rejected; it remains only as
   historical record in the archived A spec.)
4. **Read payload serializability.** `KeyDataOutput` is not `Serializable`. Any wire option
   serving `get` must resolve this (make it serializable, or mint a wire response type). Open.
5. **Bootstrap / discovery.** How does a *client* learn the node addresses and the current
   leader? B: a bootstrap node list + a discovery exchange (reusing `StateRequest` / leader
   discovery). C inherits B's — and under the *redirect* variant in particular, the client's
   leader view *is* the routing information and must be kept warm.

---

## 5. How to work in this repo (for the hand-off session)

- **Gate before every commit:** `mvn -o -B test` (currently 461 run / 0 fail / 0 error / 1
  pre-existing skip). Java floor 17.
- **House-style commits:** authored as the repo owner (`jocull`); author identity lives in
  history, not in docs.
- **Branching:** this is the `finish` rewrite branch. Push is a **user** action
  (`--force-with-lease`) — a hand-off session should **not** push and should confirm before
  touching push state.
- **Documentation conventions:** top-level `*.md`, uppercase, prose-heavy with in-code `// TODO`
  markers referenced by file:line. Keep this `design/` folder in the same spirit: high-level
  view + grounded seams + explicit open questions.
- **Do not "resolve" the two in-code TODOs** listed in §2 without an explicit ask.

---

## 6. Links

- **B — CHOSEN design (implemented)** — `design/REMOTE-CLIENT-B-CLIENT-RPC.md`
- **A — REJECTED (archived record of the choice)** — `design/REMOTE-CLIENT-A-EMBEDDED-SHIM.md`
- **C — DECIDED — implemented** (variant 2, redirect/fast-path; variant 1 deferred) — `design/REMOTE-CLIENT-C-LEADER-FORWARDING.md`
- **D — process boundary & operational entry points (`NodeMain` / `ClientMain`) — ✅ SIGNED OFF 2026-11-29, implementation pending (see the work order in `SCOPE.md`) — `design/REMOTE-CLIENT-D-PROCESS-BOUNDARY.md`**
- **Stress & chaos harness for the client track — ✅ SIGNED OFF 2026-11-29, implementation pending (shares the D-track `WorkloadDriver`)** — `design/STRESS-CHAOS.md`
- Existing design context — `SCOPE.md` (status/decisions), `NETWORKING.md` (wire + transport),
  `SNAPSHOTS.md` (snapshot/compaction, addenda-only), `README.md`.
