# FAILOVER / PROMOTE — operator-initiated leader handover

Status: **LANDED** (2026-12-08). Adds the leader-handover verb Redis ships
(`CLUSTER FAILOVER` / `CLUSTER FAILOVER [FORCE|TAKEOVER]`): the current
leader is replaced by another node of the cluster — **automatic by default**
(sane choice: the most up-to-date node), or **explicit** when the operator
names the target node.

Companion files: `FailoverRequest`/`FailoverResponse`/`FailoverStatus`
in `raftcache-core/.../messages/`, `wire.proto` (enum + variants 23 and 24),
`WireCodec.java` (the codec seams), `NodeCommunicationReceiver.java` /
`NodeCommunicationSender.java` (the seams), `RaftNodeBehavior.java` (the
default handler), `RaftNodeBehaviorFollower.java` (the trigger),
`NodeConnectionOutboundImpl.java` (dispatch + send),
`RemoteCacheClient.java` (`failover()`), `RedisCliMain.java` (the `FAILOVER`
verb), and the failover tests.

## 1. Purpose

Redis clusters promote a replica when the leader dies — and Redis exposes the
operator-initiated form, `CLUSTER FAILOVER`, for planned handovers: rotate a
leader before a maintenance window, force a specific replica to take over,
or break a stalled election. Today the only ways to change the leader in
this cluster are a crash (SIGKILL chaos) or a manual re-election triggered
by election-timeout luck. There is no controlled, operator-directed path.

The gap this closes: **a deterministic, auditable leader handover that loses
no committed data and elects the node the operator asked for (or the best
node, by default).**

## 2. Design decision: trigger a pre-vote round on the target node

Three candidate mechanisms:

1. **Force step-down of the leader** — send the leader a "resign" message; it
   demotes to follower and an election runs naturally.
2. **Trigger a pre-vote round on a chosen node** — the target node behaves
   exactly as if its election timer had fired (`onElectionTimeout()`),
   collects pre-votes, and, if and only if its log is at least as up-to-date
   as a majority's, converts to candidate and wins the real vote round.
3. **Bypass consensus** — rewire the topology so a named node is simply the
   leader (Redis's `TAKEOVER` for minority clusters).

**Chosen: (2).** It reuses the election machinery that is already correct —
the up-to-date check, the term-first ordering, the split-brain rules pinned
in `HARDENING-PLAN.md` — instead of adding a new, unproven path to change
leadership. Two consequences follow directly from the mechanism:

- **An up-to-date target always wins.** Its pre-vote gets every vote (all
  peers hold a log it is at least as new as, or newer than), it becomes
  candidate at `term+1`, and its real vote request carries a term strictly
  higher than the current leader's — the leader's term comparison in
  `onAppendEntries`/`onVoteRequest` demotes it. No step-down message needed:
  the higher term does the work, exactly as a natural election after a
  crash does.
- **A behind target safely loses.** If the operator names a node whose log
  lags a majority, the up-to-date check fails on the granters' side, the
  pre-vote round produces no candidate, and the current leader stays. The
  cluster is unchanged; nothing is lost. Failure, not data loss.

Option 1 adds a brand-new leader-side behavior (graceful resignation) with
its own races — what if the resignee's demote races an in-flight commit? —
when option 2 needs no leader-side code at all. Option 3 is the wrong shape
for a quorate cluster (it skips the safety check that makes Raft safe);
Redis itself restricts `TAKEOVER` to non-quorum situations.

## 3. Wire contract (append-only, per `wire.proto` compatibility rules)

- `FailoverStatus { UNSPECIFIED = 0; INITIATED = 1; ALREADY_LEADER = 2;
  REJECTED = 3; }` — the mirror-of-proto enum pattern of `CacheStatus`.
- `FailoverRequest { request_id = 1; }` — a bare request, no payload. Which
  node to promote is *the node that receives the request*; naming a target
  is a routing decision made by the client, not a field on the wire.
- `FailoverResponse { request_id = 1; FailoverStatus status = 2; }` —
  modeled on `CacheWriteResponse` (request base + status), minus the leader
  hint (the client already knows which node it is polling).
- `WireMessage.oneof`: **`failover_request = 23`**,
  **`failover_response = 24`** (next unused; 1–22 frozen).

The `RaftLog` oneof is untouched — a failover is a wire verb, not a log
entry. There is nothing to replicate: the state change (who leads) is the
outcome of the election itself, which is already fully replicated by Raft.

## 4. Server semantics

`FailoverRequest` is received on the node's executor, like every other verb:

- **Follower** — the node invokes its own `onElectionTimeout()` (the exact
  pre-vote round the election timer fires), then replies
  `INITIATED`. The reply is immediate; the election is asynchronous. A
  pre-vote grant is stateless on the granters (no term bump), so a losing
  round leaves every node exactly where it was.
- **Leader** — replies `ALREADY_LEADER` (a no-op; asking the leader to
  promote itself changes nothing, so it is not an error).
- **Candidate / otherwise** — replies `REJECTED` (a round is already in
  flight on that node; the operator can retry).

The new leader at `term+1` forces the old leader down through the existing
term comparisons — the same demotion path a crash-recovery election takes.

Failure modes, all safe:

- **Behind target** → pre-vote refused by the up-to-date check; no
  leadership change; target stays follower.
- **Single-node cluster** → a lone node cannot commit (own log 1 < majority
  2) and cannot elect itself (1 of 3 votes); the pre-vote round simply
  cannot win. The operator sees the target never become leader.
- **No leader at all** → the trigger is exactly the manual kick an
  election-stalled cluster needs; the most up-to-date node's round wins.

## 5. Client semantics

`RemoteCacheClient.failover()`:

- **Auto-select (the sane default).** Probe every known node with the
  existing `state()` fan-out; pick the reachable non-leader with the
  highest `(term, lastLogIndex)` — the node the election rules themselves
  would favor — and send it the trigger. If the cluster has no leader, the
  same selection applies (a follower is the correct target anyway).
- **Explicit target.** `failover(NodeAddress target)` sends the trigger to
  the named node and trusts the outcome rules above (a behind target
  safely loses; the operator was told).
- **Poll-to-leader.** After `INITIATED`, the client polls the target's
  `state()` until it reports `LEADER` (deadline-bounded). It reports
  success on leader status and a typed timeout error otherwise — the
  retryable class, matching the CLI's existing exit-code convention.

## 6. CLI

`RedisCliMain` gains `FAILOVER` (no arguments: auto-select) and
`FAILOVER --node <host:port>` (explicit target), case-insensitive like the
other verbs. Output: the target node, the immediate status from the wire
(`INITIATED` / `ALREADY_LEADER` / `REJECTED`), and — on `INITIATED` — the
promoted node once it reports leader, or a timeout error. Exit 0 on
success, 1 on no-leader/timeout (the retryable class), 2 on configuration
error — the FLUSHALL convention.

## 7. Evidence (test plan)

- **Codec:** `FailoverRequest`/`FailoverResponse` round-trip through
  `serialize`/`deserialize` for every `FailoverStatus` — `WireSerializationTest`
  style; the codec `warmUpOrThrow()` round-trips the two new frame types on
  every JVM setup, so a broken codec fails fast.
- **Follower trigger:** a `FailoverRequest` on a follower fires a pre-vote
  round (the node's pre-vote state is active) and replies `INITIATED`; the
  follower's own `onElectionTimeout` path is exercised — in-JVM,
  `RaftNodeBehaviorFollower` style.
- **Leader no-op:** the same request on a leader replies `ALREADY_LEADER`
  and changes nothing — in-JVM.
- **Behind target loses:** with a lagging target and a fresh leader, the
  trigger on the target does not steal leadership (the up-to-date check
  refuses) — in-JVM, three nodes.
- **End-to-end (OOP):** a live 3-node cluster with a committed key; kill the
  leader; `FAILOVER` → a new leader commits; the committed key is present on
  the new leader (no loss). The explicit-target form names the survivor —
  group `oop`.
- **Mutation:** breaking the up-to-date check on the pre-vote grant path
  (accepting a behind pre-vote) makes the "behind target loses" test fail —
  the discriminator for the safety invariant.

## 8. Non-goals

No forced takeover of a minority/stalled cluster (option 3; a Raft quorum
is the safety boundary, and there is no `TAKEOVER` in Redis parity here);
no scheduled or recurring failover; no priority/weight model for auto-select
(the election rules are the priority — the up-to-date node is the sane
default, by construction); no leader hint in the response (the client
already knows which node it is polling); no new log entry (there is nothing
to replicate — the election is the replication).
