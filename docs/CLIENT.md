# RaftCache client specification

What every RaftCache client must do, in any language: find the cluster, route to the leader, retry without applying a write twice, and report outcomes the same way. The wire format is the client API in `raftcache-proto/src/main/proto/raftcache/client/v1/client.proto`; its compatibility rules and status codes are in [PROTOCOL.md](PROTOCOL.md). The Java reference client (`raftcache-client`) implements this document, and the conformance suite (`raftcache-conformance`) checks any client against it.

The words MUST, MUST NOT, SHOULD and MAY are used as in RFC 2119.

## 1. Model

- A cluster is a few nodes. One of them, the **leader**, serves every read and write; the others answer with a redirect. A client talks to the leader and finds a new one when leadership moves.
- **Reads** (`Get`) are linearizable: the leader confirms its leadership before answering, so a read sees every write acknowledged before it started. Reads change nothing and can be retried freely. Clients MUST NOT read from followers.
- **Writes** (`Put`, `Delete`, and compare-and-set through `if_version`) are applied in log order. A write whose answer was lost may or may not have applied. Sessions make retrying it safe: the cluster applies each (session, sequence) pair at most once and answers a retry with the original result.
- **The outcome of every operation is one of:** a result the application handles (§7), or an error of one of four kinds: `INVALID_REQUEST`, `UNAVAILABLE`, `OUTCOME_UNKNOWN`, `CLOSED` (§8). Nothing else reaches the application.

## 2. Configuration

| Setting | Default | Meaning |
|---|---|---|
| seeds | required | One or more `host:port` client addresses. Any member will do; a DNS name for several members will too. |
| attempt timeout | 5 s | Deadline of one RPC. |
| request timeout | 30 s | Everything one operation may take: attempts, backoff, waiting for a session. |
| backoff | 20 ms doubling to 1 s | Pause between attempts that need one (§5). |
| max sessions | 32 | Most writes one client instance runs at once (§6). |
| session idle timeout | 30 s | A pooled session idle longer than this is dropped, not reused (§6). Below the cluster's session timeout. |
| topology refresh | 30 s | How often a client re-reads the member list while all is well. |
| TLS | off | Server verification against a trusted CA; optionally a client certificate when the cluster requires mutual TLS. |

A client MAY also let the user map the addresses members advertise to ones it can reach (port forwarding, container networks); a mapped address is used only for dialing, and members stay identified by id. The Java client's `addressMapper` does this, and its `listener` reports discovery, attempts, redirects and backoffs for tracing.

Clients MAY name these differently but MUST offer the attempt and request timeouts and TLS. A client SHOULD accept values from 16 MiB down for the largest message, since a value may be up to 8 MiB (`maxProposalBytes`).

## 3. Discovery

A client keeps a **member list** (each member's id and client address) and a **leader guess** (an address, or none).

1. **First contact.** Before its first request, a client asks for `Topology` at its seeds. It SHOULD ask them all in parallel and MUST NOT give up on the first that fails.
2. **Choosing an answer.** Of the answers that name a leader (non-empty `leader_id` that appears in that answer's `members`), the one with the highest `term` wins: the leader guess becomes that member's `client_address`, and the member list becomes that answer's `members`. If no answer names a leader, the client keeps the members it learned, has no leader guess, and tries again after a backoff.
3. **Rediscovery.** Whenever the client loses its leader guess (§4), it repeats step 1 against the union of its member list and its seeds. Seeds are never forgotten, so a client survives the replacement of every member it knew.
4. **Refresh.** A client MUST re-read `Topology` when a redirect names a leader id that isn't in its member list, and SHOULD re-read it periodically (topology refresh). A refresh updates the member list, and sets the leader guess only when the client has none (redirects are fresher than a refresh).
5. A client runs one rediscovery at a time; requests waiting for a leader share it.

`Topology` needs no certificate and changes nothing. A learner (`voter: false`) is still catching up; it is never the leader.

## 4. Routing

Every request goes to the leader guess. What a failed attempt does to routing:

| Attempt result | Routing action |
|---|---|
| `FAILED_PRECONDITION` + `NOT_LEADER` with a `leader_address` | The guess becomes that address. Retry **at once**, without backoff, up to 3 redirects in a row; from the 4th consecutive redirect on, back off first (an election in progress can make nodes point at each other). |
| `NOT_LEADER` without an address, `NO_LEADER`, `SHUTTING_DOWN`, `OUTCOME_UNKNOWN` | Drop the guess; back off; rediscover. |
| A transport failure, `DEADLINE_EXCEEDED`, `CANCELLED` or any status without an `ErrorDetail` | Drop the guess; back off; rediscover. |
| `RESOURCE_EXHAUSTED` + `OVERLOADED` | Keep the guess (the leader is fine, just busy); back off. |

A success keeps the guess and resets the redirect count.

## 5. Timeouts and backoff

- Each operation has a **deadline**: its start plus the request timeout. Each attempt's RPC deadline is the attempt timeout or the time left, whichever is less, and the client MUST send it as the gRPC deadline (the server stops working on a request whose deadline has passed).
- **Backoff** is exponential with jitter: before the n-th backed-off retry of an operation (n = 1, 2, …), pause a random time in [d/2, d], where d = min(cap, base × 2^(n−1)). Defaults: base 20 ms, cap 1 s. A pause never extends past the deadline.
- When the deadline passes, the operation fails (§8). A client MUST NOT keep retrying past it, and MUST NOT give up before it on a retryable failure.

## 6. Sessions and sequence numbers

- **Every `Put` and `Delete` MUST carry a session.** Without one, a retried write may apply twice. (Session 0 is for tools and tests only.)
- A session comes from `RegisterSession`. Registration is itself a write without a session: retrying it after a lost answer may create a second session that is never used, which is harmless (it expires).
- **One request at a time per session.** A session's sequence numbers start at 1 and increase by one for each new request. A retry reuses the request's sequence number and MUST send the identical request: a (session, sequence) pair MUST NEVER carry two different requests.
- **Concurrency comes from several sessions.** A client keeps a pool of up to *max sessions*; a write takes a free session (registering a new one if the pool is below its size), and waits, within its deadline, when all are busy. Sessions are not pipelined: the server remembers only the last response per session (Raft thesis §6.3), so a second outstanding request would make the first one's retry unanswerable.
- **A session stays usable after a failure.** If an operation gave up on sequence *s*, the session's next request uses *s + 1*. Should the abandoned request still arrive, it is either applied before *s + 1* (the application was told its outcome is unknown) or refused as a `StaleRequest` (never applied).
- **Sessions expire** after a period without requests (60 s by default, a cluster limit), and the least recently used ones expire first once a cluster holds too many (100,000 by default). Every client instance can hold *max sessions*, so size the cluster's limit for clients × max sessions. Expiry is handled in §7.
- **Don't reuse a session the cluster has probably expired.** A client SHOULD drop a pooled session that has been idle longer than its *session idle timeout* (below the cluster's session timeout; 30 s against the default 60 s) and register a fresh one instead. Expiry is otherwise harmless (§7 retries on a new session), except when a write's first attempt may have applied before the expiry was seen: then the write must end as `OUTCOME_UNKNOWN`. A leader failure while a client grows its pool into long-idle sessions produced exactly that in the Phase 10 soak (71 writes in 10 minutes); the idle timeout removes it.

## 7. Results

An attempt that returns a response ends the operation, except for `SessionExpired`:

| Response | Operation outcome |
|---|---|
| `Get`: `found` true or false | The value, its metadata and version; or absent. |
| `Written` / `Deleted` | Success, with the new version / whether the key existed. |
| `ConditionFailed` | The condition did not hold; the key's current version (0 if absent). Not an error. |
| `TooLarge` | The value exceeds the cache's whole memory budget. Not an error, never retried. |
| `SessionExpired` | If no earlier attempt of this operation **may have applied** (below), the write did not apply: drop the session, take another, give the request a new sequence number there, and retry at once. Otherwise drop the session and fail with `OUTCOME_UNKNOWN`. |
| `StaleRequest` | The session already completed a later request, so this one's answer is gone. Drop the session; fail with `OUTCOME_UNKNOWN`. (A conforming client never causes this.) |
| No `result` set | An alternative this client doesn't know (PROTOCOL.md): fail with `OUTCOME_UNKNOWN`, never treat it as success. Drop the session. |

**May have applied.** An attempt of a write *may have applied* unless it failed with one of: `NOT_LEADER`, `NO_LEADER`, `OVERLOADED`, `SHUTTING_DOWN`, `INVALID_REQUEST`, or a transport failure the client knows happened before the request was sent (a refused connection). Every other failure (`OUTCOME_UNKNOWN`, `DEADLINE_EXCEEDED`, `CANCELLED`, a reset connection, any status without an `ErrorDetail`) may have applied. The server guarantees the first list: those codes are returned only for requests it never proposed, or proposed in an entry that can never commit.

## 8. Errors

| Kind | When | Retried by the client? |
|---|---|---|
| `INVALID_REQUEST` | `INVALID_ARGUMENT` from the server, or a request the client can tell is invalid without sending it (a key empty or longer than 1,024 UTF-8 bytes). Also `UNAUTHENTICATED`, `PERMISSION_DENIED` and `UNIMPLEMENTED`: retrying can't help. | No. Fails at once; never applied. |
| `UNAVAILABLE` | The deadline passed and the operation **did not apply**: a read, or a write none of whose attempts may have applied. | Yes, until the deadline. |
| `OUTCOME_UNKNOWN` | The deadline passed and some attempt of the write may have applied; or §7 says so. The application decides: read the key, or retry as a new operation if the write is idempotent for it. | Yes, until the deadline. |
| `CLOSED` | The client was closed. A write that may have applied fails with `OUTCOME_UNKNOWN` instead. | — |

Errors SHOULD carry the last attempt's status and message for diagnosis.

## 9. Other rules

- Reads, `Topology` and `RegisterSession` follow §4 and §5 like writes; they have no sessions and can't be applied twice in a way that matters.
- A client MUST NOT retry on its own after returning an outcome to the application.
- Clients SHOULD reuse one connection per member and close connections to members that left.
- Admin calls (`raftcache.admin.v1`) are not part of a client; the `raftcache` CLI makes them.

## 10. Conformance suite

`raftcache-conformance` runs a real three-node cluster in one JVM and puts a fault-injecting proxy in front of each node's client port; the nodes advertise the proxies' addresses, so every request a client makes, including those that follow redirects and topology, passes through a proxy. The proxies record every request and can fail it before forwarding, lose its answer after forwarding, delay it, or replace its answer.

A client takes part through a **driver**: a small gRPC server implementing `raftcache.conformance.v1.Driver` (`raftcache-proto/src/main/proto/raftcache/conformance/v1/driver.proto`) around the client. The suite starts the driver, opens client instances through it, runs operations, and compares the outcomes and the recorded traffic with this document.

```sh
mvn -pl raftcache-conformance -am verify                                # the Java client, in process
mvn -pl raftcache-conformance -am verify -Dconformance.driver="python3 driver.py"  # any other client
```

An external driver is started with that command; it must print `DRIVER_PORT=<port>` on a line of its standard output once it listens, and exit when its standard input closes.

**Checked after every scenario:** no (session, sequence) pair carried two different requests; within a session, new sequence numbers increased; every write carried a session.

| Id | Scenario | Expected |
|---|---|---|
| basic | Put, get, compare-and-set, conditional and plain delete, metadata, TTL, a value over the memory budget | Every result type (§7) as the cache defines it |
| discovery-follower-seed | The only seed is a follower | Operations succeed; once the leader is known, requests go straight to it |
| discovery-dead-seed | The first seed refuses connections | Operations succeed |
| redirect-on-transfer | Leadership moves while the client works | Operations succeed; the client follows `NOT_LEADER` to the new leader |
| lost-response | The leader's answer to a put is lost after it applied | The client retries with the same session and sequence; one version, applied once |
| outcome-unknown | The leader answers `OUTCOME_UNKNOWN` after applying | As above |
| attempt-timeout | The answer arrives after the attempt timeout | As above |
| overloaded | Three `OVERLOADED` answers | The write succeeds after backing off (at least 35 ms of pauses) |
| no-leader | Three `NO_LEADER` answers | The write succeeds |
| invalid | `INVALID_ARGUMENT`, and a key the server rejects | `INVALID_REQUEST`, with at most one attempt |
| gives-up-unapplied | Every node answers `NO_LEADER` | `UNAVAILABLE` for reads and writes, at the request timeout |
| gives-up-maybe-applied | Every answer to a write is lost | `OUTCOME_UNKNOWN` at the request timeout |
| session-expired-first | The first answer is `SessionExpired` | The client registers a new session and the write succeeds there |
| session-expired-after-maybe | A lost answer, then `SessionExpired` | `OUTCOME_UNKNOWN` |
| session-expiry-real | The cluster's session timeout is shortened and the client idles past it | Later writes succeed |
| stale-request | A `StaleRequest` answer | `OUTCOME_UNKNOWN` |
| unknown-result | A response with no `result` | `OUTCOME_UNKNOWN` |
| leader-crash | The leader stops while writes are in flight | Every write succeeds through the new leader |
| concurrency | 64 concurrent writes on a client with 4 sessions | All succeed; at most 4 sessions in use at a time |
| membership-change | The client's only seed leaves the cluster | Operations still succeed through the members it learned |
| read-after-failover | A write, a leadership transfer, a read | The read sees the write |
