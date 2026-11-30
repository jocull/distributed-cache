# OPERATIONS — TLDR how-to

Status: this is a **reference to what exists in committed code today**. Where an ability is
signed off but not yet landed, it is marked **SPECCED, NOT LANDED** — do not copy-paste those
commands. Every claim is cited to a file (line numbers as of the last committed state).

## 1. Start a cluster of ≥ 3 nodes

**Today, the only way to start a cluster is in-JVM**: `com.github.jocull.raftcache.Main` builds
an *N*-node cluster over real loopback sockets inside one process (`Main.java:37` — `main` at
`Main.java:56`), runs a smoke test, then shuts down. Offline build + run:

```sh
mvn -o -B compile
mvn -o -B dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"
java -cp "$CP" com.github.jocull.raftcache.Main 3     # N ≥ 1; omit the arg for the default of 3 (Main.java:40, 271-280)
```

What a run does, in order (`Main.java:107-120`): per-node scaffolding on real sockets with
ephemeral ports (phase 1, `Main.java:126-134`), mutual dials from the announced topology
(Phase 2), leader election (Phase 3), quorum convergence (Phase 4 — `buildCluster` ends at
`Main.java:165`); then `awaitLeader()` confirms a LEADER state (`Main.java:171-185`), `smoke()`
exercises put/get round-trips against the `DistributedCache` facade (`Main.java:191-217`), and
`finally { shutdown(); }` tears the cluster down (`Main.java:245-257`). It is a **demonstration
run, not a service**: it exits when the smoke test finishes.

SPECCED, NOT LANDED (2026-11-29): a multi-OS-process cluster via `NodeMain --port N --peers
...` plus a `ClientMain` one-shot CLI, with a `bin/demo3nodes.sh` failover demo — signed off in
`design/REMOTE-CLIENT-D-PROCESS-BOUNDARY.md` §4 (stages 1–4), §5 (verified classpath + run
commands), and §5.4 (demo contract). The class names are not in the source tree yet; the exact
run commands from §5.2 will be valid once Stage 2–4 land.

## 2. Connect a client (read / write / other ops)

Two client surfaces — pick the one that matches your process model:

- `com.github.jocull.raftcache.lib.cache.RemoteCacheClient` — out-of-process-shaped, connects
  over real sockets from *anywhere* (`RemoteCacheClient.java:132-163`).
- `com.github.jocull.raftcache.lib.cache.DistributedCache` — in-JVM facade wired to `RaftNode`
  instances directly (`DistributedCache.java:54-68`), exposed over the wire simultaneously
  (`DistributedCache.java:46-52`).

```java
import com.github.jocull.raftcache.lib.cache.RemoteCacheClient;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

// bootstrap = every node's advertised node:port (any subset works; discovery fills the rest in)
var client = new RemoteCacheClient(List.of(
        new NodeAddress("127.0.0.1:9101"),
        new NodeAddress("127.0.0.1:9102"),
        new NodeAddress("127.0.0.1:9103")));

// verbs (RemoteCacheClient.java:179-230)
CompletableFuture<Void> put    = client.put("k", Map.of("f", new byte[] { 1, 2, 3 }));
CompletableFuture<Optional<...>> get = client.get("k");   // served by any live node; absent/expired → Optional.empty(), not an error
CompletableFuture<Void> delete = client.delete("k");
CompletableFuture<Void> expire = client.expire("k", java.time.Duration.ofSeconds(10));

// close is idempotent (RemoteCacheClient.java:455-472); post-close verbs throw IllegalStateException
client.close();
```

Semantics (`RemoteCacheClient.java:179-230`):

- **Write** — routed to the current leader; the future completes only after Raft **commit** by
  a majority **and apply** to the state machine (apply-then-acknowledge, `RemoteCacheClient.java:169-177`,
  `DistributedCache.java:27-32`). A completed `put` is read-your-own-write-safe.
- **Read** — served from the answering node's *local* committed-log view (`DistributedCache.java:34-37`);
  it may lag a very recent commit by milliseconds (`DistributedCache.java:36-37`).
- **Retry safety** — `put` is last-writer-wins; `delete`/`expire` on an absent key is a no-op and
  still completes normally (`RemoteCacheClient.java:189-205`, `SCOPE.md:578`). All four verbs are
  therefore **safe to retry blindly** on failure.
- **Timeout** — each verb has a per-request budget (default 10 s, `RemoteCacheClient.java:103`);
  a silent peer fails the request with `java.util.concurrent.TimeoutException` as the *terminal*
  cause (carried under an unchecked wrapper, `RemoteCacheClient.java:136-144`, `427-434`) rather
  than hanging.
- **Leader tracking** — discovery probes bootstrap nodes, follows the redirect hint, and never
  dials the same node twice in one verb call (anti-loop, `RemoteCacheClient.java:243-349`).

## 3. Add / remove a node while running

The membership protocol is **implemented and green** (MEMBERSHIP, done 2026-11-28): a join or
leave is an ordinary replicated log entry (`ClusterJoinRequest`, wire variant 21 —
`src/main/proto/wire.proto:384`; RaftLog variant 6 — `wire.proto:122`). The entry carries a
`nodeId`, a `nodeAddress`, and `ClusterOperation.JOIN | LEAVE`
(`proto/raft/communication/ClusterJoinRequest.java`).

On **commit** the link bridge admits/severs peers: `RaftManager.admitJoinedMembers` at
`RaftManager.java:127`, `severDepartedMembers` at `RaftManager.java:205`. The topology fold
rebuilds each node's `ClusterTopology` from the log (`MembershipTopologyFold`, commit-gate at
the `LogsCommitted` event; `replay(logs, topology)` at `MembershipTopologyFold.java:191` —
re-deriving topology from the log on restart rather than trusting a stale in-memory view).

How you drive it today: through the `RaftNode` API, in-JVM:

```java
// on the current leader (same call surface as DistributedCache.put, DistributedCache.java:96-105)
leader.submit(new ClusterJoinRequest()
        .setNodeId(newNodeId)
        .setNodeAddress(newAddress)
        .setOperation(ClusterOperation.JOIN));   // or LEAVE
```

Evidence: `src/test/java/.../MembershipStage2Test.java:71-90` — cluster grows 3→4 with quorum
following correctly and topology re-derived from the log; `MembershipStage3Test.java:100-116` —
quorum loss / leader-alone behavior on 3-node clusters.

SPECCED, NOT LANDED: no CLI verb for join/leave yet — the D track will surface membership and
the client through `NodeMain`/`ClientMain` once its stages land. Until then, treat membership
changes as a **programmatic, in-JVM** capability (tests can already exercise it; end-to-end
process-level add/remove is future work).

## 4. Keep the app + cluster responsive during leadership changes

### What you can rely on

- **Writes ack only after commit + apply.** No ack that was ever sent back can be lost — an
  acknowledged write means a majority already holds it (`DistributedCache.java:27-32`). If the
  *request* was not answered, the commit may or may not have happened — but the verbs are
  idempotent, so retrying is safe (§2).
- **1 of 3 nodes down: everything still works.** With a quorum pair, the surviving nodes elect a
  new leader and keep committing (N4 in `NETWORKING.md:202-204`; exercised by
  `RemoteCacheClientTest.java:253,293,386` — interrupting the current leader and verifying the
  client's put/get still resolve after re-discovery).
- **Reads are unaffected by a leader change** — they come from each node's local committed view
  (`DistributedCache.java:34-37`); only leader-dependent ops (writes) stall for the election
  window.
- **The client self-recovers.** On a `NoLeaderException` the client re-probes the bootstrap set
  (`RemoteCacheClient.java:243-274`). A redirected or dead leader is followed to the hinted node
  (`RemoteCacheClient.java:304-349`) without a full re-discovery.

### What to retry, and when

| Symptom | Type | Action |
|---|---|---|
| No leader found | `NoLeaderException` (typed, `lib/cache/NoLeaderException.java:13`) | **Retry** — the client re-discovers on the next verb call |
| Peer silent past budget | `TimeoutException` | **Retry** with backoff — the op may have committed (safe: idempotent verbs) |
| Client closed | `IllegalStateException` | **Do not retry** — `close()` was called (`RemoteCacheClient.java:455-472`, `RemoteCacheClientTest.java:256-258`) |
| Bad argument | `IllegalArgumentException` | **Do not retry** — programmer error |

Recommended caller policy: small bounded retry with jitter (e.g. ≤ 3 attempts, back starting at
~100 ms), **only** on `NoLeaderException` / `TimeoutException`. `CompletableFuture` failures are
wrapped in `RuntimeException` (`RemoteCacheClient.java:435-444` — `unwrap`), so inspect the
cause.

### Hard boundary — read this before claiming "durable"

The Raft log is **in-memory**. A node crash loses its unreplicated log tail and everything it
never re-replicated; recovery of a fresh incarnation is "catch up from the surviving quorum,"
not "reload from disk" (`NETWORKING.md:174-186`). **Disk durability is deferred by design**
(`SCOPE.md:563-568`; `design/REMOTE-CLIENT-D-PROCESS-BOUNDARY.md:353` states it plainly: *durability
anywhere in this repo means Raft-committed durability, not disk durability*). A node's state
can be reconstructed from a snapshot + replay — `InMemorySnapshotStore` is the default and
`FileSnapshotStore` (at `lib/raft/FileSnapshotStore.java`) can be installed per node via
`RaftNode.setSnapshotStore` (`RaftNode.java:123`) — but that is about **log compaction / state
recovery across elections**, not about surviving a full cluster loss. A quorum loss (majority
down) is unrecoverable in software: the minority cannot elect a leader, and a restarted majority
will re-form only if its on-disk state (snapshot + applied state) is complete — which today
depends on what you have persisted yourself (`FileSnapshotStore` + replay of applied commits).
The test bar the project holds itself to (and to you) is **consistency of what survived**, not
losslessness: `NETWORKING.md:187-211` (N4/N5/N6).
