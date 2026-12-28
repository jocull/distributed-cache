# OPERATIONS — TLDR how-to

Status: this is a **reference to what exists in committed code today**. Where an ability is
signed off but not yet landed, it is marked **SPECCED, NOT LANDED** — do not copy-paste those
commands. Every claim is cited to a file (line numbers as of the last committed state).

**Transport security (landed 2026-12-26; see §1b).** By default the wire is
plaintext TCP with no credentials. With `--tls true` and/or `--password <password>`
the handshake is encrypted (JDK TLS, self-signed certificate generated per node by
default, or a `--keystore` identity) and the static password is checked
server-side after the TLS handshake. There is no per-client identity, no roles, and
no mutual TLS. The original "no auth in v1" decision
(`design/REMOTE-CLIENT-B-CLIENT-RPC.md:222`) is superseded by this; the wire
contract only gained an additive `Handshake` field (field 3, `wire.proto`).

**Layout (2026-12-06):** the build is four Maven modules under the `raftcache` root
(`design/MULTI-MODULE-SPLIT.md`): `raftcache-core` (topology, wire codec, `wire.proto`,
middleware), `raftcache-client` (`RemoteCacheClient`), `raftcache-server` (the node:
`NodeMain`, `RaftNode`, cache, events), `raftcache-cli` (the front doors: `ClientMain`,
`RedisCliMain`). `mvn` runs from the root and builds all four; anything that assembles a
`java -cp` by hand must now name the modules' `target/classes` directories — the commands
below do.

## 1. Start a cluster of ≥ 3 nodes

**Primary path: a multi-OS-process cluster** — each node is its own long-lived JVM
(`NodeMain`), clients connect over real sockets. All four stages of the D track LANDED
2026-12-01 (`design/REMOTE-CLIENT-D-PROCESS-BOUNDARY.md` §4; `SCOPE.md:63`).

- **`bin/demo3nodes.sh` — the verified end-to-end demo.** Builds, starts 3 `NodeMain`
  processes on `PORT_BASE` (default 9101 → nodes :9101/:9102/:9103, `bin/demo3nodes.sh:25-28`),
  runs an external-client journey (put/get byte-equal, expire→absent, delete→absent), **kills
  the current leader** and verifies the surviving quorum accepts + serves writes, runs a seeded
  bench, then tears down and releases the ports. One line:

  ```sh
  bin/demo3nodes.sh                  # or PORT_BASE=9201 bin/demo3nodes.sh to shift the ports
  ```

- **Manual cluster — three long-lived processes**, one `NodeMain` per node
  (`--port N --peers "h:p,h:p" --id node-N`, `bin/demo3nodes.sh:100-101` is the exact
  invocation):

  ```sh
  mvn -B compile
  mvn -B dependency:build-classpath -Dmdep.outputFile=target/cp.txt \
       -pl raftcache-core,raftcache-client,raftcache-server
  CP="raftcache-core/target/classes:raftcache-client/target/classes:raftcache-server/target/classes:raftcache-cli/target/classes:$(paste -sd: raftcache-core/target/cp.txt raftcache-client/target/cp.txt raftcache-server/target/cp.txt)"
  java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9101 --peers "127.0.0.1:9102,127.0.0.1:9103" --id node-9101 &
  java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9102 --peers "127.0.0.1:9101,127.0.0.1:9103" --id node-9102 &
  java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9103 --peers "127.0.0.1:9101,127.0.0.1:9102" --id node-9103 &
  ```

  `NodeMain` is a service, not a demo: it stays up, and exits 2 on a config error (usage on
  stderr) or a bind failure, 1 on a runtime fault (`NodeMain.java:98`, `:356-357`).

### 1b. TLS and static password

Every node takes the same security flags; a mixed fleet (some TLS, some not) does
not work — peers dial each other with the same settings as they serve.

**Server** (add to every `NodeMain` invocation; `--tls` defaults to `false`):

```sh
java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9101 \
     --peers "127.0.0.1:9102,127.0.0.1:9103" --id node-9101 \
     --tls true --password s3cret &
```

Without `--keystore`, each node generates its own self-signed certificate at
startup (RSA 2048, 10-year validity, CN=raftcache) and logs
`transport security: tls=true password=set keystore=self-signed (generated)`.
Password-only is allowed (`--password s3cret` without `--tls`): the check still
happens, but over plaintext — weaker, and only worth it if you need the gate but
not the encryption. `--keystore`/`--keystore-password` without `--tls true` is a
config error (exit 2).

**`ClientMain`** — same flags, before the verb:

```sh
java -cp "$CP" com.github.jocull.raftcache.ClientMain \
     --servers "127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103" \
     --tls true --password s3cret put k hello
```

**`RedisCliMain` / `bin/redis-cli.sh`** — same flags, before the command (REPL
included):

```sh
bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 \
     --tls true --password s3cret SET greet hello
```

**Java client** — the 3-arg `RemoteCacheClient` constructor:

```java
var client = new RemoteCacheClient(List.of(
        new NodeAddress("127.0.0.1:9101"),
        new NodeAddress("127.0.0.1:9102"),
        new NodeAddress("127.0.0.1:9103")),
        Duration.ofSeconds(10),
        TransportSecurity.tlsWithPassword("s3cret"));
```

**Self-signed vs CA-signed.** Clients accept *any* self-signed certificate
(trust-all `X509TrustManager`, no hostname verification) — certificate
verification is transport encryption only; the static password is the
authentication. That is fine for a private cluster, but a generated cert proves
nothing about who the peer is: anyone with the password and a self-signed cert
impersonates a node. For a shared identity, serve a CA-signed (or shared
self-signed) keystore instead — generate one with `keytool`, then:

```sh
# server: shared identity, same keystore on every node
java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9101 \
     --peers "127.0.0.1:9102,127.0.0.1:9103" --id node-9101 \
     --tls true --password s3cret \
     --keystore /path/raftcache.p12 --keystore-password changeit
```

Keystore type is chosen by extension: `.p12`/`.pfx` → PKCS12, otherwise JKS.
Clients still need no keystore — the trust-all client accepts any certificate;
if you want CA pinning, that is a client-side change, not a flag today. Never log
or commit the password; it is redacted in all `toString`/log output.

- **One-shot external client CLI (`ClientMain`)** against a running cluster — exact usage line
  at `ClientMain.java:100-107`; verbs `put | get | delete | expire | persist | ttl | pttl |
  exists | keys | scan | bench` (`ClientMain.java:42-62`); exit 0 = resolved, 1 = the verb
  failed or the `--timeout` budget expired, 2 = config error (`ClientMain.java:74-84`):

  ```sh
  java -cp "$CP" com.github.jocull.raftcache.ClientMain \
       --servers "127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103" put k hello
  java -cp "$CP" com.github.jocull.raftcache.ClientMain \
       --servers "127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103" get k
  ```

**In-JVM one-shot demo** (a demonstration run, not a service — it exits when the smoke test
finishes): `com.github.jocull.raftcache.Main` builds an *N*-node cluster over real loopback
sockets inside one process (`Main.java:37` — `main` at `Main.java:56`), runs a smoke test, then
shuts down. Build + run:

```sh
mvn -B compile
mvn -B dependency:build-classpath -Dmdep.outputFile=target/cp.txt \
     -pl raftcache-core,raftcache-client,raftcache-server
CP="raftcache-core/target/classes:raftcache-client/target/classes:raftcache-server/target/classes:$(paste -sd: raftcache-core/target/cp.txt raftcache-client/target/cp.txt raftcache-server/target/cp.txt)"
java -cp "$CP" com.github.jocull.raftcache.Main 3     # N ≥ 1; omit the arg for the default of 3 (Main.java:40, 271-280)
```

What a run does, in order (`Main.java:107-120`): per-node scaffolding on real sockets with
ephemeral ports (phase 1, `Main.java:127-138`), mutual dials from the announced topology
(Phase 2), leader election (Phase 3), quorum convergence (Phase 4 — `buildCluster` ends at
`Main.java:165`); then `awaitLeader()` confirms a LEADER state (`Main.java:171-185`), `smoke()`
exercises put/get round-trips against the `DistributedCache` facade (`Main.java:191-217`), and
`finally { shutdown(); }` tears the cluster down (`Main.java:245-257`).

## 2. Connect a client (read / write / other ops)

Two client surfaces — pick the one that matches your process model:

- `com.github.jocull.raftcache.lib.cache.RemoteCacheClient` — out-of-process, connects over
  real sockets from *anywhere* (class at `RemoteCacheClient.java:104`; constructors
  `RemoteCacheClient.java:139-170`).
- `com.github.jocull.raftcache.lib.cache.DistributedCache` — in-JVM facade wired to `RaftNode`
  instances directly (class at `DistributedCache.java:58`, constructor `:63`), with the same
  commit path exposed over the wire for remote clients (`DistributedCache.java:50-56`).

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

// verbs (RemoteCacheClient.java:186-250 — put :186, delete :200, expire :212, get :234)
CompletableFuture<Void> put    = client.put("k", Map.of("f", new byte[] { 1, 2, 3 }));
CompletableFuture<Optional<...>> get = client.get("k");   // served by the leader (a non-leader replies NOT_LEADER + hint, the client follows); absent/expired → Optional.empty(), not an error
CompletableFuture<Void> delete = client.delete("k");
CompletableFuture<Void> expire = client.expire("k", java.time.Duration.ofSeconds(10));

// close is idempotent (RemoteCacheClient.java:685-707); post-close verbs throw IllegalStateException
client.close();
```

Semantics (`RemoteCacheClient.java:186-250`):

- **Write** — routed to the current leader; the future completes only after Raft **commit** by
  a majority **and apply** to the state machine (apply-then-acknowledge,
  `RemoteCacheClient.java:176-185`, `DistributedCache.java:27-36`). A completed `put` is
  read-your-own-write-safe.
- **Read** — served by the leader from its *local* committed view: the leader first
  confirms its commit position to a quorum (read-index, the default), so a read is
  linearizable and never lags a committed write. A non-leader replies NOT_LEADER + leader
  hint, and the client follows it. (The in-process `DistributedCache#get` is a separate
  local-view read that may briefly lag a follower's async apply.)
- **Retry safety** — `put` is last-writer-wins; `delete`/`expire` on an absent key is a no-op and
  still completes normally (`RemoteCacheClient.java:200-217`, `SCOPE.md:565`). All four verbs are
  therefore **safe to retry blindly** on failure.
- **Timeout** — each verb has a per-request budget (default 10 s, `RemoteCacheClient.java:108`;
  budget-taking constructor `RemoteCacheClient.java:152`); it is applied per hop on the sender
  path via `orTimeout` (`RemoteCacheClient.java:570`), so a silent peer fails the request with
  `java.util.concurrent.TimeoutException` as the *terminal* cause (carried under an unchecked
  wrapper — `RemoteCacheClient.java:653-679`) rather than hanging.
- **Leader tracking** — discovery probes bootstrap nodes, follows the redirect hint, and never
  dials the same node twice in one verb call (anti-loop, `RemoteCacheClient.java:353-479`; the
  hint fast-path is `attemptWrite` at `RemoteCacheClient.java:517-521`).
- **Leader-failure recovery** — a failed hop abandons the leadership claim (and drops the cached
  side when it timed out), and the *same* verb call rotates to the next candidate — leader first,
  then bootstrap order, each node at most once — instead of pinning the client to a dead or
  silent node (writes: `RemoteCacheClient.java:505-542`; reads: `RemoteCacheClient.java:220-310`;
  exercised by `RemoteCacheClientTest.java:386,462`). A failed call is typed and retryable; a
  subsequent call re-discovers.

### Non-Java / wire-protocol clients

The wire contract is **language-neutral**: raw TCP (no HTTP, no gRPC) with a 4-byte
big-endian length prefix framing one protobuf message per frame — the IDL is the shared
contract for non-JVM clients (`NETWORKING.md`). With `--tls true` the TLS handshake
precedes the first frame, and the first frame (`Handshake`) carries the static
password in field 3 when one is configured; a server with a password configured
refuses the connection without an ACK on a mismatch. The cache operations are the protobuf messages
at `raftcache-core/src/main/proto/wire.proto:245-281`, reachable through the request oneof at
`wire.proto:375-380` (frozen field numbers — do not renumber). The in-repo codegen target is
Java, and the core artifact ships the IDL itself (`wire.proto` inside
`raftcache-core/target/raftcache-core-0.1-SNAPSHOT.jar`),
so a client in any protobuf-capable language can speak to a cluster off the IDL plus the
length-prefix framing described in `NETWORKING.md`.

### Running the test suite

`mvn -B test` runs the default suite. Since the 4-module split
(`design/MULTI-MODULE-SPLIT.md` §10), the 12 `OutProcess*` scenario tests are
`@Tag("oop")`-tagged and **excluded by default** (each spawns real `NodeMain`/
`ClientMain` JVMs — they take ~10 minutes on this machine): the root pom sets
surefire's `excludedGroups` to `oop` via a property, so one run with

```sh
mvn -B test -DexcludedGroups=        # runs the oop-tagged tests too
```

restores the full pre-split suite. Note: `-Dgroups=oop` does *not* work as the
opt-in — surefire combines `groups` and `excludedGroups`, so the exclusion wins.

## 3. Add / remove a node while running

The membership protocol is **implemented and green** (MEMBERSHIP, done 2026-11-28): a join or
leave is an ordinary replicated log entry (`ClusterJoinRequest`, wire variant 21 —
`raftcache-core/src/main/proto/wire.proto:384`; RaftLog variant 6 — `wire.proto:122`). The entry carries a
`nodeId`, a `nodeAddress`, and `ClusterOperation.JOIN | LEAVE`
(`proto/raft/communication/ClusterJoinRequest.java`).

On **commit** the link bridge admits/severs peers: `RaftManager.admitJoinedMembers` at
`RaftManager.java:127`, `severDepartedMembers` at `RaftManager.java:205`. The topology fold
rebuilds each node's `ClusterTopology` from the log (`MembershipTopologyFold`, commit-gate at
the `LogsCommitted` event; `replay(logs, topology)` at `MembershipTopologyFold.java:191` —
re-deriving topology from the log on restart rather than trusting a stale in-memory view).

How you drive it today: through the `RaftNode` API, in-JVM:

```java
// on the current leader (same call surface as DistributedCache.put, DistributedCache.java:92-109)
leader.submit(new ClusterJoinRequest()
        .setNodeId(newNodeId)
        .setNodeAddress(newAddress)
        .setOperation(ClusterOperation.JOIN));   // or LEAVE
```

Evidence: `raftcache-server/src/test/java/com/github/jocull/raftcache/MembershipStage2Test.java:71-90` — cluster grows 3→4 with quorum
following correctly and topology re-derived from the log; `MembershipStage3Test.java:100-116` —
quorum loss / leader-alone behavior on 3-node clusters.

SPECCED, NOT LANDED: there is **no CLI verb for join/leave**. The D track landed the client
CLI (`ClientMain` — `put | get | delete | expire | persist | ttl | pttl | exists | keys |
scan | bench`, `ClientMain.java:42-62`) but
deliberately did not surface membership; treat membership changes as a **programmatic, in-JVM**
capability (tests can already exercise it; an end-to-end process-level add/remove is future
work).

## 4. Keep the app + cluster responsive during leadership changes

### What you can rely on

- **Writes ack only after commit + apply.** No ack that was ever sent back can be lost — an
  acknowledged write means a majority already holds it (`DistributedCache.java:27-36`). If the
  *request* was not answered, the commit may or may not have happened — but the verbs are
  idempotent, so retrying is safe (§2).
- **1 of 3 nodes down: everything still works.** With a quorum pair, the surviving nodes elect a
  new leader and keep committing (N4 in `NETWORKING.md:202-204`; exercised by
  `RemoteCacheClientTest.java:257,297,392` — interrupting the current leader and verifying the
  client's put/get still resolve after re-discovery; the read path specifically by
  `RemoteCacheClientTest.java:462` — a sealed leader death re-elects and the *next* read is
  served by a live node within one call).
- **Reads wait out a leader change like writes** — they are leader-served (a non-leader
  replies NOT_LEADER + hint), so both stall for the election window; the client's rotation
  (hint first, then bootstrap order) carries the read to the new leader and it resolves in
  the same call.
- **The client self-recovers.** On a `NoLeaderException` the client re-probes the bootstrap set
  (`RemoteCacheClient.java:353-380`). A redirected or dead leader is followed to the hinted node
  (`attemptWrite`, `RemoteCacheClient.java:494-542`) without a full re-discovery. Reads are no
  exception: a read the confirmed leader never answers (a silent partition, a hung process)
  abandons the stale claim — and, when it timed out, drops the cached side — and the *same* call
  rotates to the next live candidate, so a client that pinned a dead primary recovers in one
  call instead of timing out against it forever (`RemoteCacheClient.java:220-310`,
  `RemoteCacheClientTest.java:462`).

### What to retry, and when

| Symptom | Type | Action |
|---|---|---|
| No leader found | `NoLeaderException` (typed, `lib/cache/NoLeaderException.java:13`) | **Retry** — the client re-discovers on the next verb call |
| Peer silent past budget | `TimeoutException` | **Retry** with backoff — the op may have committed (safe: idempotent verbs) |
| Client closed | `IllegalStateException` | **Do not retry** — `close()` was called (`RemoteCacheClient.java:685-707`, `RemoteCacheClientTest.java:268-274`) |
| Bad argument | `IllegalArgumentException` | **Do not retry** — programmer error |

Recommended caller policy: small bounded retry with jitter (e.g. ≤ 3 attempts, back starting at
~100 ms), **only** on `NoLeaderException` / `TimeoutException`. `CompletableFuture` failures
are wrapped in `RuntimeException` (`RemoteCacheClient.java:665-679` — `unwrap`), so inspect the
cause.

### Hard boundary — read this before claiming "durable"

The Raft log is **in-memory**. A node crash loses its unreplicated log tail and everything it
never re-replicated; recovery of a fresh incarnation is "catch up from the surviving quorum,"
not "reload from disk" (`NETWORKING.md:174-186`). **Disk durability is deferred by design**
(`SCOPE.md:571-576`; `design/REMOTE-CLIENT-D-PROCESS-BOUNDARY.md:353` states it plainly: *durability
anywhere in this repo means Raft-committed durability, not disk durability*). A node's state
can be reconstructed from a snapshot + replay — `InMemorySnapshotStore` is the default and
`FileSnapshotStore` (at `lib/raft/FileSnapshotStore.java`) can be installed per node via
`RaftNode.setSnapshotStore` (`RaftNode.java:134`) — but that is about **log compaction / state
recovery across elections**, not about surviving a full cluster loss. A quorum loss (majority
down) is unrecoverable in software: the minority cannot elect a leader, and a restarted majority
will re-form only if its on-disk state (snapshot + applied state) is complete — which today
depends on what you have persisted yourself (`FileSnapshotStore` + replay of applied commits).
The test bar the project holds itself to (and to you) is **consistency of what survived**, not
losslessness: `NETWORKING.md:187-211` (N4/N5/N6).
