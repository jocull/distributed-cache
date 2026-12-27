# Remote client — D: process boundary & operational entry points (`NodeMain` / `ClientMain`)

Status: **✅ SIGNED OFF (2026-11-29) — all four stages LANDED (2026-12-01)**: stage 1
`76488b7` (D1 fixed-port ctor), stage 2 `4f7cb23` (D2/D3 `NodeMain`), stage 3 `ed8160c`
(D4 `ClientMain`), stage 4 `3616ae5` (`bin/demo3nodes.sh` → `PASS (6/6 steps)` + the bounded
verb awaits it required). In between, two raft-core bugs the real-process runs exposed:
`0a86f64` (commit-shortcut quorum check) and `bf0e3ba` (handshake ACK written before
`acceptConnection` — the simultaneous-dial deadlock). Suite 517 → 542 tests, 0 failed,
1 skip. Option B — confirmed by the user: real OS processes, fixed known ports — was the
plan of record. Continues the remote-client series:
`REMOTE-CLIENT.md` (option framing), `…-B-CLIENT-RPC.md` (client RPC — implemented),
`…-C-LEADER-FORWARDING.md` (NOT_LEADER → Redirect — implemented). This track makes the
implemented client **operable out-of-process** with a "real" implementation — the point being
to surface what demo-level scoping would miss.

## 1. Why this track

B and C are done and accepted: `RemoteCacheClient` drives `put`/`get`/`delete`/`expire` over
real sockets (protobuf wire, envelopes 15–20, Follow-up #11), with leader discovery via
`StateRequest`, the Redirect hint as recovery path, the anti-loop refused-set (B §3.5), and
typed `NoLeaderException` / `TimeoutException`. The B4 acceptance tests
(`RemoteCacheClientAcceptanceTest`) prove the verb journey, leader-kill → failover, and
restore → converge — **all in-JVM**.

Three production-path pieces are still test-shaped:

| # | Gap | Where |
|---|---|---|
| 1 | `SocketChannelMiddleware` binds **ephemeral ports only** (`bind(new InetSocketAddress(host, 0))`, line 113); no way to address a server from outside its JVM by a known endpoint | `SocketChannelMiddleware.java` lines 94–125 |
| 2 | Topology is **code-seeded** — peers injected via `InMemoryTopologyDiscovery.addKnownNode(...)` by hand (`Main.java:140-149`, `ClusterKit` likewise); no config surface | `InMemoryTopologyDiscovery.java` |
| 3 | **No entry points** — `Main` drives the in-process `DistributedCache` facade (never touches `RemoteCacheClient`); the only multi-node + client composition is test-scope `ClusterKit` | `Main.java`; `ClusterKit.java` (test) |

All three close with the smallest production-honest change, sharing building blocks with the
stress/chaos harness (`STRESS-CHAOS.md`): the same fixed-port binding makes multi-process
clusters addressable; the same workload driver powers the harness and the client CLI.

**Non-goals (recorded, not silently dropped):** dynamic peer discovery (a static peer list is
the honest v1 for a fixed cluster); per-client identity and mutual TLS (auth/TLS themselves
landed 2026-12-26 — static password + TLS, §6); cross-language
client (IDL is language-neutral per Follow-up #11; a Node client is a later track);
Option-C variant 1 (leader *relay* through a follower) — the client-side Redirect already
covers the function.

## 2. Work items

### D1 — fixed-address server binding (`SocketChannelMiddleware`)

Add a **third** constructor; the existing two (lines 98–125) stay byte-identical so
`Main`, `ClusterKit`, the B4 acceptance tests and all middleware tests remain zero-diff:

```java
/**
 * Bind the server socket to an explicit host:port. The bound address is the wire address
 * this middleware's node is reachable at.
 *
 * @throws IllegalArgumentException if port is outside 1..65535
 * @throws IllegalStateException   if the socket cannot bind (e.g. port already in use)
 *         — fail fast; a node must never silently appear at a different address
 */
public SocketChannelMiddleware(String host, int port) {
    Objects.requireNonNull(host, "host");
    if (port < 1 || port > 65535) {
        throw new IllegalArgumentException("port must be in 1..65535, got " + port);
    }
    final ServerSocket bound;
    try {
        bound = new ServerSocket();
        bound.setReuseAddress(true);
        bound.bind(new InetSocketAddress(host, port));
    } catch (IOException e) {
        throw new IllegalStateException("Could not bind server socket on " + host + ":" + port, e);
    }
    this.serverSocket = bound;
    this.ownAddress = new NodeAddress(host + ":" + port);
    // daemon acceptor thread: same block as the existing ctor (lines 120-124)
}
```

Contract:

- `getAddress()` (line 130) returns exactly `host:port` — not the actual local port — so the
  advertised `NodeAddress`, the discovery list, and the dial target all match one string.
- Bind conflict → `IllegalStateException` whose message names the full `host:port` (same
  error style as the existing ctor, line 115, extended with the port). No retry, no fallback.
- `setReuseAddress(true)` is **already set** in the existing ctor (line 112) — close→rebind
  and cross-process restart inside TIME_WAIT already work on Linux; the stage-2 acceptance
  test (kill → restart on the same port) verifies this empirically rather than asserting it
  by faith.
- Everything downstream — acceptor loop, handshake (`Handshake`/`Acknowledgement`),
  `addNode` (line 134, duplicate-safe), public `openChannel(clientAddress, targetAddress)`
  (line 211), `interrupt/restore/isInterrupted`, idempotent `close()` — is shared and
  unchanged. All threads remain daemons.

### D2 — `NodeMain` flags (config surface)

```
NodeMain --port <port> [--peers <host:port[,host:port...]>] [--id <name>]
```

Parse rules — a config error is **exit 2 with a usage line on stderr, before anything is
bound** (no sockets, no threads):

- `--port` integer 1–65535; required.
- `--peers` comma-separated `host:port` list; each entry must parse as `host:port` (the same
  shape check `openChannel` applies to dial targets, lines 218–229). Self-entry
  (`host:port == own --port`) is **skipped with a WARN log** — `Main` skips self the same
  way (`Main.java:142-148`), and one shared peer-list string across all nodes is friendlier.
  Duplicates de-duplicated (preserve first occurrence).
- `--id` node id; defaults to `node-<port>` (unique per cluster member since ports differ;
  `Main.java:137` uses `"node" + i`). Non-blank required.
- Unknown flag, missing value, or unparsable number → usage + exit 2.

Topology construction is exactly `Main` phase 2 (`Main.java:140-149`): for each distinct
peer, `discovery.addKnownNode(new NodeAddress(peer))`; then `middleware.addNode(node)`
(required so the server-side handshake can resolve the node for an incoming channel).

### D3 — `NodeMain` object graph (main scope)

`com.github.jocull.raftcache.NodeMain` wires a **single-node instance** of the exact object
graph `Main.buildCluster` (`Main.java:126-165`) proves, with each phase cited:

```java
// Phase 1 (Main.java:130-138) — D1 makes the bound port known
SocketChannelMiddleware middleware  = new SocketChannelMiddleware(host, port);
InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
RaftManager manager  = new RaftManager(discovery, middleware);
RaftNode node = manager.newNode(id, middleware.getAddress());

// Phase 2 (Main.java:140-149) — peers from D2 flags
for (NodeAddress peer : config.peers()) { discovery.addKnownNode(peer); }
middleware.addNode(node);

// Phase 3 (Main.java:151-156) — same partition-map size constant as Main
PartitionMap map    = new PartitionMap(manager.getEventBus(), 4);
DistributedCache cache = new DistributedCache(manager.getEventBus(), List.of(node), map);

// Phase 4 (Main.java:158-161) — strictly sequential; the two ends must never dial
// from their executors simultaneously
node.connectWithTopology().join();
node.start().join();
```

Then: wait (15 s budget, 50 ms poll — same shape and constants as `Main.awaitLeader`,
`Main.java:171-185`) for this node's own state to settle to **LEADER or FOLLOWER** (not
CANDIDATE — either means a quorum has resolved locally on this node's view), log
`node up: <id>@host:port (state=<LEADER|FOLLOWER>, term N)` — if LEADER, log
`leader=<id>` — and **block**: the main thread waits on a `CompletableFuture`/
`CountDownLatch`; every Raft/socket/acceptor thread is a daemon, so the main thread alone
keeps the JVM alive.

An honest boundary, recorded: `Main` can assert *exactly one leader across the cluster*
because it holds every node's `RaftNode` in one JVM (`Main.java:173-177`). A `NodeMain`
process sees only its own node — a global-leader assertion is the **client's** job (a
successful `put/get` via `RemoteCacheClient` is the out-of-process leadership proof), and the
stage-2 test asserts it exactly that way.

Teardown — a **JVM shutdown hook** (catches SIGINT/`kill -15`, the normal `kill` on Ctrl-C)
tears down in **reverse construction order**, the pattern `Main.shutdown`
(`Main.java:245-257`) already proves: `cache.close()` → `manager.close()` →
`middleware.close()`, each tolerated on exception (closes are idempotent — middleware `close`
and `RemoteCacheClient.close()`, `RemoteCacheClient.java:455-472`, both guard re-entry).
Tolerates a partially built cluster (a bind failure during phase 1 is exit 2 with no
half-open sockets: close whatever was bound before the failure).

**Test-facing API** (what the stage-2 test drives 3 instances with):

```java
public final class NodeMain {
    public NodeMain(NodeConfig config) { ... }        // host, port, peers, id — D2 parsed
    public static NodeConfig parse(List<String> args) throws ConfigException; // exit-2 surface
    public RaftNode node();                           // state/leader assertions in tests
    public boolean isLeader();                        // convenience over node().getNodeState()
    public void start();                              // phases 1-4 + awaitLeader
    public void shutdown();                           // reverse-order teardown
    public static void main(String... args) { ... }   // parse → start → block → (hook) shutdown
}
```

`NodeConfig.parse` throws `ConfigException` (message = usage line); `main` maps it to
`System.exit(2)` after the usage line. Tests use `parse`/`start`/`shutdown` directly and
assert `ConfigException` for the exit-2 cases.

### D4 — `ClientMain` (main scope)

```
ClientMain --servers <host:port[,host:port...]> [--timeout <iso8601>] <verb> [args]
```

`--servers` → `List<NodeAddress>` → the client constructors, verbatim:

```java
new RemoteCacheClient(bootstrap)                              // RemoteCacheClient.java:132
new RemoteCacheClient(bootstrap, timeout)                     // RemoteCacheClient.java:145
```

`--timeout` parses with `Duration.parse` (ISO-8601: `PT15S`); when omitted, the client's
default applies: `RemoteCacheClient.DEFAULT_REQUEST_TIMEOUT` (line 103, 10 s).

One-shot process model: each invocation runs **exactly one verb**, joins its future,
prints the result, and `close()`s the client (line 455, idempotent), then exits. No REPL, no
watch mode (recorded, §6). Exit codes are the scripting contract:

**`0`** verb succeeded (`get` hit included) · **`1`** verb threw (exception class + message
+ the bootstrap list on stderr) · **`2`** configuration error (before the client is built) ·
**`3`** key absent.

| CLI | Maps to (exact) |
|---|---|
| `put <key> <value\|@file>` | `put(key, Map.of("value", bytes)).join()` (line 179). Field name `"value"` mirrors `Main`'s smoke (`Main.java:198`); the server-side `Map<String, byte[]>` is opaque and the B4 test's `"field"` (`RemoteCacheClientAcceptanceTest.java:54`) is equally valid — the name is a client-side convention, not a semantic |
| `get <key>` | `get(key).join()` (line 218); present → each field `<field>:\t<bytes>` (UTF-8 when printable, hex otherwise) on **stdout**, exit 0; absent → `key absent` on stderr, exit 3 |
| `delete <key>` | `delete(key).join()` (line 193); exit 0 on success |
| `expire <key> <ttl>` | `expire(key, Duration.parse(ttl)).join()` (line 205); ttl is ISO-8601 (`PT30S`) |
| `bench [flags]` | the shared `WorkloadDriver` (§2.5) — one implementation with the harness; flags `--duration --rate --mix --seed` |

**§2.5 — the shared `WorkloadDriver`.** `com.github.jocull.raftcache.lib.client.WorkloadDriver`
**lives in main scope** by necessity — a main-scope CLI cannot reference a test-scope class.
D-track owns the class (`lib.client` package); it lands with `STRESS-CHAOS.md` §9 stage 1,
because S0 needs the engine to drive load, and it depends only on the existing
`RemoteCacheClient` (so it is buildable before `NodeMain`/`ClientMain` exist). D-stage-3's
`bench` verb is then a thin CLI wrapper over the class already on the classpath. The harness
(test scope) *imports* it — so the harness's stages 1–4 still add only test-scope code
(`StressCluster`, `DurabilityLedger`, verifier, scenarios), and the two surfaces share one
driver, as required:

- `bench --duration <s> --rate <ops/s> --mix put:get:delete:expire --seed <n>` — the flags
  are **identical** to `STRESS-CHAOS.md` §4; both parse through one shared
  `DriverOptions` class (no second parser). `--mix` is an ordered 4-tuple, default
  `6:2:1:1` = the STRESS-CHAOS §4 mix (put 60% / get 20% / delete 10% / expire 10%);
  driver-generated TTLs follow the §4 rule (≥ run + 60 s) so expiry never flips a key's
  state mid-run. `--mix` is an ordered 4-tuple, default
  `6:2:1:1` = the STRESS-CHAOS §4 mix (put 60% / get 20% / delete 10% / expire 10%);
  driver-generated TTLs follow the §4 rule (≥ run + 60 s) so expiry never flips a key's
  state mid-run.
- Threading: **one `RemoteCacheClient` per writer thread** (channel-write thread safety is
  unaudited; recorded) — the driver constructs N clients from the bootstrap list itself.
- Return value: a `BenchReport` — per-verb issued/resolved/timeout/error counts, p50/p95/p99
  latency, duration, seed — which the harness asserts (STRESS-CHAOS §SLO) and `ClientMain`
  prints (human-facing). SLOs reported, never gated — same rule in both docs.
- Timeout/ledger policy is verbatim `STRESS-CHAOS.md` §4: a timed-out **write** is retried
  (same key, fresh `seq`) up to `maxAttempts` (default 3) before it is recorded as
  abandoned; the ledger holds only resolved (ACKed) ops plus a bounded abandoned count and
  models a key's expected final state as the last-wins fold of resolved ops (the verifier
  checks the sound invariant over the ledger — STRESS-CHAOS §5 bar 3 — because the leader
  dispatches ACKs asynchronously, so ACK order is not commit order). Timed-out/abandoned ops
  are **counted and reported**, never hidden — the protocol's "timed-out-but-maybe-committed"
  semantics are surfaced, the policy is documented harness behavior, not a protocol claim.

## 3. Decision — B adopted (recorded 2026-11-29)

Two shapes were on the table. **B is adopted** by the user; A is subsumed.

- **A (extend `Main` with a `RemoteCacheClient` phase)** — subsumed: once D1–D4 exist, the
  demo *is* "start 3 `NodeMain` processes, run `ClientMain put/get/expire/bench`", strictly
  more real than an extra facade phase inside one JVM. A would buy nothing beyond a ~30-line
  demo and would leave the entry-point question half answered (one demo, no client CLI).
- **B (`NodeMain` + `ClientMain`)** — the operational shape the project is heading toward
  either way: the stress harness needs multi-process clusters (or a faithful in-JVM twin) and
  a driveable client; D3/D4 are the reusable halves, and the in-JVM path keeps working
  unchanged (`ClusterKit` stays the test harness).

## 4. Staged plan (each stage lands green: `mvn -o -B test`)

Fixed-port policy: tests use **recorded loopback port constants** (no port scanning —
scanning is flaky and slower); each test class owns a distinct 3-port block so parallel
surefire forks can never collide.

| Stage | Deliverable | Acceptance (concrete) |
|---|---|---|
| 1 ✅ LANDED | D1 fixed-port binding | **`SocketChannelMiddlewareFixedPortTest`** (new, test scope, alongside `SocketChannelMiddlewareTest`): (a) `mwA` on `127.0.0.1:21811`, `mwB` on `127.0.0.1:21812` interconnect — node registered on B, channel opened from A via `mwA.openChannel(mwA.getAddress(), mwB.getAddress())` (same exchange pattern as `SocketChannelMiddlewareTest`), a message arrives, and both `getAddress()` strings equal the advertised `host:port` exactly; (b) conflict: bind `:21811`, then `assertThrows(IllegalStateException, () -> new SocketChannelMiddleware("127.0.0.1", 21811))` **and** message contains `":21811"`; close the first, rebind `:21811` succeeds (verifies the `setReuseAddress` behavior empirically); (c) added case to `SocketChannelMiddlewareConstructionTest`: port 0 / −1 / 70000 → `IllegalArgumentException`. Existing suite incl. B4 acceptance: zero diff, green |
| 2 ✅ LANDED | D2 flags + D3 `NodeMain` | **`NodeMainTest`** (parse surface): missing `--port` → `ConfigException`; malformed peer → `ConfigException`; self-entry skipped (no self-dial attempt); duplicate peers de-duplicated. **`NodeMainClusterAcceptanceTest`** (test scope, `@Timeout(180)`): 3 `NodeMain` instances on fixed ports `127.0.0.1:42901/42902/42903`, started sequentially via the test-facing API (§2 D3); a **real** `RemoteCacheClient` bootstrapped on all three (out-of-process-shaped client, in-JVM cluster) then: (1) some node's `isLeader()` true within 15 s; (2) full verb journey over `RemoteCacheClient`: put → get byte-equal → expire → poll to absent → delete; (3) **fail through the leader**: `shutdown()` the leader instance (same path OS-kill takes), new leader settles within 15 s, client `put`/`get` still resolve (the Redirect recovery, now across `NodeMain` instances); (4) rebind all three ports (`SO_REUSEADDR` re-verified) + one put/get smoke; `shutdown()` all. `Main`/`ClusterKit`/B4 files: zero diff, green |
| 3 ✅ LANDED | D4 `ClientMain` (`bench` wraps the shared `WorkloadDriver` delivered by harness stage 1) | **`ClientMainTest`** (one-shot invocations against one in-JVM `NodeMain` on `127.0.0.1:42941`): `put k hello` → exit 0; `get k` → stdout contains `hello`, exit 0; `get missing` → exit 3; `expire k PT2S` → exit 0, still served, ~2.5 s later `get k` → exit 3; `put k2 @file` (file source) round-trips; `--servers 127.0.0.1:9999` (nothing listening) → exit 1 with exception context on stderr; unknown flag → exit 2. **`bench` smoke**: `bench --duration 5 --rate 20 --mix 6:2:1:1 --seed 42` against 3 in-JVM `NodeMain`s — issued == resolved + timedOut + errored and **errored == 0** on loopback; a `BenchReport` is printed. The full engine + SLO table is `STRESS-CHAOS.md` stage 1, which imports this same class. Driver class in main scope; `ClientMain` and the harness share `DriverOptions` — one parser. Green |
| 4 ✅ LANDED | Demo script `bin/demo3nodes.sh`, committed | the contract in §5.4 runs clean from a fresh checkout on one host — **real OS processes, real ports, real client**; the stage-2 test is the CI proof, the script the human-facing proof |

Gate for every stage: `mvn -o -B test` green; the in-JVM suite (B4 acceptance,
flaky/slow-node property) untouched.

## 5. Offline launch, run commands, demo script

### 5.1 Build & classpath (verified offline, 2026-11-29)

`pom.xml` has **no** exec/shade/jar plugins (spring-boot-starter-parent 2.4.0, Java 17,
`protobuf-maven-plugin` + `os-maven-plugin` extension only). Launch path:

```
mvn -o -B compile
mvn -o -B dependency:build-classpath -Dmdep.outputFile=target/cp.txt   # verified working offline
```

`dependency:build-classpath` resolves the *test* classpath by default — harmless when
launching. The **production** runtime set is exactly six jars (resilience4j/vavr/junit
appearing on the resolved classpath are test-scope, and nothing in `src/main` imports
them — checked), all present in the local repo:

```
~/.m2/repository/ch/qos/logback/logback-classic/1.2.3/logback-classic-1.2.3.jar
~/.m2/repository/ch/qos/logback/logback-core/1.2.3/logback-core-1.2.3.jar
~/.m2/repository/org/slf4j/slf4j-api/1.7.30/slf4j-api-1.7.30.jar
~/.m2/repository/org/apache/commons/commons-lang3/3.12.0/commons-lang3-3.12.0.jar
~/.m2/repository/com/google/protobuf/protobuf-java/4.35.0/protobuf-java-4.35.0.jar
~/.m2/repository/commons-codec/commons-codec/1.15/commons-codec-1.15.jar
```

Fallback if even that plugin is ever unavailable from the offline repo: the demo script may
hardcode the six jars above (they are the complete `src/main` runtime closure).

### 5.2 Run (loopback cluster)

```
CP="target/classes:$(cat target/cp.txt)"
# three terminals (or the demo script backgrounds them):
java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9101 --peers 127.0.0.1:9102,127.0.0.1:9103
java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9102 --peers 127.0.0.1:9101,127.0.0.1:9103
java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9103 --peers 127.0.0.1:9101,127.0.0.1:9102

# client (one-shot invocations):
java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 put greeting 'hello over the wire'
java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 get greeting
java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 expire session PT2S
java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 bench --duration 10 --rate 50 --mix 6:2:1:1 --seed 1
```

Logging: no `logback.xml` exists in the repo → logback's default level (DEBUG) — exactly the
noise level `Main` already produces; script output is verbose but greppable. A
`src/main/resources/logback.xml` is **not** part of this track (recorded, §6).

### 5.3 `ClientMain` exit codes recap

`0` success (incl. `get` hit) · `1` verb threw · `2` config error · `3` key absent.
Scripting: `rc=$(... ); case $rc in 3) echo absent;; 0) echo present;; esac`.

### 5.4 `bin/demo3nodes.sh` contract (stage 4)

`set -euo pipefail`; requires `java` + `mvn`; steps, each with a timeout and a loud
PASS/FAIL line, non-zero exit on any failure, all node/client logs under
`out/demo-<timestamp>/`:

1. `mvn -o -B compile`; classpath via `dependency:build-classpath` (fallback: §5.1's six
   jars). `PORT_BASE` overridable, default 9101 (nodes :9101/:9102/:9103).
2. Start 3 `NodeMain` processes in the background (per-node log file, PID recorded); wait
   for readiness = first `ClientMain put readiness ping` succeeds, polled ≤ 20 s.
3. Client journey: `put greeting '…'` → `get greeting` **byte-compared** to the exact
   literal; `put session …` → `expire session PT2S` → sleep 2.5 s → `get session` must be
   exit 3; `delete greeting` → `get greeting` must be exit 3.
4. **Failover:** identify the leader node (its log line `state=LEADER`), `kill` that PID,
   then a polled `put after-failover …` succeeds within 20 s and reads back.
5. `bench --duration 10 --rate 50 --mix 6:2:1:1 --seed 42` → report line in output.
6. Teardown: `kill` remaining nodes in reverse; confirm ports released (`get` fails fast);
   print summary `PASS (6/6 steps)`.

## 6. Deferred items (recorded with reasons, same pattern as earlier tracks)

| Item | Why deferred now |
|---|---|
| ~~**Auth / identity & TLS.**~~ **Landed 2026-12-26** (commits `97095cb`/`caddd46`): static password + TLS via the `Handshake` extension (additive field 3), checked after the TLS handshake. Still no per-client identity or mutual TLS |
| **`--advertise host:port` override** (v1: advertise exactly the bound `host:port`) | Cross-host runs are later; the override is a one-flag extension of D2 and should not complicate v1 parsing |
| **Config file form of D2 flags** | Flags are greppable/scriptable and sufficient for a fixed-size cluster; a file form wraps the same `NodeConfig` parser later |
| **`ClientMain` REPL / long-lived mode** | One-shot is the correct v1 for a CLI + `bench` (the long-lived driver is `bench` itself); a REPL is a convenience, not a need |
| **`logback.xml`** (log-level control) | Absent project-wide; `Main` and tests already run at logback's default. Changing it affects every existing test's output — separate decision |
| **Follower-led read availability** | Reads are leader-routed by design (read-index is the default read path — `design/READ-INDEX-SPEC.md`, `design/JEPSEN.md` §6): a down leader yields `NoLeaderException`, not possibly-stale follower reads — a follower answers NOT_LEADER with a leader hint. Consistency over availability is the right cache default here; the client-side Redirect (C §5) is already the recovery path; the default read path keeps this posture |
| **Snapshot retention / buffer sizing** (SNAPSHOTS.md) — unchanged | |
| **Durable-store spill (Follow-up #2)** — still user-deferred; D does not depend on it. Consequence: until it lands, "durability" anywhere in this repo means *Raft-committed* durability (committed ops survive failover/rejoin), **not** disk durability. `STRESS-CHAOS.md` asserts exactly that and no more |

## 7. Risks / open questions

- **TIME_WAIT / rebinding:** pre-empted by the existing `setReuseAddress(true)`
  (`SocketChannelMiddleware.java:112`, inherited unchanged in D1's ctor); verified
  empirically by the stage-1 rebind case and the stage-2 kill→restart path. Residual risk:
  another *unrelated* process holds the port — the fail-fast contract (D1) turns that into a
  clear `IllegalStateException` naming the port, which is the desired behavior.
- **`bench` thread safety of `RemoteCacheClient` shared across threads:** unaudited on the
  channel-write path. Mitigation by construction — the driver (and the harness) always use
  **one client per writer thread** (§2.5). Auditing shared-instance use is a prerequisite for
  any change; nothing in stages 1–4 relies on it.
- **Client-visibility of a restarted node:** a node that restarts at its *same* fixed
  address presents the same `NodeAddress`; the cluster's membership fold is by id/address,
  and the Redirect anti-loop refused-set is per-client-process — a `ClientMain` one-shot
  never crosses a restart boundary, and the harness holds its `RemoteCacheClient` instances
  across restarts exactly as B4 does. No new failure mode expected; the stage-2 test is the
  proof.
- **Port-block collisions with test infrastructure:** the stage tests use loopback only and
  disjoint 3-port blocks (§4); if a host ever runs them concurrently with the demo script's
  default base (9101), the blocks differ (41xxx/42xxx vs 91xx) — no overlap by construction.

## 8. Sign-off checklist

Signed off 2026-11-29 — all items approved (checklist retained for the record):

- [x] D1: new `SocketChannelMiddleware(String, int)` ctor per §2, contract (fail-fast on
      conflict, exact advertised address) accepted; existing ctors untouched.
- [x] D2: flag grammar + parse rules (exit-2 surface, self-skip, de-dupe) accepted as the v1
      config surface.
- [x] D3: `NodeMain` object graph = single-node instance of the `Main` phases cited;
      local-state settle + block; reverse-order shutdown hook; test-facing API shape (§2).
- [x] D4: `ClientMain` flag/verb/exit-code table (§2 D4) accepted as the scripting contract;
      `bench` = the shared main-scope `WorkloadDriver` with `STRESS-CHAOS.md` §4 flag parity.
- [x] Stages 1–4 acceptance tests (§4) accepted as the per-stage bars; gate `mvn -o -B test`
      green throughout; deferrals (§6) and risks (§7) acknowledged.

Sign-off given (2026-11-29): **D stage 1** (D1 + fixed-port tests) lands first; in parallel **harness stage
1** (`STRESS-CHAOS.md`) starts — `StressCluster`, `WorkloadDriver` (main scope, per §2.5 of
this doc), `DurabilityLedger`, verifier, scenario S0 — zero `src/main` changes beyond the
D-owned driver class.
