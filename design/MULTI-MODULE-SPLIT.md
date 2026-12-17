# Multi-Module Split — Handoff Spec

**Status:** **LANDED 2026-12-06** — all phases P0–P6 + the G4 consumer gate DONE;
the repo is the four-module reactor (`raftcache-{core,client,server,cli}`) this
spec describes. Phase-by-phase gate evidence and the spec deviations actually hit:
`design/MULTI-MODULE-SPLIT-STATUS.md`. The body below is the as-specified design
record (written pre-implementation, single-module repo at 98 main / 89 test files;
every claim was verified by command against the tree — appendix lists the
evidence). Supersedes nothing; complements `REMOTE-CLIENT.md` and `OPERATIONS.md`.

**Why now.** The dependency graph is already a clean DAG — the split is a
*reorganization*, not a decoupling project. The public client API
(`RemoteCacheClient`, `lib/cache/RemoteCacheClient.java`) imports **19 internal
classes, all of them in 5 packages** (`lib.communication`, `lib.raft.NodeStates`,
`lib.raft.middleware`, `lib.raft.messages`, `lib.topology` — lines 3–21) and none of
`lib.data` / `lib.event` / root-`lib.raft` (the RaftNode world). The server owns the
rest. The only two true cross-boundary entanglements are (A) `SocketChannelMiddleware`
holding a `Map<NodeAddress, RaftNode>` registry, and (B) one live POJO
(`ClusterJoinRequest`) stranded in the legacy `proto` package. Both have small,
enumerated fixes (§4, §5).

---

## 1. Ground rules (non-negotiable)

1. **Package names are frozen.** Modules change; packages do not. A consumer that
   compiles today against `com.github.jocull.raftcache.*` must compile unchanged
   against the split artifacts. This is the acceptance test (§12, gate G4).
   Corollary: packages *do* split across jars (`lib.raft` lives in both `core` and
   `server` jars). That is legal on a plain classpath — there is **no
   `module-info.java` anywhere** (verified) — but it means this project must not
   adopt JPMS later without revisiting.
2. **The wire contract is frozen.** `src/main/proto/wire.proto` field numbers never
   change; only its *location in the build* moves (codegen plugin into the core pom,
   §7.2).
3. **Light gates only.** Per-module `mvn -o -B test` must be runnable without the
   out-of-process 3-JVM suite. The OOP family is gated by default (§10).
4. **No new dependencies.** The split may only re-home the existing 4 compile +
   3 test artifacts (§7.5 lists exact versions).
5. **Commits per phase, gates green before the next phase.** Push is the user's job.

---

## 2. Target layout

```
raftcache/                      (root, packaging=pom, GAV unchanged:
├── raftcache-core/             com.github.jocull:raftcache:0.1-SNAPSHOT)
├── raftcache-client/
├── raftcache-server/
└── raftcache-cli/
```

Artifact coordinates (all `0.1-SNAPSHOT`, groupId `com.github.jocull`):

| Module | artifactId | compile deps (in-repo) |
|---|---|---|
| `raftcache-core` | `raftcache-core` | — (foundation) |
| `raftcache-client` | `raftcache-client` | core |
| `raftcache-server` | `raftcache-server` | core (+ client **test-scoped**) |
| `raftcache-cli` | `raftcache-cli` | core + client |

No cycles: `client → core`, `server → core`, `cli → core, client`. The server's
test-scoped dep on `client` exists because the cluster-level tests of the client API
(`RemoteCacheClientTest`, `StressScenario*`, acceptance tests) build a real 3-node
socket cluster *and* drive `RemoteCacheClient` — both must be on the test classpath
(§6).

### 2.1 `raftcache-core` — shared foundation (44 main classes: 43 existing + the new `InboundDispatcher`)

| Package | Files | Evidence |
|---|---|---|
| `lib.topology` | all 6 (`NodeAddress`, `NodeIdentifier`, `NodeIdentifierAddress`, `ClusterTopology`, `TopologyDiscovery`, `InMemoryTopologyDiscovery`) | imported by client (`RemoteCacheClient` :21), both server mains (`Main` :8-9, `NodeMain` :9-11), CLI mains (`ClientMain` :7) |
| `lib.communication` | all 4 (`KeyDataInput`, `KeyDataOutput`, `KeyDataDeleteInput`, `KeyDataExpireInput`) | imported by client (:3-6), `DistributedCache` (:4-7), `PartitionMap`, tests; self-contained |
| `lib.raft.middleware` | `SocketChannelMiddleware`, `ChannelMiddleware`, `Handshake`, `Acknowledgement` (+ new `InboundDispatcher`, §4) | client imports `ChannelMiddleware`+`SocketChannelMiddleware` (:8-9); `Handshake`/`Acknowledgement` are leaf POJs importing only `NodeAddress` |
| `lib.raft.messages` | all 25 hand-written POJOs **+ `ClusterJoinRequest` (moved in, §5)** + generated `lib.raft.messages.proto` (from `wire.proto`) | client imports 11 of them (:10-20); `WireCodec` maps POJO↔generated |
| `lib.raft` (one class) | `NodeStates` | zero-import leaf enum; client :7 |
| `lib.raft.events`? | — none; see §2.3 | |
| root package (2 classes) | `NodeConfig`, `ConfigException` | pure POJOs (imports: `NodeAddress` + slf4j only); used by all four mains; `ClientMain`-side config parsing needs them without a server dep |
| `src/main/proto/wire.proto` | the frozen contract | codegen config moves here (§7.2) |

Note the *partial* package `lib.raft`: `NodeStates` comes with core, the other 23
classes go to server (§2.3). Both jars share the package `com.github.jocull.raftcache.lib.raft` — fine on the classpath (rule 1).

### 2.2 `raftcache-client` — the drop-in client (5 main classes)

| Package | Files |
|---|---|
| `lib.cache` | `RemoteCacheClient`, `NoLeaderException` (zero-import POJO) |
| `lib.client` | `WorkloadDriver`, `DriverOptions`, `Verb` |

Evidence that `lib.client` belongs here, not in `cli`: `WorkloadDriver` imports
`lib.cache.NoLeaderException`, `lib.cache.RemoteCacheClient` (client classes) +
`KeyDataOutput`, `NodeAddress` (core) — and **nothing server-side**. Both CLI mains
import `DriverOptions`+`WorkloadDriver` (`ClientMain` :4-5, `RedisCliMain` :4-5),
so `cli → client` covers it.

### 2.3 `raftcache-server` — the node (41 main classes after deletions)

| Package | Files |
|---|---|
| `lib.raft` (22 classes) | `RaftNode`, `RaftNodeImpl`, `RaftManager`, `RaftLog(s)`, `RaftNodeBehavior*` (5), `MembershipTopologyFold`, `NodeCommunication*` (4: Receiver/ReceiverProvider/Sender/State), `NodeConnectionOutbound(Impl)`, `NodeRequests`, `SnapshotStore`, `FileSnapshotStore`, `InMemorySnapshotStore`, `TermIndex` |
| `lib.raft.events` | `AppendLog`, `LogsCommitted`, `SnapshotInstalled` |
| `lib.raft.middleware` (1 class) | `PassThruMiddleware` — test-support in-memory fault-injection network; **zero main-code users** (its only main-tree reference is a mention in `SocketChannelMiddleware`'s javadoc), 18 test files use it; it references `RaftNode` deeply (`PassThruPair`, `PassThruChannelSide`, fault profiles) so it cannot sit in core. It stays in the **main** source set of server (18 tests import it; moving it to the test source set is a permitted follow-up, not a step of this project). |
| `lib.data` (7) | `Partition`, `PartitionMap`, `KeyMap`, `KeyValue`, `DataVersion`, `Snapshot`, `StateMachineBridge` |
| `lib.event` (4) | `EventBus`, `EventSubscriber` (+ `events.DeleteDataEvent`, `events.SetDataEvent`) |
| `lib` (1) | `AsyncUtilities` (users: `RaftNodeImpl`, `DistributedCache` — both server) |
| `lib.cache` (1) | `DistributedCache` (in-process facade) |
| root (2) | `Main`, `NodeMain` |

Server-side evidence of the boundary: `Main`/`NodeMain` import only
`DistributedCache`, `lib.data.PartitionMap`, `lib.raft.{NodeStates,RaftManager,RaftNode}`,
`SocketChannelMiddleware`, `lib.topology.*` — core + server sets, nothing else
(`Main.java:3-9`, `NodeMain.java:3-11`).

### 2.4 `raftcache-cli` — the two front doors (2 main classes)

`ClientMain`, `RedisCliMain` (root package). Their full import sets
(`ClientMain.java:3-7`, `RedisCliMain.java:3-10`) are `RemoteCacheClient`,
`lib.client.*`, `lib.communication.KeyDataOutput`, `lib.topology.NodeAddress`,
`lib.raft.NodeStates`, `lib.raft.messages.{StateResponse,TermIndex}` — **no server
class at all**. Hence `cli → core + client` is sufficient; CLI needs no server
dependency to compile (it starts server nodes out-of-process at runtime, §9).

---

## 3. Deletions (dead code, done in §5's phase)

| File | Evidence |
|---|---|
| `proto/raft/RaftNode.java`, `RaftNodeBehavior.java`, `RaftLogs.java` | zero importers in main **and** test, except the `@Disabled` scratch test below |
| `proto/raft/communication/TermIndex.java`, `NodeState.java`, `ClusterState.java` | same |
| `src/test/.../proto/raft/RaftNodeTest.java` | `@Disabled("manual debugging playground -- 60 s sleep, no assertions")`; its only content is a `Thread.sleep(60_000)` over the legacy sketch classes |
| `lib/raft/InstallSnapshotExample.java` | repo-wide grep: zero references outside itself (its name appears only in `InstallSnapshot`'s javadoc) |

After these, the entire `proto/` main tree and `proto/` test tree are gone.

---

## 4. Refactor A — decouple `SocketChannelMiddleware` from `RaftNode`

**The problem.** `SocketChannelMiddleware` (core, shared with the client) holds the
node registry and the accept path calls a `RaftNode`:

| Line (current) | What |
|---|---|
| `:133` | `Map<NodeAddress, RaftNode> addressRaftNodeMap` |
| `:229-232` | `addNode(RaftNode)` (fluent) |
| `:242-244` | `removeNode(RaftNode)` |
| `:248-250` | `getRegisteredNodes()` → `Map<NodeAddress, RaftNode>` |
| `:287-306` | `openChannel(RaftNode source, NodeAddress target)` — body only calls `source.getNodeAddress()` then delegates to the NodeAddress overload |
| `:308` | `openChannel(NodeAddress, NodeAddress)` — the real dial |
| `:438-450` | accept path: `target = addressRaftNodeMap.get(handshake.getTarget())`; **unknown target → `LOGGER.debug` + `socket.close()` + return** (this behavior is load-bearing: a client dialing an address with no node must get a clean close, not a hang) |
| `:463` | `target.acceptConnection(side).whenComplete(...)` on failure → `side.close()` |

`ChannelMiddleware.java:12` declares `ChannelSide openChannel(RaftNode source,
NodeAddress targetAddress)` — the interface must be re-pointed too.

**Callers of the RaftNode surface (complete list, verified by grep):**

| Caller | Site | New form |
|---|---|---|
| `Main.java` | `:148` `middleware.addNode(...)` | `registry.add(node)` |
| `NodeMain.java` | `:190` `middleware.addNode(...)` | `registry.add(node)` |
| `RaftNodeImpl.java` | `:271` `openChannel(node, addr)` | `openChannel(node.getNodeAddress(), addr)` (drop the overload, use the NodeAddress form) |
| `MembershipStage{2..6}Test.java` | e.g. `:49` `middleware.addNode(nodeL).addNode(nodeP).addNode(nodeD)` | `registry.add(nodeL); registry.add(nodeP); registry.add(nodeD);` |
| `SocketChannelMiddlewareTest.java` | `:286` asserts `getRegisteredNodes().containsKey(...)` | assert against `registry` |
| `SocketChannelMiddlewareIntakeTest.java` | `:95` same | same |

**Design (keep the core RaftNode-free, push the registry to server):**

1. New functional interface in core, package `lib.raft.middleware`:

   ```java
   public interface InboundDispatcher {
       /** Route an accepted inbound channel to its target node; complete
        *  exceptionally (or close the side) to reject. */
       CompletableFuture<Void> dispatch(NodeAddress target, ChannelMiddleware.ChannelSide side);
   }
   ```

2. `SocketChannelMiddleware` changes:
   - delete `addressRaftNodeMap`, `addNode`, `removeNode`, `getRegisteredNodes`,
     and the `openChannel(RaftNode, NodeAddress)` overload;
   - add `private volatile InboundDispatcher inboundDispatcher;` +
     `public void setInboundDispatcher(InboundDispatcher d)`;
   - accept path (`:438-472`): replace the map lookup with
     `InboundDispatcher d = this.inboundDispatcher;` — if `d == null` **preserve
     exactly the current unknown-target behavior** (debug log + `socket.close()` +
     return); otherwise call
     `d.dispatch(handshake.getTarget(), side).whenComplete((i, err) -> { if (err != null) { side.close(); } })`
     after writing the `Acknowledgement` (keep the N1 ACK-first ordering comment and
     logic intact — it is load-bearing per the `:458-462` comment).
3. `ChannelMiddleware` interface: replace the declared method with
   `ChannelSide openChannel(NodeAddress source, NodeAddress target);` (drop the
   `RaftNode` import). `ChannelPair`/`ChannelSide` untouched.
4. New server class `com.github.jocull.raftcache.lib.raft.RaftNodeRegistry`
   (or nested in a small `NodeMiddlewareAdapter`): `ConcurrentHashMap<NodeAddress, RaftNode>`
   with `add(RaftNode)`, `remove(RaftNode)`, `get(NodeAddress)`. `Main`/`NodeMain`
   construct it, `registry.add(node)` at the old `addNode` sites, and wire:

   ```java
   middleware.setInboundDispatcher((target, side) -> {
       RaftNode n = registry.get(target);
       if (n == null) { side.close(); return CompletableFuture.completedFuture(null); }
       return n.acceptConnection(side);
   });
   ```

   (Null-node semantics = the old "unknown target" close; the dispatcher call
   replaces the direct `acceptConnection` call, so the failure-close at `:463-467`
   is preserved via `whenComplete`.)
5. Client code is **unaffected**: `RemoteCacheClient` calls only `getAddress()`
   (`:167`), the NodeAddress `openChannel` (`:593`), and `close()` (`:706`).

**Verification gate (single-module, before any file moves):**
`mvn -o -B -Dtest='SocketChannelMiddleware*Test,MembershipStage*Test,RaftNodeTest' test`
green, then `mvn -o -B test -Dtest='RemoteCacheClient*Test,ClientBWireServiceTest'`
green (transport + client regression).

---

## 5. Refactor B — `ClusterJoinRequest` move + legacy `proto` deletion

**The problem.** `WireCodec.java:12`, `RaftManager.java:11`,
`MembershipTopologyFold.java:8` import the one **live** class of the legacy
`proto` tree: `proto.raft.communication.ClusterJoinRequest` (the wire POJO for
join/leave; it rides as WireMessage variant 21 and RaftLog entry variant 6). Its
6 sibling classes in `proto/` are dead (§3).

**Steps:**
1. Move `src/main/java/com/github/jocull/raftcache/proto/raft/communication/ClusterJoinRequest.java`
   → `src/main/java/com/github/jocull/raftcache/lib/raft/messages/ClusterJoinRequest.java`
   (package line → `com.github.jocull.raftcache.lib.raft.messages`).
   It imports only `lib.raft.messages.ClusterOperation` (same target package — drop
   that import) and `lib.topology.NodeAddress`.
2. Update the 3 main importers:
   - `WireCodec.java:12` — **delete the import** (same package now);
   - `RaftManager.java:11` → `import com.github.jocull.raftcache.lib.raft.messages.ClusterJoinRequest;`
   - `MembershipTopologyFold.java:8` → same.
3. Update the 6 test importers (they import **only** `ClusterJoinRequest` from the
   legacy package — verified): `lib/raft/MembershipStage{2,3,4,5,6}Test.java`,
   `lib/WireSerializationTest.java`.
4. Delete the 6 dead main files (§3) + the 1 dead test file.
5. Grep-clean check: `grep -rn "raftcache\.proto" --include=*.java src` → zero hits.

**Verification gate:** `mvn -o -B -Dtest='WireSerializationTest,MembershipStage*Test' test`
green.

> Note for the implementer: `ClusterJoinRequest` is a *server-side* wire message
> (node join/leave). It is not in the client's import surface
> (`RemoteCacheClient`'s 19 imports don't include it), so the package move does not
> touch the frozen public API.

---

## 6. Test tree migration (all 89 files, decided)

Rule of thumb used (derived from the full import matrix, appendix): *a test file
goes to the test tree of the topmost module its imports require; tests that need
both server classes and client classes go to the server test tree (which has a
test-scoped `client` dep).*

### 6.1 `raftcache-core/src/test` — 8 files

| File | Imports (internal) |
|---|---|
| `lib/communication/KeyDataInputTest.java` | — |
| `lib/communication/KeyDataDeleteInputTest.java` | — |
| `lib/communication/KeyDataExpireInputTest.java` | — |
| `lib/communication/KeyDataOutputTest.java` | — |
| `lib/raft/messages/AppendEntriesTest.java` | — |
| `lib/raft/messages/InstallSnapshotTest.java` | — |
| `lib/raft/middleware/HandshakeTest.java` | `lib.topology` |
| `lib/topology/NodeAddressTest.java` | — |

### 6.2 `raftcache-client/src/test` — 2 files

| File | Imports (internal) |
|---|---|
| `lib/client/DriverOptionsTest.java` | — |
| `lib/client/WorkloadDriverRetryTest.java` | `lib.cache` |

### 6.3 `raftcache-cli/src/test` — 2 files

| File | Imports (internal) |
|---|---|
| `ClientMainTest.java` | — |
| `RedisCliMainTest.java` | — |

### 6.4 `raftcache-server/src/test` — 76 files

| Directory (current path) | Files (76 total) |
|---|---|
| root | `ConcurrentReadFrontierTest`, `CrossClientRYWTest`, `NodeMainClusterAcceptanceTest`, `NodeMainTest`, `SingleKeyHammerTest`, `OutProcessBurstS0Test`, `OutProcessCrossClientRYWTest`, `OutProcessH1Test`, `OutProcessLeaderKillReadTest`, `OutProcessS0Test`, `OutProcessS0FiveTest`, `OutProcessS1Test`–`OutProcessS6Test`, `OutProcessVerifier`, `ProcessCluster` (19) |
| `lib/cache/` | `BurstS0Test`, `ChaosDirector`, `ClientBWireServiceTest`, `ClusterKit`, `CommittedValueLossChaosTest`, `DistributedCacheIntakeTest`, `DistributedCacheTest`, `DurabilityLedger`, `RaftNodeSnapshotRecoveryTest`, `RealNetworkClusterTest`, `RemoteCacheClientAcceptanceTest`, `RemoteCacheClientRedirectAcceptanceTest`, `RemoteCacheClientTest`, `StressCluster`, `StressScenarioS0Test`–`S6Test`, `StressVerifier` (22) |
| `lib/data/` | `DataVersionTest`, `KeyMapTest`, `KeyValueTest`, `StateMachineBridgeTest` (4) |
| `lib/event/` | `EventBusTest` (1) |
| `lib/` | `MutableClock`, `PartitionMapTest`, `WireSerializationTest` (3) |
| `lib/raft/` | `FileSnapshotStoreTest`, `InMemorySnapshotStoreTest`, `MembershipStage2Test`–`6Test`, `NodeRequestsTest`, `RaftLogTest`, `RaftLogsTest`, `RaftNodeBehavior{CandidateVote,FollowerInstallSnapshot,FollowerVote,LeaderInstallSnapshot,LeaderStepDown,LeaderVote,PreVote}Test`, `RaftNodeDisconnectTest`, `RaftNodeFlakySlowNodeTest`, `RaftNodeTest`, `TermIndexTest` (21) |
| `lib/raft/middleware/` | `FakeRaftNode`, `PassThruMiddlewareIntakeTest`, `SocketChannelMiddlewareConstructionTest`, `SocketChannelMiddlewareFixedPortTest`, `SocketChannelMiddlewareIntakeTest`, `SocketChannelMiddlewareTest` (6) |

Notes:
- `FakeRaftNode` (test-only `RaftNode` stub, imports `lib.raft.*`) moves with its
  consumers — the two `SocketChannelMiddleware*Test`s and `PassThru*`. They are
  transport tests that *happen* to use a server-side node stub; keeping them in the
  server test tree (which sees core + server) avoids any rewrite. After Refactor A,
  `addNode`/`getRegisteredNodes` assertions become `registry.*` assertions (§4).
- `lib/raft/TermIndexTest.java` (no internal imports) tests `lib.raft.TermIndex`
  (the **server** `lib.raft` class, distinct from `lib.raft.messages.TermIndex`)
  → server tree.
- `WireSerializationTest` imports `lib.raft`, the generated
  `lib.raft.messages.proto`, **and** (pre-Refactor B) the legacy
  `ClusterJoinRequest` → server tree, with the import updated per §5.
- Deleted: `proto/raft/RaftNodeTest.java` (§3) — not migrated.

Check: 8 + 2 + 2 + 76 + 1 (deleted) = 89. ✓

---

## 7. Build restructure

### 7.1 Root `pom.xml` (rewrite in place, `packaging=pom`)

- **Drop the `spring-boot-starter-parent:2.4.0` parent entirely** (it is EOL; used
  only for BOM pinning — its own comment at `pom.xml:28-31` admits the starter can't
  even parse this codebase's bytecode).
- Keep GAV `com.github.jocull:raftcache:0.1-SNAPSHOT` as the **aggregator** so the
  install coordinate history stays continuous.
- `<modules>`: `raftcache-core`, `raftcache-client`, `raftcache-server`,
  `raftcache-cli`.
- `<properties>` (keep): `maven.compiler.release=17`, `project.build.sourceEncoding=UTF-8`.
- `<dependencyManagement>`: pin the 4 in-repo artifacts + the externals below.
- `<build><pluginManagement>`:
  - `maven-compiler-plugin` `3.13.0` (replaces the Boot-pinned 3.8.1; `<release>17</release>`),
  - `maven-surefire-plugin` `3.2.5` (replaces Boot-pinned 2.22.2; JUnit 5 native),
  - `maven-install-plugin` / `maven-deploy-plugin` default current (Boot's 2.5.2 pin is
    exactly what breaks offline installs — dropping the parent removes the failure mode;
    if an offline plugin-cache miss still hits, fall back to one online `mvn -B install`,
    same caveat as today).
  - `protobuf-maven-plugin` `0.6.1` + `os-maven-plugin` `1.7.1` extension (moved verbatim
    from the current pom — see 7.2).

### 7.2 `raftcache-core/pom.xml`

- Deps (compile): `logback-classic` **1.2.3**, `commons-lang3` **3.12.0**,
  `protobuf-java` **4.35.0**, `commons-codec` **1.15** (all currently resolved
  versions — `dependency:list` verified).
- Test deps: `junit-jupiter` **5.7.0**, `mockito-core` **3.6.0** (only core tests
  that use them; harmless to include).
- **Codegen moves here**: `src/main/proto/wire.proto` → `raftcache-core/src/main/proto/wire.proto`;
  the `protobuf-maven-plugin` block (protocArtifact
  `com.google.protobuf:protoc:4.35.0:exe:${os.detected.classifier}`) and the
  `os-maven-plugin` `<extensions>` move from root pom into this module's `<build>`.
  Output package stays `com.github.jocull.raftcache.lib.raft.messages.proto`
  (set by `wire.proto`'s `java_package`) — no codegen config change at all.

### 7.3 `raftcache-client/pom.xml`

- Compile: `raftcache-core`.
- Test: `junit-jupiter`. (Its two tests use neither mockito nor resilience4j.)

### 7.4 `raftcache-server/pom.xml`

- Compile: `raftcache-core`.
- Test: `raftcache-client` (the cluster tests of the client API, §6.4),
  `junit-jupiter`, `mockito-core` (users: `RaftLogsTest`,
  `SocketChannelMiddlewareIntakeTest`), `resilience4j-retry` **1.7.1**
  (sole user: `lib/raft/RaftNodeTest`).

### 7.5 `raftcache-cli/pom.xml`

- Compile: `raftcache-core`, `raftcache-client`.
- Test: `junit-jupiter`.
- (No `Main-Class` manifest anywhere — today's jar is a plain jar; keep it that way.
  The CLI mains are launched with an explicit classpath, §9.)

---

## 8. Build order & per-phase gates

Build order (Maven reactor resolves it; stated for the implementer):
`core → client → server → cli`.

| Phase | Action | Gate (all `-B`; use `-o` unless a plugin miss forces online) |
|---|---|---|
| P0 | (safety) `mvn -o -B test -Dtest=RemoteCacheClientTest,SocketChannelMiddlewareTest` — pre-change baseline green | pass |
| P1 | Refactor A (§4), single module | gate in §4; commit |
| P2 | Refactor B + deletions (§5, §3), single module | gate in §5; `grep -rn "raftcache\.proto\|InstallSnapshotExample" --include=*.java src` → clean; commit |
| P3 | Root pom + 4 module poms; move main files per §2 | `mvn -B clean install -DskipTests` — 4/4 modules, 0 errors; commit |
| P4 | Move test files per §6 | per-module: `mvn -o -B -pl raftcache-core test`, `-pl raftcache-client test`, `-pl raftcache-server test`, `-pl raftcache-cli test` — **all green, 0 failures**; commit |
| P5 | Runtime classpath updates (§9) | `bin/demo3nodes.sh` smoke (user-run, out of gate scope) + `bash -n` on all three scripts; consumer gate below; commit |
| P6 | (optional, §10) OOP gating | full default `mvn -o -B test` completes without launching any external JVM; commit |
| G4 | Consumer re-verification (§12) | see below |

**Consumer re-verification (the drop-in gate).** The proof project
`/tmp/opencode/raftcache-consumer` (compiled against the old single artifact in the
prior session) is re-pointed:

```xml
<dependency>
    <groupId>com.github.jocull</groupId>
    <artifactId>raftcache-client</artifactId>   <!-- was: raftcache -->
    <version>0.1-SNAPSHOT</version>
</dependency>
```

**No source changes** in the consumer (its imports — `RemoteCacheClient`,
`NodeStates`, `NodeAddress`, `KeyDataOutput` — are the frozen set). After
`mvn -B install` from the new root, the consumer must `compile` clean. `core`
arrives transitively. (If the consumer's source lives outside the repo, keep a
copy of this gate in the spec output; do not commit the consumer into the repo.)

---

## 9. Runtime-classpath updates (outside Maven)

These assemble `java -cp` by hand and break on the first module split:

| Site | Current | New |
|---|---|---|
| `bin/demo3nodes.sh:78-91` | `mvn -o -B dependency:build-classpath -Dmdep.outputFile=target/cp.txt`; `CP="target/classes:$DEPS"` | run `dependency:build-classpath` per module (`-pl raftcache-core/client/server`) and compose `core/target/classes:client/target/classes:server/target/classes:cli/target/classes:$DEPS`; keep the `~/.m2` fallback logic |
| `bin/soak.sh:89-101` | same pattern | same fix |
| `bin/redis-cli.sh:27-29` | freshness check `[ ! -d target/classes/com/github ]`; CP from single module | check `cli/target/classes/com/github`; CP = `cli:client:core` classes + deps (RedisCliMain is in `cli`) |
| `src/test/.../ProcessCluster.java:252` | `return "target/classes:" + jars...` (6-jar `~/.m2` closure fallback) | `core/target/classes:client/target/classes:server/target/classes:cli/target/classes:` + the same jar closure |
| `OPERATIONS.md` | single-jar build/run instructions | new coordinates (`raftcache-server` for the node, `raftcache-cli` for the front doors, `raftcache-client` for consumers), new build commands, multi-module layout note |
| `README`/`design/REMOTE-CLIENT.md` | any "single dependency" wording | add the 4-module coordinate table (keep the single-`raftcache-client` consumption story — that is still true and is the point) |

---

## 10. Out-of-process suite gating (recommended change, P6)

Today the 13 OOP tests (`OutProcess{BurstS0,CrossClientRYW,H1,LeaderKillRead,S0,S0Five,S1..S6}Test`)
are part of the default `mvn test` set — **only** `OutProcessS0FiveTest` is gated
(`@EnabledIfSystemProperty(named="stress.n", matches="5")`, line 48). Each spins 3
real JVMs on ports 9301–9303 with 240 s timeouts (`OutProcessS0Test` `@Timeout`).
For a per-module gate that stays runnable on a laptop, the spec adopts:

- add `@org.junit.jupiter.api.Tag("oop")` to all 13 classes,
- root pom `<pluginManagement>` surefire config: `<excludedGroups>oop</excludedGroups>`,
- opt-in: `mvn -B test -Dsurefire.excludedGroups=` (or `-Dgroups=oop`) restores them,
- document the opt-in flag in `OPERATIONS.md` and this file's §8 gate table.

This is a **deliberate behavior change** vs. the 558-test full gate of
`HARDENING-PLAN.md` (which ran OOP by default); it is the price of a light
per-module gate and must be called out in the commit message. `NodeMainClusterAcceptanceTest`,
`RealNetworkClusterTest`, and all in-JVM cluster tests stay ungated.

---

## 11. Risks & sharp edges

1. **Split packages across jars** (`lib.raft`, `lib.cache`, `lib.raft.middleware`
   each span core+server). Legal on the classpath (no `module-info.java`, verified),
   but: (a) do not add JPMS in this project; (b) IDEs handle it fine; (c) any
   tooling that assumes package→jar uniqueness (some OSGi/annotation-index tools)
   would need configuration — none is in use.
2. **`PassThruMiddleware` is test-only code in the *main* source set** (server
   module). Accept as-is; a follow-up could move it to the server test source set
   (same module, so no import changes needed).
3. **`NodeConfig`/`ConfigException` sit in the root package `com.github.jocull.raftcache`**
   and are used *without imports* by same-package mains in other modules. Cross-jar
   same-package access is plain classpath behavior and works, but it is invisible to
   grep-based import analysis — do not be surprised.
4. **Wire contract**: `wire.proto` field numbers are frozen; the only permitted
   change to `src/main/proto/` is the *move* of the file into the core module.
   `WireSerializationTest` is the regression net for the codec.
5. **Offline builds**: `-o` works for compile/test today; `install` has historically
   needed online once (plugin-cache miss under the Boot parent's 2.5.2 pin — that pin
   goes away with the parent, but the first `install` of the new pom tree should be
   online to be safe).
6. **`0.1-SNAPSHOT` + no `distributionManagement`**: artifacts resolve only from the
   local `~/.m2`. The consumer gate (G4) therefore *requires* a local `install`
   first — same as today.
7. **Surefire version bump** (2.22.2 → 3.2.5) may surface pre-existing flaky-test
   ordering differences; if the full gate regresses for scheduling reasons, bisect to
   surefire and pin 2.22.2 as fallback (already cached).

---

## 12. Acceptance criteria (all must hold)

- **G1** `mvn -B clean install` from the repo root: reactor `core → client → server → cli`,
  4/4 SUCCESS, `raftcache-core` jar contains the generated
  `lib/raft/messages/proto/` classes and `wire.proto`-derived code only.
- **G2** Per-module default test run (`mvn -o -B test`, OOP excluded per §10):
  **0 failures, 0 errors** in every module; core ≈ 8 test classes, client 2,
  cli 2, server 76 files (test-class counts may differ; files is the invariant).
- **G3** `grep -rn "raftcache\.proto\|InstallSnapshotExample" --include=*.java .` →
  no matches; no `src/main/java/com/github/jocull/raftcache/proto/` directory.
- **G4** Consumer gate (§8): `/tmp/opencode/raftcache-consumer` with only the
  artifactId swap `raftcache` → `raftcache-client` compiles clean — proving the
  package-freeze rule and the `client → core` transitive closure.
- **G5** `git diff --stat` shows **no change to `wire.proto` content** (only its
  directory move), and `RemoteCacheClient.java`'s 19 imports unchanged.
- **G6** `bin/demo3nodes.sh`, `bin/redis-cli.sh`, `bin/soak.sh` pass `bash -n`;
  `demo3nodes.sh` brings up 3 nodes that converge (user-run, evidence in PR notes).
- **G7** `OPERATIONS.md` + `README` updated: coordinates table, build/run commands,
  OOP opt-in flag; no stale single-module paths remain
  (`grep -rn "target/classes" --include=*.md .` returns only multi-module forms).

---

## 13. Execution plan for the implementing agent

Work top-down; each step ends with its gate green and a commit:

1. **P1 — Refactor A** (§4). Order within the phase: `InboundDispatcher` →
   `ChannelMiddleware` re-point → `SocketChannelMiddleware` (registry out, dispatcher
   in, unknown-target close preserved) → `RaftNodeImpl:271` → `Main:148` /
   `NodeMain:190` → the 7 test sites. Run the §4 gate.
2. **P2 — Refactor B + deletions** (§5, §3). Run the §5 gate + G3-grep.
3. **P3 — pom skeleton + main-source moves** (§7, §2). Create the 4 module
   directories, move files exactly per §2.1–2.4 (use `git mv`), move
   `src/main/proto/wire.proto` → `raftcache-core/src/main/proto/`. Gate: P3 row.
4. **P4 — test moves** (§6). `git mv` per the tables; fix the §4/§5-affected
   imports in the moved files. Gate: P4 row (per-module test runs).
5. **P5 — runtime classpaths + docs** (§9). Gate: P5 row.
6. **P6 — OOP gating** (§10) — optional per user preference; default **do it**.
7. **G4 — consumer re-verification** (§8).
8. Stop. Do **not** push. Summarize: per-module test counts, gate evidence, and
   the one deliberate behavior change (§10) for the user's review.

---

## Appendix — evidence index (verified commands, 2026-12-05)

| Fact | Command / citation |
|---|---|
| 98 main / 89 test files | `find src/main/java -name '*.java' \| wc -l` → 98; same for `src/test` → 89 |
| Placement accounting (main) | 98 − 7 deletions (§3) = 91 to place: core 43 + client 5 + server 41 + cli 2 = 91 ✓; + 1 new (`InboundDispatcher`) → 44/5/41/2 after split. (core: topology 6 + communication 4 + middleware 4 + messages 25 + `ClusterJoinRequest` 1 + `NodeStates` 1 + `NodeConfig`/`ConfigException` 2 = 43.) |
| Client import surface (19, all core) | `grep -nE "^import com.github" src/main/.../lib/cache/RemoteCacheClient.java` → lines 3–21 |
| `lib.client` → client module | `WorkloadDriver.java:3-6` imports (`NoLeaderException`, `RemoteCacheClient`, `KeyDataOutput`, `NodeAddress`) |
| CLI mains need no server | `ClientMain.java:3-7`, `RedisCliMain.java:3-10` |
| Server mains boundary | `Main.java:3-9`, `NodeMain.java:3-11` |
| `AsyncUtilities` server-only | importers: `RaftNodeImpl`, `DistributedCache` (grep) |
| Middleware RaftNode surface | `SocketChannelMiddleware.java:133,229-250,287-308,438-472` |
| Interface re-point | `ChannelMiddleware.java:12` |
| Only 2 main `addNode` callers + 1 `openChannel(node,…)` caller | `Main.java:148`, `NodeMain.java:190`, `RaftNodeImpl.java:271` (repo-wide grep) |
| Test sites of the registry API | `SocketChannelMiddlewareTest.java:286`, `SocketChannelMiddlewareIntakeTest.java:95`, `MembershipStage5Test.java:49,82,117` |
| Unknown-target close behavior | `SocketChannelMiddleware.java:440-450` |
| `ClusterJoinRequest` live importers (3) | `WireCodec.java:12`, `RaftManager.java:11`, `MembershipTopologyFold.java:8` |
| 6 test files import **only** `ClusterJoinRequest` | `grep -hE "import.*\.proto" MembershipStage*Test WireSerializationTest` → 6 unique lines, all `ClusterJoinRequest` |
| Legacy test is a disabled 60 s scratch | `proto/raft/RaftNodeTest.java` — `@Disabled`, `Thread.sleep(60_000)`, no assertions |
| `InstallSnapshotExample` dead | repo-wide grep: self-reference only |
| `PassThruMiddleware` test-only | main-tree grep: 1 mention (javadoc) in `SocketChannelMiddleware`; 18 test files reference it |
| resilience4j / mockito users | `lib/raft/RaftNodeTest.java`; `lib/raft/RaftLogsTest.java` + `SocketChannelMiddlewareIntakeTest.java` |
| `TermIndexTest` tests server `lib.raft.TermIndex` | file has zero internal imports (same-package ref); `lib.raft.TermIndex` importers include `lib/data/StateMachineBridge.java` (server) |
| OOP gating status | `OutProcessS0FiveTest.java:48` is the only `@EnabledIfSystemProperty` in the test tree; no other `@Disabled`/`@Tag`/surefire exclusion exists (`grep` of pom + tree) |
| OOP classpath assembly | `ProcessCluster.java:252` (`"target/classes:" + jars`) |
| bin scripts | `bin/demo3nodes.sh:78-91`, `bin/soak.sh:89-101`, `bin/redis-cli.sh:27-29` |
| Current pom | `pom.xml` (111 lines): Boot 2.4 parent, 4 compile + 3 test deps, `protobuf-maven-plugin` 0.6.1 / protoc 4.35.0, os-maven-plugin 1.7.1, `release=17` |
| Resolved dep versions | `mvn -o -B dependency:list` → logback 1.2.3, commons-lang3 3.12.0, protobuf-java 4.35.0, commons-codec 1.15, resilience4j-retry 1.7.1, junit-jupiter 5.7.0, mockito-core 3.6.0 |
| No JPMS | `find src -name module-info.java` → none |
| `lib.event` / `lib.data` purity | import scans: `lib.event` = 0 internal imports; `lib.data` imports only `lib.communication` + `lib.event` + `lib.raft.{RaftLog,TermIndex,events.*}` |
| Prior drop-in proof (baseline for G4) | `/tmp/opencode/raftcache-consumer` compiled against `com.github.jocull:raftcache:0.1-SNAPSHOT` (session 2026-12-05, `mvn -B install` online) |
