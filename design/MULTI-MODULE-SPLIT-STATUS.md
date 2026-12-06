# Multi-Module Split — Work Status

Implementing `design/MULTI-MODULE-SPLIT.md`. Status per phase; updated as work
progresses. Evidence (commands + results) recorded at the point each gate passes.

| Phase | Description | Status | Gate evidence | Commit |
|---|---|---|---|---|
| P0 | Baseline: `RemoteCacheClientTest` + `SocketChannelMiddlewareTest` green pre-change | DONE | `mvn -o -B test -Dtest='RemoteCacheClientTest,SocketChannelMiddlewareTest'` → 18 tests, 0 failures, BUILD SUCCESS (2026-12-05 21:37) | n/a |
| P1 | Refactor A — `InboundDispatcher` decouples `SocketChannelMiddleware` from `RaftNode` (§4) | DONE | Gate 1 `mvn -o -B -Dtest='SocketChannelMiddleware*Test,MembershipStage*Test,RaftNodeTest' test` → 194 tests, 0 failures, 1 skipped (pre-existing), BUILD SUCCESS (2026-12-06 00:18); Gate 2 `mvn -o -B test -Dtest='RemoteCacheClient*Test,ClientBWireServiceTest'` → 24 tests, 0 failures, BUILD SUCCESS (00:19); extra `RaftNodeRegistryTest` (not matched by §4's exact-name `RaftNodeTest` pattern) → 5 tests, 0 failures (00:19) | see commit below |
| P2 | Refactor B — `ClusterJoinRequest` move + legacy `proto` deletions (§5, §3) | DONE | §5 gate `mvn -o -B -Dtest='WireSerializationTest,MembershipStage*Test' test` → 29 tests, 0 failures, BUILD SUCCESS (2026-12-06 00:23); G3 `grep -rn "raftcache\.proto\|InstallSnapshotExample" --include=*.java src` → zero hits; `mvn -o -B -q test-compile` clean (00:24) | see commit below |
| P3 | Root pom (packaging=pom) + 4 module poms; main-source moves (§7, §2) | DONE | `mvn -B clean install -DskipTests` (one online run per §11.5 — surefire 3.2.5 + default jar/install plugin versions not in local repo) → reactor raftcache + core + client + server + cli, 5/5 SUCCESS, BUILD SUCCESS (2026-12-06 00:33); protobuf codegen verified: `raftcache-core/target/generated-sources/protobuf/java/…/lib/raft/messages/proto/*.java` present and compiled into `classes`; main-tree split = core 44 / client 5 / server 42 (spec's 41 + P1's `RaftNodeRegistry`, see note) / cli 2 = 93 ✓; `src/main` emptied (only `src/test` remains) | see commit below |
| P4 | Test-tree migration (§6) | PENDING | per-module `mvn -o -B test` all green, 0 failures | — |
| P5 | Runtime classpaths (§9) + docs | PENDING | `bash -n` all 3 scripts; consumer re-point compiles | — |
| P6 | OOP gating — `@Tag("oop")` + surefire `excludedGroups` (§10) | PENDING | full default `mvn -o -B test` runs, no external JVMs | — |
| G4 | Consumer gate: `raftcache` → `raftcache-client` swap compiles clean (§8/§12) | PENDING | consumer `mvn -B compile` clean, no source changes | — |

Notes / deviations from spec:

**P1 (Refactor A):**

1. **Spec §4 caller-table error (two directions).** The table claims a "complete list, verified by grep", but:
   - `MembershipStage{2..6}Test` are **PassThru**-based (verified by grep: their `addNode` hits are `PassThruMiddleware.addNode`) — zero edits needed, contrary to the table.
   - The table omits real Socket-surface callers, which were re-pointed: `StressCluster.java`, `RemoteCacheClientRedirectAcceptanceTest.java`, and `ClientBWireServiceTest.openClient` (test-tree caller using the `openChannel(RaftNode, NodeAddress)` form → `openChannel(sourceAddress.getNodeAddress(), ...)`).
2. **Spec §4.4 lambda does not compile as written.** `return n.acceptConnection(side)` returns `CompletableFuture<NodeConnectionOutbound>`; `InboundDispatcher.dispatch` must return `CompletableFuture<Void>`. Fixed in `RaftNodeRegistry.asDispatcher()`: `node.acceptConnection(side).thenApply(out -> null)` (the outbound result is discarded — the middleware only needs the completion signal).
3. **Behavior flip on the dispatcher path (consequence of the spec's own ACK-first design, §4.2).** Old accept path checked the registry *before* the ACK, so an unknown target got no ACK → the dial failed with `Handshake … failed`. The spec's new path writes the `Acknowledgement` first (load-bearing N1 ordering), then dispatches — so with a dispatcher installed, an unknown target now gets ACK-then-close: the dial *completes* and the channel dies right after. The spec's own `d == null` branch preserves the exact old no-ACK clean close, which is where the old failure semantics still live. Test consequence: the old "unregistered target" pin is split into `openChannelWithNoDispatcherFailsHandshake` (no-dispatcher path, dial fails, `contains("Handshake")`, 0 accepted sides — original semantics) and `openChannelToUnknownTargetDiesAfterHandshake` (dispatcher path, dial completes, side reports dead, 0 accepted sides).
4. **PassThru `openChannel(NodeAddress, NodeAddress)`** added per the interface re-point (§4.3): source must be registered (ISE `"Source node … was not registered!"`); zero existing callers of the NodeAddress form (grep-verified). `addNode`/`removeNode` retained on PassThru per §2.3.
5. **Intake additions** (house style, not speced): `setInboundDispatcher` NPE `"dispatcher must not be null"`; `RaftNodeRegistry.add` NPE `"raftNode must not be null"` (the old `addNode(null)` pin, moved with the registry it now guards).
6. **`FakeRaftNode`** test double made public (class + accessors) so `RaftNodeRegistryTest` (package `lib.raft`) can reuse it from `lib.raft.middleware`.
7. **`RaftNodeRegistryTest`** (new, 5 tests) is not covered by the §4 gate pattern (exact-name `RaftNodeTest`); run and green separately.

**P2 (Refactor B):**

1. **Spec §5 caller list verified complete this time** (unlike §4): the 3 main importers (`WireCodec`, `RaftManager`, `MembershipTopologyFold`) and 6 test importers (`MembershipStage{2..6}Test`, `WireSerializationTest`) were the exact full set — confirmed by `grep -rln "raftcache\.proto" --include=*.java src`.
2. **`ClusterJoinRequest`** moved via `git mv` (rename preserved), package line → `lib.raft.messages`, dropped its same-package `ClusterOperation` import per §5.
3. **Deleted** the 6 dead `proto/raft/*` main files + `proto/raft/RaftNodeTest.java` (@Disabled scratch) + `lib/raft/InstallSnapshotExample.java`, per §3. The entire `proto/` main + test tree is gone (only `src/main/proto/wire.proto` remains, which is the protobuf source and stays).
4. **Stale javadoc fix (house style, not speced):** `InstallSnapshot.java`'s class javadoc referenced the deleted `InstallSnapshotExample` sketch; rewrote the sentence to drop the reference so the §8 P2 gate grep (`…\|InstallSnapshotExample`) comes back clean.

**P3 (build restructure):**

1. **Server main count is 42, not the spec's 41.** §2.3 predates P1: `RaftNodeRegistry` (added in P1, package `lib.raft`) lands in server per the spec's own `lib.raft` allocation. Everything else matches §2.1–2.4 exactly (44/5/2).
2. **`src/main/resources/logback.xml`** (tracked resource; not mentioned anywhere in the spec) → `raftcache-core/src/main/resources/logback.xml`: core is the module that carries `logback-classic`, and the config is consumed by every module's runtime logging.
