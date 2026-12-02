# RaftCache: evaluation and plan to finish

Branch: `finish-ant` (from `rethink` @ `6219424`). Written 2026-11-30.

This document has two parts. Part 1 says what the code does today and what's wrong with it. Part 2 lays out the work to deliver what the README promises, with the testing that makes "it works" a claim we can defend.

---

## Part 1: Evaluation

### What exists

About 3,000 lines of main code and 1,200 lines of tests in one Maven module (Spring Boot 2.4 parent, Java 11 target).

| Area | Package | State |
|---|---|---|
| Raft node | `lib/raft` | Elections, heartbeats and log replication over an in-memory mock network. Several safety bugs (below). |
| Mock network | `lib/raft/middleware/PassThruMiddleware` | Random 1–10 ms delays and per-node interrupt/restore. No drops, reordering or duplicates. |
| Cluster membership | `lib/topology` | Nodes learn about each other through introductions. No real membership protocol. |
| Data store | `lib/data` | A partitioned `HashMap` of `key -> Map<String, byte[]>`. **Not connected to Raft.** |
| Replication | `lib/replication/Replica` | Empty stub. |
| Network, serialization, persistence, client, server process | none | Not started. |
| `Main` | | A single-JVM load generator against the local map; no cluster involved. |
| `proto/raft` (the `rethink` sketch) | | A new design: one thread per node, a mailbox, tick-driven behaviors. Shells only. |

The tests (152 run, 1 skipped) are timing-based integration tests on the mock network. `lib/raft/RaftNodeTest` runs 130 parameterized iterations in about 64 s. The disabled `proto/raft/RaftNodeTest` doesn't actually hang: it starts three empty nodes and sleeps for 60 s.

### Correctness defects in the Raft implementation

These would break the README's promise that no acknowledged write is lost. Paths are relative to `src/main/java/com/github/jocull/raftcache/lib/raft/`.

| # | Severity | Defect | Where |
|---|---|---|---|
| 1 | **Safety** | A candidate counts every `VoteResponse` as a vote, even when `voteGranted` is false. Two leaders can be elected in the same term. | `RaftNodeBehaviorCandidate.java:93` |
| 2 | **Safety** | On every step-down to follower, the node discards **all uncommitted entries**. Raft never does this: an entry can already be committed on a majority before a follower learns the new commit index. If the leader then dies and the followers have thrown that entry away, an acknowledged write is lost. (The "Secret Lives of Data" note in `raft-notes.md` is the source of this misreading.) | `RaftNodeImpl.java:178`, `:187`, `RaftLogs.rollback()` |
| 3 | **Safety** | The leader commits any index that a majority has replicated, including entries from earlier terms. That is the Figure 8 problem in the Raft paper (§5.4.2): only entries from the current term may be committed by counting replicas. | `RaftNodeBehaviorLeader.java:155-161` |
| 4 | **Safety** | Nothing is persisted: term, vote and log all live in memory. A restarted node comes back with an empty log and term 0, and can vote a second time in a term it already voted in. Its old acknowledgements also no longer exist. | whole design |
| 5 | **Safety** | Cluster size and majority are derived from whichever nodes have introduced themselves, so membership grows with no consensus on it. Two partitions can each believe they have a majority. | `lib/topology/ClusterTopology.java:34` |
| 6 | Liveness | Vote requests carry the candidate's *committed* index, not its last log entry (§5.4.1). Up-to-date candidates get refused and elections churn. | `RaftNodeBehaviorCandidate.java:22` |
| 7 | Liveness | The leader leaves itself out of the majority count. A 2-node cluster can never commit, and a 1-node cluster can never elect a leader. | `RaftNodeBehaviorLeader.java:155`, `RaftNodeBehaviorCandidate.java:97` |
| 8 | Liveness / performance | Followers acknowledge with their log position from *before* appending. The leader rewinds and sends every batch twice. Acknowledgements also have no request ID, so a late one can move the follower's recorded progress backwards. | `RaftNodeBehaviorFollower.java:125`, `:191` |
| 9 | Liveness | The leader creates a subscriber for new log entries but never subscribes it. New writes wait for the next 50 ms heartbeat. | `RaftNodeBehaviorLeader.java:40` |
| 10 | Design | One `EventBus` is shared by every node in a `RaftManager`. Commit and append events from all nodes are mixed together, so no state machine can tell which node an event came from. | `RaftManager.java:12` |
| 11 | Design | Stopping a node calls `shutdownNow()` on its executor, so a node can't be restarted, and the `stop()` future can be killed before it completes. | `RaftNodeImpl.java:88` |
| 12 | Design | Data versions come from a per-node `AtomicLong`, so replicas will assign different versions to the same write. Versions should be the Raft log index. | `lib/data/PartitionMap.java:50` |
| 13 | Performance | The log is an `ArrayDeque` searched linearly on every append and lookup, so cost grows with log length (the profiling TODO). | `RaftLogs.java:45` and the append path |
| 14 | Concurrency | Behavior state is touched from the node executor, from timer threads that use `synchronized(self)`, and from the common pool, with no single owner thread. The bugs this causes depend on timing, so tests rarely reproduce them. | throughout |

Missing Raft features: snapshots and log compaction, linearizable reads (ReadIndex or leases), membership changes, leadership transfer, pre-vote and check-quorum, and client session deduplication (exactly-once writes).

### Recommendation: rewrite the consensus core, keep the ideas

Patching 1–14 inside the current threading model would keep the code non-deterministic, which makes the failures worth testing hard to reproduce. The `rethink` sketch already points the right way. Build the Raft core as a **pure, single-threaded state machine**: `step(message)`, `tick()`, and a set of outputs (messages to send, entries to persist, entries to apply). Threads, clocks, sockets and disks then live outside it. The same design underlies etcd-raft, TigerBeetle and FoundationDB. It's what makes deterministic simulation testing (Part 2, §3) possible.

Keep: `TermIndex` and its tests, the partitioned map idea, the README goals and phases, and the scenarios from the existing `RaftNodeTest` (ported to the simulator).

### The other branches (`origin/finish`, `origin/finish-9b`)

I've only read their docs and file lists. I haven't verified their code or test results. Their `SCOPE.md` independently reports fixing defects 1, 6, 7 and 9, which matches this evaluation. Both patched the existing threaded design and test with real time inside one JVM, so the reproducibility problem above still applies. Their `SCOPE.md` also records earlier scope decisions attributed to you (disk durability deferred, partition rebalancing not started, 3-node default). Those decisions are reopened as open questions in §5 rather than assumed.

---

## Part 2: Plan

### 1. Definition of done

From the README, stated as checkable properties:

1. **Linearizable** reads and writes for each key, checked by a linearizability checker on recorded histories, both in simulation and against real processes.
2. **No acknowledged write is lost** while a majority of each Raft group stays up. In the in-memory prototype (D1), a restarted node comes back as a new member and catches up from the others. Once disk persistence lands, writes also survive a full-cluster restart.
3. **A simple API**: get, put, delete, compare-and-set, expire, from at least one non-Java client.
4. **Partitioned** across the cluster, with the ability to add and remove nodes and move partitions while the cluster is running (README phases 5–6).
5. **Operable**: metrics, health checks, an admin CLI, runbooks, documented failure behavior, safe rolling upgrades.
6. **Simple, readable code**: the consensus core is small enough to read end to end.

### 2. Target architecture

Multi-module Maven project targeting **Java 17** (`maven.compiler.release=17`; builds on any newer JDK). Records and sealed types are available; switch pattern matching and virtual threads are not. Each module is created when its phase starts; `raftcache-core` and `raftcache-sim` exist now. The in-memory `LogStore` lives in the core for now and moves into `raftcache-storage` with the disk implementation.

```
raftcache-core        Pure Raft state machine. No threads, I/O or clock. Zero dependencies.
raftcache-storage     In-memory log storage first; later WAL segments + snapshot files, CRC-checked, fsync policy
raftcache-statemachine  Cache semantics: versions, TTL, compare-and-set, session dedupe, snapshots
raftcache-proto       Protobuf schemas (peer and client), versioned; generated code
raftcache-transport   Peer transport + client API server (gRPC/Netty), TLS
raftcache-server      Process: config, bootstrap/join, multi-Raft host, admin API, metrics
raftcache-client-java Reference client: routing, retries, sessions, timeouts
raftcache-sim         Deterministic simulator: virtual time, simulated network and disk, fault injection, checkers
raftcache-it          Testcontainers integration and chaos tests against real processes
jepsen/               Black-box Jepsen suite (Clojure) against real processes
clients/<lang>/       Non-Java clients + a shared conformance suite
```

Runtime model, following the `rethink` sketch: each Raft group has one owner thread that drains a mailbox and calls `step`/`tick`. Writes to disk are batched (group commit) and fsynced before the outputs that depend on them are released. Partitioning uses a **fixed number of slots** (e.g. 4,096) assigned to Raft groups. That turns "repartitioning" into moving slots and replicas, and keys never need rehashing. The key-to-slot hash is a published, cross-language spec (e.g. murmur3_32 of the UTF-8 key bytes) with test vectors, because Java's `String.hashCode()` isn't portable.

### 3. Testing strategy

Each layer catches a different class of bug, so we need all of them.

| Layer | Tooling | What it catches |
|---|---|---|
| Unit | JUnit 5 | Per-handler Raft rules, log arithmetic, codecs |
| Property-based | jqwik | Log, storage and codec round trips over random inputs |
| **Deterministic simulation (DST)** | `raftcache-sim` | Seeded clusters in virtual time, with message drop, delay, reorder and duplication, partitions, crash/restart, torn and lost disk writes, clock skew. Checkers run after every step: Election Safety, Log Matching, Leader Completeness, State Machine Safety, plus linearizability of client histories. **Every failure reproduces exactly from its seed.** Thousands of seeds per CI run; long overnight runs ("swarm" mode with randomized fault mixes). |
| Simulator self-test | Mutation testing | Deliberately reintroduce known bugs (including defects 1–3 above) and confirm the simulator catches each one. If it doesn't, the simulator isn't trustworthy. |
| Fuzzing | Jazzer | Wire decoders and the WAL recovery path |
| Integration | Testcontainers + Toxiproxy | Real processes, real sockets, latency, network splits |
| **Black-box consistency** | Jepsen + Elle/Knossos | Real processes in containers: partitions, kill -9, SIGSTOP pauses, clock skew (libfaketime), disk faults. The independent test of consistency claims. |
| Chaos | Scripted fault runner (k8s: Chaos Mesh) | Behavior during operations: rolling restarts, node loss, disk full |
| Performance | JMH (micro) + an open-loop load generator with HdrHistogram (macro) | Throughput, latency percentiles, avoids coordinated omission |
| Soak | 24h+ runs with fault schedules | Leaks, GC behavior, log/snapshot growth, slow drift |
| Client conformance | Language-neutral scenarios + golden vectors | Every client behaves the same: routing, retries, error mapping |

CI gates: unit + property + a short DST run on every PR; long DST + integration overnight; Jepsen and soak per release candidate.

**Jepsen in CI (future work, before the first release candidate).** Today GitHub Actions runs only `mvn -B -ntp verify` (Java 17 and 25). Jepsen (`-Pjepsen`), the container suite (`-Pcontainers`) and the Jepsen checkers' unit tests (`raftcache-jepsen/test.sh`) run by hand. The plan:

- **Not on every push.** The simulator is the per-change detector: deterministic, reproducible from a seed, 100,000 seeds in minutes. A short Jepsen run adds little per commit, takes 8–10 minutes on a shared runner (two images, Clojure dependencies, six containers), and leans on real timing, so a noisy runner risks red builds that aren't bugs.
- **On every push, the checkers' unit tests.** `raftcache-jepsen/test.sh` is cheap and deterministic, and it guards what Jepsen's verdict rests on.
- **Weekly (or nightly) on `master`, plus a manual trigger:** `mvn -Pjepsen verify` (180 s, 5 nodes) and `mvn -Pcontainers verify`. Jepsen covers what the simulator can't: the real process, gRPC, the JVM, sockets and iptables, libfaketime clocks, kill -9 and restart. A failure there is a lead to investigate, not a merge gate.
- **Per release candidate:** the long runs stay manual: an hour or more on 7 nodes, and 8 hours under hammer load (`raftcache-jepsen/README.md`).
- **Expect a round of fixes first:** Jepsen has only run on arm64 here (macOS, Docker Desktop). GitHub's runners are x86 with 4 cores and 16 GB, and the node image's own libfaketime build hasn't run there.

### 4. Phases

Each phase ends with exit criteria that are tests, not feelings. Later phases don't start until earlier exit criteria pass.

**Phase 0: Foundation**
- Set the Java 17 floor with `release=17`; drop the Spring Boot 2.4 parent (end of life, unused by the core); split into modules; add a formatter, Error Prone/SpotBugs, and CI (GitHub Actions).
- Move the old `lib/raft` and `proto` code out of the build (keep it in git history) once the new core replaces it.
- *Exit:* clean build on CI under 2 minutes; the module layout above exists.
- ✅ **Done 2026-11-30.** Parent POM with the Java 17 floor and an enforcer (JDK, Maven, dependency convergence); Spring Boot and Mockito removed (Mockito 5.14 can't run on JDK 25); CI on JDK 17 and 25. New modules compile with `-Xlint:all -Werror`, run SpotBugs 4.10 (effort max, threshold medium, zero findings; one documented exclusion in `spotbugs-exclude.xml`), and a Spotless whitespace check, plus `.editorconfig`. The plan said "Error Prone/SpotBugs" (either one); SpotBugs was chosen because it runs as a plain Maven goal on every JDK targeted, so Error Prone was not added. The formatter checks whitespace only, so it never rewrites the code wholesale. The old Raft, topology and `proto` code was removed once the new core passed (git history keeps it); `raftcache-legacy` now holds only the partitioned map. **CI is the local build**: there is no external CI service, so `mvn -B -ntp clean verify` run locally is the gate (the `.github/workflows/ci.yml` file is there if the repository is ever hosted with Actions). Exit check met 2026-11-30 at commit `4cadf3f`, clean tree: BUILD SUCCESS in **9 s** on JDK 25 (68 tests, 0 failures; SpotBugs 0; Spotless clean). The same command on a clean checkout in Linux with Temurin JDK 17 (Docker), confirming the Java 17 floor: **38 s cold** (all dependencies downloaded), **13 s warm**.

**Phase 1: Deterministic Raft core + simulator** (README phase 1, done properly)
- Core: elections with pre-vote and check-quorum; log replication tracking each follower's next index and match index, with a fast way to back up after a rejected append; the current-term commit rule; a storage interface (in-memory implementation now, disk later); snapshot install; ReadIndex reads; leadership transfer; single-server membership changes with non-voting learners (thesis §4).
- **Safe restart without disk (D1).** A node that loses its memory must never reuse its old identity, because it could vote twice in a term. Each process start gets a new incarnation ID. A restarted node rejoins as a learner, catches up from a snapshot, and is promoted to voter through a membership change; the old incarnation is removed. Losing a majority at once loses data, and the docs say so.
- Simulator with all the fault types in §3, the invariant checkers, a linearizability checker, and seed replay.
- Port the existing `RaftNodeTest` scenarios to the simulator.
- *Exit:* 100,000 seeds across 3/5/7-node clusters with all fault types and no invariant violations; every reintroduced bug (defects 1–3 and others) caught; core under ~2,000 lines.
- ✅ **Done 2026-11-30.** Results:
  - **100,000 seeds, 0 failures** (seeds 1–100,000, 3/5/7 nodes, every fault type, 201.6 million successful client operations, 106 s on 16 threads). Each seed also chooses its own Raft and network tuning (swarm testing).
  - **Core: 1,648 lines**, 24 unit tests. Safe restart without disk works as designed: crashed nodes are replaced by new incarnations (learner, then promote), exercised in every sweep.
  - **Reintroduced bugs** (`TestMutation`): the simulator catches all 7. Six are caught by random seeds (`SimulationTest`). Figure 8 (`COMMIT_PRIOR_TERM_ENTRIES`, defect 3) needs a precise four-step interleaving, so a scripted simulator scenario catches it (`ScenarioTest`). `STALE_READS` is caught only rarely by random seeds (about 0.4% of them), since check-quorum leases mostly mask it. An eighth candidate, a follower committing beyond what a message verified, turned out to be an *equivalent mutant*: no message flow from this leader can trigger it, even with arbitrary network delay and duplication. A follower would have to accept an older-term leader's entries after the newer leader had already reached it, which the term check forbids. It was removed from `TestMutation`, as equivalent mutants are excluded from mutation scores. The rule stays in the code, pinned by the unit test `followerCommitIsBoundedByWhatTheMessageVerified`.
  - **The simulator found three real liveness bugs in the new core**, all with pre-vote off, all fixed by following Raft's Figure 2 more closely: a rejected higher-term vote request reset the election timer; stale vote requests and stale appends went unanswered, so lagging nodes never learned the current term.
  - **Liveness is asserted only with pre-vote and check-quorum on** (the production configuration). Without them, Raft's liveness is only probabilistic: a voter with a stale log or configuration can stall elections for a long time. Those runs are still checked for safety and linearizability.
  - Unknown client outcomes are resolved from the simulator's view of every node before the linearizability check. This keeps the check tractable without weakening it. A history too concurrent to search is reported as a failure, never a pass.
  - The original `RaftNodeTest` scenarios are ported into `ScenarioTest`.

**Phase 2: Durable storage (deferred per D1; scheduled after Phase 6)**
- Segmented WAL with CRC per record, persisted term/vote, snapshot files, recovery that truncates torn tails, configurable fsync policy, group commit.
- A simulated disk that loses unsynced writes and tears the last write on crash.
- *Exit:* crash-recovery DST (crashes at every step) green; WAL fuzzing; throughput benchmark recorded.
- The storage interface from Phase 1 keeps this a drop-in change. Restarted nodes can then keep their identity instead of rejoining as new members.

**Phase 3: Cache state machine** (README phase 2)
- Value model (D3): one opaque `byte[]` per key, plus a small optional metadata map (e.g. content type). The `Map<String, byte[]>` field model came from commit `07d4341` (2022) with no stated reason. Partitioning hashes only the key, every caller stores a single `"data"` field, and `Map.equals` compares `byte[]` values by reference, so it didn't work as an equality check anyway.
- Commands: get, put, delete, compare-and-set (by version), expire/TTL. The version is the Raft log index. TTL is deterministic: the leader stamps time into the log entry, and expiry is applied by replicated commands, never by local clocks. Client sessions deduplicate retries so each write applies exactly once (thesis §6.3). State-machine snapshots.
- Memory limits: eviction decisions must be identical on every replica, so the leader proposes evictions as log entries.
- *Exit:* linearizability checker green on simulated histories with faults; snapshot/restore equivalence tested.
- ✅ **Done 2026-11-30.** New module `raftcache-cache` (zero dependencies, 940 lines); `raftcache-legacy` removed (git history keeps it). Results:
  - **Commands:** put (with metadata and TTL), delete, compare-and-set and conditional delete by version, session registration, and a clock tick. Reads are local `get`s behind Raft ReadIndex. Versions are log indexes. Commands use a versioned binary encoding with a pinned test vector; Phase 4's protobuf is the client wire format, and this stays the log and snapshot format.
  - **Time:** a replicated clock, the largest leader timestamp in the log, which never moves backwards when a new leader's clock is behind. Entries expire when an applied command moves that clock past their deadline. An idle leader proposes a tick, so expiry precision is the tick interval. (Leaders later stopped trusting wall clocks for this; see the hardening pass, H1.)
  - **Eviction (D7):** least recently *written* first, decided from the log alone, so every replica evicts the same entries at the same index without extra log entries. The plan said the leader would propose evictions; that is only needed for an order replicas can't see, like least recently *read* (true LRU), because reads aren't replicated. A value bigger than the whole budget is rejected.
  - **Sessions (thesis §6.3):** retries with the same session and sequence number return the remembered response. Sessions expire by inactivity in replicated time, or least-recently-active first past a cap.
  - **Tests:** 32 in the module. They cover each behavior, codec round trips and corruption fuzzing, and a reference model checked after every command of 300 random logs (results, removals, contents and memory accounting). Two more properties: at-most-once execution, and **snapshot/restore equivalence**, where a replica restored from a snapshot at any point of a random log stays byte-identical to the original.
  - **In the simulator:** every node runs the real cache. Clients register sessions and retry across failovers. Leaders stamp from clocks skewed up to ±2 s. Swarm settings include memory budgets small enough to evict constantly and sessions short enough to expire mid-request.
  - **New checks in the simulator:**
    - The linearizability checker models versioned registers. Evictions and expiries enter the history as removals of an exact version.
    - Every replica must produce the same result and removals at each index.
    - A session request may execute only once, and its response must be that execution's result.
    - Coverage counters assert that sweeps exercise eviction, expiry, deduplicated retries, expired sessions and snapshot installs.
    - A scripted scenario retries a committed write at the next leader and must get the original version back.
  - **Reintroduced cache bugs** (`CacheMutation`): all 3 are caught by random seeds. Skipping session deduplication breaks exactly-once; ignoring the version check breaks linearizability; leaving sessions out of snapshots causes replica divergence.
  - **Sweep:** **100,000 seeds, 0 failures** (seeds 1–100,000, 3/5/7 nodes, every fault type, every node running the cache; 194.4 million successful client operations, 142 s on 16 threads). The 7 Raft `TestMutation`s are still all caught. Local CI build (`mvn -B -ntp clean verify`): BUILD SUCCESS in 12.8 s, 98 tests (core 24, cache 32, sim 42), SpotBugs 0, Spotless clean.
  - **What the sweeps taught:**
    - A leader proposes a clock tick only when it has been idle for the tick interval *and* its log is fully committed. The first 100,000-seed sweep failed 5 seeds, all liveness and none safety, on slow, lossy configurations (one entry per append, reordering network). Ticks every 50 ms were taking the log's whole replication capacity, commit latency passed the client timeout, and retries piled on. A tick behind a backlog does nothing useful, since the clock only moves when entries commit. With the rule, at most one tick is ever in flight. The rule now lives in `LeaderClock` (cache module), so the server (Phase 5) uses the same code.
    - Learners are promoted within 8 entries of the commit index, since an exact match never happens while the log keeps growing (thesis §4.2.1).
    - Ticks stop with the clients, so the end-of-run convergence check sees a quiet cluster.

**Hardening pass after Phase 3** ✅ Done 2026-11-30

A review of how hardened Phases 1–3 were found ten weaknesses; the tests could see none of them, because the simulator never created their conditions. Items H1–H4 were fixed now. H5–H10 are assigned to the phases that must handle them (register below).

- **H1. Replicated time trusted the leader's wall clock** (fixed). One leader with a clock an hour fast would expire every entry and session at once, and since replicated time never moves backwards, nothing would expire for the next hour. Now:
  - `LeaderClock` stamps commands with elapsed *monotonic* time anchored to the replicated clock. The wall clock is read only to start a brand-new cluster's clock.
  - `CacheLimits.maxClockStepMs` (default 60 s) caps how far one command can move the clock, as defense in depth.
  - Trade-off: time without a leader isn't counted, so an outage extends TTLs by up to its length, never shortens them. TTLs count from when the leader accepted the write, not from commit.
  - Tested by a `CLOCK_JUMP` fault (wall clocks jump hours to a day) and a new check that no entry expires much sooner than its TTL after the leader accepted it. A scripted scenario jumps the leader's clock a day ahead, and an entry with a minute to live survives. The `WALL_CLOCK_STAMPS` mutation, the old behavior, is caught.
- **H2. Cache limits came from each node's local configuration** (fixed). Nodes configured differently would evict and expire differently and diverge. Now:
  - `CacheLimits` (memory budget, session timeout and cap, clock step) are replicated state. Every replica starts from the same defaults and changes them only through a `SetLimits` command in the log. They travel in snapshots.
  - Tested by a `LIMITS_CHANGE` fault that changes limits mid-run, and by random logs in the property tests that include `SetLimits`. Liveness requires the configured limits at the end. The `SNAPSHOT_OMITS_LIMITS` mutation is caught by the replica-divergence check.
- **H3. No backpressure** (fixed). The core accepted proposals and reads without limit. Now:
  - `RaftConfig` has `maxUncommittedEntries`, `maxPendingReads` and `maxProposalBytes` (defaults 1024, 1024, 8 MiB). Past them a leader refuses with `ProposalDroppedException("overloaded…")`, and it rejects oversized commands outright.
  - An `OVERLOAD` fault floods the leader. It showed that a count cap bounds memory but not latency: 1024 entries on a two-deep pipeline took tens of seconds to drain, and clients starved. The sizing rule (cap ÷ commit throughput under the client timeout) is now in `RaftConfig`'s docs. The swarm caps uncommitted entries at 8 × `maxEntriesPerAppend` × min(`maxInflight`, 4), since on a lossy link a lost append drops the leader back to probing and the deep pipeline doesn't count in full. (The first 100,000-seed sweep after this pass failed 1 seed on exactly that. It also showed the simulator compounding two slow-node faults into multi-second delays that outlived healing; the slower end now decides the delay.)
- **H4. Stale reads were barely detected** (fixed). The `STALE_READS` mutation was caught on 0.4% of seeds. Now:
  - A `STALE_LEADER_PAUSE` fault freezes the leader past an election, then hands it a read before any network input, like a process waking from a GC pause.
  - Random seeds now catch the mutation on 27–31% of seeds. Scripted scenarios show a correct leader refusing the read, and the mutated one returning the old value.
- **Evidence:** **100,000 seeds, 0 failures** (seeds 1–100,000, 3/5/7 nodes, every fault type including the four new ones; 202.0 million successful client operations, 161 s on 16 threads). Local CI build: BUILD SUCCESS in 12.2 s, 115 tests (core 27, cache 38, sim 50), SpotBugs 0, Spotless clean. Mutations: all 7 Raft and all 5 cache mutations are caught. Coverage counters assert that sweeps hit clock jumps, limit changes, overload rejections and stale-leader reads.

*Deferred hardening register.* Each item names the phase that must deal with it and the trigger that would pull it forward:

| # | Weakness | Where it gets handled | Pull forward if |
|---|---|---|---|
| H5 | A snapshot is sent as one message; with real data that is one huge message. | ✅ **Done in Phase 4:** chunked, resumable, pipelined transfer; a compaction floor for followers catching up from one. Still in memory on both ends: streaming from disk comes with Phase 2. | — |
| H6 | The workload is toy-sized: 2–10 keys, values of a few bytes, 20 s runs. Snapshots copy the full state on the apply thread. No performance numbers exist. | ✅ **Done in Phases 4 and 6:** the heavy profile, JMH, and end-to-end load through the real client (Phase 6 results). The trigger fired in Phase 6: with 100 MB of state, each compaction stalled the node's thread for tens of milliseconds. **Fixed:** the state is frozen on the node's thread (one reference copy per key) and serialized on a snapshot thread, and Raft keeps the snapshot bytes without copying them. Write p99 with 100 MB of state went from 5 ms to 0.5 ms. Soak: the Phase 10 tooling is in place and a 10-minute soak passes; the 72 h soak is still to run. | State grows past a few GB (freezing copies one reference per key). |
| H7 | The operator logic (crash replacement, promotion within 8 entries) and the client retry policy exist only in the simulator. | ✅ **Done.** Operator part in Phase 5: `MembershipPolicy` (core), called by the server's leader and the simulator's operator. Client part in Phase 6: the retry rules are [CLIENT.md](CLIENT.md), the Java client implements them, and the conformance suite checks any client against them. | — |
| H8 | The core enforces invariants by throwing, so a corrupt or misdirected message crashes the node. Codec fuzzing is 20,000 random mutations. | ✅ **Done in Phase 4:** structural validation at the boundary and Jazzer on every decoder. By design, the core still fail-stops on well-formed but impossible messages from an authenticated peer (Raft assumes non-Byzantine peers). | — |
| H9 | Documented limits: in-memory (losing a majority loses data, D1); one outstanding request per session; liveness asserted only with pre-vote and check-quorum. | **Phase 2** (disk, after Phase 6). **Pipelining decided in Phase 6: not needed.** A client gets concurrency from a pool of sessions, one request each (CLIENT.md §6); 32 sessions carried 30,000 requests/s at a 2 ms p99. | A deployment needs to survive majority loss. |
| H10 | One author wrote the code, the simulator and its checkers. | ✅ **Jepsen done in Phase 5** (Knossos on its own client and nemesis, in Docker). Still open: an outside code review before any release. | — |

**Phase 4: Wire protocol and networking** (README phase 3)
- Protobuf schemas for the peer and client protocols with explicit versioning and compatibility rules. gRPC for the client API (generated clients in most languages); peer transport behind the core's message interface (gRPC streams or Netty with length-prefixed frames, decided by benchmark).
- TLS/mTLS, maximum frame sizes, backpressure, deadlines, reconnects with jitter.
- Golden test vectors (encoded byte fixtures) checked by every language.
- From the hardening register: chunked snapshot transfer (H5); validate decoded messages at the transport boundary so bad input is rejected, not thrown into the core (H8); a heavy simulator workload profile and first JMH numbers (H6).
- *Exit:* decoder fuzzing; integration tests over real sockets with Toxiproxy faults.
- ✅ **Done 2026-11-30.** New modules `raftcache-proto`, `raftcache-transport`, `raftcache-server` (the embeddable node; Phase 5 adds the process around it), `raftcache-it`, `raftcache-fuzz`, `raftcache-bench`. Results:
  - **Protocols** (`docs/PROTOCOL.md`): `raftcache.peer.v1` and `raftcache.client.v1`. The package is the major version. Peer streams open with a `Hello` that carries the cluster id, both node ids and a protocol version range, and the receiver refuses a mismatch. Compatible and incompatible changes are listed. Client errors: application outcomes go in the response; routing and availability problems are gRPC statuses with an `ErrorDetail` trailer (leader hint, `OUTCOME_UNKNOWN`, and so on).
  - **Golden vectors:** 24 text/binary pairs covering every peer message and client result. Java decodes and re-encodes them byte for byte, and protoc's C++ encoder reproduces every byte too.
  - **Transport:** gRPC for both protocols. Peers use one stream per direction with mutual TLS, a frame limit of `RaftConfig.maxPayloadBytes()` plus overhead, drop-on-backpressure, and reconnects with exponential backoff and full jitter. Client calls each get a deadline (the client's, capped). **Decided by benchmark** (`TransportBenchmark`, localhost, one stream, 64-entry appends of 1 KB entries):

    | Transport | TLS | Appends/s | MB/s | Heartbeat RTT p50 / p99 |
    |---|---|---|---|---|
    | gRPC stream | no | 38,000 | 2,520 | 35 / 66–92 µs |
    | raw Netty frames | no | 69,500 | 4,600 | 35 / 47–53 µs |
    | gRPC stream | yes | 19,000–20,000 | 1,250–1,320 | 39 / 54 µs |
    | raw Netty frames | yes | 28,000 | 1,840–1,870 | 36 / 52–58 µs |

    Raw Netty moves 1.4× (TLS) to 1.8× (plaintext) more bytes, at the same latency. **gRPC is kept:** one TLS stream already carries about what a 10 GbE link does, and gRPC brings HTTP/2 flow control, keepalive, TLS with ALPN and the client API's stack, all of which raw frames would need written by hand. Revisit in Phase 7 if many Raft groups sharing connections make the transport the bottleneck. (The first raw Netty run measured 0: writes from outside Netty's event loop are queued as tasks, so `isWritable()` never turned false and the sender queued 100 million writes. It now counts its own queued bytes, as gRPC does.)
  - **H5, chunked snapshots** (core): each chunk repeats the snapshot's identity and CRC32C, and the follower always reports how much it holds. A transfer therefore resumes after loss or under a new leader. The leader pins the snapshot it is sending, pipelines up to `maxInflight` chunks, and resends only a missing chunk; the follower holds up to 64 chunks that arrive ahead of a gap. Appends are capped at `maxAppendBytes`, so every message fits under the frame limit. `RaftNode.compactionFloor()` tells the host which entries a follower catching up from a snapshot still needs. New mutation `SNAPSHOT_CHUNKS_IGNORE_OFFSETS` is caught (196 of 900 runs). The core is 2,043 lines, just over the ~2,000-line target.
  - **What the simulator found in H5:**
    - With small chunks, 97 seeds failed: followers installed snapshot after snapshot because the entries after each one were compacted away before they could be fetched. That led to the compaction floor.
    - Holding the log for *every* lagging follower then failed 20 seeds the other way: a far-behind learner crawled through appends where one snapshot was faster. So only followers in a snapshot transfer, or catching up right after one, count.
    - The heavy profile then failed 34 of 300 seeds. The simulator reorders every message, and dropping chunks that arrived ahead of a gap made transfers go-back-N; the fix was holding them and resending selectively. The rest were starved pipelines, explained under H6 below.
  - **H8, validation at the boundary:** `PeerCodec` checks that ids match the stream's Hello, that uint64 values fit, that entries are contiguous with terms that never exceed the message term or go backwards, that memberships are well formed, and that chunks lie inside their snapshot. Anything else is dropped and counted, and the core never sees it. The core's assertions stay fail-stop: `CacheNode` stops if the core throws. Peers are authenticated by mTLS, and Raft assumes non-Byzantine peers: a well-formed but semantically impossible message, such as a heartbeat committing past the follower's log, still stops the node, by design.
  - **Fuzzing** (Jazzer, coverage-guided, JDK 25 on Apple silicon). It found that snapshot restore accepted non-canonical input: a negative item count read as zero, and on inspection a repeated key would have counted its bytes twice. Restore and the log codec now accept exactly what they write. After the fix:
    - peer frames: 22.9M inputs in 300 s, 2,222 edges
    - client requests: 5.6M in 60 s
    - log entries (byte-exact round trip): 5.9M in 60 s
    - snapshots: 6.1M in 60 s

    No findings after the fix. A normal build replays the corpus.
  - **Integration tests over real sockets:**
    - `raftcache-server`, 7 tests: TLS reads and writes with compare-and-set; redirects to the leader; exactly-once retries; leader death; a late node catching up from a 64-byte-chunk snapshot; a deadline without quorum; invalid requests.
    - `raftcache-it`, 5 tests with Toxiproxy on every directed link: a partitioned leader; latency with TCP streams sliced into 4–28 byte segments; connections reset mid-stream; catch-up from a snapshot over a 64 KB/s link; and 20 s of chaos with four clients. The chaos test records the clients' history and checks it with the simulator's linearizability checker; every node must end byte-identical. Typical runs: 3–6 leaders, 18k–100k operations, all linearizable.
    - **What the chaos test can catch:** a cache bug that needs no special timing (`IGNORE_VERSION_CHECK`) fails it. Four Raft mutations and `SKIP_SESSION_DEDUP` passed 20 s runs: they need interleavings that real-time chaos on three nodes rarely produces. The simulator stays the detector for those, and Jepsen (Phase 5) is the independent check.
    - A first version put the Toxiproxy toxics on the control-frame direction; a reset test whose stream count never moved exposed it.
  - **H6, heavy workload and numbers:**
    - `SimConfig.heavy` (`SimRunner --heavy`): 10,000 keys, values from 100 bytes to 64 KB plus 1 MB in one write of a hundred, a 32 MB budget, minute-long runs. **300 seeds, 3/5/7 nodes, 0 failures** (2.6M operations).
    - It uses the production pipeline (64 entries per append, 32 in flight). With the light swarm's starved pipelines, a lagging follower can't catch up with a saturating heavy load in any Raft: the commit rate is set by the fastest majority.
    - JMH, on one core, 10,000 keys:

      | Operation | 100 B values | 10 KB values |
      |---|---|---|
      | Decode and apply a put | 0.6 µs | 3.2 µs |
      | Parse and validate a 64-entry append | 2.8 µs | 58 µs |
      | Snapshot the whole cache | 0.6 ms | 10 ms |
      | Restore it | 2.5 ms | 6.5 ms |

      A 100 MB snapshot taking 10 ms on the node's thread doesn't justify off-thread or incremental snapshots yet (H6's trigger stands).
  - **Sweeps after the last core change:** 100,000 seeds, 3/5/7 nodes, every fault type, **0 failures** (189.6M operations, 176 s). Local CI build: BUILD SUCCESS in 1:19 min, 196 tests (core 34, cache 38, proto 26, transport 9, server 7, sim 51, it 5, fuzz corpus 26). SpotBugs 0, Spotless clean.

**Phase 5: Server process, single Raft group** (README phase 4)

Turns the embeddable `CacheNode` from Phase 4 into a process you run, cluster and operate. Decisions that shape it: D1 (in memory), D5 (one Docker image for now), D8 (Jepsen in Docker), D9 (membership and discovery), D10 (manual failure handling), D11 (no client authentication yet).

*Membership and topology discovery (D9).* The cluster agrees on who is in it through Raft itself:
- **Replicated address book.** A membership entry carries each member's id with its advertised peer and client addresses, so every node, and every client that asks, has the same view. This changes the core's `Membership` and `ConfChange`, the peer protocol (a compatible addition) and the simulator. Changes stay single-server (one at a time).
- **Seeds.** A node is configured with seed addresses: a list, or a DNS name that resolves to several, as docker-compose service names do. It asks any reachable seed for the topology, which redirects to the leader. Nodes never need the full member list up front.
- **Bootstrap.** Exactly one node starts a new cluster as a single voter (`--bootstrap`) and writes the initial cache limits to the log. Every other node joins. A cluster never forms twice by accident: a node with seeds never bootstraps on its own.
- **Join** (command, and automatic at start when seeds are given). The node asks the leader to add it as a learner. It catches up from a snapshot and appends, and the leader promotes it to voter once it is within 8 entries of the commit index (the simulator's rule, now shared code: H7). The join reports done when the promotion commits.
- **Leave** (command, and what `SIGTERM` does). A leader first hands leadership to an up-to-date voter. The node then asks the leader to remove it, waits for the removal to commit (with a timeout), stops serving and exits. With D1 a stopped node can't come back as itself, so stopping means leaving. A rolling restart is leave, then join, one node at a time, waiting for each to be promoted.
- **Remove** (admin command, by id). Takes out a member that can't leave by itself, such as a crashed node. It refuses to remove the last voter, and warns when removal leaves an even number of voters or a cluster with no spare voter.
- **Basic restarts.** Each process start is a new incarnation, with an id of the form `name#incarnation` (D1: a node that lost its memory must never vote under its old id). A restarted node joins through its seeds. Once its new incarnation is promoted, the leader removes any older incarnation *of the same name*. That is the only automatic removal, and it is safe because the operator, or Docker's restart policy, asserted the old process is gone by starting a new one with its name. The simulator's crash replacement already follows this rule; the shared operator code makes it the same code (H7).
- **Client discovery.** A `Topology` RPC in the client API returns the members, their client addresses and the current leader. A client starts from any seed and follows redirects.

*Failure handling (D10).* There is no automatic replacement of failed nodes. If a node dies and isn't restarted, a person or an outside tool removes it (`remove`) and adds capacity (`join`). Raft's leader election and log repair keep the remaining members consistent in the meantime. Documented, with the quorum arithmetic, in an operations guide.

*Process:*
- **Configuration:** a config file and environment variables, with the environment winning. It covers the node name, cluster id, listen and advertised addresses (separate, for Docker and NAT), seeds, the bootstrap flag, TLS file paths, Raft tuning, compaction policy, and the *initial* cache limits. The bootstrap leader writes those limits to the log once; later changes go through the admin API (`set-limits`), never through a node's file (H2: local limits make replicas diverge).
- **Peer identity:** a peer's certificate must name it. The Hello's node name, without the incarnation suffix, must match the certificate's subject alternative name. Today any certificate from the cluster CA can claim any id.
- **Admin API and CLI** over gRPC, served on the client port and authorized like peers (mTLS, certificate from the cluster CA): `status`, `members`, `join`, `leave`, `remove`, `transfer-leadership`, `snapshot`, `set-limits`.
- **Observability:**
  - Prometheus metrics (Micrometer): Raft role, term, commit and applied index, follower lag, elections, proposals and rejections, read latency, snapshot transfers, transport stats, cache size and evictions.
  - Structured JSON logs.
  - OpenTelemetry tracing of client requests through propose and apply.
  - Health checks: *live* means the process is serving; *ready* means it's a member, knows a leader, and has applied within a bound of the leader's commit index.
- **Shutdown:** `SIGTERM` runs leave (see above). A second signal, or the leave timeout, exits anyway.

*Packaging (D5):* one Docker image, any member of any cluster, configured by environment or a mounted file. docker-compose brings up a three-node cluster (one bootstrap, two joining), and a fourth node can be joined on the command line. A script creates a development CA and per-node certificates for it.

*From the hardening register:*
- **H7:** learner promotion and restart replacement become a library used by both the server and the simulator.
- **H10:** Jepsen in Docker (D8), with a gRPC client generated from the schemas (the Java client is Phase 6). Its nemeses: partitions, `kill -9` with restart (exercising rejoin and replacement), pauses, clock skew (libfaketime; `LeaderClock` should make it harmless), and membership changes (join and leave during the run). Checked with Knossos or Elle on the linearizable register model.
- **H10:** an outside code review before any release.

*Known limitations, written into the operations guide:*
- no client authentication or authorization (D11);
- in-memory only, so losing a majority at once loses data (D1);
- one outstanding request per client session (H9; clients use a pool of sessions instead, CLIENT.md §6);
- no automatic replacement of failed nodes (D10);
- the admin API has no roles beyond holding a cluster certificate.

*Tests:* the container suites and Jepsen take minutes, so they run under a Maven profile (`-Pcontainers`, `-Pjepsen`). Plain `mvn verify` stays near its current length. Every simulator sweep keeps passing with the membership changes; the simulator's operator switches to the shared library; and join, leave and remove become simulator operations under faults, alongside crash and restart.

*Exit:*
- A Testcontainers suite on the real image passes: bootstrap and join, `kill -9` and restart (rejoin and replacement of the old incarnation), leave, remove of a dead node, partitions, and a rolling restart under client load. It reuses `raftcache-it`'s history checking: linearizable, with byte-identical state at the end.
- The first Jepsen run passes.
- 100,000 simulator seeds with join, leave and remove pass.

- ✅ **Done 2026-11-30.** New modules `raftcache-containers` (`-Pcontainers`) and `raftcache-jepsen` (`-Pjepsen`); `docker/` holds the image, compose file and development CA. Guides: [OPERATIONS.md](OPERATIONS.md) (configuration, membership procedures, quorum arithmetic, monitoring, limitations) and [PROTOCOL.md](PROTOCOL.md) (admin API, address book, discovery, peer identity). Results:
  - **Membership (D9).** `Membership` carries the address book: each member's peer and client address and `addedAt`, the log index that added it. The leader stamps it, so "older incarnation" is decided from replicated state, not clocks, and a joining process can pick its own id at start (`name#` 48 random bits). The bootstrap node bootstraps only when every seed answers and none is in a cluster, so a restarted bootstrap node rejoins its cluster, and one cut off from its seeds waits instead of starting a second cluster. Joins are answered once the joiner is a committed voter.
  - **H7.** `MembershipPolicy` (core) is the leader's own membership logic: promote learners within 8 entries, then remove older incarnations of the same name (an older learner at once). The server's leader runs it every tick; the simulator's operator calls the same function. The simulator now replaces crashed nodes promote-first, as the server does.
  - **Simulator.** A `MEMBERSHIP` fault joins new nodes, makes members leave (a leader hands over first) and kills members for good for an operator to remove. Half the seeds form the cluster the server's way (one bootstrap voter, the rest join) before traffic and faults start. Two findings, both about the swarm's deliberately starved pipelines rather than bugs: a lone bootstrap voter commits as fast as it appends, so a learner may never catch up under full load (formation now completes first, as it does in a deployment); and a learner that joins late in the fault phase can need far longer than the 3 s settle window, so pending membership work gets 12 s more. **100,000 seeds, 3/5/7 nodes, 0 failures** (187.8M operations, 185 s). All 8 Raft and 5 cache mutations still caught.
  - **Peer identity.** A peer's certificate must name it: the Hello's name must be a DNS SAN of the sender's certificate, and outgoing connections verify the receiver's certificate against the peer's name.
  - **Process.** `raftcache` is both server and CLI (`status [--digest]`, `members`, `topology`, `leave`, `remove`, `join`, `transfer-leadership`, `snapshot`, `set-limits`); admin calls need a cluster certificate. YAML plus `RAFTCACHE_*` environment, unknown keys refused. SIGTERM leaves the cluster, bounded by the leave timeout. Prometheus metrics (Micrometer), `/health/live` and `/health/ready`, JSON logs (logback), OpenTelemetry spans per client request with propose events (off unless enabled). `status --digest` hashes the state machine so replicas can be compared byte for byte.
  - **Packaging (D5).** One image (Temurin 25 JRE, non-root, tini under compose, readiness healthcheck). Checked by hand: compose forms three nodes, a fourth joins, a SIGKILLed JVM is restarted by Docker and its new incarnation replaces the old, `docker stop` leaves. Two lessons: Docker never restarts a container stopped through its API (`docker kill`), so a crash test must kill the JVM inside the container; and after a leave leaves two voters, losing one more stops the cluster, so a restart can't rejoin (documented).
  - **Testcontainers suite** (`-Pcontainers`, the real image, client load, linearizability check, byte-identical replicas): bootstrap and join then a SIGKILLed node rejoins and replaces its old incarnation; a node leaves on SIGTERM and an operator removes a dead one; leader and follower partitions; a rolling restart of every node. **4 tests, 0 failures**, 1:58 including the image build; 35k to 105k operations per scenario, all linearizable.
  - **Jepsen (H10, D8)**: Jepsen 0.3.7 in Docker, Knossos on a compare-and-set register per key; nemesis of random halves, leader isolation, kill -9 with restart, random and leader pauses, leave and rejoin, wall-clock jumps of an hour to a day (libfaketime). **The default 180 s run is valid**: 109 keys, 6,491 ok operations, 31 indeterminate. Reintroduced bugs: `IGNORE_VERSION_CHECK` is caught (7 keys invalid in 60 s). `STALE_READS` was not caught in three runs, including 180 s of only leader isolations and pauses: with check-quorum a deposed leader steps down within one election timeout, before a new leader can commit, so a stale read needs a woken leader to serve a queued read before the queued messages that depose it, an ordering Jepsen can't steer. The simulator's `STALE_LEADER_PAUSE` remains that bug's detector. Finding: the single-threaded libfaketime intercepts the JVM's timed waits and caused an election a second; the multi-threaded variant doesn't.
  - **Deviation from the plan:** a second SIGTERM does not cut a leave short (the JVM runs shutdown hooks once); the leave timeout bounds it, and Docker's SIGKILL after the grace period ends it.
  - **Build:** local CI `mvn -B -ntp clean verify`: BUILD SUCCESS in 1:37, 216 tests (core 40, cache 38, proto 27, transport 10, server 19, sim 51, it 5, fuzz corpus 26). With `-Pcontainers`: 220 tests, 3:39. SpotBugs 0, Spotless clean.

**Phase 6: Java reference client + client spec**
- A written client protocol spec: discovery, routing, leader redirects, retry and idempotency rules, timeouts, error codes.
- Java client implementing it; a conformance suite that any client can run against a real cluster.
- *Exit:* conformance suite green; the load generator uses the real client.

- ✅ **Done 2026-11-30.** New modules `raftcache-client` and `raftcache-conformance`; [CLIENT.md](CLIENT.md) is the spec. Results:
  - **The spec** ([CLIENT.md](CLIENT.md)): discovery (ask every seed for `Topology`, believe the highest-term answer that names a leader, never forget the seeds), routing (follow `NOT_LEADER` at once up to 3 times in a row, then back off), deadlines (5 s per attempt, 30 s per operation, sent as the gRPC deadline), backoff (exponential with equal jitter, 20 ms to 1 s), sessions (every write under one; one request per session; a retry resends the identical request; concurrency from a pool), how every answer is classified, and four error kinds for the application: `INVALID_REQUEST`, `UNAVAILABLE` (did not apply), `OUTCOME_UNKNOWN` (may have applied), `CLOSED`. The key rule is **may have applied**: only `NOT_LEADER`, `NO_LEADER`, `OVERLOADED`, `SHUTTING_DOWN`, `INVALID_REQUEST` and a refused connection prove a write didn't apply; everything else makes a later `SessionExpired`, or giving up, `OUTCOME_UNKNOWN`.
  - **A server fix found by writing it:** a node that stopped failed its already-proposed writes with `SHUTTING_DOWN`, which tells a client the write never applied, though the next leader may still commit it. They now fail with `OUTCOME_UNKNOWN`. PROTOCOL.md also described `NO_LEADER` wrongly for an overwritten entry (that case is definitely not applied); corrected.
  - **The Java client** (`raftcache-client`, depends only on the schemas and gRPC): blocking and `CompletableFuture` APIs, typed results (`Written`, `ConditionFailed`, `TooLarge`, `Deleted`), TLS and mutual TLS, a session pool (32 by default; writes beyond it wait within their deadline), periodic topology refresh, and `close()` that ends every operation in flight.
  - **The conformance suite** (`raftcache-conformance`, in the plain build): a real three-node cluster in one JVM, each node behind a gRPC proxy whose address it advertises, so redirects and topology answers route through the proxies too. The proxies record every call and inject faults: fail before forwarding, lose the answer after forwarding, delay it, or replace it. Clients take part through a driver, a small gRPC service (`raftcache.conformance.v1.Driver`); the suite starts an external one from `-Dconformance.driver`. **21 scenarios, all green** (about 20 s), and after each one the recorded traffic must keep the session rules (every write has a session; one (session, sequence) never carries two requests; sequences never go back).
  - **The suite catches broken clients:** 8 bugs reintroduced into the Java client, each caught by its scenario: a new sequence number per retry; ignoring "may have applied" when giving up; retrying after `SessionExpired` that followed a maybe-applied attempt; no backoff; treating an unknown response as success; retrying `INVALID_ARGUMENT`; an unbounded session pool; retrying a `StaleRequest`.
  - **The load generator** (`LoadGenerator` in `raftcache-bench`) uses the real client: open loop, latency from each request's due time (no coordinated omission), HdrHistogram. **H6 numbers**, 18-core laptop, three plaintext server processes on localhost, 50% reads, 100-byte values over 10,000 keys, one client with 32 sessions:

    | Offered | p50 | p99 | p99.9 | Errors |
    |---|---|---|---|---|
    | 10,000/s | 0.17 ms | 0.34 ms | 3.5 ms | 0 |
    | 30,000/s | 0.43 ms | 1.9 ms | 4.2 ms | 0 |
    | 40,000/s | saturated (queueing: p50 0.7 s) | | | 0 |

    With 10 KB values at 5,000/s (100 MB of state): write p99 0.53 ms, p99.9 3 ms, after the compaction fix below (5 ms and 25 ms before it). **The leader `kill -9`ed under 10,000/s: 0 errors in 200,000 operations**, worst latency 0.5 s (election plus rediscovery). In-process clusters (`--local`) give similar figures up to 30,000/s.
  - **Finding and fix (H6 trigger):** with large state, every compaction stalled the node's thread, at 30 to 80 ms per 100 MB in-process. Timing each step showed two causes, not one: serializing the state (now done on a snapshot thread from a frozen view: `CacheStateMachine.freeze()` copies one reference per key, since entries are immutable and sessions are copied), and `Snapshot` cloning the finished 60–90 MB array in its constructor (it now takes ownership; readers still get copies). Fixing only the first moved write p99 from 27 to 16 ms in-process; fixing both, to 2 ms in-process and 0.53 ms on separate processes, the same as with compaction off.
  - **Not changed:** the integration and container suites keep `HistoryClient` and Jepsen keeps its own client. They must record every attempt's exact timing and outcome for the linearizability checkers, and an independent client is the point of Jepsen.
  - **Build:** local CI `mvn -B -ntp clean verify`: BUILD SUCCESS in 1:59, 249 tests (core 40, cache 39, proto 27, transport 10, client 6, server 20, sim 51, it 5, conformance 25, fuzz corpus 26). SpotBugs 0, Spotless clean.

**Phase 7: Partitioning (multi-Raft)** (README phase 5)
- Fixed slots; a metadata Raft group holding the slot → group → replica map; one host process runs many groups (shared WAL or one per group, decided by benchmark); slot-aware client routing with redirect on a stale map.
- *Exit:* simulator and Jepsen runs with multiple groups green; throughput scales with the number of groups.

**Phase 8: Rebalancing** (README phase 6)
- Move replicas (add as learner → catch up → promote → remove), move slots between groups, balance leaders, a placement controller with rate limits.
- *Exit:* DST and Jepsen green while slots move during faults; adding and draining nodes under load meets the SLOs.

**Phase 9: Additional clients**
- Clients in the languages chosen in D2, generated from the protobuf schemas plus a thin hand-written routing layer; each must pass the conformance suite.

**Phase 10: SRE and production hardening**
- Stress, chaos and soak programs on a real multi-host deployment; dashboards, alerts, SLOs and runbooks (node loss, quorum loss, disk full, slow disk, split brain suspected, upgrade, rollback, backup/restore); capacity planning guide; Helm chart / Kubernetes StatefulSet if needed (D5); security review; documented upgrade compatibility across N±1 versions.
- *Exit:* a release-candidate checklist covering Jepsen, a 72h soak, the chaos game-day script and the runbooks.

- 🟡 **Early parts done 2026-11-30** (what needs neither Phase 2, Phases 7–9 nor D5). New: `docker/chaos/` (game day and soak on the compose cluster), `docker/tools.Dockerfile` (the tools image), [RUNBOOKS.md](RUNBOOKS.md). Everything runs in Docker; the host only drives `docker compose`. Results:
  - **Tooling.** The load generator writes a per-second CSV, can be held (so replicas can be compared at rest) and stopped through files, and at the end reads back every key: **no acknowledged write may be lost**. `ClusterProbe` asks every node at once whether the cluster is healthy (one leader, the expected voters, no learners, everyone caught up, one incarnation per name) and whether the replicas have converged (the same state digest at the same applied index). `SoakMetrics` samples node metrics to a CSV and judges drift per process. The server now exports JVM memory, GC, thread, file and CPU metrics, plus sessions, log entries since the last snapshot, and client connections.
  - **Chaos game day** (`docker/chaos/gameday.sh`): a fresh three-node cluster, 2,000 requests/s from the real client (half reads, 10,000 keys), then ten steps. **Passed**, and passed again with compaction every 50 entries (about every 50 ms); 0 client errors in either run, every replica identical after every step, nothing lost:

    | Step | Recovery to healthy | Worst per-second write p99 | Slowest request |
    |---|---|---|---|
    | baseline | | 1.5 ms | 3.8 ms |
    | `kill -9` the leader | 1.6 s | 287 ms | 417 ms |
    | `kill -9` a follower | 1.8 s | 2.8 ms | 7.3 ms |
    | partition the leader 15 s | 0.7 s after the heal | 5.2 s | 5.2 s |
    | pause the leader 15 s | 0.5 s after resuming | 5.2 s | 5.2 s |
    | a follower leaves and rejoins | 0.7 s | 1.7 ms | 6.2 ms |
    | a follower dies for good, removed by hand, replaced | 0.7 s | 2.8 ms | 6.4 ms |
    | a fourth node joins, then leaves | 0.4 s | 2.6 ms | 7.0 ms |
    | rolling restart of all three | 8 s in all | 66 ms | 79 ms |
    | a second client offers 30,000/s for 15 s | 0.4 s | 71 ms | 104 ms |

    `--quorum-loss` (two of three die for good; the runbook's recovery is to recreate the cluster): the cluster refused to report healthy, was recreated 17 s after the kill, and passed a load-and-read-back check.
  - **What the game day showed:**
    - **A cut-off or paused leader costs 5.2 s.** The rest of the cluster elects a new leader in about 200 ms, but requests already sent to the old leader get no answer and wait out the client's 5 s attempt timeout. Shortening that timeout trades it against more "may have applied" outcomes; hedging a slow attempt to another node is the better fix. Not changed yet: it's a client-policy decision (CLIENT.md §4).
    - **Overload degrades only the overloading client.** The second client got about 20,500 requests/s through of 30,000 offered, its own requests queued for up to 8 s, and nothing failed; the steady client's write p99 rose to 71–74 ms. The leader never refused work (`OVERLOADED`), because the flood queued on the client side first.
  - **Soak** (`docker/chaos/soak.sh`, 10 minutes, 2,000 requests/s, a leader pause, a leader partition and a follower crash two minutes apart, metrics every 5 s): **passed.** 1.21 million requests, 0 errors, nothing lost, replicas identical; write p99 median 0.72 ms in the first quarter and 0.70 ms in the last; no bounded metric drifted in any of the four processes (the restarted follower is judged on its own); longest GC pause 9 ms. Live data grew from about 58 to 85 MB over 10 minutes, within its allowance; whether it levels off needs the long soak. The 72-hour soak itself (release-candidate exit) is not run.
  - **Bugs found and fixed:**
    - **Client: idle sessions turned into `OUTCOME_UNKNOWN`** (found by the soak: 71 writes in 10 minutes). Idle pooled sessions expired on the cluster after 60 s. When a leader pause made the pool grow into them, a write's first attempt timed out at the paused leader (so it may have applied) and its retry got `SessionExpired`, which the spec rightly makes `OUTCOME_UNKNOWN`. The game day missed it because its faults are under a minute apart. **Fix:** the client drops a pooled session idle longer than 30 s (new setting, below the cluster's session timeout) instead of reusing it; CLIENT.md §6 now says clients SHOULD. The rerun soak had none.
    - **Transport: a healed link could stay silent for minutes.** A peer link reopens on its own backoff (at most 2 s), but the gRPC channel underneath kept its own reconnect backoff, which grows to two minutes, so after a long outage one direction stayed down after the peer was back (5.3 s after a 20 s outage in the new test). Reopening a link now resets the channel's backoff.
  - **Mistakes in the tooling, caught before they counted:** the probe first read match indexes from whichever node answered, but only the leader knows them, so a healthy cluster looked 149,000 entries behind; and the soak's sampler wrote process start times to 6 significant digits, so a restarted node merged with its previous process. The first soak also flagged a thread-count jump (32 to 77) that was the aftermath of a fault a minute before the end: gRPC's request pool growing for the retry burst and shrinking after its 60 s idle timeout. The soak now ends with a fault-free interval.
  - **Jepsen** (H10), rerun on this code, 300 s each, five nodes, every fault: **both valid.**

    | Mode | Keys | ok | Indeterminate | Compactions (all nodes) | Snapshots installed | Invalid peer messages |
    |---|---|---|---|---|---|---|
    | default (`compaction.every` 10,000) | 182 | 10,882 | 50 | 0 | joins only | 0 |
    | `--compact-every 20` | 180 | 10,646 | 67 | 1,067 | 36 | 0 |

    The default run never compacts: 300 s of Jepsen traffic doesn't reach 10,000 entries, so until now Jepsen had never run compaction or a snapshot install except when a node joined. With `--compact-every 20` every node snapshots about every half second, off its thread, while partitions, kills, pauses, leaves and clock jumps go on. Each node's final metrics and status are now saved with its log.

    One earlier frequent-compaction run is **discarded, not counted**: I rebuilt the server jar while its nodes were running from it. That run collapsed to a tenth of the throughput (643 indeterminate operations; Knossos ran out of memory on 3 keys; two followers kept missing the leader's heartbeats), and a rerun on the same code with nothing touched was clean. The jepsen README now warns against rebuilding during a run. The investigation still found the transport backoff bug above.
  - **Runbooks** ([RUNBOOKS.md](RUNBOOKS.md)): node loss, quorum loss, a stuck learner, diverged replicas, leader churn (partitions and pauses), overload, rolling restart and upgrade, each with symptoms, signals, steps and the game-day step that rehearses it, plus suggested alerts. Not rehearsable yet: a stuck learner (no fault reliably causes one) and diverged replicas (only a reintroduced bug would); every game-day step checks for divergence.
  - **Reference CLI built** (2026-11-30): `raftcache-cli` in `raftcache-client` ([CLI.md](CLI.md)), modeled on `redis-cli`: a prompt showing the cluster and its leader, one-shot commands, commands piped from stdin, `-r`/`-i` repeats, `-x` stdin values, raw/terminal/JSON output, and exit codes per outcome (0 ok, 1 no, 2 usage, 3 unavailable, 4 outcome unknown, 5 refused). Data commands (`get`, `put`, `cas`, `delete`), cluster views (`topology`, `leader`, `members`, `status [--digest]`, `check`), every admin operation (`transfer-leadership`, `remove`, `join`, `set-limits`, `leave`, `snapshot`), and `loop`, which writes and reads a counter through failures and checks nothing acknowledged is lost. Admin calls follow the leader and retry only when repeating is safe: a lost answer to `remove`, `leave` or `transfer-leadership` is OUTCOME_UNKNOWN, never a second attempt. The library gained `addressMapper` (so the CLI works from the host against the Docker cluster via `docker/cli.env`), a `ClientListener` of routing events (`-v` shows discovery, attempts, redirects and backoffs), and `RaftCacheAdmin`. Shipped as `raftcache-cli.jar` (shaded), `bin/raftcache-cli`, and in the tools image. Tests: 14 new unit tests, 10 end-to-end in raftcache-conformance against real nodes behind fault proxies (redirects, leader loss in `loop`, no leader, lost admin answers), and one `-Pcontainers` test of the host workflow; checked by hand against the dev cluster, including the prompt on a real terminal and `loop` through `pkill -9` of the leader (one read stalled 1.1 s, nothing lost). **Line editing added 2026-12-01** (CLI.md §6, decision C5): JLine, optional in `raftcache-client`, gives the prompt arrow-key editing, history across sessions (`~/.raftcache_cli_history`, owner-only; a leading space keeps a line out), Ctrl-R search, and Tab completion of commands, options, member names and addresses. Ctrl-C drops the line being typed and still stops a running command with shutdown hooks; making both hold took the signal keys off while a line is read, since as a signal Ctrl-C sometimes ended the prompt (4 of 6 tries with a 0.2 s gap after typing).
  - **Ctrl-C at the prompt** (2026-12-01, from use): it now interrupts the running command and returns to the prompt, and quits at the prompt itself (it had exited the CLI mid-command and only cleared the line at the prompt). Commands run on their own thread; one stuck in a call is abandoned after 1 s with its output dropped.
  - **Removal of a running member** (2026-12-01, found by hand on the dev cluster): `remove` on a live member left it running outside the cluster for good, leaderless and unready, because the leader stops replicating to a member the moment it proposes the removal. Now a member without a leader for 10 election timeouts (at least 3 s) asks the members and seeds it knows; on the word of its cluster's leader (current term, committed configuration without it) it stops and exits 0 (`RemovalWatch`). `Admin.Join` now also refuses ids that aren't `name#incarnation` and addresses that aren't `host:port`: `join n2 n2 n2` had added a learner that could never exist. Tested in `MembershipIntegrationTest` (fails without the watch), `RemovalWatchTest` and `PeerCodecTest`.
  - **Jepsen strengthened** (2026-12-01; [raftcache-jepsen/README.md](../raftcache-jepsen/README.md)):
    - Checks, all over one history: registers now include deletes, put-if-absent and conditional deletes, with absent keys read as -1 (Knossos had counted a nil read as matching anything); TTLs never expire early; no acknowledged write of a stream of unique keys is lost; replicas are identical at rest. Any crashed op, or a workload with nothing acknowledged, fails the run.
    - Faults overlap, up to three of different kinds. New shapes: a majority ring, a bridge, a deaf leader and a mute leader (one-way cuts), tc-netem packet delay, loss, duplication, reordering and corruption, pausing a majority, clock jumps on several nodes. Crashes (kill or leave) take at most a minority. `--db-nodes 7` runs seven nodes.
    - **Found in the harness, not the server:** the packaged libfaketime's pthread wrappers make every timed wait return at once on arm64. An idle node spun about six cores, and every earlier Jepsen run loaded the machine to a load average near 60. The node image now builds libfaketime without them, and setup fails if a node uses over half a core at rest. Also, at the old rate a run with `IGNORE_VERSION_CHECK` passed: compare-and-set races need contention, so the register rate is now 100 a second per key.
    - **Result: a clean hour**, 7 nodes, every fault: 6,661 register keys linearizable, 52,799 acknowledged writes with none lost, 1,154 TTL keys with none early, 7 identical replicas at index 275,652, and 1,338 nemesis operations (56 kill and 72 leave episodes, 52 majority pauses). `WALL_CLOCK_STAMPS` fails the TTL check and `IGNORE_VERSION_CHECK` fails the register check. `SKIP_UP_TO_DATE_CHECK` isn't caught in 150 s; the simulator covers it.
  - **8 hours under load** (2026-12-02): 7 nodes, every fault, up to three at once, plus 16 hammer clients (`--hammer-threads 16 --node-heap 384m --add-rate 5`). **Valid:** 55,988 register keys linearizable; 222.7 million hammer requests (89.1M reads, 66.8M puts, 44.6M compare-and-sets, 22.3M conditional deletes) with no mismatch; 106,325 acknowledged writes with none lost; 9,181 TTL keys with none early; 7 identical replicas at applied index 135,568,196. About 4.2 million hammer requests failed without an answer during faults (`UNAVAILABLE`, `NO_LEADER`, deadlines, 1,535 `OVERLOADED`), as they should.
    - **No server bug found.** Everything that broke was the harness or memory, on an 8 GB Docker VM shared with other containers:
      - The first attempt was stopped at 2 hours with the VM out of memory: each node used its heap plus about 150 MB more, and the lost-writes keys are never deleted (the cache has no size limit by default). The nodes now run with `MALLOC_ARENA_MAX=2`, and `--node-heap` sets their heap.
      - At the end of the second, Jepsen's own JVM was killed while writing the history, with the servers still holding their memory. The last phase now saves each node's metrics and status and stops the servers.
      - Checking 14 million ops ran the control node out of memory (Jepsen splits every register key's history at once and runs all its checkers together). The checkers now run one at a time, register keys are checked 2,000 at a time with files written only for failing keys, runs over an hour skip the latency graphs and timelines, and the control container is capped (`CONTROL_MEM`) so that it can't starve the VM. The 8-hour history then checks in about 4 minutes in a 2 GB heap.
    - **Checked again after these changes:** a 120 s run on 7 nodes with 8 hammer clients is valid (236 register keys, 536,869 hammer requests) and saves each node's metrics before stopping it, and `IGNORE_VERSION_CHECK` still fails the batched register check (6 of 229 keys).
  - **CI flake** (2026-12-01): `NetworkFaultsTest` released its reserved peer ports long before binding them, and in CI one was taken in between. The reservations are now held until each cluster starts.
  - **Still open in Phase 10:** multi-host stress and the 72 h soak; dashboards, alert rules and SLOs; disk-full, slow-disk and backup/restore runbooks (need Phase 2); split-brain-suspected runbook; capacity planning guide; Helm/Kubernetes (D5); security review; N±1 upgrade compatibility testing; Jepsen in CI (a scheduled workflow, and the checkers' unit tests on every push; see §3); the release-candidate checklist.
  - **Build:** local CI `mvn -B -ntp clean verify`: BUILD SUCCESS in 2:44, 287 tests (core 40, cache 39, proto 27, transport 12, client 24, server 22, sim 51, it 5, conformance 35, fuzz corpus 26, bench 6). SpotBugs 0, Spotless clean.

Deferred, pending D4: write-behind or eviction "to a consistent store" (README goal 1b).

### 5. Open decisions (need your call)

| # | Decision | Status |
|---|---|---|
| D0 | **Consensus core.** Rewrite or patch? | ✅ Decided 2026-11-30: rewrite as a deterministic state machine driven by a simulator. |
| D1 | **Durability.** | ✅ Decided 2026-11-30: disk is the eventual goal. The prototype stays in memory and relies on replication; restarted nodes rejoin as new members (Phase 1). Disk persistence (Phase 2) is scheduled after Phase 6. |
| D2 | **Client languages** after Java? | ❓ Open. Driven by your consumers. Suggest one more (Go, Python, TypeScript or .NET) once the client spec is stable. Needed by Phase 9. |
| D3 | **Value model.** | ✅ Decided 2026-11-30: a single `byte[]` per key with optional metadata, after checking that nothing (partitioning included) depends on the field map. |
| D4 | **"Expire to a consistent store."** Which store, and is it in scope? | ❓ Open. Suggest deferring until after Phase 8, behind a store interface. |
| D5 | **Deployment target.** Kubernetes, VMs, or both? | ⏸ Deferred 2026-11-30 until Phase 10. Phase 5 ships one basic Docker image that runs a whole cluster (docker-compose); no Helm chart, Kubernetes manifests or systemd unit until this is decided. |
| D6 | **JDK floor.** | ✅ Decided 2026-11-30: Java 17. |
| D9 | **Membership and discovery.** | ✅ Decided 2026-11-30: the cluster agrees on membership through Raft, with each member's addresses in the membership entries; nodes find the cluster through seed addresses; join, leave and remove are commands (Phase 5). |
| D10 | **Failed nodes.** | ✅ Decided 2026-11-30: no automatic replacement. A person or outside tool removes a dead node and adds capacity. The one automatic case is a restarted process replacing an older incarnation of the same name. |
| D11 | **Client authentication.** | ✅ Decided 2026-11-30: out of scope for now; a documented known limitation. Clients get TLS encryption only. |
| D8 | **Where Jepsen runs.** | ✅ Decided 2026-11-30: Docker, with the Jepsen control node as one more container (Jepsen's standard Docker setup), so it runs locally like the rest of the build. As built in Phase 5, the DB nodes are Debian containers with sshd, iptables and libfaketime running the same server jar as the image (the slim image has none of those, and Jepsen drives nodes over SSH). |
| D7 | **Eviction order** under a memory limit. | ✅ Defaulted 2026-11-30 (Phase 3): least recently written, computed from the log so replicas agree with no extra entries. True LRU (least recently read) is possible later by having the leader propose evictions, since reads aren't replicated. Change it if your workloads need LRU. |

### 6. Working agreement

- Work happens on `finish-ant` in reviewable steps, each with its tests. This file's status section gets updated as phases land.
- No phase is declared done without its exit tests passing in CI. Test counts are reported as-is, including failures.
- Anything that changes the consensus core needs a simulator run plus a reintroduced-bug check before merge.

## Status

| Phase | State |
|---|---|
| Evaluation | Done (this document) |
| 0 Foundation | ✅ Done 2026-11-30 |
| 1 Raft core + simulator | ✅ Done 2026-11-30 (100,000 seeds, 0 failures) |
| 3 Cache state machine | ✅ Done 2026-11-30 (100,000 seeds, 0 failures; all 3 cache mutations caught) |
| Hardening after Phase 3 | ✅ Done 2026-11-30 (H1–H4 fixed; H5–H10 assigned to later phases) |
| 4 Wire protocol and networking | ✅ Done 2026-11-30 (gRPC with mTLS; H5, H6 numbers and H8; fuzzing; Toxiproxy tests with linearizability checks) |
| 5 Server process, single Raft group | ✅ Done 2026-11-30 (membership through Raft, join/leave/remove, restarts as new incarnations, admin CLI, metrics, Docker image; Testcontainers suite and first Jepsen run pass; H7 and Jepsen part of H10) |
| 6 Java client + client spec | ✅ Done 2026-11-30 (CLIENT.md; reference client; 21-scenario conformance suite, 8 client mutations caught; load generator on the real client; H6 numbers and compaction stall fixed, H7 done, H9 pipelining not needed) |
| 10 SRE and production hardening | 🟡 Early parts done 2026-11-30 (chaos game day and 10-minute soak pass; runbooks; Jepsen rerun with frequent compaction; a client and a transport bug fixed; the reference CLI, `raftcache-cli`). Multi-host, 72 h soak, dashboards and the rest wait on Phases 2 and 7–9 and D5 |
| 2, 7–9 | Not started. Next up is Phase 2, disk (D1). D2, D4 and D5 aren't needed until Phase 9 or later. |
