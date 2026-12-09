# Jepsen Test Harness — Spec

**Status:** ACTIVE (2026-12-09) — spec for the real-Jepsen consistency gate against a
5-node Docker cluster of RaftCache. Supersedes the stale-read *exception* documented in
`HARDENING-PLAN.md` gap 1: with the reads-via-Raft change below, stale reads are no
longer a legal outcome, and the gate checks that with the strict checker.

**Consistency bar.** Linearizability, per key, per the Jepsen 0.3.x way: the register
checker (`knossos.model/register` + `jepsen.checker/linearizable`, split into per-key
subhistories by `jepsen.independent/checker`). Jepsen 0.3.x has **no state check**
(`get-state!` no longer exists) — linearizability is the sole consistency bar.

**Environment.** arm64 Debian 13, 4 CPU, 7.9 GiB RAM, 32 GB free disk. Java 25,
Maven 3.9.9 (offline-capable; all deps in `~/.m2`), Docker 29 + Compose v5. Passwordless
`sudo` (needed for `iptables`). No lein/clj binaries — the harness runs as plain
`clojure.main` over a Maven-resolved classpath.

---

## 1. Topology — 5 nodes

`docker-compose.jepsen.yml` (new file, based on `docker-compose.yml`):

- 5 services `node1..node5`, same image `raftcache`, same `networks: [raftcache]`.
- Per-node: `--port 910N --host 0.0.0.0 --address nodeN:910N --peers <all others> --id node-N`,
  published `910N:910N`, `JAVA_TOOL_OPTIONS=-Dnode.awaitPeersBeforeStart=true -Xmx320m -Xms128m`.
- Quorum = 3/5. Kill 2 ⇒ cluster still commits. Kill 3 ⇒ no quorum; the majority side
  survives and re-replicates (in-memory state: a killed node is empty on restart —
  documented, deliberate design).
- Memory budget: 5 × ~300 MB JVMs + ~1 GiB harness JVM + host overhead + the unrelated
  `web-scrape` container (~1.5 GB, never touched) must fit in 7.9 GiB. The
  `-Xmx320m` cap is what makes that hold; the harness JVM is capped at `-Xmx1g`
  (Jepsen's default `-Xmx32g` would OOM this host).

## 2. Harness module — `jepsen/` in this repo

Maven module (added to the root `pom.xml` `<modules>`; independent groupId
`com.github.jocull`, artifact `raftcache-jepsen`):

- **Deps:** `jepsen:jepsen:0.3.16` (repo.clojars.org; pulls clojure 1.12.7, knossos
  0.3.17, `io.jepsen/generator:0.1.9` transitively) + `com.github.jocull:raftcache-client:0.1-SNAPSHOT`
  (local `~/.m2`). Nothing else.
- **Sources** (`src/clj`):
  - `raftcache.client` — the Jepsen `jepsen.client/Client` impl over the Java
    `RemoteCacheClient` (§3).
  - `raftcache.net` — custom `jepsen.net.proto/Net` + `PartitionAll` via host-side
    `sudo iptables` on the `DOCKER-USER` chain (§4).
  - `raftcache.db` — `jepsen.db/DB` (`setup!`/`teardown!` no-ops over `noop`),
    `Kill` (`kill!`/`start!` = host `docker kill`/`docker start`), and `LogFiles`
    (node stdout for forensics).
  - `raftcache.nemesis` — `node-start-stopper` targeter + the partitioner wrapper.
  - `raftcache.tests` — the test definitions (§5).
  - `raftcache.runner` — `clojure.main` entrypoint: builds the test map, calls
    `jepsen.core/run!`, prints the results.
- **Run:** `mvn -o -B -pl jepsen dependency:build-classpath` → `java -Xmx1g -cp <cp>:jepsen/target/classes clojure.main -m raftcache.runner <test-name>`
  (heap-capped; results land in `jepsen/jepsen-data/<name>-<timestamp>/` — `.jepsen`
  fressian + `results.edn`, gitignored except `results.edn` which is the evidence).

## 3. Driver contract (the part Jepsen holds us to)

- **One client per worker thread** (the Java client is thread-safe, but one instance
  per thread keeps per-thread leader caches disjoint). `open!` constructs
  `RemoteCacheClient(List<NodeAddress>)` with `:nodes` = `localhost:9101..9105`;
  `close!` = `client.close()`. `jepsen.client/is-reusable?` = false (fresh client per
  process assignment — the interpreter closes/reopens on process change).
- **Value codec.** Register value = a long; encoded as an 8-byte big-endian `byte[]`
  under the map key `"v"` of `put(key, Map<String,byte[]>)`; decoded from
  `KeyDataOutput.getData().get("v")`; absent/empty ⇒ `nil`. This is exactly the
  register template's `rand/long 5` value domain.
- **Ops.** `:write` = `client.put(key, {"v" v})` — idempotent (same key→same value is
  a re-SET, safe to blind-retry on the leader). `:read` = `client.get(key)`.
  Invoke `:read` carries `:value [k nil]` (the `tuple` form, value actually read
  nil; the completion replaces it with the value read — the register template's
  documented pattern). Completion = `(tuple k v)`.
- **Failure mapping** (driver catches from the future's `.get(timeout)` / `.join()`):
  - `NoLeaderException` ⇒ `{:type :fail, :value :timeout}` — retryable, and **bare
    value** (not a tuple) so it lands in *every* subhistory, where the WGL treats
    `:fail` as don't-care.
  - `TimeoutException` (terminal cause, may ride under the client's unchecked wrapper)
    ⇒ `{:type :fail, :value :timeout}` — same treatment.
  - Anything else (`IllegalStateException` closed, `IllegalArgumentException`) ⇒
    `{:type :fail, :value :error}` — a driver bug, must not happen.
  - `nil` read ⇒ `(tuple k nil)` ok-completion (a legitimate register miss).
  - Success ⇒ `{:type :ok, :value (tuple k v)}`.
- **Generator shape** (register template, pinned from `linearizable_register.clj`):
  `:generator (gen/clients (gen/reserve 1 r (gen/mix [w])) (gen/nemesis (gen/mix [{:f :start} {:f :stop}])))`
  wrapped by `independent/concurrent-generator` with **group-size 2** — exactly
  1 read + 1 write per key (the `reserve 2 r` form would make *both* threads
  readers). `independent/concurrent-generator` asserts
  `= thread-count (* group-size group-count)`, so `:concurrency` must be 10
  (5 keys × 2) — the default (`:concurrency` = node count = 5) fails the assert.
  Keys = `rand/long` from `(range)`.
- **Checker:** `(independent/checker (checker/linearizable {:model (model/cas-register)}))`.

## 4. Nemeses and network partitioning

- **Kills.** `jepsen.nemesis/node-start-stopper` with a targeter (`random` / `all-nodes`).
  Its `start!`/`stop!` run host-side and shell out to `docker start`/`docker kill` on
  the container resolved from `localhost:PORT` (`docker ps` port match — the same
  lookup `jepsen.control.docker` uses; we do it ourselves with `clojure.java.shell/sh`).
  A kill wipes that node's in-memory state (documented; quorum 3/5 must survive).
- **Partitions.** Custom `Net` impl (jepsen.net's own can't parse `host:port`):
  - `drop!(net, src, dst)` ⇒ host-side `sudo iptables -I DOCKER-USER -s <srcIP> -d <dstIP> -p tcp -j DROP`
    (and the reverse direction); container IPs from `docker inspect`.
  - `heal!(net)` ⇒ `sudo iptables -F DOCKER-USER`.
  - `slow!`/`flaky!`/`fast!`/`shape!` ⇒ no-ops (out of scope).
  - `PartitionAll/drop-all!` ⇒ expand the grudge map `{dst [srcs]}` into per-pair
    `drop!` (jepsen.net's fallback semantics), remember nothing else — `heal!` is total.
  - `jepsen.nemesis/partitioner` drives it: `:start` ⇒ `drop-all!(test, grudge)`,
    `:stop` ⇒ `heal!`, `setup!` ⇒ `heal!`.
  - Host-side rules only affect inter-container traffic on the bridge; the harness's
    published-port traffic (9101–9105) is unaffected.

## 5. Test suite (each one a `run!` with its own name ⇒ its own store dir)

| name | what it proves |
|---|---|
| `register` | single key, mixed W/R, no nemesis — baseline linearizability + harness sanity |
| `register-multi` | 5 concurrent keys (group-size 2, concurrency 10), occasional kill of a random node |
| `kill-leader` | repeated random-node kills (targeter `all-nodes`) — failover under load, read/write survive |
| `partition-halves` | partition all vs all (grudge `{nil [all nodes]}` ⇒ each side isolated), then heal — the stale-read gauntlet |
| `partition-random` | one random node isolated, repeat — minority side must fail reads (NOT_LEADER/no-quorum), never serve stale |
| `mixed` | kills + partitions interleaved, 5 keys |

Throughput/latency are *out of scope* for the consistency gate (Jepsen measures them
in passing; the bar is linearizability).

## 6. Reads-via-Raft (the one server+client hardening)

**Problem.** Reads are local-serving on any node (`RaftNodeBehavior.onCacheRead`,
`RaftNodeBehavior.java:440`): a demoted-but-undiscovered leader keeps serving its
stale view after it loses quorum — a stale read, a linearizability violation. Leader-
only reads don't fix it (the demoted leader still believes it's leader); leader leases
only bound the window.

**Fix.** Reads become **read-only Raft log entries** that commit via quorum and are
acked after apply, then the leader resolves the value at the entry's log position:

- New entry type `KeyDataReadInput` (key only), new wire oneof case
  `RaftLog.key_data_read = 8` (append-only rule), codec both directions.
- `StateMachineBridge.applyLog` already **acknowledges and skips** unknown entry
  types while advancing `lastApplied` — a read entry needs no apply logic at all.
- **Leader** (`RaftNodeBehaviorLeader.onCacheRead`, new override):
  `self.submit(new KeyDataReadInput(key)).whenComplete(...)` — the future completes
  only after `commit → publish(LogsCommitted) [synchronous apply] → notifyCommitted`
  (verified order at `RaftNodeBehaviorLeader.java:601-607`), so at completion time
  `self.cacheReader()` reflects the log state **at and before the read's index**:
  read the value, reply `found`+value or not-found. On error (stepped down, quorum
  lost) reply `NOT_LEADER` — the client rotates.
- **Non-leaders** (base `onCacheRead`, follower/candidate): reply `NOT_LEADER`
  (mirroring the write verbs' `leaderHint()` reply) instead of serving local.
- **Wire:** `CacheReadResponse` gains `CacheStatus status` (UNSPECIFIED = legacy,
  OK, NOT_LEADER) + optional `leader_hint`; POJO gains `status()` accessors.
- **Client** (`RemoteCacheClient.attemptRead`): a `NOT_LEADER` reply abandons the
  cached leader (same hygiene as a timed-out hop) and rotates to the next candidate —
  never trusts `found`/`value` when status is NOT_LEADER.
- **Why strictly linearizable.** A read's value is the state at the read's committed
  log index — a total order every replica shares. Under partition, the minority-side
  old leader *cannot commit* the read entry (no quorum) ⇒ the read future never
  completes ⇒ client-side timeout ⇒ typed `NoLeaderException`/timeout ⇒ the driver
  records `:fail`, never a stale value. Reads pay one extra quorum RTT (sub-ms in this
  in-VM cluster) — acceptable for the gate.
- **Costs/tradeoffs (recorded):** read throughput bounded by commit throughput; a
  healthy minority side during a partition fails its reads (correct, by design);
  reads no longer work when the cluster has no quorum (correct, by design).

## 7. Run plan, evidence, hardening loop

1. Land §6 in `raftcache-{core,server,client}` (proto + POJO + codec + leader/base
   read dispatch + client rotation), with unit tests incl. a **mutation proof**:
   serve a read from a lagging follower must make a new strict checker test fail
   (per the `HARDENING-PLAN.md` convention).
2. `mvn -o -B install` (all modules) → rebuild the `raftcache` image → `docker compose
   -f docker-compose.jepsen.yml up -d` → 5-node smoke (PUT/GET via the client CLI).
3. Build the `jepsen/` harness module; `register` baseline first.
4. Suites §5 in order; each green ⇒ keep; red ⇒ diagnose (`.jepsen` + node logs via
   LogFiles + the fressian store), fix in the product (preferred) or the harness
   (only if the harness misrepresents ops), re-run. **Never weaken the checker to
   pass.**
5. Commit per phase with its gate green (the repo convention); `results.edn` evidence
   checked in per suite; final full re-run of the suite as the closeout gate.

**Pass criteria (definition of done):** every suite in §5 ends
`{:consistent true :correct true}` under the register linearizability checker, with
kill + partition nemeses, on the 5-node cluster; product mutations that reintroduce a
stale read are caught; harness green on a clean re-run.
