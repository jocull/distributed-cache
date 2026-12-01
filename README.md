What is this?
================

A crazy experiment to see if I can throw together a distributed data map with a few goals:

- Very simple API
  - It will only support a few operations to get and set data
  - Ability to expire data out of the map to a consistent store (synchronously)
- Safe and consistent data handling
  - Strongly consistent reads
  - Writes that completely succeed or completely fail - no acknowledged writes lost even in node failure
  - Synchronous replication for failover consistency ([Raft protocol](https://raft.github.io/))
- Code kept as simple, understandable, and maintainable as possible
  - Clear locking where necessary
  - Immutable data structures wherever possible
    - Data that doesn't change is safer and more understandable
    - Prefer on-heap memory to support frequent allocation and replacement of immutable structures
    - Let the garbage collector do what it does best
      - Be aware that G1 GC may not do well with [humongous object allocations](https://dzone.com/articles/whats-wrong-with-big-objects-in-java)
      - Possibly experiment with [ZGC](https://wiki.openjdk.org/display/zgc/Main) if pause times or large objects become problematic
- Mesh network clustering
  - Simple topology discovery mechanisms
  - Support replications, failovers, rebalancing partitions

But will it blend?
=====================

All of these are stretch goals and are probably crazy. I have no idea if I'll ever finish this.

Development phases
=====================

1. Basic Raft protocol
   - Mock networks for simplicity and ease of testing
   - Serialization work avoided with simple message classes for development
   - Tests to create latency, failure scenarios, debug and grow API
2. Basic state machine, fed by Raft protocol
    - A simple hash map, fed and maintained by Raft logs
3. Node communication over network
    - Serialization work, protocol, message design, connection durability, etc
4. Non-partitioned distributed cache
    - A simple single shard implementation
5. Partitioned distributed cache without the ability to repartition
    - An expansion of the above where sharding is now supported
    - Avoids any work to live repartition the data because it's complicated
6. Partitioned distributed cache with the ability to repartition
    - Complete the above with the ability to finally add and remove shards from the cluster

Where it stands
=====================

The plan to finish the project, with an evaluation of the original code, lives in
[docs/PLAN.md](docs/PLAN.md). Its phase numbering supersedes the list above.

| Module | What it is |
|---|---|
| `raftcache-core` | The Raft consensus core: a pure, single-threaded state machine with no threads, clocks, I/O or dependencies |
| `raftcache-cache` | The cache state machine every replica applies: versioned values with metadata, compare-and-set, TTL on a replicated clock that wall-clock jumps can't move, memory-bounded eviction, limits set through the log, client sessions for exactly-once retries, snapshots |
| `raftcache-proto` | The wire protocols as versioned protobuf schemas (peer, client, admin, and the conformance driver), with golden byte vectors; rules in [docs/PROTOCOL.md](docs/PROTOCOL.md) |
| `raftcache-transport` | The gRPC peer transport (mutual TLS, certificates that must name their node, frame limits, drop-on-backpressure, reconnects with jitter), validation of every decoded message, and the client and admin API services |
| `raftcache-client` | The Java reference client: discovery from seeds, leader routing, retries under sessions so a write applies at most once, timeouts and error kinds, as [docs/CLIENT.md](docs/CLIENT.md) specifies; the admin API; and `raftcache-cli`, a `redis-cli`-style command-line client ([docs/CLI.md](docs/CLI.md)) |
| `raftcache-server` | The server process and the `raftcache` CLI: `CacheNode` (one Raft group and its cache on a single thread), joining through seeds, leaving, restarts as new incarnations, configuration, metrics, health checks, tracing, JSON logs |
| `raftcache-sim` | A deterministic simulator that runs whole clusters, each node running the real cache, in virtual time with injected faults, and checks safety, linearizability and liveness |
| `raftcache-it` | Real nodes over real sockets with network faults from Toxiproxy (needs Docker; skipped without it), checking client histories for linearizability |
| `raftcache-conformance` | The client conformance suite: a real cluster behind fault-injecting proxies, driving any client through a small driver service |
| `raftcache-fuzz` | Coverage-guided fuzzing (Jazzer) of every decoder that takes outside bytes |
| `raftcache-bench` | JMH microbenchmarks, the peer transport benchmark, an open-loop load generator on the real client, and the cluster probe and metrics sampler for chaos and soak runs (not run by the build, apart from unit tests) |
| `raftcache-containers` | Real clusters of the Docker image under faults and membership changes, with client histories checked for linearizability (`-Pcontainers`) |
| `raftcache-jepsen` | A Jepsen test in Docker: Knossos-checked registers under partitions, kill -9, pauses, membership changes and clock jumps (`-Pjepsen`) |
| `docker/` | The Docker image, a three-node compose cluster, a development CA script, the tools image, and the chaos game day and soak (`docker/chaos/`; see [docs/RUNBOOKS.md](docs/RUNBOOKS.md)) |

The original prototype (its Raft, topology and partitioned map) was replaced by these modules; git history keeps it.

**New here? [docs/GETTING_STARTED.md](docs/GETTING_STARTED.md)** takes you from a fresh clone to a three-node cluster in Docker with the command-line client connected, certificates included, in about five minutes.

Running a cluster, the configuration reference, membership changes, monitoring and known limitations: [docs/OPERATIONS.md](docs/OPERATIONS.md). The wire protocols: [docs/PROTOCOL.md](docs/PROTOCOL.md). What a client must do, and the Java client: [docs/CLIENT.md](docs/CLIENT.md).

```sh
docker/dev-ca.sh                                       # development certificates
mvn -q package -DskipTests -pl raftcache-server -am
docker build -f docker/Dockerfile -t raftcache:dev raftcache-server/target
docker compose -f docker/compose.yaml up -d            # three nodes: one bootstraps, two join
docker compose -f docker/compose.yaml exec n1 raftcache members
```

[OPERATIONS.md, Quick start](docs/OPERATIONS.md#quick-start-docker) walks through the rest: the command-line client against this cluster, load, crashes, joins and teardown. To try it straight away:

```sh
mvn -q package -DskipTests -pl raftcache-client -am
set -a; . docker/cli.env; set +a                       # seeds, certificates, and a map from n1:7001 to localhost:17001
bin/raftcache-cli                                      # a redis-cli-style prompt: put, get, status, loop, ... (docs/CLI.md)
```

Using the Java client:

```java
try (RaftCacheClient cache = RaftCacheClient.builder().seeds("cache-1:7001", "cache-2:7001")
        .tls(Path.of("ca.pem")).build()) {
    PutResult r = cache.put("greeting", "hello");                // Written(version)
    Optional<Entry> e = cache.get("greeting");                   // linearizable
    cache.compareAndSet("greeting", e.get().version(), "hi".getBytes(UTF_8));
}
```

Building and testing
=====================

Requires JDK 17 or newer and Maven 3.8+. **[docs/TESTING.md](docs/TESTING.md) has a TL;DR of every test, stress, chaos and soak tool**, with options and where results go.

```sh
mvn verify               # build, run all tests, SpotBugs and the whitespace check
mvn spotless:apply       # fix whitespace problems
mvn -Pcontainers verify  # also the Testcontainers suite on the real image (minutes; needs Docker)
mvn -Pjepsen verify      # also the Jepsen test in Docker (minutes; see raftcache-jepsen/README.md)
docker/chaos/gameday.sh  # the chaos game day on a Docker cluster under load (about 5 minutes)
docker/chaos/soak.sh     # a soak with periodic faults and drift checks (10 minutes; --duration 72h)
```

The Toxiproxy tests in `raftcache-it` need Docker and are skipped without it.

The test suite runs a 200-seed simulation sweep. Run larger sweeps with `SimRunner`:

```sh
mvn -q install -DskipTests
CP=raftcache-sim/target/classes:raftcache-cache/target/classes:raftcache-core/target/classes

# 100,000 seeds across 3-, 5- and 7-node clusters, in parallel
java -cp $CP com.github.jocull.raftcache.sim.SimRunner --seeds 100000 --nodes 3,5,7

# replay one seed with a full event trace
java -cp $CP com.github.jocull.raftcache.sim.SimRunner --replay 1234 --trace

# check the simulator still catches a deliberately re-introduced bug
java -cp $CP com.github.jocull.raftcache.sim.SimRunner --seeds 1000 --mutation COUNT_REJECTED_VOTES
java -cp $CP com.github.jocull.raftcache.sim.SimRunner --seeds 300 --mutation SKIP_SESSION_DEDUP
java -cp $CP com.github.jocull.raftcache.sim.SimRunner --seeds 300 --mutation WALL_CLOCK_STAMPS

# the heavy profile: 10,000 keys, values up to 1 MB, minute-long runs (memory hungry: few threads)
java -Xmx24g -cp $CP com.github.jocull.raftcache.sim.SimRunner --heavy --seeds 300 --threads 6 --fault-ms 30000 --heal-ms 30000
```

Every run is reproducible from its seed: a failing seed replays identically.

Fuzzing and benchmarks:

```sh
# fuzz one decoder (peerFrames, clientRequests, logEntries, snapshots); a plain build only replays the corpus
JAZZER_FUZZ=1 mvn -pl raftcache-fuzz test -Dtest='DecoderFuzzTest#peerFrames' -Djazzer.max_duration=300s

# benchmarks
mvn -q install -DskipTests
mvn -q -pl raftcache-bench dependency:build-classpath -Dmdep.outputFile=bench.cp
BCP=raftcache-bench/target/classes:$(cat raftcache-bench/bench.cp)
java -cp $BCP org.openjdk.jmh.Main CacheBenchmark
java -cp $BCP com.github.jocull.raftcache.bench.TransportBenchmark
# open-loop load through the real client: against three in-process nodes, or a running cluster
java -cp $BCP com.github.jocull.raftcache.bench.LoadGenerator --local 3 --rate 5000 --duration 30
java -cp $BCP com.github.jocull.raftcache.bench.LoadGenerator --seeds h1:7001,h2:7001 --tls ca.pem client.pem client-key.pem
```

The client conformance suite runs in the plain build against the Java client; to run it against another client's driver (docs/CLIENT.md §10):

```sh
mvn -pl raftcache-conformance -am verify -Dconformance.driver="python3 my-driver.py"
```
