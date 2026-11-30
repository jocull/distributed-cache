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
| `raftcache-sim` | A deterministic simulator that runs whole clusters, each node running the real cache, in virtual time with injected faults, and checks safety, linearizability and liveness |

The original prototype (its Raft, topology and partitioned map) was replaced by these modules; git history keeps it.

Building and testing
=====================

Requires JDK 17 or newer and Maven 3.8+.

```sh
mvn verify          # build, run all tests, SpotBugs and the whitespace check
mvn spotless:apply  # fix whitespace problems
```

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
```

Every run is reproducible from its seed: a failing seed replays identically.
