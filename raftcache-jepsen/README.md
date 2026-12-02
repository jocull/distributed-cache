# Jepsen test

An independent check of raftcache's consistency (docs/PLAN.md H10), with
[Jepsen](https://jepsen.io) in Docker (D8): five DB nodes (or seven) and a control node.
Clients use the gRPC stubs generated from `raftcache-proto`, plaintext.

## What it checks

Four workloads run at once, each with its own checker, plus an optional fifth for load (`hammer`). The test passes only if every one does.

| Check | Workload | Fails when |
|---|---|---|
| `registers` | One register per key: read, write, delete, compare-and-set (including put-if-absent), conditional delete. Compare-and-set is a linearizable read and then a put conditional on the version read. | Knossos finds the history isn't linearizable. Absent keys read as -1, so reads of deleted and never-written keys are checked too. |
| `ttl` | Each key is written once with a 4 s TTL (`--ttl-ms`), then read every 200 ms until 3 s after the TTL. | A key reads as absent after its write was acknowledged but before its TTL ran out (counted from when the write was invoked, less 1 s of slack for a deposed leader's stamps). Also fails when a key holds a value it wasn't given. Keys still present after their TTL are only counted (`late-count`), because time without a leader legitimately extends TTLs. |
| `lost-writes` | A stream of unique keys, each written once and never touched again. After every fault is healed, each one is read back. | An acknowledged key is missing or holds the wrong value. |
| `hammer` (with `--hammer-threads N`) | Clients send back-to-back bursts of reads, puts, compare-and-set puts and conditional deletes, each on keys only that client touches, with random values up to `--hammer-max-bytes` (4 KB). One history op is one burst of about a second. | A read doesn't return exactly what the client last wrote there (the same bytes at the same version, or absent), or a compare-and-set or conditional delete at the version it last wrote is refused. A write whose outcome is unknown retires its key, since it may still apply later; keys expire after 10 minutes. |
| `convergence` | At rest, every node's state digest, taken when all nodes are at the same applied index. | The replicas differ, or they never line up at one index. |

## Faults

The nemesis runs episodes. Each episode starts up to `--max-faults` faults (default 3) a few
seconds apart, at most one of each kind, holds them for `--nemesis-interval` seconds, heals
them all, and then stays quiet for the same time.

| Kind | Faults (`--faults` names) |
|---|---|
| Network cuts (iptables, silently dropped packets) | `start-partition` (random halves), `ring` (each node sees a majority, but no two see the same one), `bridge` (two halves plus one node that sees both), `isolate-leader`, `leader-deaf` (the leader drops what others send it), `leader-mute` (the others drop what the leader sends) |
| Packet faults (tc netem, on up to a minority of nodes) | `packet`: a random mix of delay with jitter, loss, duplication, reordering, corruption and a 1 Mbit/s link |
| Pauses (SIGSTOP/SIGCONT) | `pause` (one node), `pause-leader`, `pause-majority` |
| Clocks (libfaketime) | `bump-clock`: some nodes' wall clocks jump an hour to a day, either way |
| Crashes, up to a minority at once | `kill` (`kill -9`; each restart is a new incarnation that must replace the old) and `leave` (SIGTERM: the node leaves the cluster, then rejoins) |

Crashes never take down more than a minority (2 of 5, 3 of 7). raftcache keeps its state in
memory, so losing a majority at once loses data by design (D1). Partitions and pauses keep
memory, so they may cover a majority. After a crash, the episode ends by restarting the nodes
and waiting until each one is a member and every old incarnation has been replaced. That way
the next crash starts from a whole cluster.

The network cuts drop packets, they don't refuse them, so connections hang instead of failing
fast. Over TCP a one-way cut (`leader-deaf`, `leader-mute`) also loses the acknowledgements, so
data keeps flowing the open way only until the sender's TCP gives up.

`--max-faults 1` gives one fault at a time, as the test did before. Packet corruption on
plaintext peer links reaches the server only if TCP's checksum misses it.

## Running it

```sh
raftcache-jepsen/run.sh                         # 5 nodes, 180 s; results in docker/store/latest
raftcache-jepsen/run.sh --db-nodes 7            # 7 nodes (must come first)
raftcache-jepsen/run.sh --time-limit 600 --max-faults 2
raftcache-jepsen/run.sh --faults ring,bridge,leader-deaf,leader-mute
raftcache-jepsen/run.sh --compact-every 20      # snapshot every 20 entries: compaction and snapshot installs under every fault
raftcache-jepsen/run.sh --mutation IGNORE_VERSION_CHECK   # a reintroduced bug: must fail
raftcache-jepsen/run.sh --db-nodes 7 --time-limit 28800 --hammer-threads 16 \
  --node-heap 384m --add-rate 5                 # 8 hours under load (see below)
mvn -Pjepsen verify                             # the same, from Maven
```

`run.sh` first runs the checkers' unit tests (`test/`), which give each checker small
hand-written histories it must pass or fail. `raftcache-jepsen/test.sh` runs only those, in
about a minute, with no DB nodes.

`results.edn` in `docker/store/latest/` has one entry per check (`:registers`, `:ttl`,
`:lost-writes`, `:hammer`, `:convergence`), and `:valid? true` overall means a pass. Each node's log, its
final `/metrics` (transport drops and rejections, elections, compactions) and `raftcache status`
are saved under `docker/store/latest/nN/`.

Each register key gets `--rate` requests a second (default 100) across its clients, and the
lost-writes stream adds `--add-rate` keys a second (default 20). The register rate needs to be
high: a compare-and-set reads and then puts conditionally, and a bug there only shows when
another write lands between the two. At 20 a second, a run with `IGNORE_VERSION_CHECK` passed.

Not every reintroduced bug shows up here. `SKIP_UP_TO_DATE_CHECK` needs an out-of-date node to
win an election, which restarted nodes (empty learners) and pre-vote make rare; the simulator
catches it. `WALL_CLOCK_STAMPS` fails the `ttl` check, and `IGNORE_VERSION_CHECK` fails
`registers`.

The registers can't take much more load: Knossos checks each key's history, and the
independent checker holds every register op in memory for that. For load, add hammer clients:
on 7 nodes, 16 of them send about 8,000 requests a second (most of an 18-core machine) while
adding only one history op per client a second. `--node-heap` sets the servers' `-Xmx` (512m).

Memory is what limits long runs. Under hammer load each server's heap fills to its `-Xmx`, plus
about 150 MB outside the heap, and the lost-writes keys are never deleted. Seven 512m nodes
come to about 5 GB, more than a Docker VM with 8 GB and other containers can spare. For 8
hours, `--node-heap 384m --add-rate 5` keeps the seven near 3 GB (about 144,000 lost-writes
keys by the end). The last phase stops the servers (saving their metrics and status first),
so that Jepsen has the memory to write the history and check it.

An 8-hour history holds about 14 million ops, 11 million of them on about 56,000 register
keys. The checkers run one at a time, and the registers are split and checked 2,000 keys at a
time, so that the control node's heap (`JEPSEN_HEAP`, default 4g) holds one batch, not the whole
history. Runs over an hour also leave out the latency graphs and the registers' HTML timelines.
The control container is capped at `CONTROL_MEM` (default 5g). If the analysis still fails,
check the stored run again on its own, with no DB nodes running:

```sh
cd raftcache-jepsen
CONTROL_MEM=4g docker compose -f docker/compose.yaml -p raftcache-jepsen run --rm --no-deps -T \
  -e JEPSEN_HEAP=3g control lein run analyze -t /jepsen/store/raftcache/<run directory>
```

The client concurrency is fixed by the workloads: two groups of `--per-key-concurrency`
register clients (5 each), 3 TTL clients, 2 lost-writes clients and the hammer clients. Jepsen's `--concurrency`
option is ignored.

Don't rebuild `raftcache-server` while a run is going: the nodes run the jar from
`raftcache-server/target`, and replacing it under running JVMs invalidates the run.

On a network that intercepts TLS, set `EXTRA_CA_CERT` to the interceptor's CA certificate (PEM)
so the control node can download Jepsen. The exit status is 0 only when Jepsen finds the
history valid.
