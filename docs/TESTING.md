# Testing, stress and chaos

Every way raftcache gets tested, from the unit tests to the chaos game day. Runbooks for real incidents are in [RUNBOOKS.md](RUNBOOKS.md); results and history are in [PLAN.md](PLAN.md).

## TL;DR

| What | Command | Time | Needs | Proves |
|---|---|---|---|---|
| **The build** (the CI gate) | `mvn -B -ntp clean verify` | ~2.5 min | JDK, Maven | Unit tests, a 200-seed simulation, conformance, fuzz corpus replay, SpotBugs, formatting |
| Simulator sweep | `SimRunner --seeds 100000 --nodes 3,5,7` | ~3 min | JDK | Safety, linearizability and liveness under every fault, in virtual time |
| Fuzzing | `JAZZER_FUZZ=1 mvn -pl raftcache-fuzz test ...` | as long as you like | JDK | Decoders reject bad bytes instead of crashing |
| Container suite | `mvn -Pcontainers verify` | minutes | Docker | The real image: clusters, faults, membership changes, linearizable histories |
| **Jepsen** | `raftcache-jepsen/run.sh [--db-nodes 7]` | ~7 min | Docker | Independent checks (linearizable registers with deletes, TTLs never early, no lost acknowledged write, identical replicas) under up to three overlapping faults: partitions of every shape, packet loss, corruption and delay, kills, pauses, leaves, clock jumps |
| Jepsen checkers' unit tests | `raftcache-jepsen/test.sh` | ~1 min | Docker | Each checker (hammer, batched registers, in-turn) passes and fails hand-written histories; also run first by `run.sh` |
| Jepsen, compaction under faults | `raftcache-jepsen/run.sh --compact-every 20` | ~7 min | Docker | The same, snapshotting every half second |
| **Chaos game day** | `docker/chaos/gameday.sh` | ~5 min | Docker | Ten failure scenarios under load: recovery time, errors, latency, identical replicas, no lost writes |
| **Soak** | `docker/chaos/soak.sh` | 10 min (`--duration 72h`) | Docker | Steady load and periodic faults with no leaks, drift or slowdown |
| Load / stress | `LoadGenerator --local 3 --rate 30000` | you choose | JDK | Throughput and latency through the real client, open loop |
| Trying it by hand | `bin/raftcache-cli` ([GETTING_STARTED.md](GETTING_STARTED.md), [CLI.md](CLI.md)) | minutes | JDK, Docker | A three-node Docker cluster from the host: commands, `status`, `check`, and `loop` through crashes, joins and leaves |
| Client conformance | `mvn -pl raftcache-conformance -am verify -Dconformance.driver=...` | ~25 s | JDK | Any client follows [CLIENT.md](CLIENT.md) |

**Pass criteria everywhere:** no acknowledged write lost, every replica identical, the history linearizable (where checked), and the exit status 0.

**Everything heavier than the build runs in Docker.** Jepsen's control node and DB nodes, the chaos cluster, and the load, probe and metrics tools are all containers. The host needs only the JDK and Maven (to build the jars the images use) and Docker. Nothing else gets installed.

**On a network that intercepts TLS**, set `EXTRA_CA_CERT=/path/to/proxy-ca.pem` for the Jepsen runs, so the control node can download its dependencies.

## The chaos game day

```sh
docker/chaos/gameday.sh                                  # every step, 2,000 requests/s
docker/chaos/gameday.sh --steps kill-leader,pause-leader # some steps
docker/chaos/gameday.sh --rate 5000 --fault-seconds 30   # more load, longer partitions and pauses
docker/chaos/gameday.sh --compact-every 50               # snapshots all the time
docker/chaos/gameday.sh --quorum-loss                    # also destroy and recreate the cluster
SKIP_BUILD=1 docker/chaos/gameday.sh                     # reuse the images from the last run
```

What it does: builds the server and tools images and starts a fresh three-node cluster (compose project `raftcache-chaos`, no host ports, so it never clashes with a dev cluster). It starts open-loop load inside the cluster's network, then runs `baseline`, `kill-leader`, `kill-follower`, `partition-leader`, `pause-leader`, `leave-rejoin`, `remove-dead`, `scale-out-in`, `rolling-restart` and `overload`. After each step it holds the load and compares every replica's state digest. At the end it reads back every key it wrote. It stops at the first failed step and tears the cluster down (`--keep` leaves it running).

Output goes to `docker/chaos/out/gameday-TIME/`:

- `report.md`: one row per step (recovery time, requests, errors, outcome unknown, worst write p99, slowest request, replicas identical) and the load summary.
- `events.log`: what happened when, including each replica comparison.
- `load.csv`: one row per second (see [the load generator](#the-load-generator)).
- `load.log`, `overload.log`, and `cluster.log` (every node's log).

Which runbook each step rehearses: [RUNBOOKS.md, The chaos game day](RUNBOOKS.md#the-chaos-game-day).

## The soak

```sh
docker/chaos/soak.sh                                     # 10 minutes, a fault every 2 minutes
docker/chaos/soak.sh --duration 72h --fault-every 600 --rate 5000   # release candidate
docker/chaos/soak.sh --fault-every 0                     # load only, no faults
docker/chaos/soak.sh --faults kill-follower,pause-leader # choose the faults (any game-day step works)
```

The same cluster as the game day, under steady load. A fault comes every `--fault-every` seconds, but none in the last interval, so the run ends at rest. Each node's `/metrics` is sampled every `--sample-every` seconds (default 5) into `metrics.csv`.

It fails if, at the end:

- the replicas differ, or an acknowledged write was lost;
- write latency drifted (median per-second p99, first quarter against last);
- any process's bounded metrics drifted (live data after GC, non-heap memory, threads, open files, client connections, sessions, log entries; first quarter of its life against last). A restarted node is judged as a new process.

Output goes to `docker/chaos/out/soak-TIME/`: `report.txt`, `metrics.csv`, `load.csv`, `events.log`, `cluster.log`. How to read the numbers is in [RUNBOOKS.md, The soak](RUNBOOKS.md#the-soak).

## Jepsen

```sh
raftcache-jepsen/run.sh                                  # 5 nodes, 180 s, every fault, up to 3 at once
raftcache-jepsen/run.sh --db-nodes 7 --time-limit 600    # 7 nodes (--db-nodes must come first)
raftcache-jepsen/run.sh --max-faults 1                   # one fault at a time
raftcache-jepsen/run.sh --faults ring,bridge,leader-deaf,leader-mute,packet
raftcache-jepsen/run.sh --mutation IGNORE_VERSION_CHECK  # a reintroduced bug: must FAIL
raftcache-jepsen/run.sh --db-nodes 7 --time-limit 28800 --hammer-threads 16 --node-heap 384m --add-rate 5   # 8 hours under load
mvn -Pjepsen verify -Djepsen.args="--time-limit 300"
```

Five (or seven) DB nodes and a control node, all in Docker. Four checks run over one history, plus a fifth with `--hammer-threads`:

- **registers:** Knossos checks a register per key with reads, writes, deletes, compare-and-set (including put-if-absent) and conditional deletes.
- **ttl:** no key expires before its TTL.
- **lost-writes:** after every fault is healed, every acknowledged write of a stream of unique keys is still there.
- **convergence:** at rest, all replicas have the same state digest at the same applied index.
- **hammer:** clients send bursts of reads, puts, compare-and-set puts and conditional deletes on keys of their own, as fast as the cluster answers (about 8,000 requests a second on 7 nodes), and every read must return exactly the client's own last write. This is the load test: one history op per burst, so it adds load without adding to what Knossos must check.

The nemesis overlaps up to `--max-faults` faults of different kinds:

- network cuts (random halves, a majority ring, a bridge, an isolated, deaf or mute leader);
- tc-netem packet delay, loss, duplication, reordering, corruption and a slow link;
- pauses of one node, the leader or a majority;
- wall-clock jumps;
- crashes (`kill -9` or leaving) of up to a minority.

Results go to `raftcache-jepsen/docker/store/latest/`: `results.edn` (`:valid? true` is a pass, with one entry per check), `history.txt`, latency plots, and per node in `nN/` the log, final `/metrics` and `raftcache status`. **Don't rebuild `raftcache-server` while a run is going**: the nodes run its jar straight from `target/`. Memory is what limits long runs on an 8 GB Docker VM: the README explains the sizing (`--node-heap`, `JEPSEN_HEAP`, `CONTROL_MEM`) and how to check a stored run again. Details, including each fault: [raftcache-jepsen/README.md](../raftcache-jepsen/README.md).

## The load generator

`LoadGenerator` (raftcache-bench) is open loop: requests start on schedule however fast the cluster answers, and each latency counts from when the request was due, so stalls show in full. It drives the real Java client.

```sh
# from the host, after: mvn -q install -DskipTests
mvn -q -pl raftcache-bench dependency:build-classpath -Dmdep.outputFile=bench.cp
BCP=raftcache-bench/target/classes:$(cat raftcache-bench/bench.cp)
java -cp $BCP com.github.jocull.raftcache.bench.LoadGenerator --local 3 --rate 30000 --duration 60   # in-process cluster
java -cp $BCP com.github.jocull.raftcache.bench.LoadGenerator --seeds h1:7001,h2:7001 --tls ca.pem

# from the tools image, against the dev cluster (docker/compose.yaml). It must run on the compose
# network, docker_default: the nodes advertise n1:7001 etc., which the host can't resolve
docker run --rm --network docker_default -v "$PWD/docker/certs:/certs:ro" raftcache-tools:dev \
  load --seeds n1:7001,n2:7001,n3:7001 --tls /certs/ca.pem --rate 5000 --duration 60
```

| Option | Default | |
|---|---|---|
| `--rate N` | 1000 | Requests per second offered |
| `--duration S`, `--warmup S` | 30, 5 | Seconds measured, after the warm-up; duration 0 runs until stopped |
| `--keys N`, `--value-bytes N` | 10000, 100 | Key space and value size |
| `--reads F`, `--cas F` | 0.5, 0 | Fraction of reads; fraction of writes that compare-and-set |
| `--max-sessions N`, `--max-in-flight N` | 32, 2000 | Client session pool; requests outstanding at once |
| `--local N`, `--compact-every N` | | Start N nodes in-process instead of `--seeds` |
| `--tls CA [CERT KEY]` | | TLS, optionally with a client certificate |
| `--csv FILE` | | Append one row per second: reads, writes, p50/p99, max, errors by kind |
| `--hold-file F`, `--stop-file F` | | Pause while F exists (requests due meanwhile are skipped, not delayed); stop when F appears |
| `--verify` | | At the end, read every written key; exit 1 if any acknowledged write was lost |

Recorded numbers (Phase 6, one laptop, three server processes): p99 0.34 ms at 10,000/s, 1.9 ms at 30,000/s, saturated at 40,000/s.

## Looking at a cluster from the tools image

`probe` (`ClusterProbe`) asks every node at once over the admin API, so it needs an admin certificate:

```sh
docker run --rm --network docker_default -v "$PWD/docker/certs:/certs:ro" raftcache-tools:dev \
  probe healthy --voters 3 --nodes n1:7001,n2:7001,n3:7001 --tls /certs/ca.pem /certs/admin.pem /certs/admin-key.pem
```

| Command | |
|---|---|
| `probe leader` | The leader's node name |
| `probe member-id NAME` | The current id (`name#incarnation`) of a member |
| `probe healthy --voters N [--timeout S]` | Waits for one agreed leader, N voters, no learners, everyone caught up, one incarnation per name; prints how long it took |
| `probe converged [--timeout S]` | Waits for every node to reach the same applied index, then compares state digests (hold writes first) |

`soak-metrics sample --nodes n1:7002,... --csv F` samples node metrics; `soak-metrics report --csv F` judges drift. Build the image with `mvn -q package -DskipTests -pl raftcache-bench -am && docker build -f docker/tools.Dockerfile -t raftcache-tools:dev raftcache-bench/target` (the chaos scripts do this for you).

## Cleaning up

The chaos scripts remove their containers and volumes when they finish (unless `--keep`). For a kept or interrupted run, use `docker compose -p raftcache-chaos -f docker/compose.yaml -f docker/chaos/compose.yaml --profile load --profile extra down -v`; Jepsen's `run.sh` cleans up after itself. Output directories (`docker/chaos/out/`, `raftcache-jepsen/docker/store/`) are gitignored; delete them whenever you like. The images (`raftcache:dev`, `raftcache-tools:dev`, `raftcache-jepsen-*`) stay for reuse; `docker image rm` them to reclaim space.
