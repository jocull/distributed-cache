# Runbooks

What to do when a raftcache cluster misbehaves, and the chaos game day and soak that exercise these procedures. Configuration, commands and metrics are in [OPERATIONS.md](OPERATIONS.md); the client's view of failures is in [CLIENT.md](CLIENT.md).

Each runbook names the game-day step that rehearses it. Every testing tool, with its options, is in [TESTING.md](TESTING.md). A step that can't be rehearsed yet says so.

**Before anything else**, remember the two facts that shape every procedure here:

- **State is in memory** (D1). A node that stops loses its copy, and a restarted node is a new member that copies the state from the others. Losing a majority of voters at once loses the data.
- **Nothing replaces a dead node automatically** (D10). A crashed process that Docker (or systemd, or Kubernetes) restarts rejoins by itself. A machine that is gone needs a person, or an outside tool, to remove it and add capacity.

## Looking at the cluster

[`raftcache-cli`](CLI.md) asks the whole cluster at once and works from any host with an admin certificate: `raftcache-cli status` (every member's role, indexes and lag in one table), `status --digest` (do the replicas agree?), `check --wait 60s` (exit 0 once there is one agreed leader and every voter is caught up), `members`, and `loop` (watch a client ride through a failure). Every maintenance step below has a `raftcache-cli` form too: `remove`, `transfer-leadership`, `leave --node`, `snapshot`, `set-limits`.

The server's own admin commands run on a node (inside a container, the node's own certificate is used), or from a host with an admin certificate (`--cert`, `--key`, `--ca`, `--node HOST:7001`); they ask one node at a time.

| Question | Command or signal |
|---|---|
| Who leads, and is everyone caught up? | `raftcache members`: voters and learners; on the leader, each member's match index against the commit index |
| What does this node think? | `raftcache status`: role, term, leader, indexes, state (`JOINING`, `MEMBER`, `LEAVING`, `STOPPED`) |
| Do the replicas agree? | `raftcache status --digest` on every node: replicas at the same applied index must show the same digest |
| Is a node serving? | `GET :7002/health/ready` is 200 for a voter that knows a leader; `/health/live` is 200 while the process runs |
| Is the cluster churning? | `raftcache_raft_elections_started_total` and `raftcache_raft_leaderships_won_total` climbing |
| Is a follower falling behind? | `raftcache_raft_follower_lag{member}` on the leader |
| Are peers dropping messages? | `raftcache_transport_dropped_total` (backpressure or an unreachable peer), `_rejected_total` (invalid messages: always a bug) |
| Are clients failing? | `raftcache_requests_seconds_count{outcome!="ok"}` by outcome |

`ClusterProbe` (in the tools image, `docker/tools.Dockerfile`) asks every node at once: `probe healthy --voters 3` waits for a healthy cluster, and `probe converged` compares every replica's state digest at the same applied index.

### Suggested alerts

No dashboards or alert rules ship yet (Phase 10). These are the signals the runbooks below start from:

| Alert | Condition | Runbook |
|---|---|---|
| Node down | `/health/ready` failing on one node for 1 minute | [Node loss](#node-loss) |
| No leader | no node with `raftcache_raft_leader == 1` for 30 s, or every node's `/health/ready` failing | [Quorum loss](#quorum-loss) |
| Learner stuck | `raftcache_raft_learners > 0` for 5 minutes | [Stuck learner](#stuck-learner) |
| Leader churn | `raftcache_raft_leaderships_won_total` up by more than 3 in 10 minutes | [Leader churn](#leader-churn-partitions-and-pauses) |
| Overload | `outcome="overloaded"` or `"no_leader"` above 1% of requests for 5 minutes, or follower lag above 10,000 entries | [Overload](#overload) |
| Replicas differ | digests differ at the same applied index (the game day checks this; a periodic job could) | [Diverged replicas](#diverged-replicas) |
| Invalid peer messages | `raftcache_transport_rejected_total` increasing | [Diverged replicas](#diverged-replicas) (same evidence to keep) |

## Node loss

*Rehearsed by the game-day steps `kill-leader`, `kill-follower` and `remove-dead`.*

**Symptoms.** One node's `/health/ready` fails. If it led, clients see a short burst of retries while the others elect a new leader; the client retries for you, so this shows as latency, not errors. In the game day (three nodes in Docker on one host, 2,000 requests/s), killing the leader cost no client errors, the slowest request took 0.4-0.5 s, and the restarted node was a voter again, with its old incarnation removed, 1.6 s after the kill.

**A crashed process that restarts by itself** (`restart: on-failure` in compose; any supervisor that restarts on failure) needs nothing from you. The new process is a new incarnation (`n2#5f3a...`): it joins as a learner, copies a snapshot and the log, is promoted to voter, and the leader then removes its old incarnation. Watch it happen:

1. `raftcache members`: the new incarnation appears as a learner, then a voter; the old one disappears.
2. Done when every voter's match index is near the commit index and there's one incarnation per name.

**A machine that is gone for good** (or a process that won't stay up):

1. Find its id: `raftcache members`, the entry whose name matches.
2. Remove it: `raftcache remove n2#5f3a...`. It refuses to remove the last voter and warns when the result would be an even number of voters or a cluster that can't lose another one.
3. Add capacity: start a node with the same seeds (any name; reusing the old name is fine). It joins by itself.
4. Done when `members` shows the voters you expect, all caught up.

Until you do this, a three-voter cluster with one dead member still works but can't lose another node.

## Quorum loss

*Rehearsed by `gameday.sh --quorum-loss` (off by default, since it destroys the cluster's data).*

**Symptoms.** No leader: every write and read fails with `UNAVAILABLE` (`no_leader`); `/health/ready` fails everywhere; surviving nodes keep starting pre-vote elections that go nowhere. Restarted nodes can't rejoin, because adding them takes a committed configuration change.

**What it means.** More than half the voters are gone. If they're gone for good, so is the data: state is in memory only (D1). There is no forced reconfiguration, on purpose: shrinking to the survivors would silently drop acknowledged writes the survivors never saw.

**If the lost voters can come back as the same processes** (a partition, a paused VM, a network outage), wait: once a majority can talk again they elect a leader and carry on, nothing lost. Don't restart the survivors; that would turn a recoverable outage into data loss.

**If they can't** (the processes are gone), recreate the cluster:

1. Stop every remaining node. Their state can't be salvaged into a new cluster.
2. Start all nodes again as at first deployment: the same seeds, one node with `cluster.bootstrap: true`. The bootstrap node starts a new cluster only when every seed answers and none belongs to a cluster already; if a seed is unreachable for good, take it out of the bootstrap node's list.
3. The cache is empty. Clients see their sessions expire (`SessionExpired`) and register new ones; the Java client does this by itself.
4. Done when `members` shows every voter and clients succeed.

In the game day, recreating a three-node cluster took 17 s from the kill, including 10 s of confirming the cluster was down.

## Stuck learner

*Not rehearsed by a game-day step: no fault reliably leaves a learner stuck. Every join in the game day (restarts, `leave-rejoin`, `remove-dead`, `scale-out-in`, the rolling restart) was promoted within a second.*

**Symptoms.** `raftcache members` shows a learner for minutes; the node's `/health/ready` stays 503 with `state=JOINING`; its log repeats `join not done yet`. A cluster with a learner still works; the learner just adds no fault tolerance yet.

**Causes, most likely first.**

1. **It can't reach the leader's peer port, or the leader can't reach its own.** Joining uses the client port (7001) but replication uses the peer port (7000) both ways. Check that the advertised peer address (`advertise.peer`) resolves and connects from the leader, and that both certificates name their nodes. `raftcache_transport_dropped_total` climbing on the leader, with no traffic arriving at the learner, points here.
2. **It can't catch up with the write rate.** Promotion waits until the learner is within 8 entries of the commit index. On a slow link, a snapshot transfer can take longer than the leader keeps the log behind it; the follower then needs another snapshot. Look at `raftcache_raft_snapshots_installed` on the learner climbing without promotion. Reduce write load, or raise `compaction.retain`.
3. **The node keeps restarting.** Each start is a new incarnation that has to start over. Check the process's exit reason.

**Fix.** Remove the stuck learner (`raftcache remove ID`), fix the cause, start the node again. Removing a learner never affects quorum.

## Diverged replicas

*Checked after every game-day step (`probe converged`), and continuously by the simulator and Jepsen; there's no way to cause it on purpose short of a reintroduced bug.*

**Symptoms.** `raftcache status --digest` shows different digests on two replicas at the same applied index. Or `raftcache_transport_rejected_total` grows: a peer sent a message that failed validation.

**What it means.** A bug in the consensus core, the state machine or the codec, or memory corruption. Raft guarantees identical logs; identical state machines applying identical logs must agree.

1. **Keep the evidence first**: every node's log, `raftcache status --digest` and `raftcache members` from every node, and `/metrics` from every node. This is the only chance to learn what happened.
2. Find the odd one out: with three or more replicas, the majority digest is the right one (Raft committed what the majority applied).
3. Remove the odd replica (`raftcache remove ID`) and start it again: the new incarnation copies a fresh snapshot from the leader.
4. If the leader is the odd one out, transfer leadership away first (`raftcache transfer-leadership`), then remove it.
5. File a bug with the evidence. Treat any acknowledged data written during the window as suspect.

## Leader churn, partitions and pauses

*Rehearsed by `partition-leader` and `pause-leader`.*

**Symptoms.** `raftcache_raft_leaderships_won_total` climbs; clients see bursts of `NOT_LEADER` redirects and retries (as latency); a node logs `is now PRE_CANDIDATE` repeatedly.

**What happens.** A partitioned or paused leader stops hearing from a majority and steps down within an election timeout (check-quorum), so it can't serve stale reads; the majority side elects a new leader. A cut-off follower starts pre-vote elections that fail (pre-vote keeps it from disrupting the leader). When the network heals or the process resumes, the node catches up as a follower.

**Client impact.** Requests already sent to a leader that is then cut off or paused get no answer, so they wait out the client's per-attempt timeout (5 s) before being retried elsewhere; the rest of the cluster had a new leader within about 200 ms. In the game day a 15 s partition or pause of the leader cost no errors, but the slowest requests took 5.2 s. The cluster was healthy again within a second of the heal.

**What to do.** Usually nothing: it heals by itself. If churn continues without a network fault:

1. Check for long pauses on the nodes: garbage collection (`jvm_gc_pause_seconds_max`), CPU starvation, or a VM being stolen from. The default election timeout (100-200 ms) suits a dedicated network; on shared hosts raise `raft.election-ticks` (say to 30-50).
2. Check `raftcache_transport_dropped_total` and `_streams_opened_total` between the nodes: a peer link that keeps reconnecting is a network problem.
3. A single node repeatedly going `PRE_CANDIDATE` while the rest are steady isn't hearing the leader: look at the link from the leader to it.

## Overload

*Rehearsed by `overload`: a second client offers far more than the cluster can commit.*

**Symptoms.** Latency rises, first for the client offering too much; `raftcache_raft_follower_lag` grows; CPU is high on the leader. If the leader's queue of proposals or reads fills, clients also see `OVERLOADED` retries and, past their 30 s budget, `UNAVAILABLE`.

**What happens.** Every write goes through the leader and a majority. In the game day a second client offering 30,000 requests/s got about 20,500/s through, and its requests queued for up to 8 s (on its side, in the client's in-flight window), with no errors. Meanwhile the steady 2,000/s client's write p99 rose to 74 ms. Nothing is lost and no replica falls over; it recovers by itself when the load drops. When the leader does refuse work (`OVERLOADED`), clients retry it with backoff.

**What to do.**

1. Find the source: `raftcache_requests_seconds_count` by operation on the leader. One client offering far more than usual is the usual cause.
2. Reduce it, or spread reads: today every read goes to the leader (linearizable), so more nodes don't add capacity (sharding is Phase 8).
3. Measured capacity on one host: about 30,000 requests/s with 100-byte values (Phase 6, separate processes), about 20,000/s in Docker on a laptop. Plan to run well below that.

## Rolling restart and upgrade

*Rehearsed by `rolling-restart` (restart) and `leave-rejoin`.*

One node at a time; never start the next until the cluster is healthy again.

1. Pick a follower first and the leader last (`raftcache status` shows the role). Each leader change costs clients a short pause.
2. Stop the node with SIGTERM (`docker stop`, `systemctl stop`). It hands leadership to the most caught-up voter if it leads, asks to be removed, waits for the removal to commit, and exits. Give it `leave.timeout-ms` plus a margin before SIGKILL (the compose file sets 45 s).
3. Start it again, on the new image for an upgrade. It joins as a new member and copies the state.
4. Wait until `raftcache members` shows it as a voter with its match index near the commit index, and every name once. `ClusterProbe healthy --voters N` checks exactly this.
5. Next node.

In the game day, a rolling restart of three nodes under load took 8-9 s in all, with no client errors and a worst per-second write p99 of 66 ms.

**Upgrades.** Peers check each other's protocol version range at the handshake ([PROTOCOL.md](PROTOCOL.md)) and refuse an incompatible one, so a mixed-version cluster either works or refuses the new node loudly. Compatibility across N±1 versions isn't tested yet (Phase 10); until it is, upgrade a staging cluster first.

**Rollback** is the same procedure with the old image. With state in memory there's no on-disk format to roll back.

## The chaos game day

`docker/chaos/gameday.sh` builds the images, starts a fresh three-node cluster in Docker (project `raftcache-chaos`, no host ports), starts open-loop load from the real client inside the cluster's network, and runs these steps in order:

| Step | Fault | Runbook |
|---|---|---|
| `baseline` | none, 20 s | |
| `kill-leader` | `kill -9` the leader; Docker restarts it as a new incarnation | Node loss |
| `kill-follower` | the same for a follower | Node loss |
| `partition-leader` | disconnect the leader from the network for 15 s | Leader churn |
| `pause-leader` | SIGSTOP the leader for 15 s | Leader churn |
| `leave-rejoin` | a follower leaves through the admin API, then starts again | Rolling restart |
| `remove-dead` | a follower dies for good; remove it by hand; start a new one | Node loss |
| `scale-out-in` | a fourth node joins, then leaves | |
| `rolling-restart` | stop and start each node in turn | Rolling restart |
| `overload` | a second client offers 30,000 requests/s for 15 s | Overload |
| `--quorum-loss` | two of three nodes die for good; recreate the cluster | Quorum loss |

For each step the report gives the recovery time, the requests and errors the load saw, the worst per-second write p99 and the longest request, and whether every replica held identical state afterwards (the load is held while `probe converged` compares state digests). At the end the load stops and reads back every key it wrote: **no acknowledged write may be lost**. The run fails if any step fails.

```sh
docker/chaos/gameday.sh                                   # every step, 2,000 requests/s
docker/chaos/gameday.sh --steps kill-leader,pause-leader --rate 5000
docker/chaos/gameday.sh --compact-every 50                # snapshots all the time
docker/chaos/gameday.sh --quorum-loss                     # also lose quorum and recreate
```

Results go to `docker/chaos/out/gameday-TIME/`: `report.md`, `events.log`, the per-second `load.csv`, `load.log` and every node's `cluster.log`.

## The soak

`docker/chaos/soak.sh` runs the same cluster under steady load for a set time (10 minutes by default; `--duration 72h` for the release-candidate soak), with a fault every 2 minutes (`--fault-every`; by default a leader pause, a leader partition and a follower crash in turn) and none in the last interval, so the run ends at rest. Every 5 seconds it samples each node's `/metrics` into `metrics.csv`: heap, live data after GC, non-heap memory, GC pauses, threads, open files, CPU, client connections, sessions, log entries since the last snapshot, keys, bytes and applied index.

It fails if:

- the replicas differ at the end, or an acknowledged write was lost;
- for any process sampled at least 8 times, a bounded metric grew from the first quarter of its life to the last by more than its allowance (`SoakMetrics.BOUNDS`: live data 1.5× + 32 MB, non-heap 1.3× + 16 MB, threads and open files 1.2× plus a few, connections, sessions and log entries within their caps). A restarted node is a new process and is judged on its own;
- the median per-second write p99 in the last quarter of the run is more than twice the first quarter's plus 1 ms.

Reading the numbers: after a leader pause, the resumed node's thread count jumps (32 to 77 in one run) and falls back a minute later. That is gRPC's request thread pool growing for the burst of retries and shrinking after its 60 s idle timeout, not a leak; it is why the soak ends without faults. The `sessions` gauge falls well below what clients hold while the load is steady: idle pooled sessions expire on the cluster and clients retire them (CLIENT.md §6).

```sh
docker/chaos/soak.sh                                      # 10 minutes
docker/chaos/soak.sh --duration 72h --fault-every 600 --rate 5000
```

Results go to `docker/chaos/out/soak-TIME/`: `report.txt`, `metrics.csv`, `load.csv`, `events.log`, `cluster.log`.
