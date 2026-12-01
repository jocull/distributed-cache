# Operating raftcache

How to run, grow, shrink, restart and watch a raftcache cluster, and what it can't do yet. The wire protocols are in [PROTOCOL.md](PROTOCOL.md); the project plan and its decisions are in [PLAN.md](PLAN.md).

A cluster is one Raft group: every node holds the whole cache, one node leads, and every write commits on a majority of voters before it is acknowledged. State lives in memory only (decision D1).

## Quick start (Docker)

The step-by-step version, with the certificates explained and fixes for common errors, is [GETTING_STARTED.md](GETTING_STARTED.md).

A three-node cluster on your machine, then the Java client against it. Everything runs in containers; the host needs only the JDK, Maven and Docker.

**1. Build** (once, and again after changing the code):

```sh
docker/dev-ca.sh                                      # only if docker/certs is missing: a development CA, certificates for n1-n4 and admin
mvn -q package -DskipTests -pl raftcache-server,raftcache-bench -am
docker build -f docker/Dockerfile -t raftcache:dev raftcache-server/target
```

**2. Start the cluster:**

```sh
docker compose -f docker/compose.yaml up -d           # n1 bootstraps, n2 and n3 join
docker compose -f docker/compose.yaml exec n1 raftcache members    # three voters and a leader_id once it's up
```

**3. Use it with [`raftcache-cli`](CLI.md)**, the `redis-cli`-style client (the build in step 1 made `raftcache-client/target/raftcache-cli.jar`). The nodes advertise themselves as `n1:7001`, `n2:7001` and `n3:7001`, and a client follows those addresses to find the leader (topology and redirects, [CLIENT.md](CLIENT.md) §3). The host can't resolve those names, so `docker/cli.env` maps them to the published ports and names the dev certificates:

```sh
set -a; . docker/cli.env; set +a
bin/raftcache-cli                                    # a prompt: put greeting hello, get greeting, status, help
bin/raftcache-cli check --wait 60s                   # or one command at a time
bin/raftcache-cli loop                               # one line per write and read; leave it running for step 5
```

Without the address map, a client on the host fails with `UnknownHostException: n2` even when it's given `localhost:17001`. Your own application has the same choice: the Java client's `addressMapper` does what `--address-map` does, or run the application in a container on the compose network, `docker_default`, where the names resolve. For example, an interactive Java shell with the client on its classpath:

```sh
docker run --rm -it --network docker_default \
  -v "$PWD/docker/certs:/certs:ro" -v "$PWD/raftcache-bench/target/lib:/jars:ro" \
  eclipse-temurin:25-jdk jshell -R--sun-misc-unsafe-memory-access=allow --class-path '/jars/*'
```

```java
import com.github.jocull.raftcache.client.*;
import java.nio.file.Path;
var cache = RaftCacheClient.builder().seeds("n1:7001", "n2:7001", "n3:7001").tls(Path.of("/certs/ca.pem")).build();
cache.put("greeting", "hello");      // Written[version=...]
cache.get("greeting");               // Optional[Entry[5 bytes, metadata={}, version=...]]
cache.close();
```

`raftcache-bench/target/lib` holds the client and its dependencies (the build in step 1 puts them there). Mount them anywhere but `/lib`, which would hide the container's own system libraries.

**4. Put load on it** with the load generator from the tools image ([TESTING.md](TESTING.md#the-load-generator) has its options):

```sh
docker build -f docker/tools.Dockerfile -t raftcache-tools:dev raftcache-bench/target
docker run --rm --network docker_default -v "$PWD/docker/certs:/certs:ro" raftcache-tools:dev \
  load --seeds n1:7001,n2:7001,n3:7001 --tls /certs/ca.pem --rate 2000 --duration 60 --verify
```

**5. Break it while `loop` or the load runs**, and watch it recover (`bin/raftcache-cli -r -1 -i 1 status` in another terminal shows the cluster every second):

```sh
docker compose -f docker/compose.yaml exec n1 pkill -9 java        # crash a node: Docker restarts it and it rejoins as a new incarnation
docker compose -f docker/compose.yaml --profile extra up -d n4     # a fourth node joins
docker compose -f docker/compose.yaml stop n2                      # n2 leaves the cluster for good, then exits
docker compose -f docker/compose.yaml exec n1 raftcache members    # who is in the cluster now
```

**6. Stop it** (`-v` drops the volumes; state is in memory anyway):

```sh
docker compose -f docker/compose.yaml --profile extra down -v
```

The admin CLI does work from the host, because it talks only to the node you name: ports `17001`, `27001`, `37001` (and `47001` for n4) reach the nodes' client and admin API, and `x7002` their metrics and health checks. It needs the admin certificate:

```sh
java -jar raftcache-server/target/raftcache-server.jar members --node localhost:17001 \
  --cert docker/certs/admin.pem --key docker/certs/admin-key.pem --ca docker/certs/ca.pem
curl -s localhost:17002/metrics | grep raftcache_raft_term
```

## Configuration

A node reads a YAML file (`raftcache server --config FILE`) and then `RAFTCACHE_*` environment variables, which win. Each setting's variable is `RAFTCACHE_` plus its key in upper case with dots and dashes as underscores. Unknown keys and malformed values stop the node at startup rather than falling back to defaults.

```yaml
node:
  name: n1                    # stable; its certificate must name it
cluster:
  id: prod
  bootstrap: false
  seeds: [n1:7001, n2:7001, n3:7001]
listen: { host: 0.0.0.0, peer-port: 7000, client-port: 7001, http-port: 7002 }
advertise: { peer: n1:7000, client: n1:7001 }
tls: { cert: /certs/n1.pem, key: /certs/n1-key.pem, ca: /certs/ca.pem }
cache: { max-bytes: 268435456 }
```

| Key | Default | Meaning |
|---|---|---|
| `node.name` | (required) | The node's stable name: 1-63 letters, digits, `-`, `_`, `.`. Each process start runs as `name#incarnation` |
| `cluster.id` | `raftcache` | Peers from another cluster are refused at the handshake |
| `cluster.bootstrap` | `false` | May this node start a new cluster? See [Forming a cluster](#forming-a-cluster) |
| `cluster.seeds` | (none) | Client addresses (`host:port`, comma-separated) to find the cluster through. A host name may resolve to several nodes |
| `listen.host` | `0.0.0.0` | Address to listen on |
| `listen.peer-port`, `listen.client-port`, `listen.http-port` | 7000, 7001, 7002 | Raft traffic; clients and admins; metrics and health |
| `advertise.peer`, `advertise.client` | `name:port` | The addresses other nodes and clients use. Set them when the listen address isn't reachable as is (Docker port mapping, NAT) |
| `tls.cert`, `tls.key`, `tls.ca` | (required) | PEM certificate chain, PKCS#8 key, and the cluster CA. Used for peers (mutual TLS), the client port, and admin calls this node makes |
| `tls.disabled` | `false` | Plaintext everywhere. Test clusters only |
| `raft.tick-ms` | 10 | One Raft tick |
| `raft.election-ticks`, `raft.heartbeat-ticks` | 10, 1 | Election timeout (randomized up to twice this) and heartbeat interval, in ticks |
| `raft.clock-tick-ms` | 1000 | How often an idle leader advances replicated time: the precision of TTLs |
| `compaction.every` | 10000 | Snapshot the state and drop the log after this many applied entries |
| `compaction.retain` | 50000 | Compact past a follower that is still catching up from a snapshot once the log would keep more than this |
| `requests.max-ms` | 10000 | Longest a client request may wait, whatever its deadline |
| `leave.timeout-ms` | 30000 | How long a leave may take before the node stops anyway |
| `cache.max-bytes`, `cache.session-timeout-ms`, `cache.max-sessions`, `cache.max-clock-step-ms` | no limit, 60000, 100000, 60000 | The **initial** cache limits, written to the log by the bootstrap node. Later changes go through `raftcache set-limits`; changing a node's file does nothing, because replicas with different limits would diverge |
| `tracing.enabled` | `false` | Export OpenTelemetry traces; configure the exporter with the standard `OTEL_*` variables (for example `OTEL_EXPORTER_OTLP_ENDPOINT`) |
| `log.level` | `INFO` | Log level |
| `admin.node` | `localhost:7001` | The node the CLI talks to when `--node` isn't given |
| `testing.mutations` | (none) | **Tests only.** Deliberately reintroduced bugs, to check that a test catches them. The node logs a warning when set |

**Certificates.** Every node's certificate must carry its node name as a DNS subject alternative name: peers refuse a node whose certificate doesn't name it. Give each certificate the advertised host names too (and `localhost` for the CLI inside a container), since clients and admins verify the host they connect to. `docker/dev-ca.sh` makes suitable development certificates.

## Membership

The cluster agrees on who is in it through Raft: each configuration change is a log entry carrying every member's addresses, so all nodes share one address book. Changes happen one server at a time.

### Forming a cluster

Start every node with the same seeds; mark exactly one `cluster.bootstrap: true`. The bootstrap node starts a new cluster as its only voter **only when every seed answers and none belongs to a cluster already**. So:

- at first start, it waits for the other nodes' ports to come up, then bootstraps, and the others join it;
- if it restarts while its cluster is running, it joins that cluster instead;
- if it can't reach every seed (a partition), it keeps waiting rather than risk starting a second cluster.

A node without `cluster.bootstrap` never bootstraps. If a whole cluster is lost and must be recreated with a seed unreachable for good, remove that seed from the bootstrap node's list.

### Joining

A node with seeds joins on start: it asks the leader (through any seed) to add it as a learner, catches up from a snapshot and the log, and the leader promotes it to voter once it is within 8 entries of the commit index. The node reports ready (`/health/ready`) once it is a voter. To add capacity, start another node with the same seeds. (`raftcache join ID PEER CLIENT` adds a node by hand, but nodes don't need it. It takes a running process's full id, `name#incarnation`, and `host:port` addresses, and refuses anything else.)

### Leaving

`raftcache leave --node NODE`, or stopping the process with SIGTERM (`docker stop`): the node hands leadership to the most caught-up voter if it leads, asks the leader to remove it, waits for the removal to commit, then exits. If the leave doesn't finish within `leave.timeout-ms` (no leader reachable, say), the node stops anyway; then remove it by hand. Allow at least that long between SIGTERM and SIGKILL (the compose file sets `stop_grace_period: 45s`).

**State is in memory, so a stopped node can't come back as itself.** Restarting it starts a new member, which joins and catches up from the others.

### Removing a dead node

`raftcache remove ID` takes out a member that can't leave by itself, such as a crashed machine. It refuses to remove the last voter and warns when it would leave an even number of voters (no more fault tolerance than one fewer) or a cluster that can't lose another voter. Find the id with `raftcache members`.

To take out a node that is still running, stop it (it leaves) rather than remove it. If a running member is removed anyway, the leader stops talking to it at once, so it never sees its own removal through Raft. Once it has gone without a leader for 10 election timeouts (at least 3 s), it asks the members it knows and its seeds who leads; if the leader of its cluster, in a term at least as new as its own, has a committed configuration without it, the node logs that it was removed, stops, and exits 0 (so `restart: on-failure` leaves it down). Start it again to rejoin as a new member.

### Restarts and crashes

Every process start is a new incarnation (`n2#5f3a0c91d2e4`). A crashed node that is restarted, by an operator or by Docker's restart policy, joins through its seeds; once its new incarnation is a voter, the leader removes the old one automatically. That is the only automatic removal, and it is safe because starting a process under a name asserts the old process with that name is gone.

**A restart can only rejoin while a majority of voters is alive**, because adding it takes a committed configuration change. In a three-voter cluster, losing one node is fine; losing two at once loses quorum, and since state is in memory, the cluster's data with it (D1). Recover by recreating the cluster.

### Rolling restart

One node at a time: `docker stop` (it leaves), start it again (it joins as a new member), and wait for `raftcache members` to show it as a voter, with every voter's match index near the commit index, before the next. The Testcontainers suite does exactly this under client load.

### Failure handling and quorum arithmetic

There is no automatic replacement of failed nodes (D10). If a node dies and isn't restarted, a person or an outside tool removes it and adds capacity. In the meantime Raft keeps the remaining members consistent.

| Voters | Majority | Can lose at once |
|---|---|---|
| 1 | 1 | 0 |
| 2 | 2 | 0 |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |
| 7 | 4 | 3 |

An even count tolerates no more failures than one fewer voter, and a restart replaces its old incarnation only after the new one is promoted: while that happens a three-node cluster briefly has four voters, one of them the dead one. Run an odd number of voters, at least three.

## Admin commands

The server binary is also the CLI: `raftcache COMMAND [--node HOST:PORT] [--cert F --key F --ca F | --plaintext]`. The certificate must come from the cluster CA (inside a container, the node's own variables `RAFTCACHE_TLS_*` are picked up). Leader-only commands follow redirects, so `--node` can be any member.

| Command | |
|---|---|
| `status [--digest]` | this node's role, term, indexes, state and cache size; `--digest` adds a SHA-256 of its state machine, which must match on replicas at the same applied index |
| `members` | the configuration this node sees: ids, voter or learner, addresses, and match indexes if it leads |
| `topology` | what clients see: members, client addresses, leader |
| `leave` | the node leaves and exits |
| `remove ID` | remove a dead member |
| `transfer-leadership [ID]` | hand leadership to ID, or the most caught-up voter |
| `snapshot` | compact this node's log now |
| `set-limits [--max-bytes N] [--session-timeout-ms N] [--max-sessions N] [--max-clock-step-ms N]` | change cache limits on every replica, through the log |

## Monitoring

Port `listen.http-port` serves:

- `/health/live`: 200 while the process serves.
- `/health/ready`: 200 when the node is a voting member that knows a leader; 503 while joining, leaving or cut off. The Docker image's healthcheck uses it.
- `/metrics`: Prometheus text format, tagged with `node` and `cluster`:

| Metric | |
|---|---|
| `raftcache_raft_role`, `raftcache_raft_leader` | 0 follower, 1 pre-candidate, 2 candidate, 3 leader; 1 when leading |
| `raftcache_raft_term`, `_commit_index`, `_applied_index`, `_last_index`, `_snapshot_index` | Raft progress |
| `raftcache_raft_voters`, `raftcache_raft_learners` | the configuration's size |
| `raftcache_raft_follower_lag{member}` | leader only: entries each member is behind the commit index |
| `raftcache_raft_elections_started_total`, `raftcache_raft_leaderships_won_total` | elections; a steady climb means an unstable network or timeouts too tight for it |
| `raftcache_raft_compactions_total`, `raftcache_raft_snapshots_installed` | snapshots taken and received |
| `raftcache_requests_seconds{op,outcome}` | client reads and writes by outcome (`ok`, `not_leader`, `no_leader`, `overloaded`, `outcome_unknown`, `timeout`, ...), with latency |
| `raftcache_transport_sent_total`, `_dropped_total`, `_received_total`, `_rejected_total`, `_handshakes_rejected_total`, `_streams_opened_total` | peer traffic; drops are backpressure, rejections are invalid messages, refused handshakes are wrong clusters or certificates |
| `raftcache_cache_bytes`, `raftcache_cache_keys`, `raftcache_cache_evictions_total`, `raftcache_cache_expirations_total` | the cache |
| `raftcache_cache_sessions` | client write sessions held (capped by `cache.max-sessions`) |
| `raftcache_raft_log_entries` | entries in the log since the last snapshot; stays near `compaction.every` unless a catching-up follower holds it longer |
| `raftcache_client_connections` | open connections on the client port |
| `raftcache_node_state` | 0 joining, 1 member, 2 leaving, 3 stopped |
| `jvm_*`, `process_*` | heap and other memory pools, live data after GC, GC pauses, threads, classes, open files, CPU and uptime |

What to do when these go wrong is in [RUNBOOKS.md](RUNBOOKS.md).

**Logs** are JSON, one object per line on stdout. **Traces** (with `tracing.enabled`) have one span per client read or write, with a `proposed` event carrying the log index and term, and the outcome.

**Timeouts.** The defaults (10 ms ticks, elections after 100-200 ms) suit a dedicated network. On shared or overloaded hosts, where a process can stall for longer than that, raise `raft.election-ticks` and watch `raftcache_raft_elections_started_total`.

## Known limitations

- **No client authentication or authorization** (D11). Clients get TLS encryption only; anyone who can reach the client port can read and write.
- **The admin API has no roles**: any certificate from the cluster CA can run every admin command.
- **In memory only** (D1): losing a majority of voters at once loses the data. Disk persistence is Phase 2.
- **No automatic replacement of failed nodes** (D10).
- **One outstanding request per client session** (H9): a session's requests must be sequential. Clients get concurrency from a pool of sessions ([CLIENT.md](CLIENT.md) §6; the Java client holds up to 32 by default), so size `cache.max-sessions` for clients × their pool size: past the cap, the least recently used sessions expire, and their clients must register new ones.
- **No deployment manifests** beyond the Docker image and compose file (D5, deferred to Phase 10).
- **A leave is bounded only by its timeout**: a second SIGTERM does not cut it short; use SIGKILL (Docker sends it after the stop grace period).
