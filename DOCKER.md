# Running raftcache in Docker Compose

A 3-node Raft cluster as a compose stack: `node1`, `node2`, `node3` on a shared
compose network (`raftcache`), each reachable from the host on ports 9101–9103,
plus a `cli` service that runs the redis-cli-shaped CLI **inside the cluster
network** (so it addresses the nodes by service name).

```
host:9101 ─┐
host:9102 ─┼──► compose network "raftcache" ──► node1 ◄──► node2 ◄──► node3
host:9103 ─┘            (node1:9101, node2:9102, node3:9103)   └──► cli (on demand)
```

**Prerequisites:** Docker with the Compose plugin, a JDK 17+ and Maven on the
host (the image is assembled from a local build; the container itself
only needs a JRE), network access to pull `eclipse-temurin:17-jre` (or have it
already).

The pieces:

| File | What it is |
|---|---|
| `Dockerfile` | JRE 17 image; copies the four modules' `target/classes` + runtime jars; one image, two roles (`MAIN_CLASS`) |
| `docker-compose.yml` | `node1`/`node2`/`node3` (ports 9101–9103) + `cli`, all on the `raftcache` network |
| `docker-compose.tls.yml` | TLS + static password overlay (`--tls true --password $RAFT_PASSWORD` on every node) |
| `docker-entrypoint.sh` | `java -cp /app/classes:/app/lib/* $MAIN_CLASS …` — pass-through to NodeMain or RedisCliMain |
| `bin/docker-image.sh` | does steps 1 + 2 of the guide below in one command |

> The node needs two things the local demo does not: a routable bind address,
> and an identity its peers and clients can actually reach.
> `NodeMain` therefore takes a `--host` flag (default `127.0.0.1`, unchanged);
> the compose services pass `--host 0.0.0.0` so the other containers — and the
> host — can dial in. And `--address host:port` (default: the bind address) sets
> the name the node advertises as its own; the compose services pass the service
> names (`--address node1:9101`, …) so every reported identity is dialable from
> inside the cluster.

---

## Step 1 — Build the image

```sh
bin/docker-image.sh
```

or, by hand (what it runs):

```sh
mvn -B package -DskipTests                          # compile all 4 modules
mvn -B dependency:copy-dependencies \
    -DincludeScope=runtime -DoutputDirectory=target/lib \
    -pl raftcache-core,raftcache-client,raftcache-server,raftcache-cli
docker build -t raftcache .
```

## Step 2 — Start the cluster

```sh
docker compose up -d
```

Each node binds, dials its two peers, and settles to `LEADER` or `FOLLOWER`
within ~15 s. Watch it come up:

```sh
docker compose ps                # three services "running"
docker compose logs --tail=3     # e.g.  node1  | node up: node-1@0.0.0.0:9101 (state=FOLLOWER, term 1)
```

Exactly one node logs `state=LEADER` — that is the current leader.

## Step 3 — Run CLI commands against it

The `cli` service is the same image with `MAIN_CLASS=RedisCliMain`. It runs on
the cluster network, so the servers are the service names `node1`/`node2`/`node3`.
Each `docker compose run` starts a fresh CLI process; the container exits with
the CLI's own exit code (`0` ok / `1` verb failed / `2` config error / `3` key absent).

```sh
# liveness
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 PING

# write, then read it back
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 SET greet hello
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 GET greet

# inspect the cluster (any node answers; the view is the replicated one)
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 CLUSTER NODES
```

The full command set (`PING`, `ECHO`, `SET`, `GET`, `DEL`, `EXPIRE`, `PERSIST`,
`TTL`, `PTTL`, `EXISTS`, `KEYS`, `SCAN`, `FLUSHALL`, `FAILOVER`, `INFO`,
`CLUSTER INFO`, `CLUSTER NODES`, `BENCH`, `HELP`) is
`docker compose run --rm cli --servers … HELP`, or `design/REDIS-CLI.md`.

**Interactive REPL** (omit the command; reads lines until `QUIT`/`EXIT` or EOF):

```sh
docker compose run --rm -it cli --servers node1:9101,node2:9102,node3:9103
< node1:9101> PING
PONG
< node1:9101> SET greet hello
OK
< node1:9101> GET greet
hello
< node1:9101> QUIT
```

**From the host instead of a container** — the nodes expose 9101–9103, so the
existing `bin/redis-cli.sh` works as-is (it builds locally if needed):

```sh
bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 SET greet hello
bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 CLUSTER NODES
```

## Step 4 — Failover demo

Find the leader, kill its container, and keep writing:

```sh
docker compose logs 2>&1 | grep 'state=LEADER'        # e.g. "node2 | node up: node-2@… (state=LEADER, …)"
docker compose stop node2                              # graceful SIGTERM, like a crash from the quorum's view

# the surviving quorum elects a new leader and keeps accepting writes:
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 SET after-failover survived
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 GET after-failover
```

Bring the node back — on (re)start it dials its peers and rejoins the cluster:

```sh
docker compose start node2
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 CLUSTER NODES   # all three again
```

## TLS + static password

The default stack is plaintext. For an encrypted, password-gated cluster, layer
`docker-compose.tls.yml` over the base file — it adds `--tls true --password
$RAFT_PASSWORD` to every node (each still generates its own self-signed
certificate; the CLI accepts it). `RAFT_PASSWORD` is required, so compose fails
loudly instead of silently starting plaintext:

```sh
RAFT_PASSWORD=s3cret docker compose -f docker-compose.yml -f docker-compose.tls.yml up -d

RAFT_PASSWORD=s3cret docker compose -f docker-compose.yml -f docker-compose.tls.yml run --rm cli \
  --servers node1:9101,node2:9102,node3:9103 --tls true --password "$RAFT_PASSWORD" PING
RAFT_PASSWORD=s3cret docker compose -f docker-compose.yml -f docker-compose.tls.yml run --rm cli \
  --servers node1:9101,node2:9102,node3:9103 --tls true --password "$RAFT_PASSWORD" SET greet hello
```

From the host, the same flags go on `bin/redis-cli.sh`
(`--tls true --password …`). For a CA-signed or shared identity, mount the
keystore into each node and add `--keystore /app/keystore.p12
--keystore-password <password>` to the node commands — see `OPERATIONS.md` §1b
for the self-signed vs CA-signed trade-offs.

**State is in-memory** (Raft-committed, not disk-persisted — the documented
boundary): `down` wipes the cache. Restarting `up` gives an empty cluster.

---

## Notes

- **Why `--host 0.0.0.0`?** `NodeMain` binds exactly the host it's told (default
  loopback, for the local multi-process demo). A container must bind all
  interfaces so the other containers — and the host — can dial in.
- **Why `--address nodeN:910N`?** The node's *identity* — what it reports to
  peers and clients, what appears in `CLUSTER NODES` and leader hints — defaults
  to its bind address, which in a container is `0.0.0.0:9101`: dialable by
  nobody. `--address node1:9101` advertises the service name instead. The *port*
  still identifies the owner everywhere, so both vantages work at once: the
  server resolves each handshake by the port it landed on (a target string the
  node never used still resolves), and a client remaps any identity it learns
  (`node1:9101`) to a bootstrap entry on the same port (`127.0.0.1:9101`) before
  dialing — hence the host CLI and the in-cluster CLI see the same cluster.
- **Why `-Dnode.awaitPeersBeforeStart=true` (in `JAVA_TOOL_OPTIONS`)?** It defers
  `start()` until every configured peer is in the topology, so the first election
  sees the full 3-node member set instead of a 1-of-1 self-majority (the
  documented split-brain startup window). Bounded at 10 s; degrades to normal
  behavior if a peer never shows.
- **A full `stop` + `start` needs a second or two to re-elect.** State is
  in-memory, so a stopped cluster comes back cold: every node re-runs its Raft
  election (no resume). For the brief window where the nodes are up but no leader
  has been chosen yet, `CLUSTER INFO` reports `cluster_state: electing` — a
  transient, *not* a fault. It resolves on its own (Raft guarantees an election
  once a quorum is up); re-probe a moment later and it reads `cluster_state: ok`.
  `fail` is reserved for a genuine fault — no reachable quorum, or more than one
  leader. See `design/REDIS-CLI.md` for the three-value rule.
- **No healthcheck on purpose:** the server is raw TCP + protobuf, not HTTP; the
  readiness signal is the `node up: …` log line and a successful `PING`.
- **Ports in use?** Map different host ports (`"9201:9101"` etc.) — the
  container-side ports and the peer list stay the same.
- **Node IDs** (`node-1`/`node-2`/`node-3`) are the Raft identities; they appear
  in `INFO`/`CLUSTER NODES` output.
