What is this?
===============

A distributed data map with a few goals:

- Very simple API
  - It will only support a few operations to get and set data
  - Ability to expire data out of the map to a consistent store (synchronously)
- Safe and consistent data handling
  - Strongly consistent reads
  - Writes that completely succeed or completely fail — no acknowledged writes lost even in node failure
  - Synchronous replication for failover consistency ([Raft protocol](https://raft.github.io/))
- Code kept as simple, understandable, and maintainable as possible
  - Clear locking where necessary
  - Immutable data structures wherever possible
  - Let the garbage collector do what it does best
- Mesh network clustering
  - Simple topology discovery mechanisms
  - Support replications, failovers, rebalancing partitions

What exists today
=================

Phases 1–4 of the development plan below are **landed and green**: a Raft core over
real sockets, a single-shard cache state machine, a wire protocol (protobuf,
`raftcache-core/src/main/proto/wire.proto`), a `put`/`get`/`delete`/`expire` client API, dynamic
membership (join/leave as replicated log entries), snapshots/log-compaction, and a
chaos + soak test bar (558 tests, 0 failures — see `design/HARDENING-PLAN.md`).

Quick start
===========

Requirements: JDK 17+ (any newer works), Maven.

**1. Build**

```sh
mvn -B package            # → 4 jars in raftcache-{core,client,server,cli}/target/
mvn -B test               # the full suite (long: soak + chaos included)
```

**2. Start a live 3-node cluster and use it from an external client** — one command
(`bin/demo3nodes.sh`): builds, starts three `NodeMain` processes on ports 9101–9103,
runs a `put`/`get`/`expire`/`delete` journey against it, **kills the leader** and
verifies the surviving quorum still accepts and serves writes, runs a seeded bench,
and tears down cleanly:

```sh
bin/demo3nodes.sh                  # or PORT_BASE=9201 bin/demo3nodes.sh
```

A manual multi-process cluster (three long-lived `NodeMain` processes) and the exact
`ClientMain` one-shot CLI (`put | get | delete | expire | persist | ttl | pttl | exists |
keys | scan | bench`) are in
`OPERATIONS.md` §1.

**TLS + static password** (off by default; when on, every peer and client must use
the same flags): nodes take `--tls true --password <password>` (a self-signed
certificate is generated per node; clients accept it), clients take the same two
flags — full server/client/CLI examples and the CA-signed keystore form are in
`OPERATIONS.md` §1b.

**2b. Operate it with the redis-cli-shaped CLI** — `bin/redis-cli.sh` speaks the
`redis-cli` command names and reply grammar over this cache's wire verbs
(`PING`, `ECHO`, `SET`, `GET`, `DEL`, `EXPIRE`, `PERSIST`, `TTL`, `PTTL`,
`EXISTS`, `KEYS`, `SCAN`, `FLUSHALL`, `INFO`, `CLUSTER INFO`, `CLUSTER NODES`,
`BENCH`, `HELP`; `QUIT`/`EXIT` in the REPL):

```sh
bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 SET greet hello
bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 GET greet
bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 CLUSTER NODES
bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103   # no command → interactive REPL
```

The interactive REPL is editable on a real terminal: arrow keys, Home/End, emacs-style
Ctrl bindings (Ctrl-C clears the line), and in-session ↑/↓ history — piped stdin stays
plain line-buffered. One-shot mode: stdout carries the command's data only (log output
goes to stderr), exit codes `0` ok / `1` verb failed / `2` config error / `3` key
absent. Design and the deliberate divergences from real `redis-cli`: `design/REDIS-CLI.md`.

**2c. Run the cluster as a Docker Compose stack** — three node containers on a
shared network (host ports 9101–9103) plus an in-network `cli` service:

```sh
bin/docker-image.sh                        # local build + docker build
docker compose up -d
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 PING
docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 SET greet hello
docker compose stop node2 && \
  docker compose run --rm cli --servers node1:9101,node2:9102,node3:9103 SET after-failover survived
docker compose down
```

Step-by-step guide, REPL, failover walkthrough, and the compose plumbing:
`DOCKER.md`.

**3. Connect from your own service (Java)** — `RemoteCacheClient` is the external
client surface; any bootstrap subset works (discovery fills in the rest):

```java
var client = new com.github.jocull.raftcache.lib.cache.RemoteCacheClient(
        List.of(new NodeAddress("127.0.0.1:9101"),
                new NodeAddress("127.0.0.1:9102"),
                new NodeAddress("127.0.0.1:9103")));

client.put("k", Map.of("f", new byte[] { 1, 2, 3 })).get();   // commits + applies before completing
client.get("k");                                              // Optional; absent/expired → empty, not an error
client.delete("k").get();
client.expire("k", Duration.ofSeconds(10)).get();
client.close();                                                // idempotent
```

All four verbs are idempotent, so a failed call is **safe to retry blindly**; a silent
peer surfaces as a typed `TimeoutException`, never a hang (default budget 10 s).
Semantics, retry table, and the failure boundary are in `OPERATIONS.md` §2 and §4.

**Non-Java clients** — the wire is raw TCP + 4-byte big-endian length prefix + one
protobuf message per frame (not gRPC, not HTTP), and the IDL is the shared contract:
the cache operations live at `raftcache-core/src/main/proto/wire.proto:245-281` (frozen field
numbers). The jar ships `wire.proto`; framing details are in `NETWORKING.md`.

Guarantees and the hard boundary
================================

- **Apply-then-ack**: an acknowledged write is committed by a majority *and* applied —
  read-your-own-write holds, and no acknowledged write is ever lost.
- **1 of 3 nodes down, everything works**: the surviving quorum elects a new leader
  and keeps committing; reads are served from the leader's local committed view
  (a non-leader replies NOT_LEADER with the leader hint, and the client follows it).
- **Durability is Raft-committed, not disk**: the log is in-memory. A node crash
  loses its unreplicated tail; a *quorum* loss is unrecoverable in software. This is
  a deliberate deferral, not a gap — `OPERATIONS.md` §4 states the boundary.

Non-goals (deliberate, for this branch)
========================================

- **No per-client identity.** Authentication is a single static password (checked in
  the handshake); TLS encrypts the wire. There is no per-client identity, no roles,
  and no mutual TLS — see `OPERATIONS.md` §1b.
- **No disk durability** — durability means Raft-committed durability
  (`design/REMOTE-CLIENT-D-PROCESS-BOUNDARY.md:361`).
- **Single shard.** Phases 5–6 (partitioning, live repartitioning) are not started.
- **Membership is programmatic** (replicated log entries, driven in-JVM); there is no
  join/leave CLI verb yet.

Consuming the artifact
=======================

`com.github.jocull:raftcache-*:0.1-SNAPSHOT` is **not published** to any remote
repository (no `distributionManagement` in the root `pom.xml`). The build produces
four artifacts (split 2026-12-06, `design/MULTI-MODULE-SPLIT.md`):

| Artifact | What it carries |
|---|---|
| `raftcache-core` | topology, wire codec, the `wire.proto` IDL, middleware |
| `raftcache-client` | `RemoteCacheClient` — the client API (depends on `raftcache-core`) |
| `raftcache-server` | the node: `NodeMain`, `RaftNode`, the cache, events, `Main` |
| `raftcache-cli` | the front doors: `ClientMain` (one-shot verbs), `RedisCliMain` (REPL) |

Take the jars from this repo (`mvn -B package`) or `mvn -B install` them into
your local repository. Consuming the client API is unchanged: depend on the single
artifact `raftcache-client` and `raftcache-core` arrives transitively — that
single-dependency story is the point of the split.

Where to read next
==================

- `OPERATIONS.md` — start a cluster, connect a client, retry/failure semantics (the ops reference)
- `DOCKER.md` — the cluster as a Docker Compose stack: build, up, CLI from host or container, failover, teardown
- `SCOPE.md` — the signed-off scope, decisions log, and test-evidence tallies
- `NETWORKING.md` — the wire protocol, its invariants, and the non-JVM client contract
- `design/JEPSEN.md` — the Jepsen consistency gate: run plan, the **defect ledger
  (#1–#8 with statuses and deferral decisions)**, and the pointer chain into every
  campaign's post-mortem — read this first for the current state of consistency work
- `design/` — the design record: client track (A/B/C/D), stress & chaos (S0–S6, H1),
  the hardening plan, the post-mortem series (one per incident, each with a status
  banner), and the fix specs — `FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md` (+ the P1
  detail spec `F2-P1-WAL-STORE-SPEC.md`), the durable Raft log / defect-#7 fix,
  implementation on hold pending sign-off; `AUTO-RECONNECT-SPEC.md` (landed
  2026-12-17, ON by default)

Development phases
=====================

1. ~~Basic Raft protocol~~ — done (mock networks first, then real sockets)
2. ~~Basic state machine, fed by Raft protocol~~ — done (a simple hash map, fed and maintained by Raft logs)
3. ~~Node communication over network~~ — done (protobuf wire protocol, connection durability)
4. ~~Non-partitioned distributed cache~~ — done (a simple single shard implementation)
5. Partitioned distributed cache without the ability to repartition
     - An expansion of the above where sharding is now supported
     - Avoids any work to live repartition the data because it's complicated
6. Partitioned distributed cache with the ability to repartition
     - Complete the above with the ability to finally add and remove shards from the cluster
