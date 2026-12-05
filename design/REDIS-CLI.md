# REDIS-CLI — a redis-cli-shaped interface for the raft cache

Status: **LANDED** (2026-12-05). Implements the operations/maintenance surface the
wire contract actually supports, behind the command grammar people already know from
`redis-cli`.

Companion files: `src/main/java/com/github/jocull/raftcache/RedisCliMain.java`
(the CLI), `src/main/java/com/github/jocull/raftcache/lib/cache/RemoteCacheClient.java`
(the `state()` verb it adds), `bin/redis-cli.sh` (the run wrapper),
`src/test/java/com/github/jocull/raftcache/RedisCliMainTest.java` (the evidence).

## 1. Purpose

Operators reach for `redis-cli` for two jobs: drive data (`SET`/`GET`/`DEL`/`EXPIRE`)
and diagnose the cluster (`PING`/`INFO`/`CLUSTER …`). `ClientMain`
(`design/REMOTE-CLIENT-D-PROCESS-BOUNDARY.md` §2 D4) already covers the data verbs
with a scripting contract; this doc adds the **familiar-shape** layer on top:

- the command names and response grammar of `redis-cli`, so muscle memory works;
- an **interactive REPL** (D4 deliberately deferred one — §6), for hands-on ops;
- cluster diagnostics backed by the `StateRequest`/`StateResponse` messages the wire
  already carries (`src/main/proto/wire.proto`, envelopes 15–20 era; the node answers a
  state probe in **any** raft role — `RaftNodeBehavior.onStateRequest`, which is exactly
  what client discovery already uses, `RemoteCacheClient.java:300-365`).

## 2. Command set

| Command | Maps to | Client call | Reply (REPL / one-shot stdout) |
|---|---|---|---|
| `PING` | liveness probe | `state()` at the first bootstrap node that answers | `(status) PONG` |
| `ECHO <text>` | — (client-side) | none (no network) | the echoed text, bare |
| `SET <key> <value>` | put | `put(key, {"value": bytes})` | `(status) OK` |
| `GET <key>` | get | `get(key)` | the value, bare; miss → `(nil)` |
| `DEL <key>` | delete | `delete(key)` | `(status) OK` |
| `EXPIRE <key> <seconds>` | expire | `expire(key, Duration.ofSeconds(n))` | `(status) OK` |
| `INFO` | node state | `state()` at the first answering bootstrap node | `# section` / `key: value` block |
| `CLUSTER INFO` | cluster state | `state()` fanned out over the known node set | summary lines (known nodes, leader, term, state) |
| `CLUSTER NODES` | cluster state | `state()` fanned out over the known node set | one line per node: address, role, term, indices |
| `BENCH --duration <n> [driver flags]` | workload | shared `WorkloadDriver` + `DriverOptions.fromFlags` (the same two classes `ClientMain` uses) | the `BenchReport` line |
| `HELP` | — (local) | none | the command table |
| `QUIT` / `EXIT` | — (local) | none | ends the REPL (REPL-only verbs) |

Commands are **case-insensitive** (`set` ≡ `SET`, as in redis). Arguments after the
command are matched positionally and case-sensitively.

**`GET` freshness (inherited from the client, B §4.3)**: reads are local-serving —
when the client has a confirmed leader (the same session, after any write or
discovery), the read goes to the leader, and because the leader applies a write
before it ACKs it, read-your-own-write holds there. A *fresh* client with no known
leader (e.g. a standalone one-shot `GET` following a separate one-shot `SET`) reads
the first `--servers` entry — which may be a lagging replica, and a just-committed
key can transiently read `(nil)`. To pin read-your-own-write across separate
invocations, list the leader's address first in `--servers` — or use the REPL,
where one session shares one client and its leader knowledge.

**Fan-out for the `CLUSTER` verbs**: the node set is the union of `--servers` and the
`cluster` views the answers report (the same widening discovery does internally). Each
node is probed once, in parallel, bounded by the per-request budget; a node that does
not answer is rendered as `state: ? (unreachable)` rather than failing the command —
diagnostics must report, not abstain.

### Out of scope (by the wire contract, not by laziness)

`KEYS`/`SCAN`, `DBSIZE`, `EXISTS`, `TTL`/`PTTL`, `PERSIST`, `FLUSHALL` and friends have
**no wire verb** — the frozen IDL carries exactly `put`/`get`/`delete`/`expire` plus the
state probe (`src/main/proto/wire.proto`). They are not faked. `SHUTDOWN`, `CONFIG`,
`SLAVEOF` are likewise absent from the protocol. Membership join/leave is programmatic
in-JVM (README non-goal; `OPERATIONS.md` §3) and stays that way here.

## 3. Invocation

```
# one-shot (scripting) — exactly one command per process
RedisCliMain --servers <host:port[,host:port...]> [--timeout <ISO-8601>] <COMMAND> [args]

# interactive — no command, reads lines until QUIT/EXIT or EOF
RedisCliMain --servers <host:port[,host:port...]> [--timeout <ISO-8601>]
```

- `--servers` is required (bootstrap; any subset of the cluster — discovery widens it,
  `RemoteCacheClient.java:52-66`). Parsed by the shared `ServerList` parser that
  `ClientMain` uses.
- `--timeout` is the per-request budget (default `RemoteCacheClient.DEFAULT_REQUEST_TIMEOUT`,
  10 s), same semantics as in `ClientMain`.
- REPL line parsing: whitespace-split, single- or double-quoted tokens group arguments
  containing spaces (no escape sequences — keys with a space are a corner case the cache
  does not special-case either). Empty lines are ignored; Ctrl-D / EOF ends the session.
- The prompt is `<first-bootstrap-address>> ` (redis-cli shows its target the same way)
  and is printed **only on a real terminal** (`System.console() != null`), so piped
  sessions and captured output stay clean.

`bin/redis-cli.sh` resolves the classpath the way `bin/demo3nodes.sh` does and execs
`RedisCliMain`, so the day-to-day invocation reads like the real thing:

```sh
bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 SET k v
bin/redis-cli.sh --servers 127.0.0.1:9101            # → REPL
```

## 4. Output and exit codes

Two rendering channels, one result model:

- **REPL** prints redis-cli-style results on stdout and *continues* on failure:
  `(status) …`, `(integer) …`, bare bulk strings, `(nil)`, `(error) <context>`.
  Session exit code is always 0 — scripting is what one-shot mode is for.
- **One-shot** keeps the D4 scripting contract (`ClientMain.java:58-74`):
  stdout is the data channel only (the command's result line, redis-styled), failures
  and configuration errors go to stderr with a context line.

| Exit | Meaning |
|---|---|
| 0 | the command succeeded (a `GET` hit, `PING` pong, a finished `BENCH` run — included) |
| 1 | the command failed against a reachable cluster (no leader, timeout, refused write) — **retryable**, same as D4 |
| 2 | configuration error before any command ran: missing/bad `--servers`, unknown command, wrong arity, unparseable `EXPIRE` seconds, a driver flag `DriverOptions` rejects |
| 3 | key absent (`GET` miss) |

### Deliberate divergences from real redis-cli (all documented, none accidental)

1. **`GET` miss exits 3** (with `(nil)` on stdout). Real redis-cli exits 0 on `(nil)`;
   the D4 contract's distinct "absent" code is what `bin/demo3nodes.sh`-style scripts
   already rely on, so the familiar shape wins on the *wording* and the project contract
   wins on the *code*.
2. **`DEL`/`EXPIRE` reply `(status) OK`, not `(integer) 1|0`.** The wire verbs are
   no-ops on absent keys that *still complete normally* (`RemoteCacheClient.java:191-213`)
   — the cache does not report whether the key existed, so an integer would assert
   information we do not have.
3. **`ECHO` is client-side.** Redis serves it per-node; here it simply echoes the token
   without touching the wire, which is what it is useful for in a REPL (confirming the
   session is alive).
4. `BENCH` is a raftcache addition (Redis' analogue is `--intrinsic-overhead`); it is
   the shared `WorkloadDriver`, not a new load generator.

## 5. Client API delta

One new public verb on `RemoteCacheClient` — `state(NodeAddress target)`
(`CompletableFuture<StateResponse>`): the `StateRequest` probe the client already sends
privately during discovery, exposed for diagnostics. It routes to the *named* node
(state probes are role-agnostic on the node side), is bounded by the same
per-request budget as the other verbs, and fails with the same typed errors
(`NoLeaderException` is never in the picture — a state probe needs no leader). The
`PING`/`INFO`/`CLUSTER` commands are composition over it; no new wire messages.

## 6. Evidence

`RedisCliMainTest` (port block **42961–42963**, disjoint from the 42901–42903 / 42941 /
42951–42953 blocks per the fixed-port policy): a 3-node in-JVM `NodeMain` cluster;
one-shot invocations call `RedisCliMain.run(...)` in-process (exit-code assertions per
§4); the REPL is driven as a **separate JVM with a piped stdin script** — PING, SET,
GET, GET miss, ECHO, EXPIRE, DEL, INFO, CLUSTER NODES, HELP, QUIT — asserting the
redis-style lines on stdout and a clean exit. A dead-bootstrap case pins the exit-1
contract, and malformed invocations pin exit 2.

## 7. Non-goals

No auth/TLS (README non-goal), no membership verbs (README non-goal), no watch/monitor
mode, no `--cluster` key-routing (single shard), no output formats beyond the two above
(`--json` could ride the same result model later — not needed yet).
