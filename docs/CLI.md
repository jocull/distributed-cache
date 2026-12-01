# raftcache-cli: the reference client

**Status: spec, not built yet (2026-11-30).** The examples below are how it will work; once it's built, this page is its user guide.

A command-line client for a raftcache cluster as it exists today: one Raft group, the client protocol and the admin API ([PROTOCOL.md](PROTOCOL.md)). It works much like `redis-cli`: run it with no command for an interactive prompt, or with a command to run that one and exit; pipe commands into it; repeat a command with `-r` and `-i`; output is for people on a terminal and bare values in a pipe.

Underneath, it follows [CLIENT.md](CLIENT.md): it finds the leader, follows redirects, backs off and rediscovers on failure, and reports every outcome as one of a few clear results. It is the **reference** client in two ways:

- **For people:** the one tool to poke a cluster by hand, script against it, and run the runbooks, including from the host against the Docker dev cluster.
- **For client authors:** with `-v` it prints every discovery, attempt, redirect and backoff, so it shows the protocol at work. It uses only the public `raftcache-client` API, so it is also a worked example of that library.

## Quick reference

### Build and run

```sh
mvn -q package -DskipTests -pl raftcache-client -am     # builds raftcache-client/target/raftcache-cli.jar
bin/raftcache-cli --help                                # a launcher for that jar (Java 17+)
```

Or without a JDK on the host, from the tools image, which has `raftcache-cli` on its path (see [Inside Docker](#inside-docker)).

### Connect

```sh
raftcache-cli -s localhost:7001 --ca ca.pem                       # one seed is enough; the leader is found from it
raftcache-cli -s n1:7001,n2:7001,n3:7001 --ca ca.pem              # several seeds survive one being down
raftcache-cli -s localhost:7001 --plaintext                       # a cluster without TLS
raftcache-cli -s localhost:7001 --ca ca.pem --cert admin.pem --key admin-key.pem   # admin commands need a client certificate
```

Every option has an environment variable, so a shell can be set up once (`RAFTCACHE_SEEDS`, `RAFTCACHE_TLS_CA`, `RAFTCACHE_TLS_CERT`, `RAFTCACHE_TLS_KEY`, ...; [§2](#2-options)).

### The Docker dev cluster, from the host

The nodes advertise Docker-only names (`n1:7001`), so the CLI maps them to the published ports. `docker/cli.env` holds the mapping and the dev certificates; source it from the repository root:

```sh
docker compose -f docker/compose.yaml up -d
set -a; . docker/cli.env; set +a
bin/raftcache-cli
```

```
Connected to cluster dev: leader n1 (term 2), 3 voters
dev/n1> 
```

### Inside Docker

```sh
docker run --rm -it --network docker_default -v "$PWD/docker/certs:/certs:ro" raftcache-tools:dev \
  raftcache-cli -s n1:7001,n2:7001,n3:7001 --ca /certs/ca.pem --cert /certs/admin.pem --key /certs/admin-key.pem
```

### Interactive

```
$ bin/raftcache-cli
Connected to cluster dev: leader n1 (term 2), 3 voters
dev/n1> put greeting hello
written, version 13
dev/n1> get greeting
"hello"  (version 13)
dev/n1> put session:42 alice --ttl 30m --meta owner=web
written, version 14
dev/n1> cas greeting 13 hi
written, version 15
dev/n1> cas greeting 13 again
(condition failed) current version 15
dev/n1> del greeting
(deleted)
dev/n1> get greeting
(nil)
dev/n1> status
NODE  ROLE      STATE   TERM  COMMIT  APPLIED  SNAPSHOT  KEYS  BYTES  BEHIND
n1    LEADER    MEMBER     2      16       16         0     1    112       0
n2    FOLLOWER  MEMBER     2      16       16         0     1    112       0
n3    FOLLOWER  MEMBER     2      16       16         0     1    112       0
dev/n1> help cas
cas KEY VERSION VALUE   write only if KEY is still at VERSION (0: only if absent)
dev/n1> quit
```

The prompt shows the cluster and the current leader, `dev/?` while there is none. Commands are case-insensitive; `set` is an alias of `put`, `del` of `delete`, `exit` of `quit`. Quote values with spaces: `put motd "hello world"`.

### One command, and scripts

```sh
bin/raftcache-cli put greeting hello              # written, version 13
bin/raftcache-cli get greeting                    # "hello"  (version 13)
v=$(bin/raftcache-cli get greeting)               # in a pipe or $(...), just the value: hello
bin/raftcache-cli get missing || echo absent      # exit 1 when not found
bin/raftcache-cli -x put config < config.json     # -x: the last argument comes from stdin
bin/raftcache-cli --json get greeting             # {"command":"get","found":true,"value":"hello","version":13,"metadata":{}}
printf 'put a 1\nput b 2\nget a\n' | bin/raftcache-cli     # commands from stdin, one connection
```

### Watch the cluster and failover

```sh
bin/raftcache-cli -r -1 -i 1 status               # repeat forever, every second (like watch)
bin/raftcache-cli check --wait 60s                # wait until healthy: one leader, all voters caught up; exit 3 if not
bin/raftcache-cli loop                            # write and read a counter, one line per operation
bin/raftcache-cli -v get greeting                 # show discovery, attempts and redirects on stderr
```

Run `loop` in one terminal and `docker compose -f docker/compose.yaml exec n1 pkill -9 java` in another: it carries on under the new leader, and its summary says how long it stalled and confirms nothing written was lost.

### Maintenance (needs the admin certificate)

```sh
bin/raftcache-cli members                         # the configuration, with replication progress
bin/raftcache-cli transfer-leadership n2          # or with no id: to the most caught-up voter
bin/raftcache-cli snapshot --all                  # compact every node's log now
bin/raftcache-cli set-limits --max-bytes 512MB
bin/raftcache-cli leave --node localhost:27001    # that node leaves and stops (asks first; -y to skip)
bin/raftcache-cli remove n2                       # remove a dead member (asks first; -y to skip)
```

## 1. Where it lives and how it ships

- **Code:** the `raftcache-client` module, package `com.github.jocull.raftcache.client.cli`, main class `RaftCacheCli`. It adds no runtime dependencies to the library: no argument-parsing library, no JSON library, no line editor. Applications that depend on `raftcache-client` get the CLI classes too, but nothing new on their classpath.
- **Executable:** the module also builds `raftcache-client/target/raftcache-cli.jar`, a shaded jar with everything it needs (attached with the classifier `cli`, so `mvn install` publishes it next to the library). `bin/raftcache-cli` at the repository root is a two-line launcher for it. Java 17 or newer.
- **Docker:** the tools image (`docker/tools.Dockerfile`) gets a `raftcache-cli` command, next to `load` and `probe`. `docker/cli.env` holds the settings for using the dev cluster from the host.
- **The server's admin commands** (`raftcache status`, `members`, ... in `raftcache-server`) stay for now. Once this CLI covers them, they can become a thin wrapper over it (a follow-up, not part of this work).

## 2. Options

| Option | Environment variable | Default | Meaning |
|---|---|---|---|
| `-s`, `--seeds A,B,...` | `RAFTCACHE_SEEDS` | `localhost:7001` | Addresses (host:port) to discover the cluster from. Any members will do |
| `--ca FILE` | `RAFTCACHE_TLS_CA` | | Trust this CA (PEM). Needed unless `--plaintext` |
| `--cert FILE`, `--key FILE` | `RAFTCACHE_TLS_CERT`, `RAFTCACHE_TLS_KEY` | | A client certificate. Needed for admin commands (§5); optional for data commands |
| `--plaintext` | `RAFTCACHE_TLS_DISABLED=true` | off | No TLS |
| `--address-map FROM=TO,...` | `RAFTCACHE_ADDRESS_MAP` | | Replace advertised addresses before dialing (seeds, topology answers, redirects), e.g. `n1:7001=localhost:17001` |
| `-t`, `--timeout D` | `RAFTCACHE_TIMEOUT` | `10s` | How long one command may keep retrying |
| `--attempt-timeout D` | | `2s` | Timeout for each attempt |
| `-r N` | | 1 | Run the command N times; `-1` forever |
| `-i D` | | `0` | Wait D between repeats |
| `-x` | | | Read the command's last argument from stdin (binary-safe) |
| `--raw` / `--no-raw` | | raw when stdout isn't a terminal | Raw: bare values, no quotes or annotations. Not raw: formatted for people |
| `--json` | | | One JSON object per result |
| `-v`, `-vv` | | | Client events on stderr (§7) |
| `-y`, `--yes` | | | Don't ask before `remove` and `leave` |
| `-h`, `--help` | | | Usage; `help COMMAND` in the prompt |

Durations are written `500ms`, `5s`, `2m`, sizes `512MB`, `1GB` or plain bytes. Options come before the command; the command's own options come after it.

For a real cluster, mapped names must still match the nodes' certificates; the address map is for port forwarding and container networks, not a way around TLS. The dev certificates are valid for `localhost`.

**Modes.** With a command: run it (`-r` times) and exit with its exit code. Without one, on a terminal: the interactive prompt. Without one, with stdin not a terminal: read commands from stdin, one per line, print each result, and exit with the worst exit code seen. Lines starting with `#` are comments. All modes keep one client, and its sessions, for the whole run.

## 3. Data commands

These use `RaftCacheClient`, so they get every rule of CLIENT.md: the leader guess, redirects, backoff, rediscovery, sessions, and safe retries of writes with the same session and sequence number.

| Command | What it does | Prints (terminal / raw) | Exit |
|---|---|---|---|
| `get KEY` | Linearizable read | `"value"  (version N)` plus metadata / the value's bytes | 0 found, 1 `(nil)` |
| `put KEY VALUE [--ttl D] [--meta NAME=VALUE]... [--if-version N]` | Write | `written, version N` / `N` | 0, or 1 condition failed |
| `cas KEY VERSION VALUE` | Write only if the key's version is still `VERSION`; 0 means only if absent | `written, version N` or `(condition failed) current version M` / `N` or nothing | 0 written, 1 condition failed |
| `delete KEY [--if-version N]` | Delete | `(deleted)` or `(did not exist)` | 0, or 1 condition failed |

`set` is an alias of `put`, `del` of `delete`. With `-x`, the value comes from stdin, so binary values and files work: `raftcache-cli -x put logo < logo.png`. On a terminal, a value that isn't valid UTF-8 prints as hex; raw output always writes the bytes.

Each one-shot invocation opens a new session (CLIENT.md §6), which the cluster forgets after its session timeout. That's fine for occasional use. For many commands, pipe them into one invocation or use the prompt, rather than starting hundreds of processes.

## 4. Looking at the cluster

| Command | Needs | What it does |
|---|---|---|
| `topology` | CA only | What the cluster tells clients: cluster id, term, leader, each member's id, client address and voter flag. Asks every seed and prints the highest-term answer, as discovery does |
| `leader` | CA only | The leader's id and address. Exit 3 if none was found before the timeout |
| `members` | admin cert | The configuration as the leader sees it, with match indexes (how far each member has replicated) |
| `status [--node A] [--digest]` | admin cert | Without `--node`: one row per member, asked in parallel (role, state, term, commit, applied, snapshot index, keys, bytes, entries behind the leader); a member that doesn't answer shows as `unreachable`. With `--digest`, also each state digest, and whether replicas at the same applied index agree. With `--node`: that node's full status |
| `check [--voters N] [--wait D] [--digest]` | admin cert | Health: exactly one leader that every member agrees on, N voters (default: as many as there are members), no learners, everyone within 1,000 entries of the leader, one incarnation per name. `--wait` keeps checking until healthy or the time is up. Exit 0 healthy, 3 not. The same test as `probe healthy` in the chaos tools |

`check --digest` also waits until applied indexes agree and compares state digests: exit 1 if replicas at the same index differ. It is meant for a quiet cluster; under steady writes the indexes keep moving, and it says so rather than raise a false alarm.

## 5. Maintenance commands

All need the admin certificate. They map one-to-one onto the admin API.

| Command | Admin RPC | Sent to | Notes |
|---|---|---|---|
| `transfer-leadership [ID]` | `TransferLeadership` | the leader | To the voter ID, or to the most caught-up voter. Prints the new leader |
| `remove ID` | `Remove` | the leader | Removes a member that can't leave by itself (dead). Prints the server's warnings, e.g. about quorum. Asks first on a terminal unless `-y` |
| `join ID PEER_ADDR CLIENT_ADDR` | `Join` | the leader | Adds a member by hand (nodes normally join on their own at start). Waits until it is a voter |
| `set-limits [--max-bytes N] [--session-timeout D] [--max-sessions N] [--max-clock-step D]` | `SetLimits` | the leader | Through the log, so every replica changes together. Prints the limits in force |
| `leave --node A` | `Leave` | that node | The node leaves the cluster and stops. `--node` is required: this command never picks a node for you. Asks first on a terminal unless `-y` |
| `snapshot --node A` / `snapshot --all` | `Snapshot` | that node / each node | Compacts the log now. Prints the snapshot index and size per node |

`ID` is a member id as `members` prints it (`n2#d30ff3f0c42a`), or just the name (`n2`) when exactly one member has that name. A node address (`--node`) goes through the address map like any other.

### How admin calls handle failures

Data commands get their retry rules from CLIENT.md. Admin calls need their own, because only some are safe to repeat. A new library class, `RaftCacheAdmin` (§8), implements them:

- **Leader-only calls** (`transfer-leadership`, `remove`, `join`, `set-limits`) start at the current leader guess (from discovery). On `NOT_LEADER` with an address they follow it at once, up to 3 redirects in a row, then back off between redirects, as CLIENT.md §4. On `NO_LEADER`, `SHUTTING_DOWN`, `OVERLOADED` or a connection that failed before the request was sent, they back off, rediscover and try again until the timeout.
- **Calls to a named node** (`status --node`, `snapshot`, `leave`) never redirect: the node is the point. They retry a failed connection to that node until the timeout.
- **When the outcome is unknown** (the deadline passed, or the connection broke after the request was sent):
  - `status`, `members`, `topology`, `snapshot` and `set-limits` are safe to repeat (`set-limits` sets absolute values), so they retry.
  - `transfer-leadership`, `remove`, `join` and `leave` are not: repeating one could act twice. They stop with exit 4 (**outcome unknown**) and say what to check (`members` or `leader`).
- `INVALID_ARGUMENT`, `UNAUTHENTICATED`, `PERMISSION_DENIED` and an unknown `ID` fail at once with exit 5.

## 6. The interactive prompt and `loop`

**The prompt** keeps one client and its sessions. It shows `CLUSTER/LEADER>` and updates as leadership moves (`dev/?>` while there is no leader). A failed command prints its error and the prompt carries on. `help` lists the commands and `help COMMAND` shows one. No line editing or history, to keep the library free of extra dependencies; `rlwrap bin/raftcache-cli` adds them.

**`loop`** shows the client riding through failures, for demos, runbooks and game days, like `redis-cli --latency` with writes. It writes a counter to a key and reads it back, over and over, one line per operation:

```
time          op    result               ms   leader
12:04:31.204  put   written v=412       1.8   n1
12:04:31.410  get   412                 0.9   n1
12:04:31.612  put   written v=413    1204.5   n2   <- n1 killed: 1 redirect, 2 backoffs
...
^C
1,214 ops in 4m02s: 1,212 ok, 2 unavailable, 0 outcome unknown, 0 lost; slowest 1.2 s
```

Options: `--key K` (default `raftcache-cli-loop`), `--every D` (default 200ms), `--count N`. Every read must return the last value written; a lost acknowledged write is reported loudly and makes the exit code 1. Ctrl-C prints the summary.

## 7. Output, verbosity and exit codes

- **On a terminal**, results are formatted as in the examples: quoted values with their version, `(nil)`, `(deleted)`, `(condition failed)`, tables.
- **In a pipe** (or with `--raw`), results are bare: a value's bytes, a version number, nothing for `(nil)` (the exit code says it). Like `redis-cli`, so `$(raftcache-cli get k)` just works.
- **`--json`**: one JSON object per result. Values are text when valid UTF-8, else base64 with `"encoding":"base64"`.
- **`-v`**: every client event on stderr, one line each with a timestamp: discovery (who answered, with what term and leader; the leader chosen), each attempt (operation, target, result, milliseconds), redirects, backoffs (how long, why), sessions registered or dropped. `-vv` adds the admin calls' detail.
- **Errors** go to stderr as one line, with the kind (CLIENT.md §8) and the last cause: `(error) unavailable: no leader after 10s (last: n2:7001 NO_LEADER)`.

| Exit | Meaning |
|---|---|
| 0 | Done: found, written, deleted, healthy |
| 1 | A definite negative answer: not found, condition failed, replicas differ, a lost write in `loop` |
| 2 | Usage error: bad option, missing argument, unreadable file |
| 3 | Unavailable: no leader or no answer before the timeout. Nothing was changed |
| 4 | Outcome unknown: a write or a non-repeatable admin call may or may not have happened |
| 5 | Refused: invalid request, authentication or permission failure, unknown member |

## 8. Changes to the library

The CLI uses only public API. Three additions make it possible, and each is useful to applications too:

1. **`Builder.addressMapper(UnaryOperator<String>)`**: translates every address before the client dials it (seeds, topology answers, redirects). Default: unchanged. CLIENT.md gains a sentence: a client MAY let the user map advertised addresses; the mapped address is used only for dialing, and member identity stays the id.
2. **`Builder.listener(ClientListener)`**: an optional observer for discovery, attempts, redirects, backoffs and session changes, as small immutable event records. No cost when unset. It observes; it can't change routing. The CLI's `-v` and its prompt (which shows the leader) are listeners.
3. **`RaftCacheAdmin`**: the admin API with the failure handling of §5. Built from the same settings (seeds, TLS with a client certificate, timeouts, address mapper, listener), sharing discovery with the data client. Methods: `status(node, digest)`, `statusAll(digest)`, `members()`, `transferLeadership(id)`, `remove(id)`, `join(...)`, `setLimits(...)`, `leave(node)`, `snapshot(node)`. Results are plain records, not protobuf messages, as with the data client.

The CLI itself (argument parsing, formatting, the prompt, `loop`, `check`) lives in the `cli` package and is not public API.

## 9. Tests

- **Unit tests** (raftcache-client): argument, duration and size parsing, option precedence (flag over environment), quoting in the prompt, address mapping, output formatting (terminal, raw, JSON escaping, binary values), the exit code for every outcome, and the admin retry rules against a fake admin service (§5: which outcomes retry, which stop with exit 4).
- **End-to-end against a real cluster** (raftcache-conformance, which already runs a three-node cluster in one JVM behind fault-injecting proxies and depends on both client and server). The CLI runs in process through `RaftCacheCli.run(args, env, stdin, stdout, stderr, terminal)`. Cases:
  - every data and admin command, with its output in each format and its exit code;
  - starting from a follower: a redirect is followed (and shows in `-v`);
  - the leader stops in the middle of `loop`: it carries on under the new leader with no lost write;
  - a leader-only admin call during an election retries until there is a leader;
  - a lost answer to `remove` gives exit 4; a lost answer to `set-limits` is retried;
  - no leader at all: exit 3 within the timeout;
  - `check` fails while a member lags and passes once it catches up; `check --digest` passes on a quiet cluster;
  - commands piped on stdin run on one session, and the worst exit code wins;
  - `-r` and `-i` repeat; `-x` reads the value from stdin byte for byte.
- **Docker** (`-Pcontainers`): the shaded jar from the host against the image's cluster with `--address-map`, so the documented host workflow keeps working.
- **Docs:** this page's examples are checked by hand against the dev cluster before it stops saying "spec". OPERATIONS.md's quick start and RUNBOOKS.md switch to `raftcache-cli` where it's simpler; TESTING.md and the README list it.

## 10. Out of scope

- Listing or scanning keys: the protocol has no such call.
- Line editing and history in the prompt (use `rlwrap`).
- Replacing the server's admin commands (a follow-up, §1).
- Bulk loading and benchmarking (that's `LoadGenerator`), and multi-group routing (Phases 7–9 will extend this CLI along with the client).
- Finer-grained admin roles: the server has none (D11).

## 11. Decisions to confirm before building

| | Decision | Suggestion |
|---|---|---|
| C1 | The command's name | `raftcache-cli` |
| C2 | The CLI's classes in the library jar, or a separate `raftcache-cli` module | In `raftcache-client`, as asked: no new dependencies, and the shaded jar is a separate artifact. A separate module is easy later if the library should stay minimal |
| C3 | `ClientListener` and `addressMapper` as public library API | Yes: both are small, optional, and useful to applications (tracing, port forwarding) |
| C4 | `remove` and `leave` ask first on a terminal | Yes, skipped with `-y`, and never asked when stdin isn't a terminal |
