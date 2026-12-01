# raftcache-cli: the reference client

A command-line client for a raftcache cluster as it exists today: one Raft group, the client protocol and the admin API ([PROTOCOL.md](PROTOCOL.md)). It works much like `redis-cli`: run it with no command for an interactive prompt, or with a command to run that one and exit; pipe commands into it; repeat a command with `-r` and `-i`; output is for people on a terminal and bare values in a pipe.

Underneath, it follows [CLIENT.md](CLIENT.md): it finds the leader, follows redirects, backs off and rediscovers on failure, and reports every outcome as one of a few clear results. It is the **reference** client in two ways:

- **For people:** the one tool to poke a cluster by hand, script against it, and run the runbooks, including from the host against the Docker dev cluster.
- **For client authors:** with `-v` it prints every discovery, attempt, redirect and backoff, so it shows the protocol at work. It uses only the public `raftcache-client` API, so it is also a worked example of that library.

First time? [GETTING_STARTED.md](GETTING_STARTED.md) sets up the certificates, starts the Docker cluster and connects this CLI to it, step by step.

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
Connected to cluster dev: leader n1 (term 1), 3 voters
dev/n1>
```

### Inside Docker

The tools image (`docker build -f docker/tools.Dockerfile -t raftcache-tools:dev raftcache-bench/target`, after `mvn -q package -DskipTests -pl raftcache-bench -am`):

```sh
docker run --rm -it --network docker_default -v "$PWD/docker/certs:/certs:ro" raftcache-tools:dev \
  raftcache-cli -s n1:7001,n2:7001,n3:7001 --ca /certs/ca.pem --cert /certs/admin.pem --key /certs/admin-key.pem
```

### Interactive

```
$ bin/raftcache-cli
Connected to cluster dev: leader n1 (term 1), 3 voters
dev/n1> put greeting hello
written, version 13
dev/n1> get greeting
"hello"  (version 13)
dev/n1> put session:42 alice --ttl 30m --meta owner=web
written, version 14
dev/n1> get session:42
"alice"  (version 14)
  owner=web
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
n1    LEADER    MEMBER  1     20      20       0         1     77 B   0
n2    FOLLOWER  MEMBER  1     20      20       0         1     77 B   0
n3    FOLLOWER  MEMBER  1     20      20       0         1     77 B   0
dev/n1> help cas
cas KEY VERSION VALUE [--ttl D] [--meta NAME=VALUE]...
    write only if KEY is still at VERSION (0: only if absent)
dev/n1> remove n3
Remove n3#8aed4b516936 from cluster dev? [y/N] n
(cancelled)
dev/n1> quit
```

The prompt shows the cluster and the current leader, and changes as leadership moves (`dev/?>` while there is none). Commands are case-insensitive; `set` is an alias of `put`, `del` of `delete`, `exit` of `quit`. Quote values with spaces: `put motd "hello world"`.

Editing works as in a shell:

| Keys | Does |
|---|---|
| ← → , Home/End (Ctrl-A, Ctrl-E), Alt-B/Alt-F | move along the line |
| Backspace, Ctrl-W, Ctrl-U, Ctrl-K | delete a character, the word before, the line before or after the cursor |
| ↑ ↓ | earlier and later commands, including those from past sessions |
| Ctrl-R | search the history as you type; Enter runs the match |
| Tab | complete a command, an option (`status --d` → `--digest`), a member's name (`transfer-leadership`, `remove`) or address (after `--node`) |
| Ctrl-C | while a command runs, stop it and return to the prompt; at the prompt, quit |
| Ctrl-D, `quit` | leave (Ctrl-D on an empty line) |

History is kept in `~/.raftcache_cli_history` (readable only by you), 1,000 lines. Commands can carry values, so start a line with a space to keep it out of the history, or set `RAFTCACHE_CLI_HISTFILE` to another file, or to an empty value to keep none.

### One command, and scripts

```sh
bin/raftcache-cli put greeting hello              # 13 (in a pipe: just the new version)
bin/raftcache-cli get greeting                    # hello
v=$(bin/raftcache-cli get greeting)               # in a pipe or $(...), just the value's bytes
bin/raftcache-cli get missing || echo absent      # exit 1 when not found
bin/raftcache-cli -x put config < config.json     # -x: the last argument comes from stdin, byte for byte
bin/raftcache-cli --json get greeting             # {"command":"get","key":"greeting","found":true,"version":13,"value":"hello","metadata":{}}
printf 'put a 1\nput b 2\nget a\n' | bin/raftcache-cli     # commands from stdin, on one connection and session
```

On a terminal the same commands print `written, version 13` and `"hello"  (version 13)`; `--no-raw` forces that in a pipe.

### Watch the cluster and failover

```sh
bin/raftcache-cli -r -1 -i 1 status               # repeat forever, every second (like watch)
bin/raftcache-cli check --wait 60s                # wait until healthy: one leader, all voters caught up; exit 3 if not
bin/raftcache-cli loop                            # write and read a counter, one line per operation
bin/raftcache-cli -v get greeting                 # show discovery, attempts and redirects on stderr
```

Run `loop` in one terminal and `docker compose -f docker/compose.yaml exec n1 pkill -9 java` in another: it carries on under the new leader, notes the redirects and backoffs on the operation that stalled, and its summary confirms nothing acknowledged was lost.

### Maintenance (needs the admin certificate)

```sh
bin/raftcache-cli members                         # the configuration, with replication progress
bin/raftcache-cli transfer-leadership n2          # or with no id: to the most caught-up voter
bin/raftcache-cli snapshot --all                  # compact every node's log now
bin/raftcache-cli set-limits                      # show the cache limits; with options, change them
bin/raftcache-cli set-limits --max-bytes 512MB
bin/raftcache-cli leave --node localhost:27001    # that node leaves and stops (asks first; -y to skip)
bin/raftcache-cli remove n2                       # remove a dead member (asks first; -y to skip)
```

## 1. Where it lives and how it ships

- **Code:** the `raftcache-client` module, package `com.github.jocull.raftcache.client.cli`, main class `RaftCacheCli`. Its one dependency is JLine, for the prompt's line editing, and that is optional: applications that depend on `raftcache-client` get the CLI classes too, but nothing new on their classpath. Without JLine, or without a terminal JLine can use, the prompt still works, reading plain lines. No argument-parsing or JSON library.
- **Executable:** the module also builds `raftcache-client/target/raftcache-cli.jar`, a shaded jar with everything it needs (attached with the classifier `cli`, so `mvn install` publishes it next to the library). `bin/raftcache-cli` at the repository root is a small launcher for it. Java 17 or newer; run directly with `java -jar` on JDK 23 or later, add `--sun-misc-unsafe-memory-access=allow` to silence a warning about Netty and Guava (the launchers do).
- **Docker:** the tools image (`docker/tools.Dockerfile`) has a `raftcache-cli` command, next to `load` and `probe`. `docker/cli.env` holds the settings for using the dev cluster from the host.
- **Terminals:** whether stdin and stdout are terminals decides the mode and the output format. The launchers (`bin/raftcache-cli`, the tools image's command) tell the JVM separately for each; `java -jar raftcache-cli.jar` alone can only tell whether both are.
- **The server's admin commands** (`raftcache status`, `members`, ... in `raftcache-server`) stay for now. They could become a thin wrapper over this CLI later.

## 2. Options

| Option | Environment variable | Default | Meaning |
|---|---|---|---|
| `-s`, `--seeds A,B,...` | `RAFTCACHE_SEEDS` | `localhost:7001` | Addresses (host:port) to discover the cluster from. Any members will do |
| `--ca FILE` | `RAFTCACHE_TLS_CA` | | Trust this CA (PEM). Needed unless `--plaintext` |
| `--cert FILE`, `--key FILE` | `RAFTCACHE_TLS_CERT`, `RAFTCACHE_TLS_KEY` | | A client certificate. Needed for admin commands (§5); optional for data commands |
| `--plaintext` | `RAFTCACHE_TLS_DISABLED=true` | off | No TLS |
| `--address-map FROM=TO,...` | `RAFTCACHE_ADDRESS_MAP` | | Dial `TO` wherever the cluster says `FROM` (seeds, topology answers, redirects), e.g. `n1:7001=localhost:17001` |
| `-t`, `--timeout D` | `RAFTCACHE_TIMEOUT` | `10s` | How long one command may keep retrying |
| `--attempt-timeout D` | | `2s` | Timeout for each attempt |
| `-r N` | | 1 | Run the command N times; `-1` forever |
| `-i D` | | `0` | Wait D between repeats |
| `-x` | | | Read the command's last argument from stdin (binary-safe) |
| `--raw` / `--no-raw` | | raw when stdout isn't a terminal | Raw: bare values, no quotes or annotations. Not raw: formatted for people |
| `--json` | | | One JSON object per result (errors too) |
| `-v`, `-vv` | | | Client events on stderr (§7) |
| `-y`, `--yes` | | | Don't ask before `remove` and `leave` |
| `-h`, `--help` | | | Usage; `help COMMAND` for one command |

Durations are written `500ms`, `5s`, `2m`, `1h`, or a plain number of seconds; sizes `512MB`, `1GB` (powers of 1024) or plain bytes. Options come before the command; the command's own options come after it (`--opt value` or `--opt=value`; `--` ends them).

For a real cluster, mapped names must still match the nodes' certificates; the address map is for port forwarding and container networks, not a way around TLS. The dev certificates are valid for `localhost`.

**Modes.** With a command: run it (`-r` times) and exit with its exit code. Without one, on a terminal: the interactive prompt. Without one, with stdin not a terminal: read commands from stdin, one per line, print each result, and exit with the worst exit code seen. Lines starting with `#` are comments. All modes keep one client, and its sessions, for the whole run.

## 3. Data commands

These use `RaftCacheClient`, so they get every rule of CLIENT.md: the leader guess, redirects, backoff, rediscovery, sessions, and safe retries of writes with the same session and sequence number.

| Command | What it does | Prints (terminal / raw) | Exit |
|---|---|---|---|
| `get KEY` | Linearizable read | `"value"  (version N)` and metadata, or `(nil)` / the value's bytes, or nothing | 0 found, 1 not found |
| `put KEY VALUE [--ttl D] [--meta NAME=VALUE]... [--if-version N]` | Write | `written, version N` / `N` | 0, or 1 condition failed |
| `put KEY --file F` | Write a file's bytes | as above | as above |
| `cas KEY VERSION VALUE [--ttl D] [--meta ...]` | Write only if the key's version is still `VERSION`; 0 means only if absent | `written, version N` or `(condition failed) current version M` / `N` or nothing | 0 written, 1 condition failed |
| `delete KEY [--if-version N]` | Delete | `(deleted)` or `(did not exist)` / `1` or `0` | 0, or 1 condition failed |

`set` is an alias of `put`, `del` of `delete`. With `-x`, the value comes from stdin, so binary values and files work: `raftcache-cli -x put logo < logo.png`. On a terminal, a value that isn't valid UTF-8 text prints as `0x...` hex. Raw output writes the value's bytes exactly; a single one-shot `get` adds no newline, so `raftcache-cli get logo > logo.png` round-trips, while repeated and piped commands end each value with a newline.

A value too big for the cache's whole memory budget is refused: `(error) too large: ...`, exit 5.

Each one-shot invocation opens a new session (CLIENT.md §6), which the cluster forgets after its session timeout. That's fine for occasional use. For many commands, pipe them into one invocation or use the prompt, rather than starting hundreds of processes.

## 4. Looking at the cluster

| Command | Needs | What it does |
|---|---|---|
| `topology` | CA only | What the cluster tells clients: cluster id, term, leader, each member's id, client address and voter flag. Asks every known address and prints the highest-term answer, as discovery does |
| `leader` | CA only | The leader's id and address (raw: `ID ADDRESS`). Exit 3 if none was found before the timeout |
| `members` | admin cert | The configuration as the leader sees it, with match indexes and how far behind the commit index each member is |
| `status [--node A] [--digest]` | admin cert | Without `--node`: one row per member, asked in parallel (role, state, term, commit, applied, snapshot index, keys, bytes, entries behind the leader's commit index); a member that doesn't answer within one attempt timeout shows as `unreachable`; a refusal (no client certificate) is an error, exit 5. With `--digest`, also each state digest, and whether replicas at the same applied index agree. With `--node`: that node's full status |
| `check [--voters N] [--wait D] [--digest]` | admin cert | Health: every member answers and is a `MEMBER`, all agree on one leader, the configuration is committed, no learners, no two incarnations of one name, everyone within 1,000 entries of the commit index, and (with `--voters`) exactly N voters. `--wait` keeps checking until healthy or the time is up. Exit 0 healthy, 3 not, with the reason. The same test as `probe healthy` in the chaos tools |

`check --digest` then waits (up to 5 s, or the rest of `--wait`) for the applied indexes to agree and compares state digests: exit 1 if replicas at the same index differ. It is meant for a quiet cluster; under steady writes the indexes keep moving, and it says `replicas not compared` (exit 3) rather than raise a false alarm.

## 5. Maintenance commands

All need the admin certificate. They map one-to-one onto the admin API.

| Command | Admin RPC | Sent to | Notes |
|---|---|---|---|
| `transfer-leadership [ID]` | `TransferLeadership` | the leader | To the voter ID, or to the most caught-up voter. Prints the new leader |
| `remove ID` | `Remove` | the leader | Removes a member that can't leave by itself (dead). Prints the server's warnings, e.g. about quorum. Asks first on a terminal unless `-y` |
| `join ID PEER_ADDR CLIENT_ADDR` | `Join` | the leader | Adds a member by hand (nodes normally join on their own at start): a running node's full id (`n4#5f3a0c91d2e4`) and `host:port` addresses, else refused. Waits until it is a voter |
| `set-limits [--max-bytes N] [--session-timeout D] [--max-sessions N] [--max-clock-step D]` | `SetLimits` | the leader | Through the log, so every replica changes together. Prints the limits in force; with no options, changes nothing and just shows them |
| `leave --node A` | `Leave` | that node | The node leaves the cluster and stops. `--node` is required: this command never picks a node for you. Asks first on a terminal unless `-y` |
| `snapshot --node A` / `snapshot --all` | `Snapshot` | that node / each node | Compacts the log now. Prints the snapshot index and size per node |

`ID` is a member id as `members` prints it (`n2#d30ff3f0c42a`), or just the name (`n2`) when exactly one member has that name; an unknown name is refused (exit 5). A node address (`--node`) goes through the address map like any other.

### How admin calls handle failures

Data commands get their retry rules from CLIENT.md. Admin calls need their own, because only some are safe to repeat. The library class `RaftCacheAdmin` (§8) implements them:

- **Leader-only calls** (`transfer-leadership`, `remove`, `join`, `set-limits`) start at the current leader guess (from discovery). On `NOT_LEADER` with an address they follow it at once, up to 3 redirects in a row, then back off between redirects, as CLIENT.md §4. On `NO_LEADER`, `SHUTTING_DOWN`, `OVERLOADED` or a connection that failed before the request was sent, they back off, rediscover and try again until the timeout.
- **`members`** asks the leader guess; if the node that answers names another leader, it asks that one (only the leader knows match indexes).
- **Calls to a named node** (`status --node`, `snapshot`, `leave`) never redirect: the node is the point. They retry a failed connection to that node until the timeout.
- **When the outcome is unknown** (the deadline passed, or the connection broke after the request was sent):
  - `status`, `members`, `topology`, `snapshot`, `set-limits` (absolute values) and `join` (the server makes a repeated join wait for the same join) are safe to repeat, so they retry.
  - `transfer-leadership`, `remove` and `leave` are not: repeating one could act twice. They stop at once with exit 4 (**outcome unknown**); check with `members` or `leader`.
- `INVALID_ARGUMENT`, `UNAUTHENTICATED` and `PERMISSION_DENIED` fail at once with exit 5.

## 6. The interactive prompt and `loop`

**The prompt** keeps one client and its sessions. It shows `CLUSTER/LEADER>` and updates as leadership moves (`dev/?>` while there is no leader). A failed command prints its error and the prompt carries on. `help` lists the commands and `help COMMAND` shows one. Line editing, history and Tab completion come from JLine (keys in the quick reference above). Member names and addresses for completion come from the last topology the CLI saw; pressing Tab never waits on the network, and refreshes them in the background when they are more than a few seconds old.

While a line is being typed, the terminal's signal keys are off and Ctrl-C reaches the editor as a key, which ends the prompt (exit code 0, as Ctrl-D). Each command typed at the prompt runs on a thread of its own, and while it runs the signal keys are back on: Ctrl-C interrupts it. Commands that wait (`check --wait`, `leader`, the replica comparison, `loop`) stop at once; `loop` stops after the operation in flight and prints its summary. A command still stuck in a call after 1 s is left to finish unseen (its output is dropped; `loop`'s summary is printed then, without that operation), and the prompt comes back with `(interrupted)`. In one-shot mode Ctrl-C stops the CLI as it would any program, after shutdown hooks such as `loop`'s summary, with exit code 130.

**`loop`** shows the client riding through failures, for demos, runbooks and game days, like `redis-cli --latency` with writes. It writes a counter to a key and reads it back, over and over, one line per operation. Here the leader was killed with `pkill -9 java` during the 16th read:

```
time          op    result                    ms  leader
22:38:27.932  get   15                       4.0  n1
...
22:38:29.207  get   16                    1065.6  n3   <- 2 backoffs
22:38:29.431  get   17                       5.3  n3
...
120 ops in 14.4s: 120 ok, 0 unavailable, 0 outcome unknown, 0 lost; slowest 1.1s
```

Options: `--key K` (default `raftcache-cli-loop`), `--every D` (pause after each operation, default 200ms), `--count N` (writes, each followed by a read; default until Ctrl-C). It continues from the key's current value. Every read must return the last value acknowledged, or a later one whose write's outcome was unknown; anything else is reported as `LOST WRITE` on stderr and makes the exit code 1. Ctrl-C prints the summary.

## 7. Output, verbosity and exit codes

- **On a terminal**, results are formatted as in the examples: quoted values with their version, `(nil)`, `(deleted)`, `(condition failed)`, tables with headers.
- **In a pipe** (or with `--raw`), results are bare: a value's bytes, a version number, `1`/`0` for a delete, nothing for `(nil)` (the exit code says it), tables without headers. Like `redis-cli`, so `$(raftcache-cli get k)` just works.
- **`--json`**: one JSON object per result, and errors as `{"command":...,"error":"unavailable","message":...}`. Values are text when valid UTF-8, else base64 with `"encoding":"base64"`.
- **`-v`**: every client event on stderr, one line each with a timestamp: discovery (how many answered, the leader and term chosen), each attempt (operation, target, result, milliseconds), redirects, backoffs (how long, after what), leader guesses dropped, sessions opened or dropped. **`-vv`** adds the background topology refreshes.

  ```
  22:38:47.880  discovery: leader n3#8aed4b516936 at n3:7001, term 2, 3 members (1 of 1 answered)
  22:38:47.899  attempt RegisterSession -> n3:7001: ok (17.9 ms)
  22:38:47.900  session 107 opened
  22:38:47.905  attempt Put -> n3:7001: ok (4.6 ms)
  ```

- **Errors** go to stderr as one line, with the kind (CLIENT.md §8) and the last cause: `(error) unavailable: no outcome within the request timeout after 0 attempt(s); last: no seed or member answered a topology query`.

| Exit | Meaning |
|---|---|
| 0 | Done: found, written, deleted, healthy |
| 1 | A definite negative answer: not found, condition failed, replicas differ, a lost write in `loop`, a cancelled `remove` or `leave` |
| 2 | Usage error: bad option, missing argument, unreadable file |
| 3 | Unavailable: no leader or no answer before the timeout; not healthy. Nothing was changed |
| 4 | Outcome unknown: a write or a non-repeatable admin call may or may not have happened |
| 5 | Refused: invalid request, too large, authentication or permission failure, unknown member |

## 8. The library underneath

The CLI uses only public API of `raftcache-client`. Three parts of it exist for the CLI, and each is useful to applications too:

1. **`Builder.addressMapper(UnaryOperator<String>)`**: translates every address before the client dials it (seeds, topology answers, redirects). Members keep their advertised addresses and ids; the mapped address is used only for dialing ([CLIENT.md](CLIENT.md) §2).
2. **`Builder.listener(ClientListener)`**: an optional observer of `ClientEvent`s (`Discovered`, `Attempt`, `Redirected`, `BackingOff`, `LeaderLost`, `SessionOpened`, `SessionDropped`). No cost when unset; a listener that throws is ignored. It observes; it can't change routing. The CLI's `-v`, its prompt and `loop` are listeners.
3. **`RaftCacheAdmin`**, from `RaftCacheClient.admin()`: the admin API with the failure handling of §5, sharing the client's connections, discovery and settings. Methods: `topology()`, `status(node, digest)`, `statusAll(digest)`, `members()`, `transferLeadership(id)`, `remove(id)`, `join(...)`, `setLimits(change)`, `leave(node)`, `snapshot(node)`. Results are plain records, not protobuf messages. `RaftCacheClient.topology()` is a shortcut for the first.

The CLI itself (argument parsing, formatting, the prompt, `loop`, `check`) lives in the `cli` package and is not public API. It runs in process through `RaftCacheCli.run(args, env, stdin, stdout, stderr, ttyIn, ttyOut)`, which the tests use.

## 9. Tests

- **Unit tests** (raftcache-client): prompt tokenizing, durations, sizes, address maps, command options and `-x` bytes (`ArgsTest`); value quoting, hex, JSON and human numbers (`OutputTest`); help, usage errors and an unreachable cluster with their exit codes, and Ctrl-C stopping a `loop` at the prompt, which keeps going (`RaftCacheCliTest`); the address mapper and listener against a fake node (`AddressMapperTest`); Tab completion of commands, options, member names and addresses, and the history file setting (`LineEditorTest`). The editing itself was checked by hand on a terminal (arrows, history across sessions, Ctrl-R, Ctrl-C at the prompt and during a command, Ctrl-D); Ctrl-C was rechecked on a pseudo-terminal: `check --wait` interrupted 8 times out of 8 and the prompt kept going, `loop` stopped with its summary, Ctrl-C at the prompt quit, and a one-shot `loop` still exits 130 after its summary.
- **End to end** (`CliTest` in raftcache-conformance: three real nodes in one JVM behind fault-injecting proxies, which also record admin calls):
  - data commands with their terminal, raw and JSON output and exit codes; usage errors;
  - binary values through `-x`, raw output byte for byte, hex and base64;
  - commands piped on stdin share one session, and the worst exit code wins; `-r` and `-i` repeat;
  - after leadership moves, the next write's redirect is followed and shows in `-v`;
  - `loop` rides through the leader's loss with no lost write;
  - no leader at all: exit 3 within the timeout;
  - a leader-only admin call retries through `NO_LEADER` answers;
  - a lost answer to `set-limits` is retried; a lost answer to `remove` is exit 4, sent once;
  - `topology`, `leader`, `members`, `status --digest`, `check` (`--voters`, `--digest`, after a member leaves, with `--wait`), `snapshot --all`, `transfer-leadership`, `leave`, and an unknown member refused.
- **Docker** (`CliContainerTest`, `-Pcontainers`): `raftcache-cli.jar` from the host against a cluster of containers through `--address-map`: health, put and get, status, and a get that follows the new leader after the old one is killed.

## 10. Not included

- Listing or scanning keys: the protocol has no such call.
- Replacing the server's admin commands.
- Bulk loading and benchmarking (that's `LoadGenerator`), and multi-group routing (Phases 7–9 will extend this CLI along with the client).
- Finer-grained admin roles: the server has none (D11).

## 11. Decisions

Made 2026-11-30, when it was built:

| | Decision | Chosen |
|---|---|---|
| C1 | The command's name | `raftcache-cli` |
| C2 | The CLI's classes in the library jar, or a separate module | In `raftcache-client`: no new dependencies, and the shaded jar is a separate artifact. A separate module is easy later if the library should stay minimal |
| C3 | `ClientListener` and `addressMapper` as public library API | Yes: both are small, optional, and useful to applications (tracing, port forwarding) |
| C4 | `remove` and `leave` ask first on a terminal | Yes, skipped with `-y`, and never asked when stdin isn't a terminal |
| C5 | Line editing and history at the prompt (2026-12-01; first left to `rlwrap`) | JLine 3, an optional dependency of `raftcache-client`, so library users don't get it. Its `exec` terminal (stty, no native library and no JVM warnings), with the signal keys off while a line is read: as a signal, Ctrl-C raced the editor and sometimes ended the prompt as if Ctrl-D had been pressed |
