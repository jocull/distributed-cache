# raftcache-cli: the reference client

**Status: spec, not built yet (2026-11-30).** Once it's built, this page becomes its user guide.

A command-line client for a raftcache cluster as it exists today: one Raft group, the client protocol and the admin API ([PROTOCOL.md](PROTOCOL.md)). It runs data commands (get, put, compare-and-set, delete), inspects the cluster, and runs the maintenance operations. It does all of this the way [CLIENT.md](CLIENT.md) requires: it finds the leader, follows redirects, backs off and rediscovers on failure, and reports every outcome as one of a few clear results.

It is the **reference** client in two ways:

- **For people:** the one tool to poke a cluster by hand, script against it, and run the runbooks. It works from the host against the Docker dev cluster, which a plain client can't do today (see [OPERATIONS.md, Quick start](OPERATIONS.md#quick-start-docker)).
- **For client authors:** with `-v` it prints every discovery, attempt, redirect and backoff, so it shows the protocol at work. It is built only on the public `raftcache-client` API, so it is also a worked example of using that library.

## 1. Where it lives and how it ships

- **Code:** the `raftcache-client` module, package `com.github.jocull.raftcache.client.cli`, main class `RaftCacheCli`. It adds no runtime dependencies to the library: no argument-parsing library, no JSON library, no line editor. Applications that depend on `raftcache-client` get the CLI classes too, but nothing new on their classpath.
- **Executable:** the module also builds `raftcache-client/target/raftcache-cli.jar`, a shaded jar that contains everything it needs (attached with the classifier `cli`, so `mvn install` publishes it next to the library). Run it with `java -jar raftcache-cli.jar ...`, Java 17 or newer.
- **In Docker:** the tools image (`docker/tools.Dockerfile`) gets a `raftcache-cli` command, next to `load` and `probe`.
- **The server's admin CLI** (`raftcache status`, `members`, ... in `raftcache-server`) stays for now. Once this CLI covers it, the server's commands can become a thin wrapper over it (a follow-up, not part of this work).

## 2. Connecting

| Option | Environment variable | Default | Meaning |
|---|---|---|---|
| `--seeds A,B,...` | `RAFTCACHE_SEEDS` | `localhost:7001` | Addresses (host:port) to discover the cluster from. Any members will do; the leader is found from them |
| `--ca FILE` | `RAFTCACHE_TLS_CA` | | Trust this CA (PEM). Needed for every command unless `--plaintext` |
| `--cert FILE`, `--key FILE` | `RAFTCACHE_TLS_CERT`, `RAFTCACHE_TLS_KEY` | | A client certificate. Needed for admin commands (§5); optional for data commands |
| `--plaintext` | `RAFTCACHE_TLS_DISABLED=true` | off | No TLS (a cluster started with TLS disabled) |
| `--address-map FROM=TO,...` | `RAFTCACHE_ADDRESS_MAP` | | Replace advertised addresses before dialing, e.g. `n1:7001=localhost:17001`. Applied to every address the cluster hands out (topology, redirects) and to seeds |
| `--timeout D` | `RAFTCACHE_TIMEOUT` | `10s` | Request timeout: how long one command may keep retrying |
| `--attempt-timeout D` | | `2s` | Timeout for each attempt |

Durations are written `500ms`, `5s`, `2m`. Options can come before or after the command.

**From the host against the Docker dev cluster**, the address map makes it work despite the advertised names (the dev certificates are valid for `localhost`):

```sh
export RAFTCACHE_SEEDS=localhost:17001,localhost:27001,localhost:37001
export RAFTCACHE_ADDRESS_MAP=n1:7001=localhost:17001,n2:7001=localhost:27001,n3:7001=localhost:37001,n4:7001=localhost:47001
export RAFTCACHE_TLS_CA=docker/certs/ca.pem RAFTCACHE_TLS_CERT=docker/certs/admin.pem RAFTCACHE_TLS_KEY=docker/certs/admin-key.pem
java -jar raftcache-client/target/raftcache-cli.jar status
```

For a real cluster the mapped names must still match the nodes' certificates; the address map is for port forwarding and container networks, not a way around TLS.

## 3. Data commands

These use `RaftCacheClient`, so they get every rule of CLIENT.md: the leader guess, redirects, backoff, rediscovery, sessions, and safe retries of writes with the same session and sequence number.

| Command | What it does | Result printed | Exit |
|---|---|---|---|
| `get KEY` | Linearizable read | Value, version, metadata | 0 found, 1 not found |
| `put KEY VALUE` | Write | `written version N` | 0 |
| `put KEY --file F` / `put KEY --stdin` | Write the bytes of a file / of stdin | as above | 0 |
| `cas KEY VERSION VALUE` | Write only if the key's version is still `VERSION` (`put --if-version`) | `written version N`, or `condition failed: current version M` | 0 written, 1 condition failed |
| `delete KEY` | Delete | `deleted` or `did not exist` | 0 |
| `delete KEY --if-version N` | Delete only at that version | as above, or `condition failed` | 0, or 1 condition failed |

Put options: `--ttl D` (expire after D, in the cluster's replicated time), `--meta NAME=VALUE` (repeatable), `--if-version N`. Get options: `--raw` writes only the value's bytes to stdout (for binary values and pipes). Without `--raw`, a value that is valid UTF-8 prints as text, otherwise as hex.

Version 0 in `cas` and `--if-version 0` means "only if the key doesn't exist".

Every one-shot invocation opens a new session (CLIENT.md §6), which the cluster forgets after its session timeout. That is fine for occasional use. For many commands in a row, use `shell` (§6) or a script that pipes into it, not hundreds of separate invocations.

## 4. Looking at the cluster

| Command | Needs | What it does |
|---|---|---|
| `topology` | CA only | What the cluster tells clients: cluster id, term, leader, each member's id, client address and voter flag. Asks every seed and prints the highest-term answer, as discovery does |
| `leader` | CA only | Just the leader's id and address. Exit 3 if no leader could be found before the timeout |
| `members` | admin cert | The configuration as the leader sees it, with match indexes (how far each member has replicated) |
| `status [--node A] [--digest]` | admin cert | Without `--node`: one row per member (asked in parallel): id, role, state, term, commit, applied, last and snapshot index, keys, bytes, how far behind the leader. A member that doesn't answer shows as `unreachable`. With `--digest`, also each state digest, and whether replicas at the same applied index agree. With `--node`: that node's full status |
| `check [--voters N] [--wait D] [--digest]` | admin cert | Health: exactly one leader that every member agrees on, N voters (default: as many as there are members), no learners, everyone within 1,000 entries of the leader, one incarnation per name. With `--wait`, keeps checking until healthy or the time is up. Exit 0 healthy, 3 not. The same test as `probe healthy` in the chaos tools |

`check --digest` also holds until applied indexes agree and compares state digests: it fails (exit 1) if replicas at the same index differ. It is meant for a quiet cluster (no writes); under load the indexes keep moving and it reports that instead of a false alarm.

## 5. Maintenance commands

All need the admin certificate. They map one-to-one onto the admin API.

| Command | Admin RPC | Sent to | Notes |
|---|---|---|---|
| `transfer-leadership [ID]` | `TransferLeadership` | the leader | To the voter ID, or to the most caught-up voter. Prints the new leader |
| `remove ID` | `Remove` | the leader | Removes a member that can't leave by itself (dead). Prints the server's warnings, e.g. about quorum. Asks for confirmation unless `--yes` |
| `join ID PEER_ADDR CLIENT_ADDR` | `Join` | the leader | Adds a member by hand (nodes normally join on their own at start). Waits until it is a voter |
| `set-limits [--max-bytes N] [--session-timeout D] [--max-sessions N] [--max-clock-step D]` | `SetLimits` | the leader | Through the log, so every replica changes together. Prints the limits in force |
| `leave --node A` | `Leave` | that node | The node leaves the cluster and stops. `--node` is required: this command never picks a node for you. Asks for confirmation unless `--yes` |
| `snapshot --node A` / `snapshot --all` | `Snapshot` | that node / each node | Compacts the log now. Prints the snapshot index and size per node |

`ID` is a member id as `members` prints it (`n2#d30ff3f0c42a`) or just the name (`n2`) when exactly one member has that name.

### How admin calls handle failures

Data commands get their retry rules from CLIENT.md. Admin calls need their own, because only some are safe to repeat. A new class in the library, `RaftCacheAdmin` (§8), implements them:

- **Leader-only calls** (`transfer-leadership`, `remove`, `join`, `set-limits`) start at the current leader guess (from discovery). On `NOT_LEADER` with an address they follow it at once, up to 3 redirects in a row, then back off between redirects, as CLIENT.md §4. On `NO_LEADER`, `SHUTTING_DOWN`, `OVERLOADED` or a connection that failed before the request was sent, they back off, rediscover and try again until the timeout.
- **Calls to a named node** (`status --node`, `snapshot`, `leave`) never redirect: the node is the point. They retry a failed connection to that node until the timeout.
- **When the outcome is unknown** (the deadline passed, or the connection broke after the request was sent):
  - `status`, `members`, `topology`, `snapshot` and `set-limits` are safe to repeat (`set-limits` sets absolute values), so they simply retry.
  - `transfer-leadership`, `remove`, `join` and `leave` are not: repeating one could act twice. They stop with exit 4 (**outcome unknown**) and say what to check (`members`, or `leader`).
- `INVALID_ARGUMENT`, `UNAUTHENTICATED`, `PERMISSION_DENIED` and an unknown `ID` fail at once with exit 5.

## 6. Interactive and continuous modes

**`shell`** keeps one client and its sessions open and reads commands from stdin, one per line, with the same syntax as one-shot commands (without the connection options). It prints a prompt only when stdin is a terminal, so `raftcache-cli shell < script.txt` runs a script. Each command's failure is printed and the shell carries on; at the end it exits with the worst exit code it saw. No line editing or history: no extra libraries (use `rlwrap` if you want them).

**`loop`** shows the client riding through failures, for demos, runbooks and game days. It writes a counter to a key and reads it back, over and over, and prints one line per operation:

```
time          op    result               ms   leader
12:04:31.204  put   written v=412       1.8   n1
12:04:31.410  get   412                 0.9   n1
12:04:31.612  put   written v=413    1204.5   n2   <- n1 killed: 1 redirect, 2 backoffs
...
^C
1,214 ops in 4m02s: 1,212 ok, 2 unavailable, 0 outcome unknown, 0 lost; slowest 1.2 s
```

Options: `--key K` (default `raftcache-cli-loop`), `--every D` (default 200ms), `--count N`. It checks that every read returns the last value written (a lost acknowledged write is reported loudly and makes the exit code 1). Ctrl-C prints the summary.

## 7. Output, verbosity and exit codes

- **Human output by default**, as in the tables above.
- **`--json`**: one JSON object per result on stdout, for scripts (`{"command":"get","found":true,"version":12,"value":"hello","metadata":{}}`). Values are text when valid UTF-8, else base64 with `"encoding":"base64"`.
- **`-v`**: every client event on stderr, one line each, with a timestamp: discovery (who answered, with what term and leader; the leader chosen), each attempt (operation, target, result, milliseconds), redirects, backoffs (how long, why), sessions registered or dropped. This shows CLIENT.md at work; `-vv` also prints the admin calls' detail.
- **Errors** go to stderr as one line: the kind (CLIENT.md §8) and the last cause, e.g. `unavailable: no leader after 10s (last: n2:7001 NO_LEADER)`.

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

1. **`Builder.addressMapper(UnaryOperator<String>)`**: translates every address before the client dials it (seeds, topology answers, redirects). Default: unchanged. For port forwarding and container networks. CLIENT.md gains a sentence: a client MAY let the user map advertised addresses; the mapped address is used for dialing only, and member identity stays the id.
2. **`Builder.listener(ClientListener)`**: an optional observer for discovery, attempts, redirects, backoffs and session changes, as small immutable event records. Default: none, and no cost when unset. The CLI's `-v` is a listener that prints. It observes; it can't change routing.
3. **`RaftCacheAdmin`**: the admin API with the failure handling of §5. Built from the same builder settings (seeds, TLS with a client certificate, timeouts, address mapper, listener), sharing discovery code with the data client. Methods: `status(node, digest)`, `statusAll(digest)`, `members()`, `transferLeadership(id)`, `remove(id)`, `join(...)`, `setLimits(...)`, `leave(node)`, `snapshot(node)`. Results are plain records, not protobuf messages, as with the data client.

The CLI itself (argument parsing, formatting, `shell`, `loop`, `check`) lives in the `cli` package and is not public API.

## 9. Tests

- **Unit tests** (raftcache-client): argument and duration parsing, option precedence (flag over environment), address mapping, output formatting (text, hex, JSON escaping), the exit code for every outcome, and the admin retry rules against a fake admin service (§5: which outcomes retry, which stop with exit 4).
- **End-to-end against a real cluster** (raftcache-conformance, which already runs a three-node cluster in one JVM behind fault-injecting proxies, and depends on both client and server). The CLI runs in process through `RaftCacheCli.run(args, env, stdin, stdout, stderr)`. Cases:
  - every data command, and every admin command, with its output and exit code;
  - starting from a follower: a redirect is followed (and shows in `-v`);
  - the leader stops in the middle of `loop`: it carries on under the new leader with no lost write;
  - a leader-only admin call during an election retries until there is a leader;
  - a lost answer to `remove` gives exit 4, a lost answer to `set-limits` is retried;
  - no leader at all: exit 3 within the timeout;
  - `check` fails while a member lags and passes when it catches up; `check --digest` passes on a quiet cluster;
  - `shell` runs a script and reports the worst exit code.
- **Docker** (`-Pcontainers`): the shaded jar from the host against the image's cluster with `--address-map`, so the documented host workflow keeps working.
- **Docs:** OPERATIONS.md's quick start and RUNBOOKS.md switch to `raftcache-cli` where it is simpler (from the host, no JDK container); TESTING.md lists it.

## 10. Out of scope

- Listing or scanning keys: the protocol has no such call.
- Line editing and history in `shell`: no extra dependencies; use `rlwrap`.
- Replacing the server's admin commands (a follow-up, §1).
- Bulk loading, benchmarking (that's `LoadGenerator`) and multi-group routing (Phases 7–9 will extend this CLI with the client).
- Finer-grained admin roles: the server has none (D11).

## 11. Decisions to confirm before building

| | Decision | Suggestion |
|---|---|---|
| C1 | The command's name | `raftcache-cli` |
| C2 | The CLI's classes in the library jar, or a separate `raftcache-cli` module | In `raftcache-client` as asked: no new dependencies, and the shaded jar is a separate artifact. A separate module is easy later if the library should stay minimal |
| C3 | `ClientListener` and `addressMapper` as public library API | Yes: both are small, optional, and useful to applications (tracing, port forwarding) |
| C4 | `remove` and `leave` ask for confirmation on a terminal | Yes, skipped with `--yes`, and never asked when stdin isn't a terminal (scripts) |
