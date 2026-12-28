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
| `PERSIST <key>` | persist | `persist(key)` | `(status) OK` |
| `TTL <key>` | ttl | `ttl(key)` | `(integer)` seconds remaining: `-2` no key, `-1` no expiry |
| `PTTL <key>` | pttl | `pttl(key)` | `(integer)` milliseconds remaining: `-2` no key, `-1` no expiry |
| `EXISTS <key>` | exists | `exists(key)` | `(integer) 1` / `0` |
| `KEYS <pattern>` | keys | `keys(pattern)` | matching live keys, sorted, one per line (`(empty array)` if none) |
| `SCAN <cursor> [MATCH <pattern>] [COUNT <n>]` | scan | `scan(cursor, pattern, count)` | first line `cursor: <next>` (`0` = complete), then this page's keys |
| `FLUSHALL` | flush all keys | `flush()` | `(status) OK` |
| `INFO` | node state | `state()` at the first answering bootstrap node | `# section` / `key: value` block |
| `CLUSTER INFO` | cluster state | `state()` fanned out over the known node set | summary lines (known nodes, leader, term, state) |
| `CLUSTER NODES` | cluster state | `state()` fanned out over the known node set | one line per node: address, role, term, indices |
| `BENCH --duration <n> [driver flags]` | workload | shared `WorkloadDriver` + `DriverOptions.fromFlags` (the same two classes `ClientMain` uses) | the `BenchReport` line |
| `HELP` | — (local) | none | the command table |
| `QUIT` / `EXIT` | — (local) | none | ends the REPL (REPL-only verbs) |

Commands are **case-insensitive** (`set` ≡ `SET`, as in redis). Arguments after the
command are matched positionally and case-sensitively.

**`GET` freshness (inherited from the client)**: reads are **leader-committed and
linearizable** (by default read-index, `design/READ-INDEX-SPEC.md`; the opt-out
log-entry path is `design/JEPSEN.md` §6) — the leader resolves a read against its
committed state, and because the leader applies a write before it ACKs it,
read-your-own-write holds on the same session. A *fresh* client with no known
leader (e.g. a standalone one-shot `GET` following a separate one-shot `SET`)
dials the first `--servers` entry and, if that node cannot resolve the read,
follows its typed `NOT_LEADER` reply — the named leader hint when it carries one,
else the next `--servers` candidate (each node at most once, B §3.5 anti-loop) —
so a just-committed key reads its committed value; it does **not** transiently
read `(nil)` from a lagging replica, and on the minority side of a partition the
read **fails** rather than serving stale. Listing the leader's address first in
`--servers` (or using the REPL, where one session shares one client and its
leader knowledge) simply skips one rotation hop.

**`TTL`/`PTTL`/`KEYS`/`SCAN` freshness**: like `GET`, these are leader-only
reads — the leader answers after the read-index quorum confirmation, so a
minority-side read fails rather than serving stale state. `TTL`/`PTTL` are
computed by the leader against its state machine's clock at serve time
(`-2` absent/expired, `-1` no expiry). `KEYS`/`SCAN` enumerate the leader's
live keys (expired entries excluded), glob-filtered and sorted; `SCAN` pages
over that sorted match set with an opaque cursor (`0` = start/complete) and
`COUNT` is a page-size hint — each page is a point-in-time view, so keys
written between pages may appear or shift.

**Fan-out for the `CLUSTER` verbs**: the node set is the union of `--servers` and the
`cluster` views the answers report (the same widening discovery does internally). Each
node is probed once, in parallel, bounded by the per-request budget; a node that does
not answer is rendered as `state: ? (unreachable)` rather than failing the command —
diagnostics must report, not abstain.
 
**`cluster_state` — three values, not two.** The `CLUSTER INFO` health line is the CLI's
inference over the probed states (the wire carries no cluster-wide "state" fact). It
distinguishes three situations an instantaneous probe can legitimately observe, over the
*different* reachable members (quorum = `members/2 + 1`):
 
- `ok` — exactly one leader: a healthy cluster.
- `electing` — no leader yet, but a quorum of members is reachable, so a leader *will*
  be elected (Raft guarantees it once a majority is up). This is a transient in-flight
  state — e.g. the first second or two after a full cluster restart, while the election
  runs — and it is *not* a fault. Collapsing it into `fail` is what made a merely
  restarting cluster look broken; re-probing a moment later shows `ok`.
- `fail` — a genuine fault: either no quorum is reachable (partitioned, cannot elect) or
  more than one leader is reporting (split brain).
 
### Out of scope (by the wire contract, not by laziness)

`DBSIZE` and friends still have **no wire verb** — the frozen IDL carries
`put`/`get`/`delete`/`expire`/`persist`/`ttl`, `KEYS`/`SCAN`, `FLUSHALL`
(`design/FLUSHALL.md`, 2026-12-07), and the state probe
(`src/main/proto/wire.proto`). The rest are not faked. `SHUTDOWN`, `CONFIG`,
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
- **REPL quality of life, terminal only** (`LineEditor` + `TerminalLineReader`): when
  stdin is a TTY and `stty` is available, the REPL reads raw input
  (`stty raw -echo onlcr opost` — `raw` turns the *output* side off too, so the
  kernel's `\n`→`\r\n` translation must be re-armed, see bug (7)), state captured
  with `stty -g` first, restored on exit *and* in a shutdown hook) and gives the line
  arrow-key / Home / End editing, emacs-style Ctrl bindings
  (Ctrl-A/E, Ctrl-U/W/K, Ctrl-Y yanks from a 20-entry kill ring), and **in-session**
  ↑/↓ history (non-blank lines, no consecutive duplicates; walking down past the newest
  returns to a blank line). Real redis-cli does not persist history either, so there is
  no `~/.raftcache_history` to leak keys. If the raw-mode setup cannot succeed (no
  `stty`, stdin not a TTY), the REPL falls back to the plain line-buffered reader, so
  the piped behaviour above is unchanged.
- **The prompt is drawn before the first keystroke, not by it** (`LineEditor.render`,
  called by `TerminalLineReader.readLine` before the read loop). The editor only
  re-draws inside `feed`, so without the proactive render the operator sees a bare
  cursor on a blank line after each result — the prompt (and the fact the REPL is
  waiting) surfaces only when a character is typed, and Enter on the empty line prints
  nothing at all. That was the reported "captured cursor / no line breaks" defect;
  rendering the empty line up front leaves the cursor right after a visible prompt,
  immediately after every result line.
 - **The redraw contract** (the D9 render, when the width is known via `stty size`):
   a redraw *undoes the previous draw exactly* — the terminal cursor walks back to the
   previous draw's first physical line (CUU), returns to column 0 (`\r`), and every
   physical line that draw occupied is erased individually (`\033[K`, CUD between) —
   then re-draws the **whole** prompt+line, and parks the cursor at the edit point
   (CUU/CUD + absolute column `\033[<n>G`). Consequences that matter to the operator:
   the text *right of the cursor stays visible while it moves* (the old up-to-cursor
   draw made backspace look like an erase and right-arrow like a restore); shrinking a
   wrapped line clears the stale continuation above it (the old `\r\033[K` ×N cleared
   the *same* line N times). A draw that exactly fills the last column emits one
   padding space to force the wrap, so the cursor arithmetic never sits in the
   terminal's "wrap pending" state. `LineEditor.endLine` parks the cursor at the draw
   end before any `\r\n` the REPL emits on its own (submit, Ctrl-D on an empty line,
   end-of-input) — the newline always starts at a clean column 0, so result output
   never lands in the middle of a wrapped input line. Without a width (`stty size`
   unavailable) the editor degrades to the documented fallback: single-line clear and
   a draw up to the cursor — functional, byte-identical buffer state, just a coarser
   screen.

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
5. **Ctrl-C clears the line; it no longer kills the process.** In raw mode the byte is
   consumed by the reader (redis-cli treats it as "discard this input"), and in the
   buffered fallback the JVM still sees the usual cooked-mode SIGINT — so the behaviour
   change is terminal-only, and it is parity, not a departure.

## 5. Client API delta

One new public verb on `RemoteCacheClient` — `state(NodeAddress target)`
(`CompletableFuture<StateResponse>`): the `StateRequest` probe the client already sends
privately during discovery, exposed for diagnostics. It routes to the *named* node
(state probes are role-agnostic on the node side), is bounded by the same
per-request budget as the other verbs, and fails with the same typed errors
(`NoLeaderException` is never in the picture — a state probe needs no leader). The
`PING`/`INFO`/`CLUSTER` commands are composition over it; no new wire messages.
(`flush()`, added by `design/FLUSHALL.md`, is the second public verb on the
client — a write, so it rides the existing write path, not a new message family.)

## 6. Evidence

`RedisCliMainTest` (port block **42961–42963**, disjoint from the 42901–42903 / 42941 /
42951–42953 blocks per the fixed-port policy): a 3-node in-JVM `NodeMain` cluster;
one-shot invocations call `RedisCliMain.run(...)` in-process (exit-code assertions per
§4); the REPL is driven as a **separate JVM with a piped stdin script** — PING, SET,
GET, GET miss, ECHO, EXPIRE, DEL, FLUSHALL, GET (post-flush miss), INFO,
CLUSTER NODES, HELP, QUIT — asserting the
redis-style lines on stdout and a clean exit. A dead-bootstrap case pins the exit-1
contract, and malformed invocations pin exit 2.

The line editor is tested as a **pure byte-stream state machine** — `LineEditorTest`
(30 tests in `raftcache-cli`): key bindings, CSI/SS3 parsing, history wrap/dedupe/blank
skip, kill-ring yank, UTF-8 decode (multi-byte, surrogate, malformed), cursor clamps,
the D9 redraw contract — whole-line redraw (text right of the cursor stays visible,
cursor parked by absolute column), per-physical-line erasure of a wrapped previous
draw, and a submit on a wrapped line ending the line at a clean column before its
`\r\n` — plus the proactive render: the prompt appearing on a fresh line without any
keystroke, both from a cold start and right after a submit (the regression pair for
the "captured cursor" defect). Because the terminal reader is nothing but "stty raw mode + feed
bytes to this editor," that suite is exactly what the terminal path does, and it runs in
CI without a TTY; `TerminalLineReaderTest` pins the one assertable TTY fact — opening
fails cleanly (IOException, nothing left changed) when stdin is not a terminal.

The one thing the byte-stream suite cannot prove — that raw mode actually comes up on a
real TTY — is checked by a PTY smoke test that runs the CLI under a pseudo-terminal:

```sh
# a live cluster on :9101; force a winsize first (a bare script pty is 0x0, which
# sends the editor down the degraded path), then help — a multi-line result — types
# ECHO, recalls it with ↑, resubmits, QUITs
printf 'help\rECHO hi there\r\033[A\rQUIT\r' \
  | script -qec "stty rows 24 cols 80; bin/redis-cli.sh --servers 127.0.0.1:9101" /dev/null
```

A passing run shows the editor's per-keystroke echo (`> E`, `> EC`, …), no
`terminal line reader unavailable` warning, **every line of the multi-line `help`
result starting at column 0** (no staircase — bug (7)), the ↑ recall re-rendering
`ECHO hi there` and re-submitting it (`hi there` twice), a prompt visible *before*
the first keystroke and *immediately after* each result line (no bare cursor on a
blank line), and a clean `QUIT`. It does not run in CI (needs
a TTY) but is the acceptance gate for any change to `TerminalLineReader`. It caught
three bugs the unit suite could not: (1) `ProcessBuilder` connects the child's fd 0 to a
pipe by default, so the spawned `stty` saw a pipe and failed with ENOTTY even though the
JVM's own stdin was a TTY — fixed by `redirectInput(Redirect.INHERIT)`; (2) `stty raw -echo`
was passed as a single argv element, which `stty` rejects — the settings must be split
into one argument each (word-splitting the `stty -g` output restores it just the same);
(3) the prompt was drawn only as a side effect of the first keystroke, so after each
result line the terminal held a bare cursor on a blank line — the reported "captured
cursor / no line breaks" state, where a typed letter seemed to "release" the terminal
and Enter did nothing. Fixed by rendering the empty line before the read loop
(`LineEditor.render`), with the two `render*` byte-stream tests above as the regression
guard; (4) **backspace appeared to erase, right-arrow to restore** — the live-terminal
defect reported after D8. The key handling was always correct; the *render* drew only
prompt + line[0, cursor), so moving the cursor left erased everything right of it
(`\033[K`) and crossing back re-drew it. Fixed by the D9 redraw contract above
(§3): undo the previous draw exactly, re-draw the whole line, park the cursor —
`redrawRedrawsTheWholeLineSoTextRightOfTheCursorStaysVisible` pins the byte trace;
(5) **stale text on wrapped lines** — the old wrap-clearing loop emitted `\r\033[K` N
times, clearing the *same* (last) line N times (`\r` is a carriage return, not an
"up") and leaving the previous draw's continuation above. Fixed by the same undo:
each physical line of the previous draw is erased individually
(`redrawErasesEveryPhysicalLineThePreviousDrawOccupied`); (6) **result output
scattered / right-shifted** — Enter with the cursor mid-line on a wrapped input
emitted `\r\n` from that column, so the next output (e.g. `HELP`) started in the
middle of a continuation line. Fixed by `LineEditor.endLine` parking the cursor at
the draw end before any REPL-emitted newline (submit, Ctrl-D on an empty line,
end-of-input), pinned by `submitOnAWrappedLineEndsTheLineBeforeTheNewline`;
(7) **multi-line results staircased on a live terminal** — reported from a real
tty: `help` (any multi-line result) drew each line starting where the previous one
*ended*, and the next prompt landed mid-line. `stty raw` turns the *output* side off
(`-opost`), so the kernel stopped translating the bare `\n` a `println` writes into
`\r\n`. Fixed by appending `onlcr opost` to the apply string
(`TerminalLineReader.open`) — `opost` must be listed explicitly: GNU stty (9.7,
verified here) sets the `onlcr` bit but leaves `-opost`, where it is inert. The
editor's byte stream is untouched (its `\r\n` goes out as a harmless `\r\r\n`), so
the `LineEditorTest` contract is unchanged; the PTY smoke above now runs a
multi-line `help` result and is the regression guard for this.

## 7. Non-goals

No per-client identity / mutual TLS (TLS + static password are supported via the
global `--tls`/`--password` flags — see `OPERATIONS.md` §1b), no membership verbs, no watch/monitor
mode, no `--cluster` key-routing (single shard), no output formats beyond the two above
(`--json` could ride the same result model later — not needed yet).
