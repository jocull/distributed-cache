# Jepsen Test Harness — Spec

**Status:** ACTIVE (2026-12-10) — spec for the real-Jepsen consistency gate against a
5-node Docker cluster of RaftCache. Supersedes the stale-read *exception* documented in
`HARDENING-PLAN.md` gap 1: with the reads-via-Raft change below, stale reads are no
longer a legal outcome, and the gate checks that with the strict checker.

**Campaign closeout (2026-12-09/10, DEBUG off).** A 46-run campaign across the nine
suites in §5 (plus the `negctl` negative control) surfaced **two product defects**,
both fixed in the product and both proven by the untouched gate:

- **READ-VALUE-PIN** (`kill-leader`, fixed 2026-12-09, `6dae6ce`) — the leader served
  a read from the live map sampled at ack time instead of the read entry's own log
  position. See `design/KILL-LEADER-POSTMORTEM-2026-12-09.md`.
- **REVERT-FROM-RETRY** (`double-kill` + `mixed`, fixed 2026-12-10) — a write whose
  client-ack was lost across a failover was retried and re-applied as a fresh log entry
  *after* an intervening write, reverting the register to the older value. Fixed with a
  client idempotency token + apply-time dedup, plus a commit-quorum liveness witness
  gate and a no-rewind ack-tail adoption. See
  `design/REVERT-FROM-RETRY-POSTMORTEM-2026-12-10.md`.

Campaign tally (post-fix re-runs, DEBUG off): `double-kill`, `mixed`, `churn` GREEN;
`negctl` PASS; full `raftcache-server` build 600/600. **Final verdict: GREEN** — the
gate is not a no-op (it caught two real defects), and the product now holds the bar.

**Endurance follow-up (2026-12-13, DEBUG off).** The standalone `endurance-hot`
soak (50 keys, 120 ops/s target — **~55 achieved on this host**, 497,703 data ops,
348 nemesis ops, ~2 h 30 m, 320 MB per-node heap) surfaced a **third product
defect**, again proven by the untouched gate:

- **SPURIOUS-COMMIT** (`endurance-hot`, found 2026-12-13) — the commit quorum was
  counted off a divergent follower's *self-reported* log tail, so the leader
  committed an entry the live quorum never truly held, applied and ack'd it to the
  client, and lost it on the next failover: a committed write rolled back (WGL
  violations on keys 6, 11, 44; liveness held — zero `:fail`). Fixed in the product
  with a per-connection **verified match index**: the quorum now counts only witness
  positions the leader has *verified* (containment-checked against its own log,
  forward-only, fail-closed at the epoch; the refusal branch verifies nothing).
  Regression test
  `successAck_reportingConflictingTermAtOurIndex_verifiesNothing_commitWaitsForAContainedTail`
  (RED pre-fix / GREEN post-fix). See
  `design/ENDURANCE-HOT-WGL-POSTMORTEM-2026-12-13.md`.

Tally (post-fix, 2026-12-13): full `raftcache-server` build **601/601**; `negctl`
PASS; `endurance-smoke` GREEN; full `endurance` GREEN (195,284 ops, zero `:fail`,
19.73 ops/s). The post-fix `endurance-hot` re-run is the closeout gate for this
defect (verdict in `jepsen/REPORT.md`).

**Consistency bar.** Linearizability, per key, per the Jepsen 0.3.x way: the register
checker (`knossos.model/register` + `jepsen.checker/linearizable`, split into per-key
subhistories by `jepsen.independent/checker`). Jepsen 0.3.x has **no state check**
(`get-state!` no longer exists) — linearizability is the sole consistency bar.

**Environment.** arm64 Debian 13, 4 CPU, 7.9 GiB RAM, 32 GB free disk. Java 25,
Maven 3.9.9 (all deps in `~/.m2`), Docker 29 + Compose v5. Passwordless
`sudo` (needed for `iptables`). No lein/clj binaries — the harness runs as plain
`clojure.main` over a Maven-resolved classpath.

---

## 1. Topology — 5 nodes

`docker-compose.jepsen.yml` (new file, based on `docker-compose.yml`):

- 5 services `node1..node5`, same image `raftcache`, same `networks: [raftcache]`.
- Per-node: `--port 910N --host 0.0.0.0 --address nodeN:910N --peers <all others> --id node-N`,
  published `910N:910N`, `JAVA_TOOL_OPTIONS=-Dnode.awaitPeersBeforeStart=true -Xmx320m -Xms128m`.
- Quorum = 3/5. Kill 2 ⇒ cluster still commits. Kill 3 ⇒ no quorum; the majority side
  survives and re-replicates (in-memory state: a killed node is empty on restart —
  documented, deliberate design).
- Memory budget: 5 × ~300 MB JVMs + ~1 GiB harness JVM + host overhead + the unrelated
  `web-scrape` container (~1.5 GB, never touched) must fit in 7.9 GiB. The
  `-Xmx320m` cap is what makes that hold; the harness JVM is capped at `-Xmx1g`
  (Jepsen's default `-Xmx32g` would OOM this host).

## 2. Harness module — `jepsen/` in this repo

Maven module (added to the root `pom.xml` `<modules>`; independent groupId
`com.github.jocull`, artifact `raftcache-jepsen`):

- **Deps:** `jepsen:jepsen:0.3.16` (repo.clojars.org; pulls clojure 1.12.7, knossos
  0.3.17, `io.jepsen/generator:0.1.9` transitively) + `com.github.jocull:raftcache-client:0.1-SNAPSHOT`
  (local `~/.m2`). Nothing else.
- **Sources** (`src/clj`, run as source — no AOT build step):
  - `raftcache.client` — the Jepsen `jepsen.client/Client` impl over the Java
    `RemoteCacheClient` (§3): `open!` never throws; `invoke!` retries to a 30s
    per-op deadline and returns `:ok` or throws (⇒ `:info`); `setup!` does a
    Raft-committed `FLUSHALL` (retry) for a clean `nil` initial state.
  - `raftcache.codec` — value codec: 8-byte big-endian `long` under map key `"v"`
    (`KeyDataOutput.getData()`).
  - `raftcache.db` — no-op `jepsen.db/DB` (RaftCache already runs as the cluster;
    nothing to set up or tear down).
  - `raftcache.nemesis` — custom `Nemesis`: `kill`/`start` (host `docker kill`/
    `docker start`) + `partition!`/`heal-partition` (`nsenter --net` + `iptables`
    inside each container's netns, §4).
  - `raftcache.perf` — the informational perf checker (§3): always
    `:valid? true`, exception-safe, never touches the bar.
  - `raftcache.tests` — the suite definitions (§5: eleven in the `all` battery +
    three standalone long-duration suites) + the `nemesis-free` checker adapter +
    the composed `checker` (§3) + the per-suite nemesis branches.
  - `raftcache.runner` — `clojure.main` entrypoint: runs one suite or `all`, prints
    results, and explicitly `System/exit`s (jepsen's independent checker fans out
    onto a non-daemon Clojure agent pool).
- **Run** (from the repo root — the classpath base):
  `java -Xmx1g -cp "$(cat <cpfile>):jepsen/src/clj" clojure.main -m raftcache.runner <suite>`
  where `<cpfile>` is the resolved classpath of jepsen 0.3.16 + `raftcache-client`
  (Maven-resolved, `jepsen/pom.xml`; the driver itself is source on the classpath,
  not a compiled artifact). Results land in `jepsen/jepsen-data/<name>-<timestamp>/`
  (fressian store + `results.edn` + `history.edn`) — gitignored; the green verdict
  is reproducible via the runner and recorded in the commit.

## 3. Driver contract (the part Jepsen holds us to)

- **One client per worker thread** (the Java client is thread-safe, but one instance
  per thread keeps per-thread leader caches disjoint). `open!` constructs
  `RemoteCacheClient(List<NodeAddress>)` with `:nodes` = `localhost:9101..9105`;
  `close!` = `client.close()`. `jepsen.client/is-reusable?` = false (fresh client per
  process assignment — the interpreter closes/reopens on process change).
- **Value codec.** Register value = a long; encoded as an 8-byte big-endian `byte[]`
  under the map key `"v"` of `put(key, Map<String,byte[]>)`; decoded from
  `KeyDataOutput.getData().get("v")`; absent/empty ⇒ `nil`. This is exactly the
  register template's `rand/long 5` value domain.
- **Ops.** `:write` = `client.put(key, {"v" v})` — idempotent (same key→same value is
  a re-SET, safe to blind-retry on the leader). `:read` = `client.get(key)`.
  Invoke `:read` carries `:value [k nil]` (the `tuple` form, value actually read
  nil; the completion replaces it with the value read — the register template's
  documented pattern). Completion = `(tuple k v)`.
- **Failure mapping** — hard constraint: **no `:fail` op may ever reach the
  history**. `independent/checker` computes per-key dll-histories and throws
  "Can't compute dll-histories over histories with :fail ops" (⇒ `:valid? :unknown`,
  a RED). So the driver never emits `:fail`:
  - `invoke!` retries the op (jittered backoff) up to a **per-op** 30s deadline.
    A completed op returns `{:type :ok, :value (tuple k v)}` — including a `nil`
    read (a legitimate register miss), which is an `:ok` with `(tuple k nil)`.
  - If the deadline is exhausted, `invoke!` **throws**; the interpreter worker
    (`catch Throwable`) converts the throw to a legal `{:type :info ...}` op.
    `:info` carries no model semantics, so this does not weaken the bar. In
    practice the 30s window is far longer than any nemesis window (≤5s) and the
    majority always keeps quorum, so ops retry-through to `:ok` and no `:info`
    data op is ever produced (verified: zero `:info`/`:fail` data ops in all 6
    green runs).
  - `open!` never throws; `setup!` does a Raft-committed `FLUSHALL` (retry to the
    same 30s deadline) so every key starts at `nil` — the Register model's assumed
    initial state.
- **Generator shape.** Per-key generator `fgen` emits **10 random read/write
  ops** per key (each op a mix of a write with a `rand/long 1000` value, or a
  read). `independent/concurrent-generator <group-size> <keys> fgen` runs one
  group of `<group-size>` threads per key and wraps every `:invoke` value as a
  `[k v]` `MapEntry` tuple via `tuple-gen` — the exact form the checker's
  `independent/checker` later unwraps to the raw `v` the Register model expects.
  The 5-key suites use **group-size 2** over the **fixed key set** `[1 2 3 4 5]`
  (the `register` baseline uses group-size 1 over `[1]`); the nemesis suites wrap
  the data generator in `gen/any (… (gen/nemesis <nemesis-gen>))` so kill/partition
  ops interleave with the data ops. `concurrent-generator` asserts
  `= thread-count (* group-size group-count)`, so `:concurrency` must be a multiple
  of the group size — 10 = 5 keys × 2 for the 5-key suites, 1 for the baseline.
- **Checker — composed (bar + informational).** Jepsen 0.3.16 has a single
  `:checker` slot, and any sub-checker that throws surfaces as `:valid? :unknown`
  (a RED), so the bar and the measurements are composed explicitly
  (`jepsen.checker/compose`) in `raftcache.tests`:

  ```clojure
  (checker/compose
    {:linearizability (independent/checker
                        (nemesis-free
                          (checker/linearizable {:algorithm :wgl :model (model/register)})))
     :perf            (perf/info-perf)})
  ```

  `independent/checker` splits the history into one subhistory per key and
  unwraps each op's `[k v]` tuple to the raw `v` the Register model expects.
  Nemesis ops (non-tuple `:value`) would land in *every* subhistory, and
  knossos' `complete-fold-op` rejects a process running `:invoke` → `:info` →
  `:invoke` (an `:info` does not clear the pending-invoke index — verified
  identical on knossos master, so no version bump fixes it). `nemesis-free`
  therefore strips `:process :nemesis` ops before delegating to WGL: they carry
  no read/write data semantics, so every data op is still validated and the bar
  is not weakened.

  `perf/info-perf` is **informational only and cannot touch the bar**: it
  computes an `InfoPerf` record (duration, throughput, ok/info/fail completion
  mix per op, latency quantiles over the `:ok` ops, 10-way time windows) from
  `jepsen.util/history->latencies`, and returns `{:valid? true, :perf …}`
  unconditionally — every step is wrapped so it never throws (a throw would
  poison the compose into `:unknown`). Jepsen's own `checker/perf` was
  deliberately rejected: it shells out to `gnuplot`, and a missing binary
  throws ⇒ `:unknown` ⇒ the gate broken.

## 4. Nemeses and network partitioning

- **Kills.** Custom `kill`/`start` in `raftcache.nemesis` (chosen over
  `jepsen.nemesis/node-start-stopper` for the same reason as the partitioner):
  a node symbol `:nodeN` resolves to the container `distributed-cache-nodeN-1`,
  then host-side `docker kill` / `docker start` (each a no-op if already in that
  state, via a `docker inspect` running-check). A kill wipes that node's
  in-memory state (documented; quorum 3/5 must survive — and it does, since at
  most one node is ever down while a partition is also active).
- **Partitions.** Custom `Nemesis` (we can't reuse `jepsen.nemesis/partitioner`
  as-is: its `Net` can't parse our `host:port` nodes, and we want the journalable
  `:partition`/`:heal-partition` op shape). `partition!`/`heal-partition` are
  driven directly by the `Nemesis.invoke!` dispatcher:
  - `partition! [p]` ⇒ bidirectional isolation of `p` from its complement: on each
    side, `sudo nsenter --net -t <pid> iptables -A OUTPUT -d <peerIP> -j DROP`
    (enter the target container's netns). Container IPs come from
    `docker inspect --format '{{range .NetworkSettings.Networks}}{{if
    $c.IPAddress}}…{{end}}{{end}}'` — on a **user-defined** network the IP lives
    under `Networks.<name>.IPAddress`, *not* the top-level `IPAddress` (the
    top-level form returns empty ⇒ "No IP" ⇒ the partition silently no-ops).
  - `heal-partition` ⇒ `sudo nsenter --net -t <pid> iptables -F OUTPUT` on all
    nodes (total — clears any DROPs from any prior partition).
  - `kill`/`start` ⇒ `docker kill` / `docker start` (each a no-op if the node is
    already in that state).
  - **Delay (slow node).** `:slow [node delay-ms]` ⇒ egress `tc qdisc replace dev eth0
    root netem delay <ms>` on the victim only (via the same `sudo nsenter --net` path;
    host-side root, so no `NET_ADMIN` in the containers). Egress-only: the victim's
    sends are late, peers' traffic to it is not (ingress needs an `ifb` qdisc — not
    done; slowing the leader still breaks heartbeat cadence and forces elections).
    The qdisc is verified present after apply (`tc qdisc show` must show `netem`) so
    a silently-unapplied delay can't make the suite vacuous. `:heal-delay` deletes
    the qdisc on all nodes; `setup!`/`teardown!` clear delays as well as partitions.
    The `slow-node` suite gates on WGL plus a `slow-availability` checker: ≥ 10 data
    ops invoked inside slow windows, ≥ half `:ok` (WGL alone would pass a stalled
    cluster, whose ops only complete as `:info`); negctl proves both directions.
  - **Jitter / bidirectional (failover-forcing).** Constant delay preserves
    heartbeat cadence, so with the 600–900 ms election timeout it never fires an
    election (verified: `slow-node-long` kept one leader for 12 cycles). `:slow-jitter`
    adds uniform jitter (900±500 ms, 5% loss) so receiver gaps exceed the timeout
    and pre-votes/elections fire; `:slow-bidirectional` adds the same profile on
    ingress via an `ifb` device redirecting `eth0` input (slows ACK/vote receipt
    too). Both rotate through every node once per run so the leader is hit
    deterministically. Live runs confirmed term turnover under both shapes.
  - **Multi-node sets.** `:slow-set` / `:slow-jitter-set` /
    `:slow-bidirectional-set` apply one shape to a whole set of nodes at once
    (sequential invokes, one `:heal-delay` clears all). Pairs leave a fast
    majority; trios leave only a fast minority, so the slowed majority must
    carry commits. Live evaluation: constant pair/trio — zero elections,
    `:ok`-fraction 1 (cadence preserved); jitter pair — 4 elections, worst
    throughput (10 ops/s, read p999 4.7 s); bidirectional trio — 3 elections,
    still `:ok`-fraction 1. At 50 ops the latency numbers are noisy (which
    node leads, when data ops land), so treat them as directional, not a
    benchmark.
  - `Nemesis.invoke!` always returns `(assoc op :type :info)`; on error it throws
    and the worker converts that to `:info` — never `:fail`.
  - Rules live inside each container's netns and affect only inter-container
    traffic; the harness's published-port traffic (127.0.0.1:9101–9105) is
    unaffected, so the client is never itself partitioned and always reaches the
    quorum-holding majority.

## 5. Test suite (each one a `run!` with its own name ⇒ its own store dir)

| name | what it proves |
|---|---|
| `register` | single key, mixed W/R, no nemesis — baseline linearizability + harness sanity |
| `register-multi` | 5 concurrent keys (group-size 2, concurrency 10), single random-node kill/start (occasional) |
| `kill-leader` | repeated random-node kill/start (three cycles, freshly random node each) — failover under load, reads/writes survive |
| `double-kill` | two distinct nodes killed concurrently, leaving the thinnest possible quorum (3 of 5) to carry the run while two failovers can race — harsher than `kill-leader`'s sequential single-node kills |
| `churn` | six rapid kill/start flaps with 1-2 s spacing, so leadership changes faster than Raft's election timeout and the client's retry/redirect path is the workload |
| `partition-halves` | 2 v 3 partition (`[:node1 :node2]`) then heal, repeated twice — the stale-read gauntlet |
| `partition-random` | one random node isolated (1 v 4) then heal, repeated — minority side fails reads (NOT_LEADER/no-quorum), never serves stale |
| `slow-node` | egress netem delay (200–400 ms) on a random node, heal, twice — slow-leader shape at kernel level; WGL + in-window `:ok`-availability bar |
| `slow-node-long` | 5 keys, conc 10, 100 ops/key (500 total) under twelve slow/heal cycles over a shuffled node rotation (~96 s of delay) — long analysis run for leadership turnover and catch-up under sustained slowness, same bars |
| `slow-node-jitter` | delay+jitter (900±500 ms, 5% loss, egress) on each node once, heal between — failover-forcing: jitter breaks heartbeat cadence so elections fire while slowed |
| `slow-node-bidirectional` | delay+jitter (900±500 ms, 5% loss, egress + ifb ingress) on each node once, heal between — ACK/vote receipt degraded too; same bars |
| `slow-pair` | constant egress delay (200–400 ms) on pairs of nodes at once, four overlapping pairs — fast majority remains |
| `slow-trio` | constant egress delay (200–400 ms) on trios at once, four overlapping trios — only a fast minority remains |
| `slow-pair-jitter` | delay+jitter (900±500 ms, 5% loss, egress) on pairs at once, four overlapping pairs — failover-forcing |
| `slow-trio-bidirectional` | delay+jitter (900±500 ms, 5% loss, egress + ifb ingress) on trios at once, four overlapping trios — hardest shape |
| `slow-pair-long` / `slow-trio-long` / `slow-pair-jitter-long` / `slow-trio-bidirectional-long` | Time-driven: ~20 ops/s for 180 s (~3,600 ops) under twelve cycles of the corresponding multi-node shape — long validation; the slow checker records in-window vs out-of-window latency quantiles |
| `slow-trio-bidirectional-hold15` | Time-driven: ~20 ops/s for 180 s under four trio sets at 15 s holds — snapshot-catch-up probe (node logs checked for snapshot installs) |
| `mixed` | kills + partitions interleaved, 5 keys |
| `snapshot-install` | the token-through-snapshot path: one node killed at t≈0 and held down 15 s while the other four commit 512+ ops, forcing the leader to compact past its index; on restart its volatile log is empty, so it MUST adopt a snapshot (state + idempotency-token set) before serving — 5 keys × 200 ops (1000 total) |
| `soak` | long-duration soak: 5 keys × 20 ops (100 data ops, concurrency 10), 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection) — consistency over a long fault tail; primary sustained throughput/latency sample |
| `marathon` | the long consistency + stress gauntlet: 5 keys × 400 ops (2000 total, concurrency 10) across ~2½-3 min of fault injection — a shuffled rotation makes EVERY node a fault victim at least once; three distinct nodes are each held down 15 s (long enough for the other four to commit 512+ ops and force the leader to compact past their index, so each such victim restarts with an EMPTY volatile log and MUST adopt a snapshot — state + idempotency-token set — before serving); interleaved with double-kills at the thinnest quorum (3 of 5), 2v3 and single-node partitions, and churn bursts where leadership changes faster than Raft's election timeout |
| `endurance-smoke` | the endurance harness at realistic pace: 5 keys at 20 ops/s over 3 chaos rotations (kill/start cycles + one 2v3 partition/heal), ~6.7 min — verifies the rotation loop, token propagation, and the token-through-snapshot path before committing a 2¾ h window |
| `endurance` | the long-duration consistency soak: 5 keys at a sustained 20 ops/s (~195k data ops) through 80 chaos rotations with 75 s holds — single and double kills at the thinnest 3-of-5 quorum, 2v3 partitions, churn bursts, single-node isolations — ~2h45m of traffic across repeated leadership changes, compactions, and snapshot installs |
| `endurance-hot` | the high-load soak: 50 keys at a sustained 120 ops/s (~1.1M data ops) under the same 70-rotation chaos profile as `endurance`, ~2h30m — pushes throughput, memory, and network ~6× harder while the deliberately-unbounded idempotency-token set stays sized under the 320 MB per-node heap ceiling, so an OOM kill cannot masquerade as a consistency RED |
| `endurance-extreme` | the highest-load soak: a HUNDRED WGL-validated registers (2× `endurance-hot`) at a 180 ops/s target (1.5×) under the same 75 s-hold chaos (50 rotations), ~1h30m, ~970k data ops — the write count stays inside `endurance-hot`'s proven ~540k token budget (486k), so the token set and its snapshot-install double-hold stay under the 320 MB heap ceiling; the rate target is pacing (120 was measured at ~55-66 ops/s on this host), so the ceiling stays cluster-side |

**Standalone, not in `all`:** the long-duration suites are deliberately kept
out of the `all` battery (each needs a 1½-2¾ h exclusive window) and run in
isolation: `raftcache.runner endurance-smoke | endurance | endurance-hot | endurance-extreme`.

Throughput/latency are **informational only, no SLA**: every suite records them
via the `perf/info-perf` sub-checker (always `:valid? true`, cannot flip the
verdict — §3) and they are reported in `jepsen/REPORT.md`. The bar remains
linearizability.

## 6. Reads-via-Raft (the one server+client hardening)

> **Current state (2026-12-19):** the **default** read path is now read-index (§6.1,
> `design/READ-INDEX-SPEC.md`); this section documents the reads-via-Raft log-entry path,
> which remains as the per-node opt-out (`-Dnode.readIndex=false`).

**Problem.** Reads are local-serving on any node (`RaftNodeBehavior.onCacheRead`,
`RaftNodeBehavior.java:440`): a demoted-but-undiscovered leader keeps serving its
stale view after it loses quorum — a stale read, a linearizability violation. Leader-
only reads don't fix it (the demoted leader still believes it's leader); leader leases
only bound the window.

**Fix.** Reads become **read-only Raft log entries** that commit via quorum and are
acked after apply, then the leader resolves the value at the entry's log position:

- New entry type `KeyDataReadInput` (key only), new wire oneof case
  `RaftLog.key_data_read = 8` (append-only rule), codec both directions.
- `StateMachineBridge.applyLog` already **acknowledges and skips** unknown entry
  types while advancing `lastApplied` — a read entry needs no apply logic at all.
- **Leader** (`RaftNodeBehaviorLeader.onCacheRead`, new override):
  `self.submit(new KeyDataReadInput(key)).whenComplete(...)` — the future completes
  only after `commit → publish(LogsCommitted) [synchronous apply] → notifyCommitted`
  (verified order at `RaftNodeBehaviorLeader.java:601-607`), so at completion time
  `self.cacheReader()` reflects the log state **at and before the read's index**:
  read the value, reply `found`+value or not-found. On error (stepped down, quorum
  lost) reply `NOT_LEADER` — the client rotates.
- **Non-leaders** (base `onCacheRead`, follower/candidate): reply `NOT_LEADER`
  (mirroring the write verbs' `leaderHint()` reply) instead of serving local.
- **Wire:** `CacheReadResponse` gains `CacheStatus status` (UNSPECIFIED = legacy,
  OK, NOT_LEADER) + optional `leader_hint`; POJO gains `status()` accessors.
- **Client** (`RemoteCacheClient.attemptRead`): a `NOT_LEADER` reply abandons the
  cached leader (same hygiene as a timed-out hop) and rotates to the next candidate —
  never trusts `found`/`value` when status is NOT_LEADER.
- **Why strictly linearizable.** A read's value is the state at the read's committed
  log index — a total order every replica shares. Under partition, the minority-side
  old leader *cannot commit* the read entry (no quorum) ⇒ the read future never
  completes ⇒ the client's 30s retry deadline exhausts ⇒ `invoke!` **throws** (the
  worker records a legal `:info`, never a stale value and never a `:fail`). Reads pay
  one extra quorum RTT (sub-ms in this in-VM cluster) — acceptable for the gate. In
  the actual suites the minority side never holds the leader long enough to matter:
  the client routes to the quorum-holding majority and ops complete as `:ok`.
- **Costs/tradeoffs (recorded):** read throughput bounded by commit throughput; a
  healthy minority side during a partition fails its reads (correct, by design);
  reads no longer work when the cluster has no quorum (correct, by design).

### 6.1 Current state (2026-12-19 — read-index is the default read path)

The §6 log-entry path **landed and is retained**, but is no longer the default: the
**read-index** optimization (`design/READ-INDEX-SPEC.md`) has passed its A4 gate —
full battery GREEN, `negctl` PASS, and the `two-kill-storm` residual only in the
documented defect-#7 shape (transient stale reads in the post-heal election-storm
window, no lost writes, converging; F2 remains its closer) — and is now the
**default read path**. A read arriving at the leader runs a fresh quorum-confirmation
round over the existing heartbeats and, once a majority is proven live and verified at
the committed position, the leader serves its local committed state — **no per-read log
entry, no clock assumption**; a read that cannot confirm fails (NOT_LEADER, the client
rotates) instead of serving stale. The §6 no-stale-read guarantee is unchanged; the
per-read log entry is gone.

Opt out per node JVM with `-Dnode.readIndex=false`: the §6 log-entry path then applies,
unchanged, and is still strictly linearizable. Mixed-version / mixed-flag fleets
interop: the round rides the existing heartbeats (which every follower version already
acks), and a flag-OFF leader still emits read entries (the wire type stays in use).

## 7. Run plan, evidence, hardening loop

1. Land §6 in `raftcache-{core,server,client}` (proto + POJO + codec + leader/base
   read dispatch + client rotation), with unit tests incl. a **mutation proof**:
   serve a read from a lagging follower must make a new strict checker test fail
   (per the `HARDENING-PLAN.md` convention).
2. `mvn -B package` (all modules) → rebuild the `raftcache` image → `docker compose
   -f docker-compose.jepsen.yml up -d` → 5-node smoke (PUT/GET via the client CLI).
   The harness itself needs no `mvn install`: its classpath is built with
   `-pl jepsen -am`, which resolves the in-repo modules from `target/classes`
   (`jepsen/README.md`).
   The same battery can run against a TLS+password cluster: start with
   `-f docker-compose.jepsen.tls.yml` and `RAFT_PASSWORD` set, and run the harness
   with `RAFT_TLS=true RAFT_PASSWORD=…` — the harness client presents the password
   and accepts self-signed certs (`jepsen/README.md`). Transport security does not
   change the consistency model under test.
3. Build the `jepsen/` harness module; `register` baseline first.
4. Suites §5 in order; each green ⇒ keep; red ⇒ diagnose (`.jepsen` + node logs via
   LogFiles + the fressian store), fix in the product (preferred) or the harness
   (only if the harness misrepresents ops), re-run. **Never weaken the checker to
   pass.**
5. Commit per phase with its gate green (the repo convention); `results.edn` evidence
   checked in per suite; final full re-run of the suite as the closeout gate.

**Pass criteria (definition of done):** every suite in §5 ends `{:valid? true}`
(`:failures []`) under the register WGL linearizability checker, with kill +
partition nemeses genuinely applied (verified in the journal: `:invoke`→`:info`
nemesis pairs, zero `:fail` and zero `:info` data ops), on the 5-node cluster;
product mutations that reintroduce a stale read are caught; harness green on a clean
re-run. Informational throughput/latency are recorded per suite and reported in
`jepsen/REPORT.md` (no SLA — the perf sub-checker cannot affect the verdict).
**Status (2026-12-12): all eleven suites in §5 + the `negctl` negative control green,
incl. the long-duration `soak` and `marathon` suites (marathon added 2026-12-12:
~2½-3 min of fault injection — every node a fault victim, three 15 s holds each
forcing a snapshot install with the idempotency-token set adopted
("Installed snapshot ... appliedTokens=K"), double-kills at quorum 3/5,
partitions, churn bursts; GREEN three consecutive runs with DEBUG off,
2000/2000 ops each, `:valid? true` per key, zero `:info`/`:fail`) and the
`snapshot-install` suite (added 2026-12-12,
proves the token-through-snapshot path: a node held down while the leader
compacts past it, then restarted, must adopt the snapshot — state AND the
idempotency-token set — before serving; node-log evidence: leader
"compacting log to the snapshot boundary" + "transferring N bytes of snapshot"
+ follower "Installed snapshot ... appliedTokens=K"), with DEBUG off; verdict
and stats in `jepsen/REPORT.md`.** Two product defects surfaced by the gate
(READ-VALUE-PIN, REVERT-FROM-RETRY) were fixed in the product — see the campaign
closeout above and the two postmortems in `design/`.
**Snapshot-install design & proof record:** `design/SNAPSHOT-INSTALL-2026-12-12.md`
(suite shape + the three-run node-log evidence that the token set rode the
snapshot and was adopted).
**Status (2026-12-13): the standalone endurance suites join the green ledger —
`endurance-smoke` GREEN and full `endurance` GREEN (195,284 ops, zero `:fail`,
19.73 ops/s). `endurance-hot` (50 keys, 120 ops/s target, ~55 achieved on this
host) first RED'd on 2026-12-13 with three WGL violations (keys 6, 11, 44) — a
**third** product defect, SPURIOUS-COMMIT: the commit quorum was counted off a
divergent follower's self-reported log tail, so the leader committed, applied,
and ack'd an entry the live quorum never truly held, then lost it on the next
failover (a committed write rolled back; liveness held — zero `:fail`). Fixed in
the product (per-connection verified match index, see the closeout above);
regression test RED pre-fix / GREEN post-fix; full `raftcache-server` build
**601/601**; `negctl` PASS.
`design/ENDURANCE-HOT-WGL-POSTMORTEM-2026-12-13.md`. The post-fix `endurance-hot`
re-run is the closeout gate — verdict and stats in `jepsen/REPORT.md`.**
**Status (2026-12-14): three more product defects, all proven by the untouched gate and
all fixed in the product (#4 closeout-GREEN; #5 and #6's closeout is the post-#6 re-run).**
- **#4 (INSTALL-RESPONSE TERM POISONING)** — the post-#3 `endurance-hot` re-run
  RED'd again, different signature: a follower that genuinely installed the leader's
  snapshot then wedged behind in a self-perpetuating append-rejection loop (the
  completion reply packed the follower's *election* term with the tail index; the
  leader adopted it verbatim; its true refusal report was dropped as "lower" by the
  term-first gate). 890 retry-then-`:ok` churn ops (WGL on keys 22, 29). Fixed in
  the install-completion reply (the tail entry's own term), the leader's adoption
  (its own log is the containment ground truth), and the index-first
  `adoptIfNotLower`; three RED→GREEN regression tests; full build **605/605**;
  `negctl` PASS; post-fix `endurance-hot` re-run **GREEN** (`:valid? true`,
  `:failures []`, 99.16 ops/s).
  `design/ENDURANCE-HOT-WGL2-POSTMORTEM-2026-12-14.md`.
- **#5 (SNAPSHOT BOUNDARY MISPIN)** — the first `endurance-extreme` run (100 keys,
  180 ops/s target, 712,498 ops, 131.94 ops/s, 90 min) RED'd on **one** key (69):
  committed `write 613`, then a read returned 269, ~0.8 s after a FRESH victim
  installed the leader's snapshot. The leader captured the payload at the state
  machine's *applied* position but advertised the boundary as the *committed* point
  — the follower saved those bytes under the committed boundary, compacted to it,
  and every entry in between was lost (not in the payload, not in the log, not
  re-applicable). Fixed by the invariant **a boundary is the coordinates where the
  payload was captured — never a guess**: the new `CoordinatedSnapshot` marker,
  capture-coordinate installs (appends fallback for coordinate-free captures),
  compaction to committed only when the capture covers it (else skip, log intact,
  fail-closed contracts preserved), the applied position + token set moved to
  `PartitionMap` (they are state, and the bridge dies on facade rebuilds — the S2/S6
  shape), and torn-capture ordering (data → tokens → boundary, last). Three RED→GREEN
  regression tests; full `raftcache-server` build **608/608** (S0–S6 included);
  `negctl` PASS. `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md`.
  The post-fix `endurance-extreme` re-run (fresh cluster) RED'd again — but with a
  *different* signature (17 stale keys, zero `:fail`), which the untouched gate proved
  was not #5 recurring but a new defect: #6 below.
- **#6 (HOLLOW-NODE STALE READ / COMMITTED-INDEX VOTE RULE)** — the post-#5 `endurance-extreme`
  re-run RED'd on **17** stale-read keys (zero `:fail`, zero liveness churn); one key
  served a value *OLDER* than the cluster's committed burst (545, older even than the 602
  write that preceded the burst). Forensics (violating second 22:31:38.8–39.0Z): a
  split-brain with simultaneous 3/5 leaders, in which a **BEHIND node** won a fresh-node
  quorum and served reads. The serving leader held a HIGH log tail (a snapshot boundary,
  `(2080, 523003)`) with a committed point far BELOW the cluster's (`(2051, 518676)`) —
  a "hollow" node — and re-won elections (t2099→t2112) from itself + fresh/restarted
  peers. Root cause: Raft §5.4.2's up-to-date rule is evaluated on **LOG TAIL**, and
  `docker start` is a **FRESH** node (in-memory design → empty log) whose empty tail
  rubber-stamps its vote to ANY non-empty candidate; so a hollow node assembles a
  quorum, leads, and serves pre-commit reads. A tail check cannot see through it; a
  committed-point check can. Fixed in the product with a **committed-index vote rule at
  the vote gate**: the candidate now also reports its OWN committed point in the
  `VoteRequest` (optional wire field — absence = a legacy frame from an older build), and
  a voter grants iff BOTH the §5.4.2 tail clause AND the candidate's committed index is
  at least the voter's own committed index (committed entries are immutable → the index
  alone orders committed data; at-par is granted, a denial does not burn the vote, a
  fresh voter at committed 0 cannot be refused, a legacy frame is judged on the tail
  clause alone). A strictly stricter grant rule is safe by construction (any quorum under
  this rule is a subset of one under the tail-only rule) — at most a liveness cost.
  The first implementation (a two-gate "LEADER-COMPLETENESS" mechanism on a monotonic
  observed-committed watermark) was correct on paper but **livelocked the cluster in a
  live 5-node test** ("once behind, always refuse" is a liveness bomb) and was removed —
  see postmortem §8.6. Six regression tests pin the rule (hollow denial + non-burn
  discriminator, at-par grant, legacy clause, fresh-voter liveness, tail clause ANDed,
  candidate-side reporting); full `raftcache-server` build **618/618**; full reactor
  `mvn test` **679/679**; `negctl` PASS.
  `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md`.
  **Closeout re-run (ground truth, 2026-12-15T00:16): RED — but 17 → 3 failing keys
  (82% reduction), the vote rule measurably effective yet not closing the defect.**
  All 3 are the same shape (a committed write at a *lower* log index, token-tagged,
  followed by a *higher*-index stale read returning a pre-write value — keys 83/84/98),
  and forensics disprove the "frozen apply" reading: `appliedTokens` tracked healthily
  behind the log tail (index 409445 → appliedTokens 204266, ~2:1) through the wound
  window, so apply was not stalled. The sharper mechanism is a **cross-node
  token/data divergence of applied state** — the serving node held the write's
  idempotency *token* (so `applyLog` took the idempotent-no-op branch and skipped the
  mutation) but not the write's *data*, so the read entry pinned the stale value —
  inside a leader-rotation storm (terms 287→354, 1–2 s flips, constant
  `NOT_LEADER` step-downs). The vote rule bounds a winner's committed point only by the
  voters who actually voted, so a low-committed node can still take a term mid-churn and
  serve such a key. **Escalated to G8** (durability/consistency of applied state — make
  the adopted applied-token set and adopted data atomically consistent on the
  install/adopt path); NOT the §8.6 watermark shape. Postmortem §9.**
  **Documentation of record:** `design/KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md` (the exact
  issue + the repro recipe to re-run `endurance-extreme`) and
  `design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md` (the G8 spec: invariant to enforce,
  root-cause candidates, candidate designs, RED→GREEN test plan, acceptance criteria).**
   **CLOSED by the G8 campaign (2026-12-15).** The residual token/data divergence of
   applied state is fixed in the product (spec options C+B+A, one shared decision
   rule): the suppression in `applyLog` is now **effect-proven, not token-assumed** —
   `PartitionMap` records each applied token's effect (key, exact data, stamped
   version), the per-key mutation order, and the flush marker, and suppresses a retried
   write only when its effect is still in the data or a later mutation superseded it —
   otherwise it **applies** (the safe, idempotent direction; the run-4 wound shape is
   healed, never suppressed stale). The adopt is ONE atomic critical section (data +
   token records + boundary, mutually exclusive with an in-flight apply — the H1
   apply↔adopt interleave closed at the map) that **reconciles against (I-APPLY)**
   before the boundary advances: per key, the highest-version carried effect is the
   settled one and is materialized if missing and un-superseded — no wound state is
   ever published on an adopting node. Not the §8.6 watermark (the guard only ADDS a
   wrongly-skipped apply; no persistent refusal), nemesis/gate/checker untouched.
   RED→GREEN discriminator (`G8AppliedStateConsistencyTest`, 3/3; RED `cc7a7f7` → fix
   `794dfc4`), BUG-2 pins P1-P6 and the 6 vote-rule pins stay GREEN, full
   `raftcache-server` module and full reactor `mvn test` BUILD SUCCESS (0 failures),
   `negctl` PASS (gate intact). **Closeout re-run (ground truth, 2026-12-15T12:01,
   fresh cluster, test version `794dfc4`): GREEN — `:linearizability {:valid? true}`,
   `:failures []`, zero `:fail` (read 245048 ok / 0 fail; write 243607 ok / 0 fail;
   248 nemesis ops; 5400 s). Run 4's 3 wounds (keys 83/84/98) → 0. Postmortem §10.**
**Status (2026-12-15/16): the top of the stress ladder — `endurance-storm` — is
RED (defect #7), a KNOWN LIMITATION — DEFERRED 2026-12-16 (accepted as an
in-memory-log-model limitation; the fix, Follow-up #2, is on hold pending
go-ahead). Its first fix attempt was rejected by the decisive re-run.
2026-12-16: the 2-kill boundary test `two-kill-storm` RED'd as a NEW defect —
**defect #8** (stale leader via split quorum-wipe; root cause chain: leaked
marathon partition + no-auto-reconnect gap + F2 quorum-wipe). The live cluster
is in a post-RED election storm and needs a full reset before further runs.
2026-12-17: **auto-reconnect (A1+A2+A3, opt-in) landed and CLOSED the defect-#8
shape** (split-permanence, stale leader via split quorum-wipe) — the split now
heals and the stale leader is dethroned. `two-kill-storm` (flag ON) is still RED
in a narrower, transient shape (25 stale reads in the post-heal storm window,
no lost writes, converging) — the residual is the in-memory-log catch-up limit
(defect #7 class), full closure pending the F2 durable log (deferred).
2026-12-18: **A5 (default ON) re-verified** — `all` battery (11 suites) GREEN,
`negctl` PASS, report verdict GREEN; `two-kill-storm` still RED in the same
documented shape at **34 stale-read keys** (observed band 25–34 across
A1+A2/A3/A5), 0 `:fail` ops, no lost writes, converging (31/50 final
convergence, best of the three runs). Close approved 2026-12-18 with the
residual documented (F2 deferred). See the
#8 ledger entry below and `design/AUTO-RECONNECT-SPEC.md`.
2026-12-17: **auto-reconnect A4 (boundedness + zero steady-state cost) LANDED —
A1–A4 complete.** Fan-out cap (one dial per tick, round-robin), 100 ms bounded
dial, §8.7 witness-warn rate-limit, no-new-threads + throughput A/B guard
pinned; and the half-open re-dial heal (the stuck unbound handshake the
episode test surfaced — a re-dial landing while the peer is half-open left a
zombie that blocked the pair's next re-dial, so a partitioned old leader
never heard the new term; now evicted after `NOT_LIVE_PERIOD` and the pair
re-dials). Full suite 658/658 GREEN.
**Standing harness rule (postmortem §10.4): the "provably safe" shapes hold
only on a VERIFIED-healthy cluster (every node holds the frontier AND is
reachable); "all 5 containers up" is not verification — after any aborted run
or partition incident: full `docker compose down/up` reset or a convergence
check, before the next suite.**
The campaign suite landed (`50a95c9`): `storm-smoke` GREEN (163.9 ops/s at a
240 target, incl. the new `:compound-kill` phase), then the full
`endurance-storm` (200 keys / 240 target / 45 restart rotations / 75 min,
~491k `:ok` ops, 108.8 ops/s, zero `:fail`, no OOM) RED'd on **29** keys, all
one shape — a committed write followed by a later read serving the **stale
pre-write** value (write 708 → read 248).
- **#7 (RESTARTED-VOTER COMMITTED-REFERENCE REGRESSION)** — a DISTINCT defect
  at a distinct site from #6 (there: a FRESH voter rubber-stamped a hollow
  leader; here: the RESTART path itself). Root cause (confirmed): the Raft
  log is purely in-memory, so on restart `committedTermIndex` regresses to
  `(0,0)`; the defect-#6 committed-index vote clause compares the candidate's
  commit against the voter's **in-memory** committed point — 0 after a restart
  — so the clause is a no-op that GRANTS any non-empty candidate. Decisive
  evidence (log-verified per-node timeline, corrected 2026-12-16): write 708
  committed @ 114073 (ACK 21:09:21.29, n1 term 544); node2/node3/node5 sat in
  OVERLAPPING restart windows (21:09:20 / 21:09:29 / 21:09:33, the latter two
  rapid `:churn` flaps) and returned regressed to `(0,0)`; ZERO nodes were down
  at the election (node4's first kill is 21:09:35, AFTER it); node 2 (tail
  `(543,114072)`, BEHIND the frontier, honest in-memory committed 114072) won
  term 583 at 21:09:34.134 on the low-state node3+node5 rubber-stamps,
  outvoting up-to-date node1 (`(549,114206)`) + node4, both of which correctly
  refused on the tail clause; node 2 served the stale 248 at 21:09:38.57.
  **The trigger is NOT a majority kill — it is ≥3 simultaneous low-state
  (recently-restarted) nodes, one of them a behind candidate** (a behind
  candidate's votes come only from low-state voters; 3 votes need 3 of them).
  The 2-kill (non-majority) shape bounds low-state to ≤2 and is PROVABLY SAFE
  within one connected group (postmortem §10.3); the empirical boundary test
  is `two-kill-storm` (§10.4) — which RED'd 2026-12-16 as **defect #8**
  (below): the proof's single-connected-group premise was violated by the
  no-auto-reconnect gap + a leaked partition.
  **Fix ATTEMPTED (durable committed-frontier watermark, opt-in
  `node.dataDir`): REJECTED.** It was discriminator- and gate-green
  (`raftcache-server` 620/620, core 25/25, reactor 6/6, `negctl` PASS) and
  the fresh-cluster re-run eliminated all 29 original failures — but a NEW key
  (69, ABSENT from the RED set) still stale-read, and the cluster collapsed:
  throughput 108.8 → 40.8 ops/s (−62%), 185k completions (vs 491k), ~20k
  election terms over the 75-min run. Mechanism (verified in node logs): the
  fix is asymmetric BY DESIGN — the voter holds `max(in-memory, durable
  watermark)` (~185k) while the candidate honestly reports only in-memory
  committed (`(0,0)` post-restart) — so after a mass kill every candidacy is
  refused and every voter is armed: `vote term 20342 for node-5: grant=false
  (candidate committed (0,0) vs own committed (5240, 184981))`. The asymmetry
  cannot be repaired from the candidate side without letting a hollow node
  claim data it lost (re-opening #6). This is the §8.6 warning of
  `ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` vindicated in a new shape:
  a persistent watermark can **never** expire, so it is a liveness bomb under
  mass restart. **Fix REVERTED** (tree back to `50a95c9`, post-revert gate
  GREEN 617/617, cluster recreated clean) — the 29-key RED stands as the
  campaign's open defect.**
  **The real fix is Follow-up #2 — a durable Raft log** — so a restarted node
  replays its committed DATA and its committed frontier is backed by entries
  it actually holds; the defect-#6 rule then needs no change, and the
  remembered-number trap is sidestepped entirely. Spec (goals, design options,
  RED→GREEN plan, acceptance criteria):
  `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`; P1 (the store) detail spec:
  `design/F2-P1-WAL-STORE-SPEC.md` (2026-12-24; under review — its §10 decisions
  await sign-off, code start gated on it). **Deferral decision (2026-12-16;
  implementation ON HOLD, reaffirmed 2026-12-24)
  + the n1–n5 election-mechanism walkthrough (why n2 not n1):**
  `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §10. **Full record:**
  `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` (run dirs
  `jepsen/jepsen-data/endurance-storm/2026-12-15T16:03:57.628251685-05:00`
  [RED] and `.../2026-12-15T23:09:51.00046924-05:00` [re-run]); campaign
  state: `design/HIGHER-STRESS-STORM-SPEC.md` §5–6.
- **#8 (STALE-LEADER VIA SPLIT QUORUM-WIPE, 2026-12-16)** — NEW, from the
  2-kill boundary test. `two-kill-storm` (the shape §10.3.3 proved safe) RED'd:
  run `jepsen/jepsen-data/two-kill-storm/2026-12-16T16:34:43.377783855-05:00`
  (1799.98 s, 120404 data completions, zero `:fail`, no OOM) →
  `:linearizability {:valid? false}`, `:failures [5]`: key 5 read **352 @
  t=71.068 s** (a second stale serve @71.629 s; overwritten by write 457 @
  t=72.093 s; clean thereafter). 352 is **marathon-era committed data** (the
  aborted prior run's last key-5 write, 16:08:25.988 CDT) — i.e. a value this
  run's own **ACKed FLUSHALL** (`client/setup!`, committed on quorum {3,4,5})
  had erased 70 s earlier: a stale read of a committed reset, presented in
  the Jepsen model (setup ops out of history) as "value from the future".
  **Root cause (seven-link chain, every link log-verified; postmortem §10.4):**
  (1) marathon was aborted on its last nemesis op —
  `:partition [:node1 :node2]`, never healed; (2) the leader (node-3, term 3)
  lost the pair at the partition instant (last acks 21:08:55.223 Z /
  21:08:55.422 Z) and kept dropping AppendEntries to them (queues full, 128
  frames, by 21:24:34); (3) the run's `nemesis/setup!` heal cleared iptables
  but the transport has **no auto-reconnect** (documented:
  `SocketChannelMiddleware` javadoc + `NETWORKING.md` 6.1) — the half-open
  channels stayed dead, so node-1/node-2's tails stayed `(2,2008)` (marathon
  state: 5 keys, key 5 = 352, 980 tokens) and they got ZERO appends for the
  whole run; (4) the FLUSHALL committed on {3,4,5} (node-3 commit `(3,2025)`
  covers it) and was ACKed; (5) the 2-kill (t≈1.1/1.4 s) WIPED the other two
  copies — F2 (in-memory log, deferred) — and node-4/5 restarted term 0 /
  empty log at t≈64 s; (6) node-2 (tail `(2,2008)`) won term 4 at 21:35:48.657
  on node-1 (equal tails → granted) + fresh node-4 (rubber-stamp) = 3/5,
  **while node-3 — the sole holder of the committed FLUSHALL, strictly newer
  `(3,≥2025)` — never received the request** (split); it then installed its
  marathon-era snapshot `(2,2008, entries=5, appliedTokens=980)` onto fresh
  node-4/5, locking the majority to pre-FLUSHALL state; (7) node-2 served
  key 5 → 352 @ t=71.068 s. **Distinct from defect #7:** #7 = ≥3 low-state
  nodes rubber-stamping a behind candidate *inside one connected group*; #8 =
  a behind candidate **unopposed inside a split component** (the proof's
  single-connected-group premise, not its logic, is what failed — inside the
  component `{1,2,4,5}` the vote rule behaved exactly as specified).
  **Fixes: either one closes it** — F2 (restarted node-4/5 reload the
  FLUSHALL, tail `(3,≥2025)`, REFUSE node-2 on the tail clause → 2 < 3 votes)
  or the NETWORKING 6.1 auto-reconnect (pair resyncs after the heal; node-3's
  newer term dethrones the stale leader on first contact) — **both fixes are
  specified and deferred: `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md` (F2;
  closes #7 AND #8) and `design/AUTO-RECONNECT-SPEC.md` (reconnect; closes
  #8, opt-in default-OFF, §7 tradeoff table vs F2 — no disk I/O, restores
  the connectivity premise).**
  **Auto-reconnect LANDED 2026-12-17 (A1+A2+A3+A4+A5, `design/AUTO-RECONNECT-SPEC.md`;
  ON by default since A5, opt out `-Dnode.autoReconnect=false`): the defect-#8 shape
  (split-permanence, stale leader via split quorum-wipe) is CLOSED — the split
  now heals and the stale leader is dethroned.** The gate suite `two-kill-storm`
  (flag ON) is still RED in a **narrower, transient shape**: run
  `jepsen/jepsen-data/two-kill-storm/2026-12-17T12:17:01.457428568-05:00`
  → **25 failing keys** (vs **31** in the A1+A2 baseline
  `.../2026-12-17T00:59:48.245031955-05:00`; this original RED failed **1 key
  — key 5** — in the more severe split-permanence shape, now closed),
  **all transient stale reads in the post-heal election-storm window
  (17:23–17:40 UTC), no lost writes (every key converges to its final value),
  and the cluster converges by 17:40** (no failures after). Residual root cause:
  the in-memory-log catch-up limit (defect #7 class) — `SNAPSHOT_TRIGGER_ENTRIES=5`
  forces a full 6.35 MB state snapshot for any gap ≥5 entries, and the transfer
  restarts on every leadership rotation, self-sustaining the storm. **Full closure
  of both #7 and #8 is the F2 durable log**
  (`design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`, deferred 2026-12-16).
  **Close approved 2026-12-17 (user): A3 committed with the residual documented**
  (rather than holding A3 for F2 or chasing a churn-only fix).
  **2026-12-18 (A5, ON by default): re-verified with the reach-out liveness fix** —
  `all` battery (11 suites) GREEN, `negctl` PASS, report verdict GREEN;
  `two-kill-storm` still RED in the same documented shape at **34 failing keys**
  (observed run-to-run band: A1+A2 31 / A3 25 / A5 34), zero `:fail` ops,
  no lost writes, converging (best final convergence of the three runs:
  31/50). **Close re-confirmed 2026-12-18 (user): A5 committed with the
  residual documented** — same treatment; full closure is still the F2
  durable log.
  **Deferral impact (updated 2026-12-17):**
  the §10.3.4 safety case ("non-majority shapes already safe, F2 not needed
  for them") holds **only within one connected group** — the split shape needs
  F2 or auto-reconnect. The F2 deferral (Follow-up #2) therefore covers
  **both** the 3+-restart shape (#7) and the split 2-kill shape (#8).
  **Reproduction recipe + post-RED cluster state (election storm, terms 5→133+,
  needs full `docker compose down/up` reset):** postmortem §10.4.
**2026-12-22: the residual class was observed NON-converging.** During the
  leader-catchup closeout gates, `two-kill-storm` GREEN'd (the storm onset landed
  inside its last minutes) and the following `endurance-storm` setup crashed on
  `NoLeaderException` — the post-chaos election storm did not converge: 2 h 45 min,
  42k+ terms, four simultaneous "Became leader" within 600 ms, the straggler's
  5-entry gap (at the `SNAPSHOT_TRIGGER_ENTRIES=5` boundary) forcing a 10 MB
  snapshot whose install was refused every rotation by term inversion ("below our
  term"), install progress stuck at its start index across all terms. Liveness
  lost, consistency intact (writes refused, no stale serve; the gate failed safe).
  The leader-catchup flip is exculpated (catch-up took the M==C no-op path in the
  window; the straggler never led; the fetch stage never degraded). Same closure
  path — F2 durable log; do not patch this surface ad hoc (§8.6 precedent).
  Full record + evidence:
  `design/ELECTION-STORM-NONCONVERGENCE-2026-12-22.md`.
  **2026-12-23: that storm's small-appendable-gap trigger was closed in the
  product** — `SNAPSHOT_TRIGGER_ENTRIES` 5 → 512 + the `MAX_APPEND_ENTRIES` cap
  (`design/SNAPSHOT-TRIGGER-LIVENESS-2026-12-23.md`; RED→GREEN pinned, §8.6-
  clean — no persistent state, no new gate; full `raftcache-server` 686/686).
  Both storm gates GREEN on a fresh cluster: `two-kill-storm` `:valid? true`
  111.04 ops/s (baseline 106.7), `endurance-storm` `:valid? true` 125.98 ops/s
  (baseline 40.8), 0 `:fail`, all keys WGL-valid — the non-converging storm
  shape and the defect-#7 stale-read shape did not reproduce in those runs.
  The in-memory-log model is unchanged (a restart still loses the log), so the
  structural close remains F2; its P1 (the store) is specified and under review
  (2026-12-24, `design/F2-P1-WAL-STORE-SPEC.md`) — code start gated on the
  user's sign-off.


**2026-12-28: TTL/KEYS/SCAN/PERSIST are deliberately not Jepsen verbs.** The
harness drives only `:write`/`:read` against the Register model, and EXPIRE
itself was never put in Jepsen either -- TTL expiry is time-dependent and
resolves at apply time against each node's own clock, so there is no single
total-order fact for WGL to linearize ("when did it expire" differs by node);
KEYS/SCAN return sets over point-in-time pages with cursor shifting under
concurrency, which the Register model cannot express. A `:persist` op alone
would be vacuous (no observable effect without EXPIRE in the history), and a
TTL-aware model would be a project that still could not validate per-node
clock divergence. Coverage for these verbs lives instead in the Java suite:
deterministic `MutableClock` tests (deadline boundaries, no resurrection,
persist suppression), read-index handler pins (serve after confirmation, fail
closed without quorum), and chaos stress (`CacheVerbsStressTest`,
`CacheVerbsExpiryStressTest`). PERSIST rides the same replicated commit path
as EXPIRE, and TTL/KEYS/SCAN the same read-index confirmation as GET, so the
existing Jepsen gates already exercise their shared machinery.
