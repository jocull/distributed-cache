# Hardening Plan — Consistency Testing

**Status:** plan, not yet implemented. Supersedes nothing; builds on the signed-off
`STRESS-CHAOS.md` (S0–S6, H1 all in the suite). Read `STRESS-CHAOS.md` §4–§6 first.

**Why.** Today's bars verify *no impossible value* (every read value was ACKed this run),
*read-your-own-write* (per-op readback), *end-of-run convergence*, *one leader per term*,
and *crash durability*. Known gaps, in priority order:

1. **Stale reads are legal by design and unverified.** Reads are local-serving
   (`RemoteCacheClient.get()`): any node may answer, including a follower behind the
   committed log. A read returning an old-but-ACKed value trips no bar — `knownValues`
   (the impossible-value set) never shrinks.
2. **Cross-client ordering is untested.** All driver clients share one discovered leader;
   a second client on a lagging node is never exercised.
3. **`knownValues` is value-based, not position-based** — it can't express "committed at
   read time", and has a sub-millisecond false-positive window (ACK → `rememberValue`).
4. **Burst load is untested** (harness runs steady-only, `burstPercent=0`).
5. **Leader death during an in-flight read is untested.**

Out of scope (standing decisions): H2 durable store, S7 slow-leader knob, roadmap
Phase 5 (partition ownership) / Phase 6 (repartitioning).

**Conventions (same as existing work):**
- Every new in-suite test: `@Timeout(2× budget)`, deterministic seed, offline-green
  `mvn -o -B test` before commit.
- **Every new bar ships with a mutation proof**: a red test that breaks the property the
  bar guards (e.g. serve a read from a lagging follower) and shows the bar fires. Then
  remove the mutation, and keep the test as a guard that the bar stays live.
- Forensic code in one commit; docs/status flips in a separate commit.

---

## Running the cluster and the tests (quick reference)

**Port map (do not reuse a base while another harness runs):**

| Range | Used by |
|---|---|
| 9101–9103 | `bin/demo3nodes.sh` (override with `PORT_BASE=`) |
| 9301–9303 | out-of-process harness (`ProcessCluster`) |
| 9400+ | ad-hoc manual clusters (use fresh bases, e.g. 9401, 9501) |

**In-suite (recommended default):**

```bash
mvn -o -B test                              # full gate, ~13 min, 550 tests
mvn -o -B test -Dtest=OutProcessS3Test      # one scenario
mvn -o -B test -Dtest=StressScenarioS0Test  # in-JVM twin
mvn -o -B test -Dtest=OutProcessS6Test -Dstress.repeat=1   # fewer churn rounds
```

Failure dumps land at `target/chaos-dump-<scenario>.txt` (bench report + node log tails +
client transcript).

**Manual cluster (no Maven test involved):**

```bash
mvn -o -B -q compile
mvn -o -B dependency:build-classpath -Dmdep.outputFile=target/cp.txt
CP="target/classes:$(cat target/cp.txt)"

# 3 nodes on 9401–9403
java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9401 --peers "127.0.0.1:9402,127.0.0.1:9403" --id node-9401 &
java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9402 --peers "127.0.0.1:9401,127.0.0.1:9403" --id node-9402 &
java -cp "$CP" com.github.jocull.raftcache.NodeMain --port 9403 --peers "127.0.0.1:9401,127.0.0.1:9402" --id node-9403 &

# one-shot verbs (exit 0 ok / 1 verb failed / 2 config / 3 key absent)
java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers "127.0.0.1:9401,127.0.0.1:9402,127.0.0.1:9403" put mykey hello
java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers "127.0.0.1:9401" get mykey

# benchmark / soak (bench flags: --duration --rate --mix put:get:delete:expire
# --seed --keyspace --threads --attempts --burst <last N% at 2x rate> --timeout)
java -cp "$CP" com.github.jocull.raftcache.ClientMain --servers "127.0.0.1:9401,127.0.0.1:9402,127.0.0.1:9403" \
     bench --duration 60 --rate 200 --mix 6:2:1:1 --seed 42 --threads 4 --keyspace 4096
```

The demo script `bin/demo3nodes.sh` already does build → 3 nodes → journey → failover →
bench → teardown, with all logs under `out/demo-<timestamp>/`.

**Memory (measured 2026-12-02, this host: 8 GB RAM / 4 CPUs / 512 MB swap):**
~85 MB/node idle, **~160–185 MB/node peak** under a 30 s / 200 ops-s / 4096-key bench;
5 nodes total ≈ 0.8 GB with ~4.8 GB free. No `-Xmx` anywhere → each JVM may grow to a
~2 GB default heap. For long runs, **set an explicit heap** (e.g. `-Xmx1g` on nodes) so
memory is bounded and comparable. Node count is not the constraint at this dataset size;
dataset size is.

---

*Phase IDs are P1–P6 — not to be confused with the suite's existing scenario IDs
(S0–S6, H1 = durability).*

## Phase P1 — Cross-client read-your-writes bar  *(gap 1+2; highest value)*

**Goal.** After client A's PUT is ACKed, a *different* client B must read A's value,
unless a newer write was ACKed. Attacks the local-serving stale-read hole directly.

**Where.** New test class (not the shared driver — the driver is one client per thread by
design): `src/test/java/com/github/jocull/raftcache/CrossClientRYWTest.java` (in-JVM, on
`StressCluster`) + `OutProcessCrossClientRYWTest.java` (real processes).

**Shape.**
1. Two `RemoteCacheClient` instances with **different bootstrap order** (B bootstraps on
   a node that is *not* the leader initially, so its first reads go to a follower).
2. Barrier loop: A PUT `ryw-key` → ACK → `CyclicBarrier` → B GET → assert value == A's,
   unless a concurrent writer's later-ACKed value (record via the listener seam)
   legitimately supersedes it.
3. Repeat ≥ 50 rounds; interleave leader kills (in-JVM `ChaosDirector`; OOP SIGKILL) so
   B's leader discovery is stale in some rounds.

**Mutation proof.** Serve B's reads straight from a deliberately-lagging follower (skip
leader routing); the bar must fire.

**Acceptance.** Both tests green in `mvn -o -B test`; mutation red; commit.

---

## Phase P2 — Single-key linearizability hammer  *(gap 1, strict form)*

**Goal.** One key, N threads, barrier-synchronized alternating PUT/GET. After each
barrier, the maximum ACKed write-seq is S; every read after the barrier must return the
value written at seq S or a later-ACKed seq. Catches any stale serve the value-set bar
cannot.

**Where.** `src/test/java/com/github/jocull/raftcache/SingleKeyHammerTest.java` (in-JVM
first; OOP twin optional — the in-JVM cluster exercises the same Raft paths).

**Shape.** Driver values are already `(key, seq)`-derived with a global seq — reuse
`encodeValue` semantics in a small local engine (4 writer threads, 4 reader threads,
`CyclicBarrier` per round; readers assert against the barrier's ACKed-max-seq, tracked
via the driver listener hook or a direct `AtomicLong`).

**Mutation proof.** Same as P1.

**Acceptance.** ≥ 200 barrier rounds green; mutation red; commit.

---

## Phase P3 — Position-based read check in the driver  *(gap 3)*

**Goal.** Replace the value-set membership check with a position check: track
`maxAckedSeq[key]`; a read returning a value written at seq > `maxAckedSeq[key]` (at read
time) is a violation. This closes the ACK→`rememberValue` false-positive window and makes
"impossible value" mean "not yet committed", which is exactly the uncommitted-read
property (a) asks about.

**Where.** `src/main/java/.../lib/client/WorkloadDriver.java` (`knownValues` → per-key
seq set; `checkValue` at the read path; `rememberValue` records the seq alongside the
value). Both harnesses inherit it — verify S0–S6 in-JVM + OOP all stay green, since the
check gets *stricter*.

**Note.** Stale-but-ACKed values remain legal (local-serving design); P1/P2 cover that
dimension. P3 only tightens the uncommitted side.

**Mutation proof.** Delay the seq record until after a `sleep` following ACK → the bar
must fire occasionally under concurrent reads.

**Acceptance.** Full gate green; no `rawViolations` regressions in any scenario; commit.

---

## Phase P4 — Leader kill during in-flight reads  *(gap 5)*

**Goal.** SIGKILL the leader while reads are in flight; assert every read either fails
cleanly or returns a committed value (no partial/corrupt answers), and the client's
retry/discovery recovers (abandoned-write bookkeeping already exists — reads should just
not resolve to garbage).

**Where.** OOP only: new chaos action in `ProcessCluster` + `OutProcessLeaderKillReadTest`. Reuse the
S1/S2 kill plumbing. Bar: `rawViolations == 0` after the kill window + all resolved
reads ∈ known values (free from existing bars) + no hung client (bench completes).

**Mutation proof.** N/A (property is "no bad reads under kill", observed via the existing
bars + the kill action). Instead: assert the kill window actually overlapped in-flight
reads (count resolved reads during the window > 0 in the report/log).

**Acceptance.** Green ×3 runs (kill timing is racy — `-Dstress.repeat=3`); commit.

---

## Phase P5 — Burst load into the suite  *(gap 4)*

**Goal.** Exercise the driver's 2× burst tail (`--burst`), currently never set by the
harness. One new scenario: S0 + `burstPercent=20` (last 20% of the run at 2× rate),
in-JVM and OOP. Bars unchanged — same verifier, higher peak load.

**Where.** `BurstS0Test` (in-JVM) + `OutProcessBurstS0Test` (OOP).

**Mutation proof.** N/A — load shaping, not a new property.

**Acceptance.** Green; p99 still reported (SLO soft); commit.

---

## Phase P6 — N-node harness parameterization  *(enabler)*

**Goal.** `ProcessCluster` hardcodes 3 nodes on 9301–9303. Parameterize node count
(N=3 default, N=5 opt-in) so the matrix can run at 5 nodes (quorum is already N-generic:
`getMajorityCount()`; a 5-node cluster was manually verified 2026-12-02: all bars pass,
p99 26.6 ms, ~830 MB total RSS).

**Where.** `ProcessCluster` (port base → N nodes), one opt-in test, e.g.
`OutProcessS0FiveTest` gated off the default run via a system property
(`-Dstress.n=5`) to keep the default gate time flat, or as a regular test if wall time
permits (measure; budget ~+40 s).

**Acceptance.** Default gate unchanged in behavior; `-Dtest=OutProcessS0FiveTest` green;
commit.

---

## Long-duration hardening runs (soaks)

The in-suite tests are capped by `@Timeout` (~300 s) by design. Long runs go through
`ClientMain bench` (no timeout, human path). **Missing: a soak script.** Create
`bin/soak.sh`:

1. `PORT_BASE` (default 9501), N nodes (default 3, `-Xmx1g` each), log to
   `out/soak-<timestamp>/node-<port>.log`.
2. Readiness: first `put` succeeds within 30 s.
3. `ClientMain bench --duration $DUR --rate 200 --mix 6:2:1:1 --seed 42 --threads 4
   --keyspace 4096` (DUR default 1800; `--keyspace 1` for the single-key hammer path).
4. Background sampler every 10 s → `samples.txt`, one line per tick:
   `t=…s pid<port>=rss<kB>/hwm<kB> … avail=<MB>`, where
   `rss=$(awk '/^VmRSS/{print $2}' /proc/<pid>/status)` and
   `hwm=$(awk '/^VmHWM/{print $2}' /proc/<pid>/status)`.
5. Optional mid-run chaos (only if `CHAOS=1`): kill a random non-leader at t/2, record it.
6. Teardown; print the `BenchReport` line; exit non-zero iff
   `abandoned=0 rawViolations=0` and readiness/bench rc=0.

Example (foreground, 30 min, 5 nodes):

```bash
PORT_BASE=9501 DUR=1800 N=5 bash bin/soak.sh
```

Soak triage inputs: `out/soak-*/` (node logs, bench.out/err, samples.txt).

## Analysis / triage playbook

**Artifact map:**

| Artifact | Where | What it holds |
|---|---|---|
| failure dump | `target/chaos-dump-<scenario>.txt` | bench report + node log tails + client transcript (OOP failures only) |
| node logs | `out/demo-*` / `out/soak-*` / dump tails | `state=LEADER` (term), commit/apply indices — the Raft ground truth |
| bench report | `bench.out` / dump / console | `resolved`, `abandoned`, `rawViolations`, p50/p99 |
| driver violations | node/client console + dump | `impossible value observed for key <key>` lines — the key to start from |
| heap | `samples.txt` | RSS/HWM per node over time |

**Triage order (any failure or soak anomaly):**

1. **BenchReport first.** `abandoned > 0` → availability/write path (leader flapping,
   timeouts). `rawViolations > 0` → **consistency** — jump to 3. Otherwise → SLO/latency
   only (soft).
2. **Reproduce deterministically.** Same seed, same scenario:
   `mvn -o -B test -Dtest=<Scenario> -Dstress.repeat=1`. Chaos is seed-reproducible.
3. **Consistency failure → follow the key.** From the `impossible value observed for key
   X` line: grep every node log for X's writes; reconstruct per-node (term, index, seq,
   value) order. The bug is a disagreement on (a) commit index, (b) apply order, or
   (c) serve-from-stale-state. `state=LEADER` lines across nodes: two leaders in one term
   = Raft core bug; one leader with diverged logs = commit/replication bug; consistent
   logs with a wrong read = serve path (local-serving staleness → P1/P2 territory).
4. **One-leader-per-term** is independently checked from node logs in OOP; if it fails,
   the term lines in all three logs are the whole story.
5. **Fix loop:** write the failing case as a red test (or mutation) → fix → full
   `mvn -o -B test` green → commit (code and docs separately).

**Build order & stopping rule.** P1 → P2 → P3 → P4 → P5 → P6, one phase per commit
pair, full gate green before starting the next. If any phase's *mutation proof* fails to
fire, the bar is dead — stop and fix the bar before adding load.
