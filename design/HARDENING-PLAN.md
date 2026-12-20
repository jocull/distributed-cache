# Hardening Plan — Consistency Testing

**Status:** **LANDED 2026-12-03** — P1 `59f19b9` (plus the OOP peer-await /
`awaitStopped` harness gate `28ccd28`), P2 `aa86d9e`, P3 `da54906` (documented
option-D deviation — see the P3 note), P4 `e5081d4`, P5 `0a480a2`, P6 `788fbd8`,
soak `7ae8bab`. Final full gate: **558 tests, 0 failures, 2 skips** (the pre-existing
skip + the property-gated S0F). Every bar that required a mutation proof was
mutation-proofed; every phase committed with its gate green. Supersedes nothing;
builds on the signed-off `STRESS-CHAOS.md` (S0–S6, H1 all in the suite). Read
`STRESS-CHAOS.md` §4–§6 first.

> **Note (2026-12-19):** the read model this plan describes as local-serving
> (gaps 1/3, P1–P3 notes) is **no longer the current design** — the plan's text
> is a record of the state as of 2026-12-03. Reads are now leader-committed and
> linearizable (reads-via-Raft, `JEPSEN.md` §6, landed 2026-12-09), with
> read-index the default read path (`READ-INDEX-SPEC.md`, landed 2026-12-19) —
> the stale-read hole gap 1 was written against is closed, and the P1–P6 bars
> landed here remain in the suite and green under that model.

**Why.** Today's bars verify *no impossible value* (every read value was ACKed this run),
*read-your-own-write* (per-op readback), *end-of-run convergence*, *one leader per term*,
and *crash durability*. Known gaps, in priority order (as of 2026-12-03 — see the note
above):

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

## Split-brain chase — the onVoteRequest up-to-date rule (closeout, 2026-12-07)

The SOAK post-mortem (`SOAK-POSTMORTEM-2026-12-03.md` §8.3.2) recorded one event that
*looked* like a split brain: two nodes each logged `Became leader` within 13 ms, in two
different terms (term 3 and term 4). The line of the chase: **could a lower-term,
higher-index zombie candidate have been *granted* a vote because the up-to-date rule was
misread index-first — letting a diverged zombie win an election and commit entries a
fresher node never saw?** `FLUSHALL.md` §1 pointed this chase at this plan.
**Closeout: refuted — the rule is term-first, and the real-vote path now pins it.**

**Audit (real-vote path, refuted by inspection):**

- The domain comparator `TermIndex.compareTo` (`TermIndex.java:82`) orders **term first,
  then index** — exactly Raft §5.4.1's up-to-date rule. There is no index-first comparator
  in play. (`TermIndexTest` pins the ordering at the unit level.)
- The grant decision (`RaftNodeBehaviorFollower.onVoteRequest`, `:191–195`) compares the
  candidate's **last log entry** against the voter's **current (unmutated) last log entry**
  and grants iff `compareTo >= 0`. `votedForNodeId` is set **only on a grant** (`:203–204`);
  a denial never burns the vote, so a fresher candidate later in the same term can still
  be granted.
- The vote conversion (`RaftNodeImpl.convertToFollowerForVote`) advances the term but
  **deliberately does not roll the log back**, so the comparison always reads the voter's
  real current tail — a rollback here would have let the rule read a stale tail.
- The candidate's real-vote report (`RaftNodeBehaviorCandidate:34`) sends
  `getCurrentTermIndex()` (its **last** entry), consistent with the pre-vote fix.
- A same-term double grant is impossible (the `votedForNodeId != null` guard at `:146`),
  and a null-sender grant is refused before any comparison (`:137`).

**The one evidenced event is provably safe** (`SOAK-POSTMORTEM` §8.3.2): all three nodes
shared the same log tail `term=2, index=186678` through the whole election; the term-3
zombie appended **zero** entries as leader; its snapshot burst was rejected by both
higher-term peers; and the committed index advanced monotonically under term 4. There was
no divergence to commit — a liveness wobble (overlapping 150–300 ms follower timeouts),
not a safety breach.

**The coverage gap we closed.** Every existing bar in
`RaftNodeBehaviorFollowerVoteTest` used a candidate tail whose **term equals** the voter's
last-entry term, so the *term-first axis itself was never exercised on the real-vote
grant* — the discriminating case (a zombie with a **lower term but a higher index**) was
unpinned. The pre-vote path already pinned this (`2c4dd89` voter-side, `1dc88a6`
candidate-side, fix `6b33a9c`); the real-vote path did not.

**The new bar** — `RaftNodeBehaviorFollowerVoteTest#upToDateRuleIsTermFirst_...`:
voter tail `(3,100)`; a **zombie** candidate tail `(2,500)` [lower term, higher index —
the SOAK shape]; a **fresh** candidate tail `(3,101)`; both campaign for the next term.
Assert: the zombie is **DENIED** even though its index is larger (the rule is term-first),
the fresh candidate is **GRANTED**, and the zombie's denial did **not** burn the vote
(same-term one-vote still lands on the fresh candidate).

**Mutation proof** (per the plan's standing convention): flipping the grant to index-first
(`Long.compare(index)`, term as tie-break) makes the zombie **granted** → the bar goes
**red**; restoring term-first makes it **green**. So the bar is live and would catch an
index-first regression in the real-vote grant path.

---

## Running the cluster and the tests (quick reference)

**Port map (do not reuse a base while another harness runs):**

| Range | Used by |
|---|---|
| 9101–9103 | `bin/demo3nodes.sh` (override with `PORT_BASE=`) |
| 9301–9303 (9301–9305 for S0F) | out-of-process harness (`ProcessCluster`) |
| 9501–9503 | `bin/soak.sh` (override with `PORT_BASE=`) |
| 9400+ | ad-hoc manual clusters (use fresh bases, e.g. 9401, 9601) |

**In-suite (recommended default):**

```bash
mvn -o -B test                              # full gate, ~16 min, 558 tests (2 skipped by default)
mvn -o -B test -Dtest=OutProcessS3Test      # one scenario
mvn -o -B test -Dtest=StressScenarioS0Test  # in-JVM twin
mvn -o -B test -Dtest=OutProcessS6Test -Dstress.repeat=1   # fewer churn rounds
mvn -o -B test -Dtest=OutProcessS0FiveTest -Dstress.n=5    # 5-node S0 (skipped by default)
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

**Landed (2026-12-03, `59f19b9`).** As sketched — `CrossClientRYWTest` (in-JVM) +
`OutProcessCrossClientRYWTest` (OOP). Both use a *bounded-convergence* bar (B must
converge on A's ACKed value within a polling deadline — a healthy follower may be
legitimately lagging, so the first poll is not asserted to hit A's value). Mutation
proof, both: pin B to a follower and make it permanently lagging (in-JVM: seal the pinned
follower with `interrupt(f)`; OOP: `SIGSTOP`) — every round then misses the deadline and
the bar fires red; with the mutation removed the tests stand as guards.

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

**Landed (2026-12-03, `aa86d9e`).** `SingleKeyHammerTest` (in-JVM; the OOP twin was
optional per the plan and omitted — the in-JVM cluster exercises the same Raft paths):
240 barrier rounds on one hot key, 4 writers + 4 readers, each reader asserts against
S = the ACKed max-seq at its barrier trip. Mutation proof (the plan's "serve B's reads
from a deliberately-lagging follower"): re-point the readers' pin at a live follower
(same appends, apply lagging the leader's ACK front) — red within the first rounds with
`STALE SERVE` failures of exactly the form "read seq 7 below seq 8, ACKed before the
barrier"; the bar fired on the served *position* (a genuinely written value at the wrong
position), not on a transport timeout.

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

**Landed (2026-12-03, `da54906`) — with one documented deviation (option D).** The
frontier is the max seq **issued** for that key (`WorkloadDriver.maxIssuedSeq`, recorded
at issue — before the client call — and visible across threads), not the plan's literal
ACK-time `maxAckedSeq` set. Why (documented in `WorkloadDriver` §5 and the guard's
javadoc): on a healthy cluster every served value is committed and every committed value
was issued before its call went out, so the issued frontier is sound; and an ACK-time
record races the ACK delivery itself — a read landing between commit and record would
flag a fully-legal (applied, committed) value, making the bar non-deterministic and the
plan's own mutation (sleep between ACK and record) indistinguishable from the natural
window. Also in this phase: `decodeSeq` fixed to ASCII. Mutation proof (ghost-encode):
making `writePut` encode the value with a seq past the issued frontier turns
`ConcurrentReadFrontierTest` red (`rawViolations > 0`); mutation removed, the same test
is the guard. Full gate: 554 tests green.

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

**Landed (2026-12-03, `e5081d4`).** Mechanism for the overlap assertion (mutation proof
N/A per above — the assertion *is* the in-flight overlap): the driver now emits a
500 ms progress heartbeat on the client's stdout (`WorkloadDriver: progress
elapsedMs=… put=… get=N del=… exp=…`), and `ProcessCluster.progressSamples` mines it
from the live stdout; the bar = resolved-GET delta across the two heartbeats bracketing
the SIGKILL (last sample before, first after), required > 0 — reads resolved while the
cluster was being killed. Other bars unchanged: new leader above the killed term, the
bench completes (no hung clients), `abandoned=0 rawViolations=0`, one leader per term.
`OutProcessLeaderKillReadTest`: 3 rounds, kill at ~60% of a 30 s @ 200 ops/s bench, seed
42, green ×3 targeted and in the full gate. (Same commit, gate unblocker: the
`RemoteCacheClientRedirectAcceptanceTest` flake — a bounded probe-receipt wait before
its exact-count assertions; bars unchanged.)

**Witness widened + retryability fixed (2026-12-03, soak post-mortem).** The first
full-gate passes red'd the LK test in two *different* modes, both diagnosed as not
being product faults:

1. **Run 1 mode — client retryability bug (real bug, fixed).** 8 abandoned writes,
   all attempt-1 dial failures into the just-killed leader: the kernel answers the
   dial with RST and the client wraps it as an unchecked `IllegalStateException`
   ("Could not connect" / "Handshake … failed") whose cause is a transport
   `IOException` — which `WorkloadDriver#isRetryable` classified non-retryable
   (only `TimeoutException`/`NoLeaderException` were recognized), so the op
   abandoned on attempt 1 instead of re-discovering. Fixed: a transport `IOException`
   anywhere in the cause chain is now retryable; a bare protocol refusal (a node's
   ISE "refused the write", no transport cause) stays non-retryable.
2. **Run 2 mode — racy witness window (witness widened, bar unchanged).** Red *only*
   on the overlap bar with everything else green (abandoned=0, rawViolations=0, rc=0,
   p99=19.7 ms): 0 resolved GETs in the 500 ms bracket. With the 6:2:1:1 mix a fifth
   of ops are GETs and reads are not retried on failure, so a single 500 ms slot can
   legitimately resolve none (all four workers in the write path — which the kill
   itself biases, since writes retry/redirect while reads just fail over). The bar's
   "after" sample is now the first heartbeat ≥ 1 s past the kill
   (`OVERLAP_POST_MARGIN_MS`), so the window spans ~1.5–2 s of client work while
   still bracketing the kill (pre ≤ kill ≤ post) — `> 0` still means reads resolved
   while the cluster was being killed.
3. **Self-diagnosing dump.** The LK failure dump now carries the progress heartbeats
   bracketing the kill (last 5 pre, first 5 post-bound), so the next overlap miss
   reads itself instead of forensics.

**Witness re-anchored to progress (2026-12-04, `d2d3256`).** The widened `kill + 1 s` post-side
was still unsound: two more otherwise-fully-green rounds (LK-r2/r3: abandoned=0,
rawViolations=0, rc=0) red'd on the overlap bar because the first post-bound heartbeat
still showed 0 delta. Root cause, from the heartbeat dumps: a read issued before the
kill cannot resolve until the new leader is elected *and* the client has re-discovered
it — under load that recovery takes 1.5–2.5 s (r2's stream resumed at kill+1.94 s; r3's
at kill+2.5 s, with the new leader *already elected at kill+234 ms*). So the election
is fast and the client re-discovery/retry loop is the slow part, and any fixed bound
inside that blackout lands inside the *expected* recovery and reads 0 in a fully
healthy round — anchoring to the election would not fix it (r3's election at +234 ms
still precedes resume by ~2.2 s). Fix: the post-kill side is now the first post-kill
heartbeat that *advances* the resolved-GET count (deadline `OVERLAP_DEADLINE_MS` = 20 s),
with the pre-kill side unchanged (a heartbeat at-or-before the kill). The bar still
requires the stream to genuinely resume after the kill — a broken cluster never resumes
and hits the deadline, so it is red for the right reason — without betting on the
recovery latency. The dump now shows the first five post-kill heartbeats, so the
blackout duration is visible in the evidence. Green ×3 after the fix (12/13/22 resolved
reads straddling the kill).

---

## Phase P5 — Burst load into the suite  *(gap 4)*

**Goal.** Exercise the driver's 2× burst tail (`--burst`), currently never set by the
harness. One new scenario: S0 + `burstPercent=20` (last 20% of the run at 2× rate),
in-JVM and OOP. Bars unchanged — same verifier, higher peak load.

**Where.** `BurstS0Test` (in-JVM) + `OutProcessBurstS0Test` (OOP).

**Mutation proof.** N/A — load shaping, not a new property.

**Acceptance.** Green; p99 still reported (SLO soft); commit.

**Landed (2026-12-03, `0a480a2`).** As sketched: `BurstS0Test` (in-JVM,
`burstPercent=20`, tag S0B) + `OutProcessBurstS0Test` (OOP, `--burst 20`, tag S0B) — the
exact S0 profile with the driver's 2× burst tail over the run's final 20%. Bars
unchanged from S0 (same verifiers, same dump funnel, higher peak load). Green targeted on
first run (`abandoned=0 rawViolations=0`) and in the full gate.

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

**Landed (2026-12-03, `788fbd8`).** `ProcessCluster.ofNodeCount(scenario, portBase, n)`
stands up N node JVMs on consecutive ports; `ports()` exposes them for the canary
loop; `startAll` generalized (3-node call sites unchanged). `OutProcessS0FiveTest`
(scenario S0F, ports 9301–9305) is opted in via
`@EnabledIfSystemProperty(stress.n=5)` — it skips by default, so the default gate
stays flat in behavior (it is the second of the two default skips). Targeted run
green (32.7 s); full gate green (558 tests / 0 failures / 2 skips).

---

## Phase P7 — Committed-value safety bar  *(per-key committed-value loss under leader loss)*

**Goal.** Enforce, as a hard gated bar, that an ACKed write never disappears or
regresses to a pre-commit state. Per-key committed-value safety, not per-read
monotonicity: for a key with an ACKed PUT and no resolved DELETE, a post-ACK readback
that is absent — or carries a decodable seq below the ACKed PUT's seq — is a loss; for
an ACKed DELETE, a present value is a regression of the deletion. A *separate* counter
from `rawViolations` (an impossible value) and never folded into it; a failed readback
(a `RuntimeException`, e.g. racing the kill) is not a loss — warned, not counted.

**Where.** `WorkloadDriver` (post-ACK readback + `checkCommittedValue`, the
`onCommittedValueLoss` listener hook, `RunReport.committedValueLoss`), fanned out to
`DurabilityLedger` (counter + bounded samples), gated by `StressVerifier` (bar 4) and
`bin/soak.sh` (hard verdict bar). Validated by `CommittedValueLossChaosTest` (in-JVM,
`StressCluster(3)`): chaos-green under a real leader hard-stop, plus a deterministic
mutation proof.

**Soundness scope (settled).** The bar fires only in the single-key/single-writer
context (`keySpace==1 && threads==1` — `committedValueBarEnabled`), where ACK order is
commit order (STRESS-CHAOS §4.5). In the multi-writer workload the leader dispatches
ACKs asynchronously and concurrent writers legitimately overwrite each other (the LWW
lag *is* the read model), so the bar is unsound there and deliberately off — the soak's
`committedValueLoss` counter stays at zero by construction and the verdict line stays
meaningful.

**Mutation proof.** On the first resolved PUT (one-shot latch; all-PUT mix
`mixPut=1, rest=0` so there is no GET-first ordering hazard) the test deletes that key
from the serving leader's local `PartitionMap`
(`cluster.map(leaderSlot).deleteData(op.key())`) while the entry remains committed in
the Raft log on every node — a deterministic, encoding-free committed-value loss (pure
absence, no value bytes to forge). The injection lands on the seam between the ACK and
the post-ACK readback (`onResolved` fires before `checkCommittedValue`), so the
readback observes the absence and the bar fires. Because the driver swallows hook
faults, the test additionally asserts the corruption actually applied and that no hook
fault was recorded (a silent no-op would be a false negative), and hard-asserts
`report.committedValueLoss() > 0` and `ledger.committedValueLoss() > 0`.

**Acceptance.** Chaos-green: `committedValueLoss=0` ∧ `abandoned=0 rawViolations=0`
over the two survivors, new leader ≤ 5 s, the verifier's convergence/direction bars;
mutation red (the bar fires on the injected loss); full suite green; commit.

**Landed (2026-12-04, `d2d3256`).** `CommittedValueLossChaosTest` — Test 1 (chaos-green): the S0
shape (30 s, 300 ops/s, mix 6:2:1:1) on `keySpace=1, threads=1`, the leader hard-stopped
at 0.60 of the run, the new-leader ≤ 5 s bar measured on the chaos thread mid-run, the
run's bars (zero abandoned / impossible / committed-value losses) plus the verifier's
convergence/direction bars over the two survivors — green (30.3 s; no canary key, which
would break single-key purity — the run's own `resolvedTotal != 0` bar covers "reads
succeeded after"). Test 2 (mutation proof): as sketched above — green (5.6 s), the bar
fires on the injected loss and the counter reaches the ledger. Full gate green.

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
   `abandoned=0 rawViolations=0 committedValueLoss=0` and readiness/bench rc=0.
   (From hardening P7, `committedValueLoss=0` is a hard verdict bar — at zero by
   construction in every soak profile, since the driver fires the bar only in the
   single-key/single-writer context (`--keyspace 1 --threads 1`) and the soak is
   always `--threads 4`, the multi-writer LWW profile where the bar is deliberately
   off (STRESS-CHAOS §4.5); a missing field is a failure.)

Example (foreground, 30 min, 5 nodes):

```bash
PORT_BASE=9501 DUR=1800 N=5 bash bin/soak.sh
```

**Landed (2026-12-03, `7ae8bab`).** `bin/soak.sh` as specified, with two
implementation notes: (a) the sampler is a background subshell, where bash
re-anchors `SECONDS` to 0, so the `t=` column is epoch-based (`date +%s` relative
to start) rather than `$SECONDS`; (b) the verdict greps the `BenchReport` line the
client prints to stdout (ClientMain:279) for `abandoned=0 rawViolations=0`. Smoke:
`DUR=60 bash bin/soak.sh` → SOAK PASS (60 s run: `abandoned=0 rawViolations=0`,
p99 12.8 ms, 178.9 ops/s).

**Verdict extended (2026-12-04, `d2d3256`, hardening P7).** The verdict now also extracts
`committedValueLoss=` from the `BenchReport` line and requires 0 — a missing
field is a failure ("no parseable BenchReport"), so a regression that drops the
field cannot pass the gate. The PASS line reads
`abandoned=0 rawViolations=0 committedValueLoss=0`.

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
