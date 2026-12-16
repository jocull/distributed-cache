# Higher-Stress Campaign — `endurance-storm` (post-G8)

**Status:** RED — **KNOWN LIMITATION** (defect #7), **DEFERRED 2026-12-16**;
fix = Follow-up #2 (durable log), **on hold** pending user go-ahead
(2026-12-15/16). `storm-smoke` GREEN; full `endurance-storm` run **RED**
(stale-read-after-committed-write, 29 keys). Root cause pinned (§6.1: in-
memory log + regressed committed point → rubber-stamped vote). A fix was
attempted (durable committed-frontier watermark, §6.2) and rejected by the
decisive fresh-cluster re-run (§6.4): it eliminated all 29 original failures
but the cluster collapsed into a ~20k-term election storm (throughput 108.8 →
40.8 ops/s, −62%) and a NEW stale key (69, absent from the RED set) still
failed — the watermark is self-defeating against its own wound. The fix was
**REVERTED** (code back to `50a95c9`); the real fix is the deferred
Follow-up #2 (a durable Raft log). **At the user's decision (2026-12-16) the
defect is accepted as a known limitation of the in-memory-log model, no disk
writes are introduced this phase, and Follow-up #2 is on hold pending
go-ahead** — see the deferral decision and the n1–n5 election-mechanism
walkthrough in `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §10. Full
record: `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md`.
**Branch:** `finish` · **Baseline:** post-G8 GREEN (`794dfc4`, defect #6 CLOSED,
`endurance-extreme` `:linearizability {:valid? true}` / `:failures []` / zero `:fail`).

## 1. Why this campaign

Two documents pin this run as the next step:

- `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §7:
  > with the top of the current ladder closed GREEN, the planned next step is
  > the higher-stress campaign per the objective (longer / higher rate /
  > broader surface than `endurance-extreme`).
- `design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md` §8 (out of scope):
  > Raising the register surface / rate beyond `endurance-extreme` (the
  > higher-stress campaign comes after G8 is GREEN).

G8 is GREEN (2026-12-15 closeout, postmortem §10). This campaign is the
search for FURTHER defects under the campaign's highest stress envelope.
Closeout discipline is the campaign's standing one:

    RED -> in-process RED->GREEN discriminator test -> product fix ->
    full module + reactor gates -> negctl -> fresh cluster -> re-run GREEN ->
    postmortem -> commit + push.
    GREEN -> report_gen -> JEPSEN.md ledger note -> commit.

## 2. What makes it higher stress (each axis vs `endurance-extreme`)

| axis              | endurance-extreme            | endurance-storm              |
|-------------------|------------------------------|------------------------------|
| register surface  | 100 keys                     | **200 keys (2x)** — 2x the WGL-validated registers, 2x the state riding in every snapshot |
| rate target       | 180 ops/s                    | **240 ops/s (1.33x)** — more in-flight retry/redirect pressure under chaos |
| chaos rotations   | 50 × [kill → 75 s hold → start] | **45 × [kill → 60 s hold → start]** — 60 s holds still commit 3k+ entries at the measured ~130-180 ops/s (6x the 512-entry compaction trigger), so every restart is a forced snapshot install |
| nemesis shape     | double-kill / 2v3 / churn / isolate | **adds `:compound-kill`** (below) — a shape no earlier suite has exercised |
| wall / budget     | 90 min / 5400 s              | 75 min / 4500 s             |

### 2.1 The new shape: `:compound-kill`

    partition [a b] → hold 3 s → KILL b (a PARTITIONED node)
    → hold 10 s → start b → heal → settle 5 s

While b is down, a — still isolated on the 2-node minority side — keeps
running and may accumulate an UNCOMMITTED divergent log tail (the minority
cannot commit, but it can append). b loses its volatile log entirely and on
rejoin MUST adopt a snapshot from the majority — while a's divergent tail is
still live and about to be discarded by log matching. So the two
convergence paths this campaign has already had to fix (snapshot adopt with
idempotency effect records — G8; divergent-tail replication and
capture-coordinates snapshot boundary — #5) are exercised on the SAME pair
of nodes in the SAME window, interleaved with client traffic.

Liveness is preserved by construction: the 3-node majority side stays up and
quorate for the entire phase (b is on the MINORITY side), and the phase never
exceeds one concurrent kill — the campaign's proven-safe nemesis ceiling
holds at every point (never below three live, committing nodes).

## 3. Sizing against the proven ceilings

- **Write budget (heap):** each write's token stays in the node's unbounded
  `appliedWriteTokens` set (~130 B/token) and rides in every snapshot; a
  snapshot install transiently double-holds the set. `endurance-hot` proved
  ~540k writes ≈ 256 MB peak — ~20% under the 320 MB per-node `-Xmx320m`.
  `endurance-storm` at a full 240 ops/s for the whole 75 min would sustain
  240 × 4500 / 2 ≈ 540k writes — exactly that proven budget; at the host's
  MEASURED ceiling under chaos (~130-180 ops/s; `endurance-extreme` measured
  131.94 ops/s at a 180 target) the expected count (~300-400k) stays well
  inside it. So an OOM kill cannot masquerade as a consistency RED.
- **Client:** runner `-Xmx4g` (unchanged); 10 client threads (unchanged);
  30 s per-op retry deadline (unchanged).
- **Termination:** the nemesis is finite and self-pacing (45 × ≈88 s ≈ 66
  min), under the 4500 s (75 min) time-limit with ~9 min margin — the same
  contract `endurance`/`endurance-hot`/`endurance-extreme` proved; the
  client writes until the deadline, the run drains, the checker runs.

## 4. The unchanged bar

WGL linearizability over the Register model, both writes and read return
values validated, per key (200 keys), nemesis ops stripped as in every suite;
liveness by driver contract (ops retry to `:ok`, no `:fail` data op may
reach the history). `negctl` remains the cluster-free proof the gate
adjudicates. The checker, the client, and the nemesis effect functions
(`raftcache.nemesis`) are UNCHANGED; this campaign only adds a suite and a
nemesis SEQUENCE (the test data), per the campaign rules.

## 5. Results

- `storm-smoke` (2026-12-15T15:51-15:57, run
  `jepsen/jepsen-data/storm-smoke/2026-12-15T15:51:06.527053903-05:00`):
  **GREEN** — `:linearizability {:valid? true}`, `:failures []`, zero `:fail`:
  65 582 data ops (32 797 reads ok / 32 785 writes ok), 400 s, **163.9 ops/s
  sustained at a 240 target** (confirms the cluster-side ceiling the sizing
  assumes -> full run expected at ~370k writes, inside the ~540k budget).
  All three light phases of the new rotation fired, including the NEW
  `:compound-kill` phase, fully healed at the end.
- `endurance-storm` (full, 2026-12-15T21:03:57 UTC, run
  `jepsen/jepsen-data/endurance-storm/2026-12-15T16:03:57.628251685-05:00`):
  **RED** — `:linearizability {:valid? false}`, **29 keys** failing with the
  same shape: a committed write is followed by a later committed read that
  serves the **stale pre-write value** (e.g. write 708 → later read 248).
  Zero `:fail` data ops, no OOM (exit 1 = the checker verdict only). This is
  a **linearizability safety** violation, not a liveness or harness artifact —
  see §6.
- `endurance-storm` (full RE-RUN after the watermark fix, 2026-12-16T04:09 UTC,
  run `jepsen/jepsen-data/endurance-storm/2026-12-15T23:09:51.00046924-05:00`):
  **RED — and worse on liveness.** All 29 original failures gone, but key
  **69** (ABSENT from the RED set — a NEW wound, not a residual) fails with
  the same stale-read shape; throughput **40.8 ops/s** (vs 108.8, −62%),
  read p999 17.5 s (vs 12.2 s), 185k data completions (vs 491k), and ~20k
  election terms over the run (the cluster spends most of its wall in failed
  elections). `:fail 0` — alive but half-dead. Verdict: the watermark is
  self-defeating (§6.4); fix **REVERTED**.

## 6. RED: stale-read-after-committed-write

**Violated invariant (one sentence):** leader-completeness — a restarted peer's
up-to-date / committed-index vote check is evaluated against its regressed
(in-memory, post-restart) committed point rather than the frontier it had
actually committed, so it rubber-stamps a candidacy (n2, tail 114072) that is
BEHIND the true committed frontier (114073), electing a leader lacking a
committed entry and serving a stale read.

### 6.1 Root cause (confirmed)

The Raft log here is **purely in-memory** (no durable log — the deferred
Follow-up #2). On a restart, `RaftLogs.committedTermIndex` regresses to
`TermIndex.EPOCH` (0,0) — or, with a snapshot store, to the snapshot boundary.
The defect-#6 committed-index vote rule
(`RaftNodeBehaviorFollower.onVoteRequest`) compares the candidate's reported
commit against the voter's **own in-memory** `committedIndex`. After a restart
that reference is 0, so the clause is a **no-op that grants any non-empty
candidate** (committed N ≥ 0 always holds). The canonical Raft
leader-completeness proof (committed entries survive via durable logs + the
up-to-date rule) does not hold here: a node can hold a HIGH log tail (it
re-replicated) while its committed reference has zeroed out.

The decisive RED evidence (UTC, log-verified per-node timeline, corrected
2026-12-16): write 708 committed @ idx 114073 (ACK 21:09:21.29, n1 term 544).
Node 2 / node 3 / node 5 then sat in overlapping restart windows (21:09:20 /
21:09:29 / 21:09:33 — node3/node5 rapid `:churn` flaps) and returned regressed
to `(0,0)`; **zero nodes were down at the election** (node4's first kill in the
run is 21:09:35, one second *after* it). Node 2 (tail `(543,114072)`,
**behind** 114073, reporting its honest in-memory committed 114072) won term 583
at 21:09:34.134 on the low-state node3 + node5 rubber-stamp votes, outvoting the
two up-to-date holders node 1 (tail `(549,114206)`) and node 4, both of which
correctly **refused** n2 on the tail clause. Node 2 then served the stale value
248 at 21:09:38.57. The trigger is therefore **≥3 simultaneous low-state nodes
(one behind candidate + two low-state voters), not a majority kill** — and the
2-kill (non-majority) shape is provably safe (postmortem §10.3); the empirical
boundary test is `two-kill-storm` (postmortem §10.4).

### 6.2 The fix attempted: a durable committed-frontier watermark (REJECTED)

A minimal durable marker that gives a restarted node the reference point it lost
on restart, enforced in the vote gate. It was implemented, discriminator-tested
and gate-green (§6.3) — and then **rejected by the decisive re-run** (§6.4):
the wound it closed was only half the wound, and its own asymmetry opened a
worse one. Recorded for the record of what was tried and why it was not enough:

- **New:** `CommitWatermarkStore` (interface), `FileCommitWatermarkStore`
  (atomic write-to-temp + rename, no per-commit `fsync` — the nemesis is
  `docker kill`, whose page cache survives). The record is the highest
  committed `(term, index)`.
- **Persist** on every commit, in BOTH commit sites: the leader
  (`RaftNodeBehaviorLeader`, on a quorum ack) and the follower
  (`RaftNodeBehaviorFollower`, on the leader's commit index) — via
  `RaftNodeImpl.recordCommitted`, which advances the in-memory reference and
  saves to the store (a failed save is a liveness degradation, never a commit
  failure).
- **Load** at startup (`RaftNodeImpl.startInternal`, after
  `seedFromSnapshotStore`) into `durableCommitted`.
- **Enforce** in the vote gate: the voter's committed-point reference is
  `max(in-memory committed, durable watermark)` — the highest committed point
  the node has ever known in any incarnation. This preserves the defect-#6 rule
  (in-memory case) AND refuses a stale candidate behind the durable frontier
  (restart case). A **legacy frame** (no committed point) and a **fresh voter**
  (no watermark) still grant — elections stay possible.
- **Wire** in production, **opt-in**: `NodeMain` wires a
  `FileCommitWatermarkStore` only when `node.dataDir` is configured. The Jepsen
  deployment sets it (`docker-compose.jepsen.yml`: `-Dnode.dataDir=/app/data`,
  one file per node container). The container filesystem survives `docker
  kill`/`docker start` (the nemesis), so the watermark persists across the
  restart.

  **Why opt-in, not always-on:** surefire runs every test class in ONE JVM
  sharing ONE cwd. An always-on `<cwd>/data` watermark would let one test
  class's committed frontier land in the shared file and be LOADED by a later
  class's fresh nodes, whose vote gate then refuses every candidacy behind that
  FOREIGN frontier — a liveness deadlock the in-JVM cluster tests (the rebind
  smoke, the redis-CLI cluster, the client cluster) do not expect, and one the
  pre-fix suite never saw. Opt-in keeps those tests on the non-persistent path
  (a legitimate configuration: a node that persists no watermark runs the
  baseline in-memory committed rule) while the production path — the one the
  Jepsen nemesis actually exercises — carries the fix. The fix is fully present
  in the product; the discriminator test wires it explicitly and pins both
  halves.

The candidate is UNCHANGED: it still reports its **own in-memory** committed
point (honest about the data it holds) — so a "hollow" node that lost data
cannot lie about it, and a voter that holds the frontier refuses it.

**Liveness:** a stale node (in-memory committed < its durable watermark) is
correctly unelectable until it re-replicates past the frontier — a liveness
cost, never a safety grant. A full-cluster restart with committed data past the
last snapshot is honest fail-closed (data genuinely lost by the in-memory-log
model), not a regression; the RED case keeps liveness (n1 is up-to-date and wins).

**Unchanged (per the campaign rules):** the checker, the client, the nemesis
effect functions, and `negctl` (the gate still hard-rejects the stale-read
shape). The defect-#6 pins in `RaftNodeBehaviorCommittedVoteRuleTest` and the
G8 pins in `G8AppliedStateConsistencyTest` stay GREEN.

### 6.3 Discriminator (in-process, since removed with the revert)

`RaftNodeBehaviorCommitWatermarkVoteTest` reproduced the wound in-process
(restarted voter, regressed in-memory committed point) and asserted against the
**same** stale candidate:
- **RED shape** — no durable watermark: committed 3 ≥ 0 → **granted** (the bug).
- **GREEN** — durable watermark (term 1, idx 5) survives the restart:
  committed 3 ≥ 5? no → **denied**.
- **Liveness** — watermark present, candidate at par (committed 5): 5 ≥ 5 →
  **granted** (no over-refusal).

It proved the gate works against THAT specific wound (a restarted voter, a
BEHIND candidate). It did not — and could not — foresee the mass-restart case,
where the same honest candidate-reporting rule makes EVERY candidacy hollow
against armed voters (§6.4). The test file was deleted with the revert.

### 6.4 The rejection (decisive re-run) and the path forward

**The re-run (fresh cluster, same suite, same bar):** the watermark
eliminated all 29 original failures — but the cluster collapsed:

| metric            | RED (no fix)  | re-run (watermark)             |
|-------------------|---------------|--------------------------------|
| failing keys      | 29            | **1 (key 69 — NOT in the 29)** |
| throughput        | 108.8 ops/s   | **40.8 ops/s (−62%)**          |
| data completions  | 490,869       | **185,220 (−62%)**             |
| read p999         | 12.2 s        | **17.5 s**                     |
| election terms    | (normal)      | **~20,000 over the run**       |
| liveness `:fail`  | 0             | 0 (alive, but half-dead)       |

**Why it self-defeats (the mechanism, verified in the node logs).** The fix is
**asymmetric** by design: the VOTER holds `max(in-memory committed, durable
watermark)` — its strictest ever-committed frontier — while the CANDIDATE still
reports only its in-memory committed point (honest: it cannot claim data it
lost). After a mass kill + restart, every node is FRESH as a candidate
(in-memory committed = 0) but ARMED as a voter (watermark ≈ 185k): every
candidacy is refused, the term inflates (~20k terms ≈ the entire 4500 s wall
at ~225 ms election timeouts), and the cluster only advances in the rare window
where a node re-replicates far enough to outgrow the watermarks. The one
residual stale read (key 69) came from exactly such a narrow, churn-driven
window. The asymmetry cannot be repaired from the candidate side: letting a
candidate report its durable watermark would let a "hollow" node that LOST its
data claim the frontier it once held — re-opening the defect-#6 family (the
original stale read). A watermark only answers "what did I commit?", and on a
mass restart the honest answer ("nothing anymore") is precisely the answer
that makes it unelectable.

**Conclusion:** the true fix is the deferred **Follow-up #2 — a durable Raft
log** — so that a restarted node reloads its committed DATA (and hence its
committed frontier) rather than merely remembering a number that its data no
longer backs. Spec (design, RED→GREEN plan, acceptance criteria incl. the
throughput/election-storm guards learned from this rejection):
`design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`. Until it lands, the 29-key RED
of §6.1 stands as the campaign's open defect.

Note for future attempts: this codebase has already tripped this trap once.
`design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §8.6 records a prior
"observed-committed watermark" attempt that livelocked the live 5-node test
cluster, with the standing instruction *"Do not re-attempt the watermark
shape without a mechanism for the observation to expire"* (carried in the G8
spec §1 and `design/KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md`). A persistent
watermark can **never** expire — §6.4's rejection is that warning vindicated
in a new shape.

**Revert state (this tree):** all fix code removed (`CommitWatermarkStore`,
`FileCommitWatermarkStore`, the `RaftNodeImpl`/`RaftNode`/both-behavior
changes, the `NodeMain` opt-in wiring, the compose `node.dataDir` opt-in, and
the discriminator test) — the tree is back to `50a95c9`, the pre-fix baseline
(the 29-key RED configuration). Verification: module + reactor gates re-run
GREEN after the revert (`raftcache-server` **617 tests, 0 failures, 0
errors** — the 620 gate minus the 3 deleted discriminator tests;
core/client/cli/server all SUCCESS). Full record:
`design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md`.
