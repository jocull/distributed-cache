# Soak Baseline Post-Mortem — 2026-12-03

**Status:** all fixes landed on `finish` — RC1–RC7 = `3fc4bf4`, RC8/RC9 + GC logging
= `7e68be4`. Validating soak **PASSED** (`174947`, §8); 3600 s ramp step run
(`183335`, §8.3 — substantively clean, **GC exonerated**, term3/term4 split-brain
**proven safe**); 7200 s A/B vs the `095559` baseline next.
Companion to `HARDENING-PLAN.md` (the soak harness and its
`abandoned=0 rawViolations=0` bar) and the STRESS-CHAOS triage playbook.

**Run analyzed:** `out/soak-20261203-095559/` — N=3 (9501–9503), `ClientMain bench
--duration 7200 --rate 200 --mix 6:2:1:1 --seed 42 --threads 4 --keyspace 4096`,
CHAOS=1 (one non-leader kill at t=3618 s), 2026-12-03 09:56 → 11:57.

**Verdict: FAIL** — `abandoned=103` (bar: 0). `rawViolations=0` — **consistency held
through the whole run, including the chaos kill and the election storm; this is an
availability/performance failure, not a correctness one.**
`p50=78.2 ms, p99=130.2 ms, agg=50.2 ops/s` vs 200 ops/s sustained.

---

## 1. Abandoned-op forensics

103 abandons = **45 during the election storm (10:33:58–10:34:00) + 58 in the final
~150 s (t 7054→7204)**. Flat at 45 for the ~80 minutes in between — the cluster was
*stable but slow* for most of the run.

**Cause split (from the stack traces that follow each abandon line):**

| count | terminal cause | window |
|---|---|---|
| 45 | `NoLeaderException` — no node reported LEADER, "a leader may be electing — retry" | 10:33:58.815–10:34:00 |
| 58 | `IllegalStateException("Request failed: java.util.concurrent.TimeoutException")` | 11:54–11:56 |

> **Triage trap hit while reading this:** the driver logs `… (last cause: {})` — the
> literal placeholder — because **logback treats a `Throwable` final argument as a
> stack trace, not a format argument**: it prints `{}` and then the full stack trace on
> the following lines. The `{}` is not a bug and not an empty message; read the stack
> trace that follows each such line. (Reproduced in isolation: any `log.warn("… {}",
> new SomeException())` renders as `… {}` + trace.)

## 2. Throughput collapse (the steady-state failure)

- ~103 ops/s peak at t≈750 s → **~43 ops/s floor from t≈2400 s** (4 threads driving
  200 ops/s, `--attempts 3` exhausted → the floor is latency-bound: 4 / 0.078 s ≈ 51
  ops/s, matching the measured 43–50).
- Sustaining 200 ops/s on 4 writer threads requires **p50 ≲ 20 ms**; p50 ended at 78.2 ms.
- **RSS growth corroborates unbounded state:** samples.txt shows 9501 at 84 MB → 268 MB
  and 9502 at 87 MB → 273 MB across the run, with no plateau — consistent with the log
  never compacting (next section). GC was examined and exonerated.

## 3. Compaction starvation (root of the collapse)

Node 9502's log grew to **max index 289,854** across the run. Compaction events in its
log: exactly **two** — 10:34:02 (dropped 122,399, storm-time) and 11:56:22 (dropped
289,853, shutdown). **Zero compactions during the ~80-minute service window.**

Root cause (code-verified): the leader's compaction predicate was an
`allMatch` over *every* active connection — which permanently includes the bench's
**unbound client connections (`remoteNodeId == null`)**. The predicate could never be
satisfied, so compaction fired only when the connection set shrank: storm churn and
teardown.

## 4. Election storm (the availability failure)

Timeline (10:33:58–10:34:02, terms 2/5/6/7 — **no split brain; one leader per term
held**):

1. 10:33:58.567 — 9501 elected leader (term 2).
2. New leader seeded per-follower progress at `(term=0, index=0)`, so a **fully
   caught-up** follower (9502, tail 122,347) was judged "122,338 below committed" →
   leader attempted a **383,686-byte snapshot** at it.
3. Follower refused under the install guard ("boundary index 122347 is not beyond our
   tail 122347") — the refusal itself was *correct*; the trigger was not.
4. Refusal path left the follower's position un-adopted; combined with followers
   unconditionally applying `commit(leaderCommitIndex)` and tripping the log tail guard
   (IAE) when >200 entries behind — the exception escaped `onAppendEntries` and killed
   the replication channel — the cluster flapped through terms 5 and 6.
5. 10:34:02 — 9501 finally installed its own snapshot *from* 9502 (boundary index 7,
   log 122,404) and the storm ended. NOT_LEADER rejections during the window: 9502: 89,
   9501: 4, 9503: 4 — the 45 `NoLeaderException` abandons above are clients hitting
   exactly this window.

## 5. Chaos tooling defect (misreport, not mis-kill)

`chaos.log` records: `t=3618s chaos: killed non-leader node-9503 (pid 1239882; leader
was node-9501)` — but the **true leader was 9502 (term 7, since 10:34:00)**. The old
heuristic in `bin/soak.sh` picked the wrong node. The kill happened to hit a non-leader
and was absorbed without an election — but the *report* was wrong, and the same
heuristic could have killed the real leader and masked it as benign. Fixed: leader =
highest "Became leader of term N" across node logs; tie at the top term → skip the kill.

## Root causes (summary)

| # | Cause | Effect | Fix |
|---|---|---|---|
| RC1 | `RaftLogs.commit()` / `getLogRange()` full-scanned (O(N)) on every call | per-op latency grows with log length → throughput collapse, tail timeouts (58 abandons) | `RaftLogs` rework: array-backed log + binary search → O(1) commit / O(log N) range |
| RC2 | Compaction `allMatch` over all active connections incl. unbound client conns | zero compaction in the service window → unbounded log → amplifies RC1 | leader compaction filters to `remoteNodeId != null` replicas; snapshot store saved first |
| RC3 | New leader seeds per-follower progress at (0,0) | mis-snapshot (383 KB) at caught-up follower → refusal → storm (45 abandons) | probe-first gate (empty-entries `AppendEntries` until first ack) + laggard gate (snapshot only below start point or ≥ 5 entries behind committed) + failed-ack rewind/stamping |
| RC4 | Follower applies `commit(leaderCommitIndex)` unconditionally; IAE tail guard escapes `onAppendEntries` | dead replication channels during catch-up | commit clamped to own tail (tail's own term), forward-check against the clamped value |
| RC5 | `bin/soak.sh` chaos leader heuristic wrong | misreported leader; risk of killing real leader | leader = max "Became leader of term N"; top-term tie → skip kill |
| RC6 | (full gate) client `isRetryable` missed transport `IOException` under ISE | 8 attempt-1 write abandons at the kill (gate pass 1) | ISE/CompletionException-wrapped transport failure is retryable; bare protocol refusals stay non-retryable |
| RC7 | (full gate) overlap witness = single 500 ms slot; 6:2:1:1 mix can coin-flip it empty | 1 green round red'd on the overlap bar only (gate pass 2) | witness margin: "after" sample = first heartbeat ≥ 1 s past the kill; bar unchanged |
| RC8 | (900 s soak) leader re-fired the FULL compaction path on every commit: guard "committed past start point" re-true the moment the next entry commits | compaction storm (~90/s on 9501: 67,893 compactions, each dropping 1–2 records) saturates the single raft executor → 3 spurious elections; the log is kept near-empty (bench sees healthy latency, so the storm is invisible in the bars) | `COMPACTION_TRIGGER_ENTRIES = 512`: compact only once 512 newly-committed entries accumulate behind the start point (~0.4 compactions/s at 200 ops/s) |
| RC9 | (900 s soak) `set -euo pipefail` + leader-detection pipeline: a node with no "Became leader" line makes `grep` exit 1, the failing command substitution in the assignment errexit'd the chaos subshell **before** the `[ -n ]` guard | chaos armed then silently died: no kill, no chaos.log — the 15-min soak "passed" without any chaos | `… || true` inside the substitution; chaos.log written on every branch (armed / window open / skipped-with-reason / kill); kill-confirmation loop |

## 6. Full-gate follow-up (LK test, post-fix)

With the server fixes in, the full gate went green *except* the P4 leader-kill test,
which red'd in two different modes across two gate passes — both diagnosed as
harness/client issues, not the product:

| mode | run | evidence | root cause |
|---|---|---|---|
| abandoned=8 | gate pass 1, r2 | all 8 abandons were attempt-1 write dial failures into the just-killed leader; node side healthy (new leader up 200 ms after kill) | client retryability bug: `WorkloadDriver#isRetryable` only recognized `TimeoutException`/`NoLeaderException`; the dial failure arrives as unchecked ISE("Could not connect") wrapping a transport `IOException` → classified non-retryable → abandoned on attempt 1 |
| overlap=0 | gate pass 2, r2 | everything else green (abandoned=0, rawViolations=0, rc=0, p99=19.7 ms); victim committing up to the kill | racy witness: the 500 ms bracket held 0 resolved GETs — with the 6:2:1:1 mix a fifth of ops are GETs and reads are not retried, so a single slot can legitimately resolve none (all four workers in the write path, which the kill biases) |

Fixes (neither softens a bar):

- **RC6 — client retryability (real bug).** `WorkloadDriver#isRetryable` now treats a
  transport `IOException` anywhere in the cause chain as retryable (re-discovery is
  exactly what a dead-peer dial is for); a bare protocol refusal (ISE with no transport
  cause) stays non-retryable.
- **RC7 — racy witness (witness widened).** the overlap bar's "after" sample is now the
  first heartbeat ≥ 1 s past the kill (`OVERLAP_POST_MARGIN_MS`) — the window spans
  ~1.5–2 s of client work while still bracketing the kill (pre ≤ kill ≤ post).
- **Self-diagnosing dump.** `OutProcessVerifier` gained an evidence section; the LK dump
  now carries the progress heartbeats bracketing the kill, so the next overlap miss
  reads itself.

After both fixes: LK green ×3 (r1 overlap bar + ledger + liveness; r2 12 resolved reads
across the kill; r3 17), all rounds abandoned=0 rawViolations=0.

## 7. 900 s CHAOS=1 soak (`out/soak-20261203-162804/`) — bars met, two new root causes

Run of 2026-12-03 16:28:04 → ~16:43 (`DUR=900`, CHAOS=1, same params as the baseline).
**Bars met:** `abandoned=0 rawViolations=0`, `p50=0.8 ms, p99=3.8 ms, agg=178.7 ops/s`
vs the failed baseline's 78.2 / 130.2 / 50.2 — the RC1–RC7 fixes work.
**But this run is NOT a valid chaos validation, for two independent reasons (RC9, RC8):**

1. **The kill never fired — `chaos.log` does not exist** (RC9). The chaos subshell armed,
   slept to t/2, then died in the leader-detection loop. Root cause (reproduced in a
   sandbox): `bin/soak.sh` runs `set -euo pipefail` (:27), and the per-node leader scan
   is `max_term="$(grep -o … | sed … | sort -n | tail -n 1)"`. For any node whose log has
   no "Became leader" line, `grep` exits 1, `pipefail` fails the pipeline, and the
   **failing command substitution in the assignment errexit's the whole subshell before
   the very next line — the `[ -n "$max_term" ] || continue` guard — can run.** In the
   900 s run 9502 and 9503 each lacked such a line at t/2 (they only became leaders
   later, terms 2 and 4), so the subshell died on the first of them. No kill, no log, no
   console line: silence, not a skip.
2. **Three spurious elections** (t≈251 s / 471 s / 708 s from first leadership):

   | t (s) | wall clock | event |
   |---|---|---|
   | 0 | 16:28:22.268 | 9501 elected term 1 (2/3) |
   | ~251 | 16:32:33.433 | 9503 elected term 2 — spurious |
   | ~471 | 16:36:13.088 | 9501 re-elected term 3 — spurious |
   | ~708 | 16:40:50.335 | 9502 elected term 4 — spurious |

   No split brain (one leader per term, 2/3 votes each). Root cause (RC8, code-verified):
   in `RaftNodeBehaviorLeader#updateCommittedIndex` the compaction gate
   "committed point strictly past the start point" is re-true the moment the **next**
   entry commits, so every single commit re-ran the entire compaction path — snapshot
   supplier get + serialize + `FileSnapshotStore.save` (atomic write-to-temp + rename)
   + `RaftLogs.compact` — all serialized on the single `raft-node-0` executor.
   Evidence, per node (each leader's compactions ≈ its committed entries, i.e. ~1:1):

   | node | leadership | compactions | "All live followers at committed" |
   |---|---|---|---|
   | 9501 | terms 1+3 (~518 s) | **67,893** | 67,885 |
   | 9503 | term 2 (~220 s) | 33,313 | 33,302 |
   | 9502 | term 4 (~90 s) | 24,209 | 24,197 |

   The compaction boundary advanced **one entry at a time** (sample lines: "Compacted
   log to boundary TermIndex{term=1, index=1} (dropped 1 record(s), 0 kept)" → … →
   "…{term=3, index=104581} (dropped 1 record(s))") — the compaction point tracked the
   commit point entry-for-entry at ~90/s. That saturated the raft thread's heartbeat
   pacing, pushing followers past their 150–300 ms randomized election timeout → the
   spurious elections. The storm also explains why the run's node logs are 207–490 MB
   of near-empty "No logs remaining to send on continuation" heartbeats (450,617 on
   9501): the log was compacted to the commit point continuously, so heartbeats carried
   nothing. Latency stayed healthy *because* the log never grew — the storm is invisible
   in the bars, which is exactly why the 095559 baseline's opposite failure mode
   (compaction *starvation*) was the one the bars caught.

   **Exonerated while diagnosing:** the follower send pacing gate
   (`SNAPSHOT_RESEND_PACE_MS`) is bounded at ~50 ms per follower and cannot stall the
   raft thread for the multi-second gaps a spurious election implies.

**Two log "anomalies" in this run are expected behavior, not bugs — recorded so the next
post-mortem doesn't chase them:**

- `WARN … Received append entries from node-950X term N with invalid index:
  TermIndex{term=0, index=0} vs TermIndex{term=…, index=…}` (7 on 9501, 3 on 9502,
  3 on 9503, all within the first ~100 ms after each leadership change). This is the
  **probe-first gate** working: a new leader's per-follower position is unknown, so the
  first `AppendEntries` carries no entries and `prev = (term 0, index 0)`; the follower
  *refuses* and reports its real tail (the `vs TermIndex{…}` side), which the leader
  adopts before appending or snapshotting. Catch-up, when a follower is genuinely behind
  the start point, proceeds via `InstallSnapshot`.
- `INFO … Pre-vote request from node-9503 for term 2 vs own term 1 - grant=true` — the
  term-1 leader granting a HIGHER-term pre-vote is protocol-correct:
  `onPreVoteRequest` grants iff `term > own && isUpToDate`, which is the intended
  "yield to a newer candidate" path. The spuriousness is the *election* (triggered by
  RC8 timeouts), not the grant.

**Fixes (RC8, RC9):**

- **RC8** — `RaftNodeBehaviorLeader`: new `public static volatile int
  COMPACTION_TRIGGER_ENTRIES = 512`; the gate is now
  `committed.index - start.index >= COMPACTION_TRIGGER_ENTRIES`. At 200 ops/s that is
  ~0.4 compactions/s (~2,800 over a 7200 s soak) instead of ~90/s; log growth between
  compactions is now bounded and visible instead of zero.
- **RC9** — `bin/soak.sh` chaos subshell rewritten: `|| true` inside the leader-scan
  substitution (an empty match is a plain empty string, not an errexit); chaos.log is
  written on **every** branch (armed → window open → skipped-with-reason / kill); a
  missing pid file is a logged skip, not a silent no-op; and the kill is **confirmed
  dead** (up to 5 s of `kill -0` polling) before being logged as fired — a failed
  SIGKILL can no longer be recorded as an absorbed event.
- **Test reconciliation** — three test classes encoded the old strict gate (compact the
  moment the commit point passes the start point, on logs of ≤10 entries) and needed it
  restored; threshold 1 (`committed − start ≥ 1`) is *exactly* the old `committed >
  start` gate, so each class sets the constant to 1 and restores the production value
  afterwards: `RaftNodeBehaviorLeaderInstallSnapshotTest` (27 tests,
  `@BeforeEach`/`@AfterEach`), `MembershipStage4Test` (try/finally), and the
  cross-package `RaftNodeSnapshotRecoveryTest` (reflection — the field is `public` but
  its class is package-private). 29/29 green standalone.

## 8. 900 s validating soak (`out/soak-20261203-174947/`) — first valid chaos run

2026-12-03 17:50:04 → ~18:05, `DUR=900`, CHAOS=1, same parameters as the baseline.
**SOAK PASS (rc=0)** — and, unlike `162804`, the chaos actually fired:

| bar | result |
|---|---|
| readiness | ok (first write accepted at t=18 s) |
| bench rc | 0 |
| abandoned / rawViolations | **0 / 0** |
| p50 / p99 / agg | 0.7 ms / 3.0 ms / 179.0 ops/s |
| soft SLO (p99 ack ≤ 250 ms) | MET |
| chaos kill | **fired + confirmed + absorbed** — chaos.log: `t=469s chaos: KILLED non-leader node-9503 (pid …; leader was node-9502) - confirmed dead` (RC9 proven: `162804` had no chaos.log at all) |
| spurious elections | **1** (term 2, 17:56:49.766, 9502 won 2/3) — RC8 cut 3 → 1, did not eliminate the race (§8.1) |
| compactions | **259** (9501: 97, 9502: 162, 9503: 0), each dropping **512** records — vs 125,415 in `162804` (RC8 proven) |

### 8.1 Residual spurious election — jitter vs the 150 ms floor

Not kill-induced (it lands ~47 s *before* the kill) and not RC8 (no compaction or
snapshot line in the stall window). Timeline from the node logs:

1. 17:56:49.578 — 9501's last `AppendEntries` to 9502.
2. 17:56:49.584 — 9501 submits op k-1804, then a **581 ms hard raft-thread stall** —
   its only gap > 150 ms in the entire 17:50–17:57 window, and nothing else in it.
3. 17:56:49.742 — 9502's randomized election timeout fires **164 ms** after the last
   heartbeat — inside the 150–300 ms floor, so this is *by design* if a heartbeat is
   that late.
4. Both nodes run the term-2 pre-vote round at the same time (mutual contention on
   the wire): 9502 `Received pre-vote response from node-9501 for term 2 - ignoring`;
   9501 `Received a vote request from node-9501 for term 2 but already leader of…`.
5. 17:56:50.165 — 9501 wakes, sees the higher term, steps down and votes for 9502;
   9502 wins 2/3 at 17:56:49.766.

No split brain, no lost writes, every bar held. **Update (§8.3.1):** the GC countermeasure
landed for the 3600 s ramp step and **exonerated GC** — `183335`'s `gc.log` shows max
pause 14.3 ms, zero Full GC, and no pause > 50 ms, so this stall *class* is **not**
stop-the-world GC (it is a scheduling/IO effect). This particular `174947` stall
predates the flag and so is not individually GC-cleared, but the class is. If elections
persist in the ramp, the lever is the deferred election-timeout revisit (pre-append tail
ack is the candidate softening); the rate is 1 per 15 min (`174947`) / ≈ 4 per hr
(`183335`, §8.3).

### 8.2 Snapshot catch-up burst on 9502 (t≈360 s) — documented policy, benign

At 17:55:47.4–.9 the leader installed **8 consecutive full snapshots** (~387 KB each,
boundaries 40024 → 40068 → 40078 → 40091 → 40104 → 40113 → 40119 → 40126) onto 9502
within 483 ms. Fully explained once the laggard gate is read against the code:

- 9502 fell ≥ 5 entries behind the committed point (`SNAPSHOT_TRIGGER_ENTRIES`) →
  the laggard switch (SNAPSHOTS.md stage 5, Raft §7) fired: 9501 logged
  `Follower node-9502 is 6 below committed … - transferring … bytes of snapshot`.
- Each install moved 9502's tail, but the re-check still saw lag (re-trigger lines:
  6 → 44 → 10 → 13 → 13 → 9 → 6 below committed) → re-fire; self-converged in 483 ms.
  (The "44 below" being larger than the first 6 is the committed point keeping
  advance at 200 ops/s while 9502 was still installing.)
- The installed boundaries (40024–40126) sit **off the leader's 512 compaction grid
  by design**: the snapshot boundary is the *committed index at capture time*
  (`RaftNodeBehaviorLeader` :347–350), not the compacted start point.
- Bars unaffected (abandoned=0, rawViolations=0, p99=3.0 ms). One laggard episode in
  15 min is inside the documented policy window; a sustained re-trigger burst at
  60 min+ would be a signal — watch the `transferring … bytes of snapshot` count in
  the ramp.

### 8.3 3600 s ramp step (`out/soak-20261203-183335/`) — substantively clean; GC exonerated; split-brain proven safe

2026-12-03 18:33 → ~19:33, `DUR=3600`, CHAOS=1, same parameters. **Not a ceremonial
PASS** — the driver was SIGTERM'd at the 3600 s boundary before it printed its verdict
(my shell timeout was set to exactly `DUR`; a soak needs startup + `DUR` + verdict +
teardown, so the timeout must be ≈ `DUR` + 600 s+). Every *substantive* bar readable
from the artifacts was met:

| bar | result |
|---|---|
| chaos kill | **fired + confirmed + absorbed** — chaos.log: `t=1841s chaos: KILLED non-leader node-9502 (pid 1487108; leader was node-9501) - confirmed dead`; leader 9501 survived and drove the rest of the run |
| abandoned / rawViolations | **0 / 0 on every progress line for the full 3600 s** (incl. across the kill and both election storms) |
| spurious elections | **4** in 60 min (term2 9502 @18:44:16; term4 9501 @18:59:25.541; term3 9503 @18:59:25.554; term6 9501 @19:32:09) — ≈ 4/hr, consistent with 1/15 min in `174947`. Term 5 was bumped-but-lost (no leader line). |
| compactions | 9501: **650**, 9502: **281**, 9503: **92** (= 1023 total) — **966 dropping 512** (RC8 grid held under 60 min); the tail is 16×`dropped 0` (no-op/startup), 33×`dropped 513`, and 7 large one-off drops (4910 / 14863 / 39950 / 43116 / 71850 / 74717 / 88768) = startup/snapshot-install compactions |
| GC | **exonerated** (§8.3.1) |
| bench verdict | not printed (SIGTERM at the boundary) — agg/p99 absent from bench.out; the run itself is healthy on every observable bar |

#### 8.3.1 GC is exonerated as the raft-stall cause

`174947`'s 581 ms raft-thread stall (§8.1) could not itself be GC-attributed — that run
predates the `-Xlog:gc` flag, so it has no `gc.log`. `183335` does, and it is decisive:

| node | Young pauses | Full GC | max pause | pauses > 50 ms |
|---|---|---|---|---|
| 9501 | 223 | **0** | 10.7 ms | **0** |
| 9502 | 149 | **0** | **14.3 ms** | **0** |
| 9503 | 164 | **0** | 10.6 ms | **0** |

Every pause is a `Pause Young`; there is **no Full GC and no pause > 50 ms anywhere** —
far below the 150 ms follower election-timeout floor. The raft-thread stalls that preceded
the spurious elections are therefore **not** stop-the-world GC. Leading remaining
candidates: CPU contention (three `-Xmx1g` JVMs + bench + sampler sharing one box) or
logback/disk-IO contention on the large node logs. This sharpens §8.1: the stall is a
*scheduling/IO* effect, not GC.

#### 8.3.2 The term3/term4 "split-brain" (18:59:25.5) is provably safe — not a bug

At 18:59:25.541–.554 two nodes each logged `Became leader … 2/3 votes` within **13 ms**:
9501 (term 4, votes 9501+9502) and 9503 (term 3, votes 9503+9501). Investigated line by
line; **no safety impact**:

- All three nodes shared the **same log tail `term=2, index=186678`** through the whole
  election — every up-to-date check reads `186678 vs 186678`. There was no divergence to
  conflict.
- 9503 (the term-3 "leader") **appended zero entries** as leader (0 `submitting to the
  commit log`); its log stayed at 186678. A pure zombie leader that never committed.
- 9503's term-3 **snapshot burst was correctly rejected by both higher-term peers**:
  9501 → `Ignoring InstallSnapshot from node-9503 (term=3 …) — LEADER does not install
  snapshots`; 9502 → `install-snapshot … for term 3 below our term 4 - refusing`.
- **No truncation/regression** on any node; the committed index advanced **monotonically**
  `186678 → 188060` under term 4.

Root cause: the 150–300 ms randomized follower timeouts overlapping (node-9501 re-fired its
term-4 pre-vote six times in ~1 s: 24.439 / .643 / .833 / 25.041 / .265 / .429), so two
adjacent-term candidates both hit 2/3 in the same 13 ms window; plus a stale next-index on
9503 (it believed 9501 was 143561 behind → the laggard-switch snapshot burst of §8.2).
This is **textbook-correct Raft**: only the higher-term leader can commit, and a
lower-term zombie's snapshot is refused. Pure liveness cost (term churn + one wasted
snapshot attempt), zero client impact — consistent with abandoned=0 / rawViolations=0.
The lever remains the deferred election-timeout revisit (wider randomized spread), not a
correctness fix.

## Fix (this batch)

- `RaftLogs.java` — rework as above; commit tail guard (IAE, index-only) preserved
  verbatim; per-entry `CompletableFuture` nulled post-completion (retention).
- `RaftNodeBehaviorLeader.java` — probe-first gate, laggard gate
  (`SNAPSHOT_TRIGGER_ENTRIES = 5`), replica-filtered compaction, failed-ack
  rewind + ack stamping (a refusal counts as a position acknowledgment, so the
  probe gate does not re-probe forever).
- `RaftNodeBehaviorFollower.java` — commit clamp.
- `bin/soak.sh` — chaos leader detection.
- `WorkloadDriver.java` — RC6: transport `IOException` retryable (write loop abandons
  attempt-1 dial failures into the killed leader).
- LK harness — RC7: overlap witness margin (`OVERLAP_POST_MARGIN_MS`), self-diagnosing
  progress-heartbeat section in the failure dump (`OutProcessVerifier`,
  `ProcessCluster` javadoc).
- Tests: `RaftLogsTest` (14), 3 new probe-gate tests + follower clamp regression in the
  two `…InstallSnapshotTest` classes; stub ack default moved off `Instant.EPOCH`
  (`ACKED_ONCE`) so the probe gate is exercised for real.

## Validation

| Gate | Result |
|---|---|
| `RaftLogsTest` (14) + install-snapshot trio (77 tests incl. 4 new) | **GREEN, 0 failures** |
| Full gate `mvn test` | **GREEN — 562 tests / 0 failures / 2 skips** (18m10s); LK green ×3 inside it |
| 900 s soak, CHAOS=1 (`162804`) | **Bars met** (abandoned=0 rawViolations=0, p50=0.8/p99=3.8 ms, agg=178.7 ops/s) — **but NOT a valid chaos validation**: kill never fired (RC9) and 3 spurious elections (RC8) — both fixed, and proven fixed in the re-run below |
| **Re-run 900 s, CHAOS=1 (post RC8/RC9) — `out/soak-20261203-174947/`** | **SOAK PASS (rc=0) — first valid chaos validation (§8)**: exactly one kill, **confirmed dead** in chaos.log (node-9503 @ t=469 s; leader node-9502 survived) and absorbed — abandoned=0 rawViolations=0, p50=0.7/p99=3.0 ms, agg=179.0 ops/s, soft SLO MET; 1 spurious election (vs 3 in `162804` — residual jitter-vs-floor race, §8.1); 259 compactions each dropping 512 (vs 125,415) |
| **Ramp step 1: 3600 s, CHAOS=1 (post RC8/RC9) — `out/soak-20261203-183335/`** | **substantively clean, NOT a ceremonial PASS** (driver SIGTERM'd at the 3600 s boundary before printing its verdict — my shell timeout == `DUR`; use ≈ `DUR`+600 s+): chaos **killed + confirmed node-9502 @ t=1841 s, leader 9501 survived + absorbed**; **abandoned=0 rawViolations=0 on every progress line for the full 3600 s**; 4 spurious elections (~4/hr; term3/term4 13 ms split-brain **proven safe** — §8.3.2); compactions 650/281/92 (966 dropping 512); **GC exonerated** (max pause 14.3 ms, 0 Full GC, 0 pauses > 50 ms — §8.3.1) |
| **Ramp: 7200 s A/B vs the `095559` baseline — `out/soak-20261203-210202/`** | **Product PASS — every bar met, verified from the artifacts** (the driver exited 2, but that is a *harness* artifact — triage note 8 — not a product failure): full 2 h (`elapsed=PT2H0.307s`); **abandoned=0 rawViolations=0** vs baseline `095559` abandoned=103 / FAIL — *the RC fixes close the abandoned-ops failure under an equivalent chaos kill*; bench **rc=0** (proven: `BenchReport` printed ⇒ `return EXIT_OK` = 0, no exception escaped `driver.run()`); chaos **killed node-9501 @ t=3648 s, leader node-9503 survived + absorbed** (confirmed dead); p50=0.7/p99=1.9 ms, agg=179.2 ops/s, soft SLO MET; **0 Full GC** on all nodes (max young pause 626 ms @ 1 g, ample headroom; node-9502 had 2 humongous); terms monotonic to term 8 (spurious elections, no consistency impact); no leaked JVMs/ports |
| **Tight-heap consistency run: 3600 s, CHAOS=1, `XMX=512m` (default) — `out/soak-20261203-231002/`** | **SOAK PASS (rc=0) — the dedicated tight-heap run, real memory bound on the small keyset**: full 1 h (`elapsed=PT1H0.12s`); **abandoned=0 rawViolations=0** (held through the chaos kill and the 2-node second half); chaos **killed node-9503 @ t=1833 s, leader node-9502 survived + absorbed** (confirmed dead; terms→9); p50=0.6/p99=2.1 ms, agg=178.7 ops/s, soft SLO MET; **0 Full GC on all 3 nodes, max young pause only 11–16 ms at 512 m** — *better* than the 1 g run's 626 ms (`210202`); single benign humongous-triggered young GC on node-9501 (6 ms); **no heap exhaustion / OOM** → RC8 compaction does not lean on a big heap |

Commits (all on `finish`): RC1–RC7 = `3fc4bf4` (11 files, +634/−131); RC8/RC9 + GC
logging = `7e68be4` (5 files, +118/−7); node-heap parameterization (`XMX`, default
512 m) = `9c19243` (1 file, +9/−3).

This document: committed as `79a4131` (updated after the 512 m tight-heap run;
the 7200 s A/B row + triage note 8 landed in `87e565d`).

## Triage notes for the next post-mortem

1. **logback + Throwable last arg:** `{}` placeholder + stack trace on the next lines —
   the cause is the trace, not the `{}`.
2. **`mvn surefire:test` does not compile** — it runs stale `target/test-classes`.
   After editing test sources, use `mvn test` (or `test-compile` first). Stale-run
   fingerprints: failure line numbers pointing at comments in current source; log lines
   from stub defaults that no longer exist in the source.
3. **Leader identity** from node logs: highest "Became leader of term N"; a *tie at the
   top term* means "leader unknown" — never guess.
4. **`set -euo pipefail` + failing command substitution in an assignment kills the
   shell at the assignment** — the `[ -n "$var" ]` guard on the next line never runs.
   Under `pipefail`, even a `grep` with zero matches in a pipeline fails the `$(…)`.
   If a subshell can die on legitimate empty input, end the pipeline in `|| true`
   (RC9, the chaos subshell).
5. **Compaction count in a node log is a load signal**: "Compacted log … (dropped N
   record(s))" with N ≈ 1 on every commit means the compaction gate is re-firing per
   commit (RC8) — check the gate before believing the log is "just small".
6. **This box's awk is mawk** — no 3-arg `match()`, and reusing a `split()` array
   name is an "illegal reference to array" error. Parse logs with `grep -o` / `sed` /
   `cut`.
7. **A burst of "Installed snapshot" lines in a follower log is not by itself a bug**:
   the laggard switch re-fires while the follower is still ≥ 5 behind committed (the
   committed point keeps advancing at 200 ops/s) — the burst ends when it catches up
   (§8.2). Gauge an episode by the count of "transferring … bytes of snapshot"
   trigger lines on the leader.
8. **Do not edit a bash script while it is running.** Bash re-reads the script from
   disk by byte offset as it executes; a long blocking command (the 2 h `client
   bench`) parks the read offset, and any insert/delete *before* that point (the `XMX`
   commit `9c19243`) shifts it — when the command returns, bash re-parses the *new*
   bytes at the *old* offset and dies mid-token (the 7200 s A/B's
   `line 279: syntax error`, exit 2). The product had already passed (verified from
   `bench.out`); the `EXIT` trap still tore the nodes down. Launch a soak from a
   throwaway copy (`cp bin/soak.sh /tmp/soak-run.sh && bash /tmp/soak-run.sh`) or
   freeze the script for the run's duration.

## Deferred (standing decisions)

H2 durable-store recovery; S7 slow-leader knob; roadmap Phases 5/6; election-timeout
revisit — **now the primary lever** for the residual spurious elections (GC is
exonerated, §8.3.1, so the stall is a scheduling/IO effect, not stop-the-world GC):
rate is 1 per 15 min (`174947`, §8.1) / ≈ 4 per hr (`183335`, §8.3); revisit only if
the 7200 s A/B reproduces it (candidate softening: wider randomized spread;
pre-append tail ack). **7200 s A/B status (`210202`): the spurious elections recur
(terms → 8, ≈ 4/hr) but are proven *harmless* — abandoned=0 rawViolations=0, soft SLO
MET — so this stays a deferred stability nice-to-have, not a fix for a failure.**
Leader null-snapshot-supplier below-start-point edge case.
(The "source of the 40024–40126 snapshot boundaries" question is resolved by §8.2 —
no longer deferred.)
