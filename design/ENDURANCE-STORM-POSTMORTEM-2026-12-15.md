# endurance-storm — Defect Post-Mortem: STALE-READ-AFTER-COMMITTED-WRITE — 2026-12-15

**Status: RED — KNOWN LIMITATION (defect #7), DEFERRED 2026-12-16.** The
Jepsen gate was correct on the full `endurance-storm` suite. Root cause
pinned (§3). A fix was implemented, discriminator-tested, and gate-green
(§5–§6) — and then **rejected by the fresh-cluster re-run** (§7): it closed
the original wound and opened a worse one (a ~20k-term election storm at
−62% throughput, plus a NEW stale key) (§8). The fix was reverted (§9).
**At the user's decision (2026-12-16) the defect is accepted as a known
limitation of the in-memory-log model, no disk writes are introduced this
phase, and the durable Raft log (Follow-up #2) is on hold pending go-ahead
(§10).** Recorded
on `finish` after the **full** `endurance-storm` run (the top of the stress
ladder, one step above `endurance-extreme`: 200 keys / 240 ops/s target /
45 restart rotations incl. the new `:compound-kill` shape / 75 min wall),
executed *after* `storm-smoke` went GREEN and the G8
applied-state-consistency campaign was closed GREEN.

The run RED'd on **29 keys**, all with the **same** shape: a committed write
is followed by a later committed read that serves the **stale pre-write
value** (e.g. write 708 → later read 248). Zero `:fail` data ops, no OOM
(exit 1 = the checker verdict only). This is a **linearizability safety**
violation — not a liveness or harness artifact.

**Run analyzed (the RED):**
- `jepsen/jepsen-data/endurance-storm/2026-12-15T16:03:57.628251685-05:00/` —
  `endurance-storm`: **200 keys (every key validated), 240 ops/s target,
  10 concurrent client processes**, ~491k `:ok` data ops over 4513 s (75 min
  wall) at **108.8 ops/s sustained**, at the 320 MB per-node heap ceiling,
  nemesis ceiling two concurrent kills (quorum 3/5).
- `:linearizability {:valid? false ...}` — **29 keys** failing (63 77 80 89
  96 98 104 109 117 122 126 140 141 147 149 160 162 164 165 167 171 175 177
  178 181 182 183 191 194), all the stale-read-after-committed-write shape.
  `:perf {:valid? true}`.
- Liveness gate: `:fail 0` on both axes. Zero hard `:fail`. Available
  throughout; the 29 consistency counterexamples all came from one restart
  window — the nemesis killing n3/n5/n4 and their restarted peers rubber-
  stamping a behind candidate into leadership.

5-node Docker cluster (`node1`–`node5`, 127.0.0.1:9101–9105), Jepsen 0.3.x,
bar = WGL write-linearizability over the Knossos `Register` model. The
checker, the client, and the nemesis effect functions are **unchanged**;
`negctl` (unchanged) still hard-rejects the stale-read shape and passes the
valid one — the bar that RED'd is the same bar that adjudicated the fix (§7).

---

## 1. The violation (stale-read-after-committed-write)

One representative key: a committed write, then a later committed read serving
the **pre-write** value. The write 708 was ack'd (committed) and the read 248
came later with a strictly-increasing client clock — so in every linearization
the read is after the write, and returning the pre-write value is a violation:

| op                 | value  | note                                     |
|--------------------|--------|------------------------------------------|
| `write 708` (committed, ack'd) | 708  | committed at log idx **114073** (ACK 21:09:21.29, n1) |
| `read` (later)     | **248** | served **21:09:38.57** — the stale pre-write value |

All 29 failing keys share this shape. This is the same *family* as the
`endurance-extreme` hollow-node stale read (2026-12-14, defect #6) — a leader
that lacks a committed entry was elected — but it is a **distinct defect** at a
distinct site: there, the voter was *fresh* (empty log) and rubber-stamped;
here the wound is in the **restart** path itself (§3), which defect #6's
committed-index rule did not cover once the voter had restarted.

## 2. Violated invariant (one sentence)

**Leader-completeness** — a restarted peer's up-to-date / committed-index vote
check is evaluated against its **regressed** (in-memory, post-restart)
committed point rather than the frontier it had actually committed, so it
rubber-stamps a candidacy (n2, tail 114072) that is **behind** the true
committed frontier (114073), electing a leader lacking a committed entry and
serving a stale read.

## 3. Root cause (confirmed)

The Raft log here is **purely in-memory** (no durable log — the deferred
Follow-up #2). On a restart, `RaftLogs.committedTermIndex` regresses to
`TermIndex.EPOCH` (0,0) — or, with a snapshot store, to the snapshot boundary.
The defect-#6 committed-index vote rule
(`RaftNodeBehaviorFollower.onVoteRequest`) compares the candidate's reported
commit against the voter's **own in-memory** `committedIndex`. After a restart
that reference is 0, so the clause is a **no-op that grants any non-empty
candidate** (committed N ≥ 0 always holds). The canonical Raft leader-
completeness proof (committed entries survive via durable logs + the up-to-date
rule) does not hold here: a node can hold a HIGH log tail (it re-replicated)
while its committed reference has zeroed out.

**The decisive RED evidence (UTC).** Write 708 committed @ idx 114073 (ACK
21:09:21.29, n1 term 544). Three nodes were then in overlapping restart windows
— node2 restarted 21:09:20 (60 s-hold rotation), node3 21:09:29 and node5
21:09:33 (rapid `:churn` flaps) — and **zero nodes were down** at the election;
node4's first kill in the run is 21:09:35, one second *after* it. The
restarted nodes came back with their committed reference regressed to 0. Node 2
(tail `(543, 114072)`, **behind** 114073, reporting its honest in-memory
committed 114072) won term 583 at **21:09:34.134** on the low-state node3 +
node5 votes — both regressed to `(0,0)` → **rubber-stamp** — outvoting the two
up-to-date holders node1 (tail `(549, 114206)`) and node4, which correctly
**refused** node2 on the tail clause. Node 2 then served the stale value 248 at
**21:09:38.57**.

Two facts fix the attribution: (1) the two low-state voters (node3, node5) each
had a committed reference of **0** after their restart, so their defect-#6
committed-index clause was a no-op that granted node2's candidacy — node1 and
node4, which held the frontier, correctly refused it, but 3-of-5 (node2 itself
+ node3 + node5) is a quorum and node2 won despite both refusals; (2) node2 was
**behind** the committed frontier (tail 114072 < committed 114073) yet won on
the low-state peers' rubber-stamps — the stale read it then served is the
direct consequence of a leader elected without entry 114073. **And the trigger
was three overlapping low-state windows, not a majority kill** — the full
log-verified account and the 2-kill (non-majority) safety proof are in §10.3.

## 4. The fix attempted: a durable committed-frontier watermark

A minimal durable marker that gives a restarted node the reference point it lost
on restart, enforced in the vote gate:

- **New:** `CommitWatermarkStore` (interface), `FileCommitWatermarkStore`
  (atomic write-to-temp + rename, no per-commit `fsync` — the nemesis is
  `docker kill`, whose page cache survives). The record is the highest
  committed `(term, index)`.
- **Persist** on every commit, in **both** commit sites: the leader
  (`RaftNodeBehaviorLeader`, on a quorum ack) and the follower
  (`RaftNodeBehaviorFollower`, on the leader's commit index) — via
  `RaftNodeImpl.recordCommitted`, which advances the in-memory reference and
  saves to the store (a failed save is a liveness degradation, **never** a
  commit failure).
- **Load** at startup (`RaftNodeImpl.startInternal`, after
  `seedFromSnapshotStore`) into `durableCommitted`.
- **Enforce** in the vote gate: the voter's committed-point reference is
  `max(in-memory committed, durable watermark)` — the highest committed point
  the node has ever known in **any** incarnation. This preserves the defect-#6
  rule (in-memory case) **and** refuses a stale candidate behind the durable
  frontier (restart case). A **legacy frame** (no committed point) and a
  **fresh voter** (no watermark) still grant — elections stay possible.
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
  Jepsen nemesis actually exercises — carries the fix. (The opt-in was chosen
  AFTER the always-on default broke three in-JVM cluster tests with "no node
  reported leadership within 15s" — the shared-cwd stale-watermark floor.)

The candidate is **UNCHANGED**: it still reports its **own in-memory**
committed point (honest about the data it holds) — so a "hollow" node that
lost data cannot lie about it, and a voter that holds the frontier refuses it.
The asymmetry is deliberate: the **voter** holds the strictest frontier it ever
committed (to refuse stale candidates); the **candidate** reports only what it
actually holds (so it cannot claim data it lost). A node that LOST its data on
restart therefore stays behind the frontier and is unelectable over the node
that HOLDS it. **§8 shows this asymmetry is the fatal flaw.**

## 5. Discriminator (in-process, since removed with the revert)

`RaftNodeBehaviorCommitWatermarkVoteTest` reproduced the wound in-process
(restarted voter, regressed in-memory committed point) and asserted against the
**same** stale candidate:
- **RED shape** — no durable watermark: committed 3 ≥ 0 → **granted** (the bug).
- **GREEN** — durable watermark (term 1, idx 5) survives the restart:
  committed 3 ≥ 5? no → **denied**.
- **Liveness** — watermark present, candidate at par (committed 5): 5 ≥ 5 →
  **granted** (no over-refusal).

This was the RED→GREEN discriminator for THAT specific wound: the same vote
request, the same stale candidate, denied only when the durable watermark is
wired. It passed, and it passed alongside the defect-#6 pins
(`RaftNodeBehaviorCommittedVoteRuleTest`) and the G8 pins
(`G8AppliedStateConsistencyTest`) — all GREEN. **What it could not foresee:**
the mass-restart case, where the same honest candidate-reporting rule makes
*every* candidacy hollow against armed voters (§8). The test file was deleted
with the revert.

## 6. Gates (all GREEN at the time — before the rejection)

| gate                  | result                                                        |
|-----------------------|---------------------------------------------------------------|
| `raftcache-server`    | **620 tests, 0 failures, 0 errors** (BUILD SUCCESS)          |
| `raftcache-core`      | **25 tests, 0 failures** (BUILD SUCCESS)                     |
| full reactor (6 mod)  | **BUILD SUCCESS** (raftcache, -core, -client, -cli, -server, -jepsen) |
| `negctl` (cluster-free negation control) | **PASS** — stale read `:valid? false` (checker **rejects**), valid run `:valid? true` (checker **accepts**): the bar is not vacuous |
| discriminator + defect-#6 pins | **GREEN** (the 3 watermark tests + the committed-vote-rule pins) |

These gates proved the fix was **correct against the known wound** — they
could not prove it was **correct against the suite's mass-restart dynamics**.
That is what §7 proved.

## 7. The decisive re-run (fresh cluster, same suite, same bar)

Run `jepsen/jepsen-data/endurance-storm/2026-12-15T23:09:51.00046924-05:00/`
(2026-12-16T04:09 UTC, ~75 min, fresh 5-node cluster, rebuilt image, the
watermark fix wired on all 5 nodes via `-Dnode.dataDir=/app/data`):

**RED — and worse on liveness.**

| metric            | RED (no fix)  | re-run (watermark)             |
|-------------------|---------------|--------------------------------|
| failing keys      | 29            | **1 (key 69 — NOT in the 29)** |
| throughput        | 108.8 ops/s   | **40.8 ops/s (−62%)**          |
| data completions  | 490,869       | **185,220 (−62%)**             |
| read p999 / max   | 12.2 s / 43.9 s | **17.5 s / 40.2 s**           |
| election terms    | (normal)      | **~20,000 over the run**       |
| liveness `:fail`  | 0             | 0 (alive, but half-dead)       |

Two findings separate this from "incomplete fix":

1. **Key 69 was GREEN in the RED run.** The re-run did not fail to fix one of
   the 29 — it **introduced a new wound** (write 334 committed → later read
   279, the same stale shape, key 69, index 268308→268740) that the original
   configuration never produced. A fix that trades one stale-read key for a
   different one while cutting throughput in half has not fixed the defect; it
   has moved it.
2. **The cluster spent most of its wall in failed elections.** Node logs show
   real-vote denials like `vote term 20342 for node-5: grant=false (candidate
   committed (0,0) vs own committed (5240, 184981))` — the term reached the
   low 20,000s, and `20k terms × ~225 ms election timeout ≈ 4500 s ≈ the
   entire run`. The per-node watermark files (n1 185849, n2 184981, n3 185835,
   n4 185849, n5 185848) confirm the voters were armed at ~185k while every
   post-restart candidate honestly reported (0,0).

## 8. Why the watermark self-defeats (the mechanism)

The fix is **asymmetric by design**: the **voter** holds
`max(in-memory committed, durable watermark)` — the strictest frontier it has
ever committed — while the **candidate** reports only its **in-memory**
committed point (honest: it cannot claim data it no longer holds). This
asymmetry is what makes the mass-restart case a **lock**:

- A mass kill + restart makes **every** node fresh as a candidate (in-memory
  committed = 0) but armed as a voter (watermark ≈ 185k).
- Every candidacy is therefore refused (candidate committed 0 < voter
  watermark ~185k); the term inflates into the tens of thousands; the cluster
  only advances in the rare window where a node re-replicates far enough to
  outgrow the watermarks — which is why it stays *alive* (`:fail 0`) but
  half-dead (40.8 ops/s, p999 17.5 s).
- The residual stale read (key 69) came from exactly such a narrow,
  churn-driven window — a leader elected in a gap, serving a read its log no
  longer fully backs.

**The asymmetry cannot be repaired from the candidate side.** Letting a
candidate report its durable watermark would let a "hollow" node that LOST its
data claim the frontier it once held — re-opening the defect-#6 family (the
original stale read). A watermark only answers *"what did I commit?"*, and on
a mass restart the honest answer — *"nothing anymore"* — is precisely the
answer that makes the node unelectable. No variant of "remember a number" can
distinguish "lost the data" from "still holding it", because the node itself
can no longer tell.

**This trap was already flagged — and already tripped — in this codebase.**
`design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §8.6 records the prior
"observed-committed watermark" attempt: it was correct on paper but
**livelocked the live 5-node test cluster**, and that postmortem's standing
instruction is explicit: *"Do not re-attempt the watermark shape without a
mechanism for the observation to expire."* The G8 spec
(`design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md` §1) and
`design/KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md` carry the same prohibition.
This run is that warning vindicated in a new shape: the durable committed-
frontier watermark is a *persistent* watermark — one that can **never** expire
— and it livelocked the cluster exactly as predicted (a livelock of elections
rather than of reads). The correct generalization: **any mechanism whose
refusal is keyed on a remembered frontier rather than on data the node
currently holds is a liveness bomb under mass restart.**

**Conclusion:** the true fix is the deferred **Follow-up #2 — a durable Raft
log** — so that a restarted node reloads its committed **data** (and hence its
committed frontier) rather than merely remembering a number its data no longer
backs. Only a node whose log *contains* entry N can honestly claim it.

## 9. Revert state and path forward

**Reverted (this tree, branch `finish`):** all fix code removed —
`CommitWatermarkStore`, `FileCommitWatermarkStore`, the `RaftNodeImpl` /
`RaftNode` / `RaftNodeBehaviorFollower` / `RaftNodeBehaviorLeader` changes,
the `NodeMain` opt-in wiring, the `docker-compose.jepsen.yml`
`node.dataDir` opt-in, and the discriminator test. The tree is back to
`50a95c9`, the pre-fix baseline — the configuration that produced the 29-key
RED with clean liveness (108.8 ops/s, zero `:fail`). No watermark references
remain in `src/main` or `src/test`; the defect-#6 pins and G8 pins are
untouched. Module + reactor gates re-run GREEN after the revert
(`raftcache-server` **617 tests, 0 failures, 0 errors**; core/client/cli/
server all SUCCESS).

**Open:** the 29-key stale-read-after-committed-write RED of §1 stands as the
campaign's open defect. **Next:** the durable Raft log (Follow-up #2) — the
only fix that makes a restarted node's committed frontier *backed by data it
actually holds* — with the same closeout discipline (discriminator test,
gates, `negctl`, fresh-cluster re-run) before it is considered closed. Spec
(design, RED→GREEN plan, acceptance criteria, and the H2 total-loss stage it
unblocks): `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`.

**Unchanged throughout (per the campaign rules):** the checker, the client,
the nemesis effect functions, and `negctl` (the gate that RED'd here still
hard-rejects the stale-read shape — the bar is not vacuous, as `negctl`'s
PASS on the valid run confirms).

## 10. Known limitation — deferral decision (2026-12-16)

**Decision (user, 2026-12-16):** defect #7 is **deferred** and **accepted as
a known limitation** of the in-memory-log model for this phase. **No disk
writes are introduced in this phase.** The durable Raft log (Follow-up #2)
remains the **designated fix**, but it is **on hold** — to be resumed only on
the user's go-ahead.

**Honest severity statement.** This is **not** a routine durability or
availability gap. It is a **linearizability safety** violation: under the
trigger conditions, the cluster serves a **stale value for a committed key**.
**The trigger is a NON-MAJORITY, and it is NOT a majority-kill.** It requires
**three nodes in the low-state (recently-restarted, not-yet-caught-up) window
at the same instant — one behind candidate + two low-state voters — i.e.,
three overlapping restart windows, which alone form a 3/5 quorum of
rubber-stamp votes.** See §10.3 for the corrected, log-verified account: in
the decisive window **zero nodes were down** at the moment the behind
candidate won (node4 was up the entire run — its first kill is one second
*after* the election); the violation came from **node2 (behind) rubber-
stamped by the two low-state voters node3 + node5**, outvoting the two
up-to-date holders **node1 + node4**. The safety violation arises because
those nodes **return in a regressed state and vote**. This is a **safety
risk that is being accepted, documented as such**, not a liveness trade-off —
and it is **not** the "extreme outlier" (majority-kill) case the earlier
framing implied.

### 10.1 Why n2 instead of n1 — the election mechanism

The single rule that decides it: **the Raft leader is not "whoever has the
best data" — it is "whoever gets the most votes."** Every node gets exactly
**one** vote, no matter how much data it holds, and a candidate needs a
**majority: 3 of 5.**

State right before the election (the decisive window, **log-verified** from
the run's per-node kill/start timeline):

| node | restart → election (21:09:34) | tail (term, idx) | role at the vote |
|---|---|---|---|
| **node1** | up since 21:08:11 (83 s) — caught up | (549, **114206**) | **up-to-date → REFUSES** node2 (tail clause) |
| **node2** | restarted 21:09:20 (14 s) — re-replicated to ≤ 114072 | (543, **114072**) | **behind candidate → GRANTS self** |
| **node3** | restarted 21:09:29 (5 s, rapid flap) — ≈ empty | (0,0) low-state | **GRANTS** node2 (rubber-stamp) |
| **node4** | up the entire run — **first kill 21:09:35, *after* the election** | ≥ 114073 | **up-to-date → REFUSES** node2 (tail clause) |
| **node5** | restarted 21:09:33 (1 s, rapid flap) — ≈ empty | (0,0) low-state | **GRANTS** node2 (rubber-stamp) |

The **low-state set is node2 + node3 + node5 — three restarts overlapping
within ~14 s** (node3/node5 from the rapid-flap `:churn` phase, node2 from the
60 s-hold rotation). The **up-to-date blockers are node1 + node4**. **Zero
nodes were down at the election moment** — this is not a majority-kill; it is
three low-state windows overlapping.

n2 starts the election first and collects votes. Each voter runs the
up-to-date rule against **its own current** state (tail clause: candidate's
tail ≥ my tail; committed clause: candidate's committed ≥ my committed):

| voter | candidate node2 (tail 114072, committed 114072) vs its own state | decision |
|---|---|---|
| node2 | — (grants itself) | **grants** → 1 |
| node3 (low-state, ≈ empty) | 114072 ≥ 0 (tail) and 114072 ≥ 0 (committed) | **grants** → 2 |
| node5 (low-state, ≈ empty) | 114072 ≥ 0 and 114072 ≥ 0 | **grants** → 3 = **majority** |
| node1 (up-to-date) | 114072 ≥ 114206? **no** (own tail 114206) | **refuses** |
| node4 (up-to-date) | 114072 ≥ (own tail ≥ 114073)? **no** | **refuses** |

node2 reaches 3/5 and becomes leader. **node1's and node4's refusals are
correct** — node2 is behind both on the tail — but each refusal is only
**one** vote, and Raft has **no veto and no "best data wins."** Two "no"s
(node1 + node4) cannot block a three-vote majority (node2 + node3 + node5).

**The deeper wound.** The two low-state voters (node3, node5) **held entry
114073 before they died** (they were in the commit quorum — node2, at 114072,
was not). Had they still held it, the tail clause would have read "114072 <
114073, node2 is behind → **refuse**," and node2 would never have reached 3
votes. But they **forgot it on restart** (in-memory log, nothing on disk) —
their tail is now (0,0). So the rule compares node2's 114072 against **0**,
not against the 114073 they once held. **The vote rule is correct; it is
simply fed a forgotten tail instead of the real one.** That is the wound, and
it is why the durable Raft log (F2) — which restores the *data* so the
restarted voters *remember* their 114073 — is the fix.

**And the trigger is a count of low-state nodes, not a count of down nodes.**
The low-state set (node2 + node3 + node5) is what formed the 3/5 quorum, and
it is formed by **three restarts overlapping in ~14 s** with **zero nodes
down** at the election. §10.3 shows the 2-kill (non-majority, ≤2 low-state)
shape cannot form this quorum and is therefore safe; the boundary is exactly
three low-state nodes.

### 10.2 Why it is deferred, and what that means

- **The user's call (2026-12-16):** the trigger — **three nodes returning in a
  regressed (low-state) state within the same election window** (one behind
  candidate + two low-state voters, i.e., three overlapping restart windows) —
  is a fairly rare shape (it needs restarts to overlap faster than a node
  catches up), and **no disk writes are wanted in this phase.** Defect #7 is
  therefore accepted as a known limitation of the in-memory-log model and
  deferred. **Note the correction:** the trigger is **not** a "majority kill"
  (the RED run had at most one node down at any point, **zero** at the
  election moment) — it is a **low-state count** of three.
- **What is accepted:** when **≥3 nodes are simultaneously low-state**, the
  cluster may elect a behind leader (node2) and serve a **stale value for a
  committed key** — a linearizability violation, not a mere availability
  loss. The non-majority shapes do **not** trigger this: **a 2-kill (two down,
  two low-state) is provably safe** (§10.3 — the two up-to-date holders form a
  blocking 3/5 and a behind candidate can collect at most 2 votes), and
  single-node kills, partitions, and the minority-side shapes that the other
  suites exercise keep liveness and stay linearizable.
- **What is unchanged:** the `negctl` gate **still hard-rejects** the
  stale-read shape (the bar is not lowered); the defect-#6 and G8 pins stay
  GREEN; no checker/client/nemesis change.
- **The designated fix (on hold):** Follow-up #2 — a durable Raft log — is
  the only candidate that closes #7 by construction (a restarted node reloads
  its committed **data**, so its vote reference is backed by entries it
  actually holds, and the defect-#6 rule needs no change). Spec:
  `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`. It is **not started** and
  will be resumed only on the user's go-ahead.

### 10.3 The 2-kill (non-majority) boundary — corrected account and proof

#### 10.3.1 What the RED window actually was (log-verified)

Reading each node's full kill/start history from the run's `jepsen.log`
nemesis timeline:

- The low-state quorum that elected node2 was **node2 + node3 + node5**, all
  restarted within ~14 s of the election (node2 @ 21:09:20, node3 @ 21:09:29,
  node5 @ 21:09:33). node3/node5 came from the **rapid-flap `:churn` phase**
  (1–2 s kill/start); node2 from the 60 s-hold rotation. Their **low-state
  (not-yet-caught-up) windows overlapped**.
- The up-to-date blockers were **node1** (up 83 s) and **node4** — node4 was
  **up the entire run; its first kill is 21:09:35, one second *after* the
  election.**
- **Zero nodes were down at the election moment.** Max concurrent-down across
  the whole window was 1.

So the earlier "majority kill" framing was wrong. The trigger is a **low-state
count of three**, produced by **overlapping restarts**, not by taking a
majority down.

#### 10.3.2 The precise trigger condition (proved, not just observed)

The vote rule (`RaftNodeBehaviorFollower.onVoteRequest`): a voter grants iff
`candidateTail ≥ voterTail` **and** `candidateCommitted ≥ voterCommitted`. An
**up-to-date** voter (tail ≥ frontier F) refuses any **behind** candidate
(tail < F), because `candidateTail < F ≤ voterTail` fails the tail clause.
So a behind candidate's votes can come **only from low-state nodes** (tail < F).
To win, a behind candidate needs 3 votes ⇒ **≥3 low-state nodes must be
simultaneously up**.

> **Trigger condition:** ≥3 nodes simultaneously low-state (recently-restarted,
> not-yet-caught-up), of which one is a behind candidate — i.e., **three
> restarts overlapping faster than a node catches up.**

#### 10.3.3 Why the 2-kill (non-majority) shape is provably safe

At any election moment with **two nodes down** (a non-majority), three are up.
The frontier entry F was committed by **3 acks**, and only up nodes can ack.
If all three up nodes were behind F, then F's three acks would have to come
from the two down nodes — impossible (2 < 3). So **at least one up node holds
F (is up-to-date) and at most two up nodes are low-state.**

By §10.3.2, up-to-date nodes refuse behind candidates and a behind candidate's
votes come only from low-state nodes. A behind candidate is up (it is
voting), so it is one of the ≤2 low-state up nodes; its votes can come only
from those ≤2. **Maximum votes for a behind candidate = itself + one other =
2 < 3.** It **cannot win** — and no stale read is possible.

| shape | low-state up nodes at election | behind candidate's max votes | outcome |
|---|---|---|---|
| single-kill / partition / minority-side | ≤1 | ≤1 < 3 | **safe** |
| **2-kill (non-majority, 2 down)** | **≤2** | **≤2 < 3** | **safe (this test)** |
| **3-restart (churn overlap, 0 down)** | **≥3** | **≥3 = 3/5** | **RED (defect #7)** |

The boundary is exactly **three low-state nodes**: **2-kill = safe; 3-restart
= trigger.** This holds for *any* two-down configuration, not just a fixed
quorum — the frontier's own commit quorum guarantees an up-to-date blocker
exists, and two low-state nodes cannot outvote it.

#### 10.3.4 F2 reconciliation

F2 (durable Raft log) makes a restarted node **retain** its log (not regress
to `(0,0)`). A restarted node then reloads its committed data, so its tail ≥ F
and committed ≥ F ⇒ it is **up-to-date** ⇒ it **refuses** behind candidates.
So even the 3-restart shape can no longer rubber-stamp a behind candidate ⇒
defect #7 closed by construction, with the defect-#6 vote rule **unchanged**.

Because the **2-kill non-majority shape is already safe** (it never forms the
3-low-state quorum), **F2 is not needed for the non-majority shapes** — F2 is
relevant only to the **3+-restart shape**. The deferral (no disk writes this
phase) is therefore consistent: the non-majority / single-node / partition
shapes remain safe, and the 3+-restart shape is the accepted known limitation
until F2 is resumed on the user's go-ahead.

### 10.4 The 2-kill (non-majority) stress test — `two-kill-storm`

**Design.** `nemesis-two-kill` (`jepsen/src/clj/raftcache/tests.clj`) pins the
provably-safe shape by construction: a fixed 3-node quorum (node1/node2/node3)
stays up and up-to-date for the entire run, and a fixed victim pair
(node4/node5) is killed **simultaneously** (two concurrent kills — a strict
non-majority), held down 60 s (forcing compaction ⇒ both restarts are snapshot
installs), brought back, and given a 15 s catch-up window that **closes** their
low-state window before the next cycle. Invariant: **at no instant are more
than two nodes low-state.** 12 rotations under a 30-min time-limit, 120 ops/s
across 50 keys (a solid register surface so any latent violation would be
caught).

**Expected.** **GREEN** — the shape cannot form the 3-low-state quorum, so no
behind leader, no stale read. A **RED would mean the §10.3.3 safety proof has
a hole** and must be escalated immediately.

**Result.** _[PENDING — `two-kill-storm` run in progress; the checker verdict,
run dir, and ops count will be recorded here on completion.]_
