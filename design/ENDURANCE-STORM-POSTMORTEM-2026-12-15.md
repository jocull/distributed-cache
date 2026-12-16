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
21:09:21.29, n1 term 544). Nemesis then killed n3/n5/n4
(21:09:21.8 → 21:09:32.9). They restarted empty and re-replicated to
≤ 114072. Node 2 (tail `(543, 114072)`, **behind** 114073, reporting its
honest in-memory committed 114072) won term 583 at **21:09:34.134** on the
restarted n3+n4 votes — both re-seeded to ≤ 114072, committed reference regressed
to 0 → **rubber-stamp** — outvoting up-to-date node 1 (tail `(549, 114206)`,
which correctly **refused** n2 on the tail clause). Node 2 then served the stale
value 248 at **21:09:38.57**.

Two facts fix the attribution: (1) the two restarted voters (n3, n4) each had a
committed reference of **0** after their restart, so their defect-#6 committed-
index clause was a no-op that granted n2's candidacy — node 1, which held the
frontier, correctly refused it, but 2-of-5 (n2 itself + n3 + n4) is a quorum
and n2 won despite node 1's refusal; (2) node 2 was **behind** the committed
frontier (tail 114072 < committed 114073) yet won on the restarted peers'
rubber-stamps — the stale read it then served is the direct consequence of a
leader elected without entry 114073.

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
The trigger is extreme — a **majority** of the nodes holding committed state
is killed and **restarted** — and had those nodes simply stayed down, the
effect would be a mere (recoverable) liveness outage. The safety violation
arises specifically because the nodes **return in a regressed state and
vote**. This is a **safety risk that is being accepted, documented as such**,
not a liveness trade-off.

### 10.1 Why n2 instead of n1 — the election mechanism

The single rule that decides it: **the Raft leader is not "whoever has the
best data" — it is "whoever gets the most votes."** Every node gets exactly
**one** vote, no matter how much data it holds, and a candidate needs a
**majority: 3 of 5.**

State right before the election (the decisive window):

| node | tail (term, idx) | committed | note |
|---|---|---|---|
| **n1** | (549, **114206**) | ≥ 114073 | holds the frontier entry 114073; **never died** |
| **n2** | (543, **114072**) | 114072 | **one behind**; never held entry 114073 |
| n3 / n4 / n5 | **(0,0)** | **(0,0)** | killed + restarted — **forgot everything** (in-memory log regressed to EPOCH) |

n2 starts the election first and collects votes. Each voter runs the
up-to-date rule against **its own current** state (tail clause: candidate's
tail ≥ my tail; committed clause: candidate's committed ≥ my committed):

| voter | candidate n2 (tail 114072, committed 114072) vs its own state | decision |
|---|---|---|
| n2 | — (grants itself) | **grants** → 1 |
| n3 (restarted) | 114072 ≥ 0 (own tail) and 114072 ≥ 0 (own committed) | **grants** → 2 |
| n4 (restarted) | 114072 ≥ 0 and 114072 ≥ 0 | **grants** → 3 = **majority** |
| n1 | 114072 ≥ 114206? **no** (own tail 114206) | **refuses** — 1 vote, outvoted |
| n5 (restarted) | (not needed; 3 already reached) | — |

n2 reaches 3/5 and becomes leader. **n1's refusal is correct** — n2 is behind
n1 on the tail — but a refusal is only **one** vote, and Raft has **no veto
and no "best data wins."** One "no" cannot block a three-vote majority.

**The deeper wound.** At least two of the killed nodes **held entry 114073
before they died** (n2 is out of the commit quorum — it is at 114072 — so the
other two quorum members came from the killed set). Had they still held it,
the tail clause would have read "114072 < 114073, n2 is behind →
**refuse**," and n2 would never have reached 3 votes. But they **forgot it on
restart** (in-memory log, nothing on disk) — their tail is now (0,0). So the
rule compares n2's 114072 against **0**, not against the 114073 they once
held. **The vote rule is correct; it is simply fed a forgotten tail instead
of the real one.** That is the wound, and it is why the durable Raft log
(F2) — which restores the *data* so the restarted voters *remember* their
114073 — is the fix.

### 10.2 Why it is deferred, and what that means

- **The user's call (2026-12-16):** the trigger — losing committed state on a
  **majority** of nodes (kill + restart) — is a fairly extreme outlier case,
  and **no disk writes are wanted in this phase.** Defect #7 is therefore
  accepted as a known limitation of the in-memory-log model and deferred.
- **What is accepted:** under a majority kill + restart, the cluster may
  elect a behind leader (n2) and serve a **stale value for a committed key** —
  a linearizability violation, not a mere availability loss. Single-node
  kills, partitions, and the minority-side shapes that the other suites
  exercise do **not** trigger this: they keep liveness and, on the suites
  that passed, stay linearizable.
- **What is unchanged:** the `negctl` gate **still hard-rejects** the
  stale-read shape (the bar is not lowered); the defect-#6 and G8 pins stay
  GREEN; no checker/client/nemesis change.
- **The designated fix (on hold):** Follow-up #2 — a durable Raft log — is
  the only candidate that closes #7 by construction (a restarted node reloads
  its committed **data**, so its vote reference is backed by entries it
  actually holds, and the defect-#6 rule needs no change). Spec:
  `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`. It is **not started** and
  will be resumed only on the user's go-ahead.
