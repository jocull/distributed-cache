# Livelock — branch-(b) snapshot trigger raised 5 → 512 (2026-12-23)

Scoped liveness fix for the non-converging election storm recorded in
`ELECTION-STORM-NONCONVERGENCE-2026-12-22.md`. Closes the **small, appendable gap**
trigger of that storm: a follower a handful of entries behind the committed point,
whose entries are still in the leader's log, was being snapshot-transferred — a
10 MB, non-resumable transfer that livelocked a 5-node cluster under leadership
rotation. Revisits the "shipped as 5" decision of `SNAPSHOTS.md` §5.3 (open
question 3), which predates the livelock evidence.

## Root cause (proven)

The storm's stranded follower (node5) sat **at the leader's start point** — its
missing entries (5 of them) were still in the leader's log, appendable by
`getLogRange`. The branch-(b) laggard decision
(`RaftNodeBehaviorLeader.appendEntries`, `committed − follower ≥
SNAPSHOT_TRIGGER_ENTRIES`) fired at gap **5** and routed that appendable gap to a
full `InstallSnapshot`: 10,067,117 bytes in 64 KB chunks. The transfer's documented
defects (non-resumable across leadership rotation, `JEPSEN.md` §7 defect-#8 class;
follower-side term check refusing every sender once the straggler's term outran
them) then self-sustained a 2 h 45 min election storm at 42k+ terms.

The `5` was never a liveness measurement. It was a test-reachability pick
(`SNAPSHOTS.md` §5.3: "a much smaller N is defensible since re-apply is cheap …
the trigger shipped as `SNAPSHOT_TRIGGER_ENTRIES = 5`"), made before the storm
class was observed, and frozen into the constant's "Small on purpose" comment.
It made a 5–511 entry gap — the most common small-lag shape under load — a
10 MB transfer, and that transfer was the livelock.

## Decision: raise the branch-(b) trigger to the compaction retention window (512)

`SNAPSHOT_TRIGGER_ENTRIES` is now **512**, equal to `COMPACTION_TRIGGER_ENTRIES`,
and the constant is `static volatile` like its siblings (was `static final`,
the lone exception) so the cross-package
`RaftNodeSnapshotRecoveryTest` can shrink it for its small-gap snapshot scenario
(the same reflection precedent that test already uses for
`COMPACTION_TRIGGER_ENTRIES`).

Why this value, not an arbitrary one — the retention-window invariant:

- Compaction (S1) advances the log's start point **only when every live witness
  is at or past the committed point** (the `allMatch` gate in
  `RaftNodeBehaviorLeader.updateCommittedIndex`, plus the live-witness filter that
  excludes wedged/stale-ack peers). A live, acking follower's tail therefore
  never ends up below the start point; the start point only ever overtakes a
  follower the moment it is *excluded* from the witness set (the designed
  branch-(a) recovery path on its return).
- A live follower within 512 entries of the commit point is thus **at or above
  the start point, and its missing entries are retained in the log** — append
  is always safe for it, and it is the cheap, stateless, re-anchoring-by-ack
  path. Routing it to a snapshot was pure cost plus the storm surface.
- A follower at or above 512 behind (or below the start point) keeps the
  snapshot path exactly as before: for such gaps the snapshot is at least as
  good as the replay, and branch (a) has no alternative at all.

Branch (a) — strictly below the start point, snapshot regardless of gap — is
untouched, as is the probe gate, the compaction gate, and the install machinery.
The laggard decision now reads: **within the retention window → append; beyond
it, or below the start point → snapshot.**

## §8.6-clean (why this is not the rejected shape)

`ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §8.6: a persistent refusal
state keyed on a non-expiring observation is a liveness bomb; do not re-attempt
that shape without a mechanism for the observation to expire. This change
introduces **no persistent state, no new gate, no watermark, no term/vote
change.** The branch-(b) decision is recomputed on every send from live facts —
the follower's currently reported tail, the committed point, the start point —
and every one of those inputs is fresh per message, so the observation cannot
go stale. And it does not try to make the non-converging transfer converge
under term churn (the ad-hoc class the post-mortem warns against); it removes
the *need* for the transfer in the region where append was safe and cheap.

## Residuals (honest bounds)

- A **genuinely large** gap (≥ 512, at or above the start point) still takes the
  snapshot path, and that transfer retains its documented non-resumable
  character and the follower-side term check (defect-#8 class, `JEPSEN.md` §7).
  Full closure of that class remains **F2 — durable Raft log**
  (`FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`, deferred). This fix removes the
  storm's trigger for the observed incident shape (a 5-entry appendable gap),
  not the transfer's general non-convergence.
- The storm's other open questions (why the straggler's term persistently
  outran the senders; whether an in-flight install should survive rotation)
  stand as recorded in the post-mortem and are out of scope here.

## Trade-offs

- A follower in the (5, 512) gap band that previously got a snapshot now gets
  appends: up to three batch passes at the 200-entry cap (200+200+112 at gap
  512), each ack re-anchoring the next batch at the follower's advanced tail.
  Cheaper than a capture+stream, resumable by construction, no supplier needed.
- The 200-entry append-batch cap was an unnamed literal at the send site; it is
  now `MAX_APPEND_ENTRIES` (also `static volatile`, documented) so the cap is
  referenceable and the test assertions pin its shape rather than hardcoding.
- Test surgery: `LAST_INDEX` follows the trigger (`trigger + 1` = 513); the four
  assertions that assumed "the whole gap in one batch" now pin the **first
  batch** shape (`MAX_APPEND_ENTRIES`, contiguous from the follower's tail);
  the two fail-safe "log not trimmed" assertions size their range from the
  actual gap. `RaftNodeSnapshotRecoveryTest` (cross-package, real sockets)
  shrinks `SNAPSHOT_TRIGGER_ENTRIES` to 5 for the duration of its test so its
  eight-entry sealed-follower gap stays a genuine snapshot-recovery exercise —
  restored in `finally`.

## Verification

- **RED→GREEN:** `smallAppendableGap_isAppended_notSnapshot`
  (`RaftNodeBehaviorLeaderInstallSnapshotTest`) — a 6-entry log, a laggard at
  index 1 (gap 5, the old trigger size, the storm's shape). RED under the old
  constant: the leader sent an `InstallSnapshot`. GREEN after the raise: the
  gap closed via one append carrying entries 2..6, no snapshot sent.
- Full `raftcache-server` suite: **686 tests, 0 failures, 0 errors**
  (2026-12-23, `mvn -B test -pl raftcache-server`, 19 min) — including the
  41-test install-snapshot class and the cross-package
  `RaftNodeSnapshotRecoveryTest` (trigger shrunk to 5 for the test, restored after).
- Jepsen no-regression bar — baselines `endurance-storm` 40.8, `two-kill-storm`
  106.7 ops/s; the bar is `:valid?` linearizability, ops/s non-regression.
  Both gates GREEN on a fresh cluster (full `down/up` reset between them, per
  the standing harness rule, `JEPSEN.md` §7), both above baseline:
  - `two-kill-storm`: `:valid? true`, **111.04 ops/s** (baseline 106.7),
    199,881 data ops, 0 `:fail`, all keys WGL-valid.
  - `endurance-storm`: `:valid? true`, **125.98 ops/s** (baseline 40.8),
    569,950 data ops, 0 `:fail`, 200/200 keys WGL-valid over 4,524 s.
