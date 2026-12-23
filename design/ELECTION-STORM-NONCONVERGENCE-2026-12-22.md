# KNOWN ISSUE — Non-converging post-chaos election storm (defect #7/#8 residual class) — OPEN (liveness)

**Status:** OPEN (liveness, pre-existing, state-dependent). Surfaced 2026-12-22 by the
leader-catchup closeout gate sequence (`two-kill-storm` GREEN → `endurance-storm`
setup crash). Same documented residual class as the defect-#7/#8 ledger entries
(`design/JEPSEN.md` §7): in-memory-log catch-up limit, `SNAPSHOT_TRIGGER_ENTRIES=5`,
non-resumable snapshot transfer. Two observations go beyond the documented shape,
which recorded the storm as **transient and converging** — this one did not converge
and locked the install path by term inversion. **Liveness lost, consistency intact.**
Not caused by, and not fixed by, the leader-catchup flip (exculpation below).

## TL;DR

A follower that fell exactly 5 entries behind a compacted leader needs a full state
snapshot to catch up (gap ≥ `SNAPSHOT_TRIGGER_ENTRIES=5`). The snapshot transfer
restarts from the beginning on every leadership rotation (documented), and in this
run it **never completed once**: the straggler's term climbed ≥2 above every
snapshot sender's, every install was refused ("below our term"), and its append
starvation kept firing elections. Result: a self-sustaining election storm that ran
**2 h 45 min** (terms 2864 → 42,750+, four simultaneous "Became leader" within
600 ms) and made the cluster serve no writes at all — the next test's setup died
with `NoLeaderException` after 42 s of retries.

## What was observed (all lines from `docker logs distributed-cache-node{1..5}-1`, UTC)

- **Setup crash (the gate symptom):** `endurance-storm` setup! flush exhausted
  retries — `NoLeaderException: Every node this verb named or refused was not
  willing to lead (tried [node3:9103, node1:9101])` — 21:21:59 → 21:22:41 EST
  (~42 s). `/tmp/opencode/endurance-2stage.log` (130 lines, zero `:ok` ops).
- **Storm onset before test end:** first 5-behind snapshot to node5 at
  `02:13:56.966` (node2: "Follower node-5 is 5 below committed TermIndex{term=427,
  index=86155} (start point TermIndex{term=427, index=86150}) - transferring
  10067117 bytes of snapshot in 65536-byte chunks"); `two-kill-storm` ended
  21:17:30 EST (02:17:30 UTC) **after** onset and still passed with a valid
  history — writes were served through the churn for its last ~3.5 min.
- **Non-convergence:** node1 leadership wins climbed 2864 (02:25:28) → 42,750+
  (05:04:09) at ~57 flips/min sustained; still storming at last check.
  Simultaneous wins across four nodes within 600 ms: node2 t2864 @02:25:28.011,
  node1 t2866 @.448, node4 t2865 @.288, node3 t2867 @.621 (each "with 3/5 votes"
  — distinct terms, distinct vote sets).
- **Install never progressed:** node5's `InstallSnapshotResponse` carried
  `index=86150` — its start point — across all 42k+ terms (samples at 05:02–05:03:
  "Ignoring InstallSnapshotResponse from node-5 (term=42473, index=86150)").
  node5's 206 successful snapshot installs (404 KB each) all predate the storm
  (last: 01:48:00).
- **Term inversion (the lock):** from `02:13:56.967` through 05:04+, node5:
  "Received install-snapshot from node-X for term N below our term N+2 - refusing"
  — repeated per rotation. The straggler's term outruns every sender's, so the
  only catch-up path (gap ≥ 5 ⇒ full snapshot) is refused while its own append
  starvation keeps it pre-voting and climbing.
- **node5 never led:** 0 "Became leader", 0 "Leader catch-up", 0 "fetching" lines
  for node5 over the container's whole life.

## Mechanism (confidence per link)

1. **(proven)** node5 fell 5 entries behind (86150 vs committed 86155) under the
   two-kill tail load; the leaders' logs compacted to 86155 (standing
   "All live followers at committed … - compacting log to the snapshot boundary"
   behavior; node5 was excluded as not-live on stale last-ack under load).
2. **(proven)** gap ≥ `SNAPSHOT_TRIGGER_ENTRIES=5` ⇒ append is impossible past the
   compaction point; only a full snapshot (10,067,117 bytes here) can close it.
3. **(proven, documented)** the transfer restarts from the beginning on every
   leadership rotation — JEPSEN.md §7 defect-#8 residual: "the transfer restarts
   on every leadership rotation, self-sustaining the storm".
4. **(proven)** node5's term climbed ≥2 above the senders' and it refused every
   install on the term check, while its own elections kept climbing the term.
5. **(inferred)** the loop is self-sustaining: starved of appends ⇒ election
   timers fire ⇒ rotations ⇒ transfer aborts/restarts ⇒ term climbs ⇒ install
   refused ⇒ starvation continues. The documented shape assumed convergence —
   some rotation eventually completes the transfer. With link 4 active, a
   10 MB multi-chunk transfer must complete before the term is overtaken; under
   ~1 s rotations that probability went to zero and the livelock persisted.

## Exculpation of the leader-catchup flip (the change under test)

- In the storm window, every catch-up took the **M == C no-op path** — "Leader
  catch-up: no reachable peer committed beyond TermIndex{term=427, index=86155}
  — proceeding", one per takeover, ~1/s. The fan-out stages (where the two-stage
  bound lives) did not execute.
- The stranded node never became leader, so its catch-up never ran at all.
- The fetch stage executed 26× over the cluster's whole life (nodes 1–4:
  7/5/13/1), all on the healthy path; no "no reachable holder" degradation in the
  storm window.
- The livelock machinery (elections, liveness, compaction, snapshot transfer,
  install term-check) is untouched by the flip.

## Safety posture

Liveness lost; **consistency intact** — the cluster refused all writes
(`NOT_LEADER`, retryable) rather than serving stale reads, and the gate failed
safe (crash at setup, no history, no silent stale serve). No acknowledged write
was lost: the storm predates this test's first write.

> **Update (2026-12-23):** the small, appendable-gap trigger of this storm — a
> handful of entries behind the committed point snapshot-transferred — was addressed
> by `SNAPSHOT-TRIGGER-LIVENESS-2026-12-23.md`: the branch-(b) trigger is raised
> 5 → 512 (the compaction retention window), so a gap this small takes the append
> path. That removes the observed incident shape (node5's 5-entry gap, entries still
> in the log). The transfer's general non-convergence (genuinely large gaps, the
> defect-#8 class) stands: full closure remains F2.

## Relation to the ledger and the decision record

- Same residual class as the #7/#8 close (JEPSEN.md §7, 2026-12-17/18 entries):
  `SNAPSHOT_TRIGGER_ENTRIES=5` full-snapshot-for-gap, non-resumable transfer,
  storm self-sustaining. Documented as **transient, converging**; this run adds
  (a) **non-convergence** (2 h 45 min, 42k+ terms) and (b) **term inversion
  locking the install path**.
- Full closure remains **F2 (durable Raft log)** — `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md`,
  deferred 2026-12-16 — which removes the in-memory catch-up limit that makes a
  5-entry gap a 10 MB transfer. A targeted liveness fix (resumable transfer, or
  install path that tolerates the storm's term climb, or holding compaction for a
  live-but-stale peer) is a separate campaign; nothing here should be "fixed"
  ad hoc — the §8.6 precedent (`KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md`) shows the
  cost of patching this surface without the durable log.
- **Decision (2026-12-22, user):** record this finding; re-run the gate on a
  fresh cluster (per the standing harness rule, JEPSEN.md §7: "after any aborted
  run or partition incident: full `docker compose down/up` reset … before the
  next suite"); the finding does not block the leader-catchup closeout, which is
  a consistency gate and whose exculpation is established above.

## Open questions (for the liveness campaign)

- Why does the straggler's term outrun the senders' persistently — is it the
  starved follower's own pre-vote rounds, or the cascade itself?
- Should a snapshot install in progress survive a leadership rotation (resume),
  or at least a single in-flight transfer be allowed to finish?
- Is compaction past a *live-but-stale-ack* peer the trigger that turns a 5-entry
  gap into a 10 MB transfer, and is that the right call under load?

## Evidence

- Runner: `/tmp/opencode/endurance-2stage.log` (crash), `/tmp/opencode/two-kill-2stage.log`
  (GREEN under the storm onset).
- Node logs: `distributed-cache-node{1..5}-1`, 2026-12-23 02:13:56 → 05:04+ UTC
  (storm), 01:45 → 02:13 UTC (healthy phase incl. 206 successful installs).
- Cluster: recreated from `raftcache:latest` (two-stage fix image) ~01:45 UTC;
  in-memory state — reset is lossless for the cache contract.
