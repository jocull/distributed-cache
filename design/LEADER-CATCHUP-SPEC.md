# Leader catch-up on takeover (spec)

**Status:** **LANDED — ON by default** (sign-off 2026-12-21; the five design
decisions are recorded in §11; flag-OFF `da67183`, the compaction edge
`ccc8b5c`/`3c942d7`, default flip `8ccc8bb`, closeout `08f17b5`).
`node.leaderCatchup`, opt out `-Dnode.leaderCatchup=false`. Full closeout +
gate results: `LEADER-CATCHUP-COMPACTION-EDGE-2026-12-22.md` §Closeout. A
no-persistence, no-disk-write fix for the defect-#7 read-staleness shape,
complementary to (not a substitute for) Follow-up #2 (the durable log). It
closes #7 in the **reachable-holder** shape — the shape `endurance-storm`
measured — without touching the durability invariant and without re-attempting
the §8.6 livelock. The **holders-down** shape (the H2 / disk-death case) stays
F2's, and is accepted as the documented residual by this spec's "proceed"
decision (§3).

**Context documents (read in order):**
- `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md` §4 — the "leader catches up
  before serving" variant this spec is, and why F2 is still the full fix
  (durability + H2). §5.10 — write endurance, why no-persistence matters on
  constrained media.
- `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §10 — defect #7 and the
  n1–n5 election-mechanism walkthrough (the shape this closes).
- `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §8.6 — the standing
  rule this must not violate (no never-expiring observation-based refusal).
- `design/READ-INDEX-SPEC.md` — the default read path this gates (leader
  serves from local committed state after a quorum-confirmation round).
- `design/JEPSEN.md` §6–7 — the read model and the defect ledger (#7/#8).
- Code: `RaftNodeImpl#convertToLeader` (the takeover point this hooks),
  `RaftNodeBehaviorLeader#serveReadIndex` (the read path that must see the
  caught-up state), `RaftNodeBehaviorFollower#onVoteRequest` (the committed
  point already carried on the wire, §4), `RaftLogs` (the in-memory log the
  catch-up appends to).

## 1. What it is

On becoming leader, before serving reads, the leader learns each reachable
peer's committed point, fetches the committed prefix it is missing from the
highest-reachable holder, appends it to its **in-memory** log, advances its
committed index, and *then* serves. No disk writes; no new entries; no term
bump.

## 2. Why (and why the vote gate can't)

- The vote gate (`RaftNodeBehaviorFollower:291`) refuses a candidate behind a
  voter's committed point — but it needs a **quorum of holders** to stop a
  lagging election. In the #7 shape the holders are a **minority** (2/5), so
  3/5 rubber-stamp the lagging leader through. The gate structurally cannot
  close #7.
- The catch-up needs only **one reachable holder**, not a quorum. So it closes
  exactly the minority-holder shape the gate can't.
- It is a **fetch** keyed on an observation, not a **refusal** — the leader
  stays leader. So it does not re-attempt the §8.6 shape (the removed BUG-4
  step-down, the watermark), which livelocked because a refusal keyed on a
  never-expiring observation starved the cluster.
- Zero disk writes: the fetched entries go to the leader's in-memory log; the
  holder serves reads. (Contrast F2, which persists and — on SD/constrained
  media — spends PE cycles; F2 §5.10.)

## 3. The rule (and the "proceed" decision)

On takeover, let the leader's committed index be `C`. Query all peers; let
`M` be the highest committed point among **reachable** peers (and the leader
itself).

- **If `M > C`:** fetch log entries `[C+1 .. M]` from a reachable peer that
  holds them. First `RaftLogs.rollback()` — discard the leader's own uncommitted
  records beyond `C` (never client-acked; committed data wins). Then append the
  fetched range and advance committed to `M` through the full `commit()` →
  `LogsCommitted` → `notifyCommitted()` sequence, then serve. The append-path
  ISE guard holds by commit monotonicity (committed terms are non-decreasing
  along the log), so no term-axis exception arises; if that invariant were ever
  broken the append fails loudly, not silently. Client writes arriving during
  the window are refused retryable (write-gate, §4).
- **If no reachable peer is above `C` (`M == C`):** serve what the leader has.

Two notes:

1. **A reachable peer is always present.** A just-elected leader was elected
   by a quorum of votes; the voters are reachable. So the query always has at
   least a quorum of respondents — the only open question is whether any of
   them is *higher-committed* than the leader. (This is why the earlier
   "quorum of reachable nodes" condition is not an extra check: it holds by
   construction.)
2. **The `M == C` case is the holders-down shape.** The committed data is on
   peers that are down or dead — the H2 / disk-death case F2 owns. The leader
   **proceeds** (serves what it has), preserving liveness, rather than
   blocking on holders that may never return. This accepts the documented
   #7/H2 residual, not a new safety violation. It is strictly better than
   status quo: it fixes #7 when a holder is reachable and is no worse than
   today when one is not.

**Safety of the fetch.** The fetched entries are at or below the holder's
committed point, hence **committed** — identical across all holders by Raft
log-matching. The leader acquires entries it is already entitled to (committed
before its election); no new entry is created and no term changes.

## 4. Design / integration

- **Hook point:** `RaftNodeImpl#convertToLeader` (the role swap), before the
  leader's first read is served. The catch-up runs once, on the node executor,
  before the read path (`serveReadIndex`) is enabled for this term.
- **Gate the takeover window:** the behavior holds a `catchUpFuture`. Client
  writes arriving during the window are refused retryable (write-gate) — this
  is what keeps the fetch's appends from colliding with freshly appended local
  proposals (a local proposal can carry a term the fetched entry does not
  exceed, which the append guard ISEs on). Reads chain behind the future
  (`thenCompose`), so a read arriving mid-catch-up waits instead of serving
  stale. Each fan-out stage is bounded, so the gate always settles:
  - the **state-query stage** — a liveness probe — by the **gate peer
    deadline** (500 ms per peer; tighter than the 5 s request timeout on
    purpose: a dead peer must not hold the takeover gate hostage for its full
    request timeout — the stall `getLeader`'s EAGER SETTLE removed in the S1
    canary fix, 2026-12-09). A peer that misses it is a non-responder for
    this takeover: the same documented residual as a timed-out peer.
  - the **log-fetch stage** — the holder answering from its log — by the full
    **request timeout** (5 s). Under storm load (snapshot transfers in flight)
    that response can arrive 500 ms–5 s late; bounding it at the state stage's
    pace dropped a live holder in the 2026-12-22 endurance-storm RED (the
    takeover proceeded with a lower point, 23 keys stale) — the #7 band
    re-opened. The two stages carry different risks: the state stage's risk is
    a dead peer holding the gate (tight is right), the fetch stage's risk is a
    slow live holder carrying the committed state (the request-timeout bound is
    right).
  A failed/timed-out catch-up completes the future; reads then proceed with
  the leader's own `C` (documented residual).
- **Wire directions:**
  - **Committed-point query: reuse `StateRequest`/`StateResponse`** — no new
    wire types. `StateResponse` already carries the committed `TermIndex`
    (proto field 6) and the responder path (`getStateResponse`) is a pure read
    in every behavior — no term bump, no vote, no state change — so the §8.6
    standing rule holds by construction. The fan-out + 5 s request-timeout
    correlation already exists (`getClusterNodeStates` shape).
  - **Log-fetch: one new request/response pair** — the only new wire types
    (`WireMessage` variants appended at 25/26; field numbers 1–24 frozen). The
    leader requests `[C+1 .. M]`; the holder serves them from its in-memory log
    (read-only on the holder side) and reports honestly what it served (its
    snapshot boundary + committed point).
  Both are bounded (one query fan-out, one contiguous fetch) and happen once
  per takeover.
- **Compaction edge:** a holder whose snapshot boundary is past `C` cannot serve
  `[C+1 .. M]` from its log. The catch-up advances committed to `M` only when a
  reachable holder covered the full range; otherwise it logs, emits a metric
  line, and proceeds with its own `C` (the documented-residual class).
  Inverse-InstallSnapshot (snapshot-based catch-up) is the proper fix for that
  residual — a follow-up trigger if the endurance gate shows compacted holders
  hitting it.
- **Apply/commit:** the fetched entries are appended to `RaftLogs` and the
  committed index advanced to `M`. Because they are committed entries, the
  bridge applies them to the state machine exactly as a normal commit would —
  so the leader's local committed state (what `serveReadIndex` reads) now
  includes the caught-up data.
- **No disk, no new entry, no term bump.** The only writes are an in-memory
  log append + committed-index advance on the leader, and reads on the holder.

## 5. What it fixes / does not fix

- **Fixes:** defect #7 (stale-read-after-committed-write) in the
  **reachable-holder** shape — the shape `endurance-storm` measured (holders
  up, minority). Read-index then serves the caught-up committed state.
- **Does not fix:** the durability invariant (no-lost-writes on mass restart)
  or the H2 total-loss / disk-death stage — the holders-down shape, where the
  committed data is on down peers. That is **F2's**. This spec's `M == C`
  "proceed" is the accepted residual for that shape.
- **Does not change:** the vote gate, the election, the read-index default, or
  any flag default. It is purely additive on takeover.

## 6. Invariants preserved

- **Strongly-consistent reads** in the reachable-holder shape (served from
  committed state that now includes the caught-up prefix).
- **No acknowledged write lost:** unchanged (adds no new loss path; only
  recovers committed data the leader is already entitled to).
- **Liveness:** preserved — the leader stays leader (no step-down), and the
  `M == C` case proceeds rather than blocks.

## 7. Acceptance

- Unit (object-level, PassThru): a lagging leader elected by a minority of
  wiped nodes, with a reachable higher-committed holder, catches up and serves
  the committed value; with no reachable higher-committed holder, proceeds and
  serves what it has (the documented residual). Plus the collision discriminator:
  the lagging leader holds an uncommitted local record beyond `C` at a term the
  fetched entries do not exceed — truncate-first adoption must still land the
  committed range (the old conflict-replacement claim ISEs there).
- Integration (real wire, 3-node and 5-node): re-run the #7 shape (2/5 holders,
  3/5 wiped) and assert no stale read after a committed write; assert no lost
  writes; assert one leader.
- Gate: the `endurance-storm` battery — the #7 band (25–34 / 4 keys) closes to
  zero in the reachable-holder shape; the `two-kill-storm` H2 residual
  (holders-down) is unchanged (F2's).
- Throughput guard: the takeover catch-up is one query fan-out + one fetch,
  off the hot path (no per-read cost); no regression vs. the read-index
  baseline.

## 8. Rollout (flag-gated, per repo convention)

Default **OFF** initially (a `node.leaderCatchup` flag, mirroring the
read-index flag pattern). Gate: the #7 battery closes and the H2 residual is
unchanged, with no throughput regression. Then flip default ON and record the
closeout. This keeps the protocol change reversible and isolated, consistent
with the AUTO-RECONNECT / READ-INDEX rollout.

Catch-up-ON leaders emit the new fetch frames, which un-upgraded peers cannot
use; **ON requires an upgraded fleet.** Rollout order: upgrade the fleet first
(flag OFF everywhere = zero behavior change), then flip per node. An ON leader
fetching from an un-upgraded holder gets no usable response and degrades to the
proceed path (logged) — degradation, not a torn connection.

## 9. Risks / open questions

- **One new wire pair (fetch)** is the main implementation surface; the query
  reuses the existing state probe. Both must stay side-effect-free on the
  responder (no term bump, no vote, no state change) to avoid re-introducing an
  §8.6-shaped refusal.
- **Concurrent takeover:** the catch-up runs once, on the node executor,
  before the read path is enabled for the term; a mid-catch-up step-down
  (higher term observed) must discard the in-progress fetch and let the new
  leader redo it.
- **Holder serving during the fetch:** the holder is a follower serving reads
  from its own committed state; it is not the source of the catch-up's safety
  (the leader is). No interaction.

## 10. References

- F2 spec §4 (the variant this is), §5.10 (write endurance).
- `ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §10 (#7 mechanism).
- `ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §8.6 (the standing rule).
- `READ-INDEX-SPEC.md` (the read path this gates).
- `JEPSEN.md` §6–7 (read model, defect ledger).

## 11. Recorded decisions (sign-off 2026-12-21)

1. **The query reuses `StateRequest`/`StateResponse`** — no new wire types for
   the committed-point query. The committed point is already on the wire
   (`StateResponse` field 6) and the responder path is a pure read in every
   behavior, so the §8.6 rule holds by construction.
2. **Conflict handling is truncate-first, not conflict-replacement.** The
   original claim (existing `RaftLogs` conflict-replacement handles colliding
   uncommitted entries) is only true for strictly-higher-term collisions; the
   same-or-lower-term case ISEs. Takeover instead does `rollback()` (discard
   uncommitted garbage beyond `C`), then appends the fetched range — correct
   under every term configuration by commit monotonicity, failing loudly if
   that invariant is ever broken.
3. **The takeover window is write-gated and read-gated.** Writes are refused
   retryable until the catch-up settles (kills the racing-proposal collision
   class); reads chain behind a `catchUpFuture` — no new threading, bounded by
   the existing request timeout.
4. **Compaction edge: honest reporting + documented residual.** The fetch
   responder reports its served range; committed advances to `M` only on full
   coverage, else proceed-with-`C` (logged + metric). Inverse-InstallSnapshot
   is the follow-up trigger, not in scope.
5. **Mixed-version: default-OFF flag; ON requires an upgraded fleet.** Fetch
   frames from an ON leader are unusable by old peers → degrade to the proceed
   path, logged.
