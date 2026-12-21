# Leader catch-up on takeover (spec)

**Status:** SPEC — **PROPOSED** (not implemented; pending user sign-off). A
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
  holds them, append to the in-memory log (replacing any conflicting
  uncommitted entries at those indices — committed data wins; the existing
  `RaftLogs` conflict-replacement handles it), advance the committed index to
  `M`, then serve.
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
- **Two new wire directions** (neither exists today — the leader sends,
  followers receive; this adds the reverse):
  - **Committed-point query** — a read-only RPC returning a peer's committed
    `TermIndex`. Side-effect-free on the responder: no term bump, no vote
    burned, no state change. (The committed point is already on the wire in
    `VoteResponse` field 2, `RaftNodeBehaviorFollower:314` — this generalizes
    it to a dedicated, side-effect-free query.)
  - **Log-fetch** — the leader requests log entries `[C+1 .. M]` from a holder;
    the holder serves them from its in-memory log (read-only on the holder
    side).
  Both are bounded (one query fan-out, one contiguous fetch) and happen once
  per takeover.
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
  serves what it has (the documented residual).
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

## 9. Risks / open questions

- **Two new wire directions** (query + fetch) are the main implementation
  surface. They must stay side-effect-free on the responder (no term bump, no
  vote, no state change) to avoid re-introducing an §8.6-shaped refusal.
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
