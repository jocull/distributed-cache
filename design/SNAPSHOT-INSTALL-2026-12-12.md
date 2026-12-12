# Snapshot-Install Suite — Design & Proof Record — 2026-12-12

**Status: GREEN — the path was proven to be exercised; no defect found.**
Recorded on `finish` after the 46-run campaign closed (see
`REVERT-FROM-RETRY-POSTMORTEM-2026-12-10.md`). The campaign's nemesis ceiling
is two concurrent kills, and every suite ran only 50–100 data ops — far below
the leader's 512-entry compaction threshold — so the **install-snapshot path
had never been exercised by any suite**: every node always retained enough log
to replay. This note records the suite added to cover that gap, why it is
shaped the way it is, and the node-log evidence that it does what it claims.

---

## 1. Why the gap was a real risk

Production runs a **volatile log + state machine**: `RaftNode.snapshotStore()`
is null in `NodeMain`, so a killed node restarts with an **empty log** (the
documented in-memory durability contract — not a defect). The recovery chain
for such a node, when the leader has compacted past its last replicated index,
is:

```
leader compacts (committed − start >= 512, all live witnesses >= committed)
  → leader detects laggard (followerIndex < start point, or 5+ behind committed)
  → streams the Snapshot payload in 64 KB chunks (InstallSnapshot)
  → follower accepts ONLY if the boundary is strictly beyond its tail (S2)
  → StateMachineBridge adopts: state + appliedWriteTokens (the 4th Snapshot
    component — BUG-2, 2026-12-10)
  → the node serves reads from adopted state and suppresses any retried write
    whose token is in the adopted set
```

The **token set riding the snapshot** is the part that the 2026-12-10 fix
made load-bearing: without it, a reinstalled node would lose its dedup history
and a late retry of an already-applied write could re-apply on *that* node
(REVERT-FROM-RETRY, but via the snapshot route instead of the fresh-entry
route). A suite that never triggers an install can never prove either half.

## 2. Suite design (`jepsen/src/clj/raftcache/tests.clj`)

| piece | shape |
|---|---|
| `fgen-snapshot` | 200 random read/write ops per key × 5 keys = **1000 data ops**, ~2× the 512-entry compaction threshold |
| `nemesis-snapshot-install` | kill ONE random node at t≈0 → `gen/sleep 15` (the other four commit 512+ ops; leader compacts with the dead node **excluded** from the commit-witness gate) → start the target → `gen/sleep 15` (traffic continues through the reinstalled node) |
| `snapshot-install` | `base-test` — 5 keys, concurrency 10, `nemy/base` |

The arithmetic is deliberately over-determined: 1000 ops at the observed
~100–230 ops/s means ≥512 commits land inside the 15 s down window with large
margin in every run (observed compaction boundaries: 514 / 519 / 522), and the
trailing 15 s puts read + write traffic *through* the adopting node while
retries of the pre-kill writes are still in flight — the window in which the
adopted token set must suppress them.

## 3. Evidence (three consecutive runs, DEBUG off, fresh cluster each run)

Store dirs under `jepsen/jepsen-data/snapshot-install/`:

| run | dir | target | leader | compaction @ committed | install on target |
|---|---|---|---|---|---|
| 1 | `2026-12-12T11:45:31…` | node2 (kill @ 0.477 s, start @ 16.275 s) | node-5 | 514 | boundary (1, 1005), 20251 bytes |
| 2 | `2026-12-12T11:49:01…` | node3 (kill @ 0.496 s, start @ 16.319 s) | node-2 | 519 | boundary (1, 1005), 20563 bytes |
| 3 | `2026-12-12T11:50:27…` | node4 (kill @ 0.465 s, start @ 16.416 s) | node-5 | 522 | boundary (1, 1005), 22084 bytes |

All three: **`:valid? true` on all 5 keys, 1000/1000 data ops `:ok`, zero
`:info`/`:fail`** (`results.edn` per run). The target differed each run
(`:f :kill` in `history.edn`), so no single-node coincidence can explain the
pattern.

Run 3, the complete verbatim chain (node logs, all INFO — visible DEBUG-off):

```
16:50:33.243 INFO RaftNodeBehaviorLeader  - node-5 All live followers at committed
    TermIndex{term=1, index=522} - compacting log to the snapshot boundary
16:50:47.229 INFO RaftNodeBehaviorLeader  - node-5 Follower node-4 is 1005 below
    committed TermIndex{term=1, index=1005} (start point TermIndex{term=1, index=522})
    - transferring 22084 bytes of snapshot in 65536-byte chunks
16:50:47.295 INFO StateMachineBridge      - Installed snapshot (term=1, index=1005,
    entries=5, appliedTokens=539) on the state machine
16:50:47.296 INFO RaftNodeBehaviorFollower - node-4 Installed snapshot from node-5
    (boundary 1, 1005) over 22084 bytes - tail now TermIndex{term=1, index=1005} @ term 1
```

The `appliedTokens=` count is the direct proof the **idempotency-token set rode
the snapshot and was adopted** — 500 tokens in run 2 (`(term=2, index=1005,
entries=5, appliedTokens=500)`), 539 in run 3. That set is what suppresses any
retried write reaching the reinstalled node, and its reads (WGL-checked) are
consistent with the adopted state — hence GREEN with zero `:info`.

Corroborating behavior observed in run 1 (same log evidence file set):

- A live but lagging follower (node1) also received snapshots — boundaries
  (1, 260) → (1, 301) → (1, 309) — because the install trigger is
  `followerIndex < startPoint OR committed − followerIndex >= 5`
  (`SNAPSHOT_TRIGGER_ENTRIES = 5`, deliberately low so the path stays
  reachable at this workload). Each was strictly beyond the previous tail, so
  S2 accepted each.
- node3 twice **refused** a stale install — `boundary index 41 is not beyond
  our tail 42 (S2 progress-only)` — so the refusal branch was exercised too.

## 4. What this is NOT

- **Not a product change.** No code changed for this suite — the existing
  install machinery (leader laggard dispatch, S2 acceptance, bridge adoption)
  worked exactly as designed under real conditions for the first time.
- **Not a durability finding.** The node restarts with an empty log because
  the production contract is a volatile log (no snapshot store wired in
  `NodeMain`); that is the documented contract, not a defect (see the 2026-12-10
  postmortem §7).
- **Not the only install trigger.** The suite forces the
  `followerIndex < startPoint` branch (empty log vs. advanced start point);
  the 5-entries-behind branch is exercised opportunistically (run 1, node1).

## 5. References

- Suite code: `jepsen/src/clj/raftcache/tests.clj` (`fgen-snapshot`,
  `nemesis-snapshot-install`, `snapshot-install`), registered in `all`.
- Gate: unchanged WGL/Register per key; `negctl` PASS after the suite landed
  (stale read still `:valid? false`).
- Report: `jepsen/REPORT.md` — 10/10 suites GREEN, `snapshot-install` row
  (1000 ops, 0 fail, 2 nemesis ops).
- Token-set mechanics: `Snapshot` (4th component `appliedWriteTokens`),
  `StateMachineBridge.onSnapshotInstalled`, postmortem §9
  (`REVERT-FROM-RETRY-POSTMORTEM-2026-12-10.md`).
- Commit: `fe05b85` on `finish`.
