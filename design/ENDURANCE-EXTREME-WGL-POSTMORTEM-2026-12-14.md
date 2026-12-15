# endurance-extreme WGL — Defect Post-Mortem: SNAPSHOT BOUNDARY MISPIN (RED #1) + HOLLOW-NODE STALE READ (RED #2) — 2026-12-14

**Status: FIXED — the Jepsen gate was correct TWICE on this suite (two distinct product bugs,
both fixed: §4 for RED #1 / SNAPSHOT BOUNDARY MISPIN, §8 for RED #2 / HOLLOW-NODE STALE READ).**
Recorded on `finish` after the **first** `endurance-extreme` run (the top of the stress
ladder: 100 keys / 180 ops/s target / 50 restart rotations / 90 min wall), executed
*after* both earlier fixes were closed GREEN — #1 SPURIOUS-COMMIT (`b40692c`,
[ENDURANCE-HOT-WGL-POSTMORTEM-2026-12-13.md](ENDURANCE-HOT-WGL-POSTMORTEM-2026-12-13.md))
and #2 INSTALL-RESPONSE TERM POISONING (`eef361a`,
[ENDURANCE-HOT-WGL2-POSTMORTEM-2026-12-14.md](ENDURANCE-HOT-WGL2-POSTMORTEM-2026-12-14.md)).
The run RED'd on **one** key (69), a **third, distinct defect** in the same
snapshot-install area but at a site neither earlier fix touched: **the boundary the
leader advertises in `InstallSnapshot` was not the coordinates the payload was captured
at** — the payload's own capture coordinates were present on the object and discarded.

**Run analyzed (the RED):**
- `jepsen/jepsen-data/endurance-extreme/2026-12-14T08:04:25.652715269-05:00/` —
  `endurance-extreme`: **100 keys (every key validated), 180 ops/s target, 10 concurrent
  client processes**, 712,498 data ops over 5400.055 s (90 min wall), measured
  **131.94 ops/s**, 248 nemesis ops, at the 320 MB per-node heap ceiling.
- `:linearizability {:valid? false ... :failures [69]}` — **one** non-linearizable key
  (69). `:perf {:valid? true}`.
- Liveness gate: `:fail 0` on both axes (`:read {:ok 356419, :info 9, :fail 0}`;
  `:write {:ok 356059, :info 11, :fail 0}`). Only **20** ops timed out once and were
  retried to `:ok`; zero hard `:fail`. Available throughout; the single consistency
  counterexample came from one reinstalled node.

5-node Docker cluster (`node1`–`node5`, 127.0.0.1:9101–9105), Jepsen 0.3.x, bar = WGL
write-linearizability over the Knossos `Register` model. Nemesis ceiling unchanged:
two concurrent kills (quorum 3/5). `negctl` (unchanged) still hard-rejects the
stale-read shape and passes the valid one — the bar that RED'd is the same bar that
adjudicates the defect class.

---

## 1. The violation (key 69, the committed-write-lost form)

One key, one counterexample — the register rolled *back* past a write the client was
already ack'd for:

**Key 69** — committed `write 613`, then a read returns **269**:

| op                 | proc | index   | ok (s)     | value |
|--------------------|------|--------:|-----------:|-------|
| `write 613` (P7)   | P7   | 511499  | **1549.5** | 613   |
| `read` (P8)        | P8   | 511691  | **1551.2** | **269** |

The write carried idempotency token `3cbd445d-1168-49ae-a14c-473dc54e281c` and
completed as `:ok` — a committed, acknowledged write. The read 1.7 s later (client-clock
times strictly increasing, so in every linearization the read is after the write)
returns the value from *before* it.

The nemesis window around it (jepsen.log, local CDT + run-relative seconds + the
victim node's own log, UTC):

| when (run-rel s / clock)          | event                                                              |
|-----------------------------------|--------------------------------------------------------------------|
| 1533.7 / 08:30:01                 | nemesis `start :node1` — node1 comes up **FRESH at (0,0)**         |
| 1537.1 / 08:30:05                 | `partition [:node1]`                                               |
| 1548.2 / 08:30:16                 | `heal-partition`                                                   |
| 1549.5 / 13:30:17.315 Z           | **`write 613` → `:ok` (committed)**                                 |
| 13:30:18.248 Z (node1 log)        | node1 **installs the leader's snapshot, adopts tail `(43, 255735)`** |
| **1551.2 / 13:30:19.056 Z**       | **`read` → 269 — the violation**                                    |
| 1552.8                            | next write on the key (`516`) → `:ok`                               |
| 1553.8 / 08:30:21                 | nemesis `kill :node3` (next phase)                                  |

Two facts fix the attribution. (1) The read lands ~0.8 s *after* the victim's
snapshot install completed — squarely inside the install window, not in the partition
(the partition healed 1.3 s before the write, and the cluster was fully healed at the
read). (2) node1 was the only node that rebuilt its state in that window: it started
FRESH at `(0,0)`, so the leader's log (already compacted well past `(0,0)`) made
`InstallSnapshot` its *only* catch-up path. The stale value 269 could only come from a
node whose state machine never applied `613` — the node whose state was just replaced
by the mislabeled payload.

## 2. How this differs from #1 and #2

All three live in the snapshot/commit area, so the boundary is stated explicitly to
keep the next triage fast:

- **#1 (SPURIOUS-COMMIT, `b40692c`):** the commit quorum was projected from each
  witness's *self-reported* tail; a divergent tail sorted into the quorum and the
  leader committed an entry the quorum never truly held. Fixed by the
  **verified match index**. Intact and in force in this run (no spurious-commit
  signature: the violating write's own ack was legitimate).
- **#2 (INSTALL-RESPONSE TERM POISONING, `eef361a`):** the follower *genuinely
  installed* but then wedged behind in a self-perpetuating append-rejection loop —
  **consistency + heavy churn** (890 retry-then-`:ok` ops). Fixed in the
  install-completion reply and the leader's tail adoption.
- **#3 (this, SNAPSHOT BOUNDARY MISPIN):** the follower genuinely installs and
  **genuinely catches up** — no wedge, no rejection loop, only 20 retry-then-`:ok`
  ops in the whole run. The defect is what the install *delivered*: the leader
  advertised a boundary **the payload does not cover**, so the follower's bookkeeping
  is honest and its state is missing a committed write. The signature is
  **clean consistency + minimal churn** — the quietest RED of the three.

#3 is *not* a regression of #1 or #2: both fixes are intact in HEAD and remain in
force (the full 608-test suite is GREEN with all three fixes present, §5). #3 sits at
a site neither earlier fix touched — the leader's choice of the `InstallSnapshot`
boundary (and its compaction twin).

## 3. Mechanism (root cause)

One invariant was violated at **both** boundary sites in `RaftNodeBehaviorLeader`:

> **A boundary is the coordinates where the payload was captured — never a guess.**

The payload is a true image of the state machine *only* through the `(term, index)` it
was captured at. The pre-fix leader captured the payload, then pinned the wire boundary
to the **committed point** — discarding the payload's own coordinates:

**Site 1 — the laggard branch (install transfer start), pre-fix:**

```java
final Object payload = snapshotSupplier.get();          // capture NOW: a true image only through its own (term, index)
if (payload == null) { /* appends fallback */ } else {
    transfer = new SnapshotTransfer(
            serializeSnapshotPayload(payload),
            committedTermIndex.getIndex(),              // BOUNDARY = COMMITTED AT TRANSFER START —
            committedTermIndex.getTerm());              // NOT the coordinates the payload was captured at
```

The capture coordinates were *available* — the state machine's `getSnapshot()`
returned `new Snapshot(appliedTerm, appliedIndex, state, tokens)`; the record even
documented that "the boundary (term, index) here is exactly what `InstallSnapshot`
carries (Raft §7: `lastIncludedIndex`/`lastIncludedTerm`)". The leader simply treated
the payload as a bare `Object` and never looked.

**Why a gap window exists in production:** the state machine applies entries
*asynchronously after* they commit (leader: on the commit path's apply bus; follower:
on commit-ack). So at any instant **applied ≤ committed**, and the payload captured at
that instant covers state only through **applied**. In the window where
`applied < committed`, committed-but-not-yet-applied entries sit in the gap
`(applied, committed]` — in the log, not yet in the state.

**Site 2 — the compaction site, pre-fix** (the same disease, the other direction):

```java
final Object snapshotPayload = self.snapshotSupplier().get();   // captured at applied
if (snapshotPayload != null) {
    final TermIndex boundary = self.logs.getCommittedTermIndex(); // compacted TO COMMITTED
    ... save(boundary, payload); logs.compact(boundary, payload);
```

(Compacting the leader's *own* log is legal for the leader only because its apply bus
drains inside the commit path, so at the compaction moment applied == committed and
the payload genuinely covers the boundary. The gate in §4 makes that proof *visible*
instead of load-bearing.)

### The consequence (the stranding)

The follower's install-completion path (post-#2 shape — unchanged, and *correct*) does
exactly what the leader advertised:

```java
self.logs.compact(boundary, payload);     // boundary = the ADVERTISED one (committed C)
// state ← payload (a true image only through A); applied position ← C
```

Every entry in the gap `(A, C]` is now:

- **not in the payload** — the capture happened at `A`;
- **not in the log** — compacted to `C`;
- **not re-applicable** — the replay guard skips indices at or below the applied
  position, which is `C`.

**Permanently lost from the follower, including the writes they carried.** The node is
"caught up" by every bookkeeping metric — its tail is at `C`, the leader's stored view
agrees, the verified match index is honest — yet it serves reads from state that is
missing committed writes. No rejection loop, no churn: the wedge of #2 was a *liveness*
pathology of the install handshake; #3 is a *correctness* hole in the payload's label.

### Why it fired in this run (the sequence)

1. Rotation: `kill :node1` → 75 s hold → **`start :node1` at 08:30:01** — node1 comes
   up FRESH at `(0,0)`, far below the leader's start point (the leader's 512-entry
   compaction trigger had long since trimmed the log).
2. `InstallSnapshot` is node1's only catch-up path — but the `[:node1]` partition
   (08:30:05–08:30:16) holds it off the leader.
3. Heal at 08:30:16; **`write 613` commits at 13:30:17.315 Z** (client `:ok`).
4. The transfer to node1 starts immediately after the heal — committed `C` already
   includes `613`'s index, while the leader's state machine has not *applied* it yet
   (the async lag). The payload is captured at `A < idx(613) ≤ C`; the pre-fix leader
   advertises the boundary as `C`.
5. **13:30:18.248 Z — node1 installs: log starts at `C`, state = the data as of `A`
   (missing `613`), applied = `C`. `613` is gone from node1, forever.** (node1 log:
   FRESH `((0,0))` → adopted `(43, 255735)`.)
6. **13:30:19.056 Z — `read` (P8) is served from node1 → 269.** Key 69 WGL.

> **Why one key, one violation, and only in a 90-minute run:** the gap window is the
> leader's *apply lag* at the instant a transfer starts — normally a few entries of
> application, a sub-second sliver. The run needed (a) a FRESH victim (so an install
> was mandatory — 50 forced restarts supplied plenty), (b) a transfer start *inside*
> the apply-lag window, and (c) a read on that key, served by the victim, before the
> next write to it repaired the visible state. 50 restarts × one ~1 s window each is
> why this is an *endurance* defect: the short suites (and even `endurance-hot`'s
> two runs) were sampling the same code path without landing in the sliver.
> The `endurance-extreme` surface (100 keys, 180 ops/s target) widened both the
> lag window (more apply work per entry under load) and the odds that a read hits
> the stale node inside it.

## 4. The fix (the invariant enforced at both boundary sites, plus the state the coordinates live in)

One new type, two gated sites, one relocation of state:

**(a) `CoordinatedSnapshot` — the marker that makes "this payload knows its capture
coordinates" a type, not an assumption** (new, `lib.raft`):

```java
public interface CoordinatedSnapshot {
    long term();    // term of the last applied entry at capture time (0 if none)
    long index();   // index of that entry (0 if none -- log indices start at 1)
}
```

`Snapshot` already carried exactly those coordinates; it now implements the interface
(the record is otherwise unchanged). A payload that does *not* implement it cannot be
pinned safely, so the leader treats it like a declined capture (§4a/§4b fallbacks) —
**a guessed boundary is exactly how entries get stranded, so no boundary is ever
guessed**.

**(b) Site 1 — the laggard branch pins the transfer to the capture coordinates**
(`RaftNodeBehaviorLeader`, install transfer start):

```java
final Object payload = snapshotSupplier.get();
if (payload instanceof CoordinatedSnapshot coordinated && coordinated.index() > 0) {
    final long boundaryIndex = coordinated.index();        // the payload's OWN coordinates
    final int boundaryTerm = (int) coordinated.term();
    transfer = new SnapshotTransfer(serializeSnapshotPayload(payload), boundaryIndex, boundaryTerm);
    ...
} else {
    // null / empty (index 0) / coordinate-free: the only boundary available would be a
    // guess -> warn + fall back to appends (the pre-fix null path, now for all unusable captures)
}
```

Installing at `A` (≤ committed) is the *correct* Raft §7 shape: the payload is a true
image through `A`, and the follower replays exactly the gap `(A, …]` from the log
behind it. Both follower shapes converge: a node behind `A` installs and re-applies
the gap (idempotent — the applied-write tokens ride the snapshot); a node at or past
`A` refuses the no-progress install (S2) and resumes appends from its own tail.

**(c) Site 2 — the compaction site compacts to committed only when the payload proves
it covers committed** (`RaftNodeBehaviorLeader`, compaction):

```java
final Object snapshotPayload = self.snapshotSupplier().get();
if (snapshotPayload instanceof CoordinatedSnapshot coordinated
        && coordinated.index() > 0
        && coordinated.index() >= self.logs.getCommittedTermIndex().getIndex()) {
    final TermIndex boundary = self.logs.getCommittedTermIndex();
    ... save(boundary, payload); logs.compact(boundary, payload);   // as before -- now PROVEN safe
} else {
    // null / coordinate-free / capture BEHIND committed (the payload lacks the state of
    // the gap) -> warn + SKIP, log INTACT; the gate re-evaluates on every commit path
}
```

Since applied ≤ committed always holds (Raft: only committed entries are applied), the
gate passes exactly when the capture IS the committed point — the payload is a true
image through the boundary, so trimming to it discards only entries whose effects the
payload reflects. A capture *behind* committed has no safe boundary (`RaftLogs.compact`
refuses to trim past committed, and trimming to the capture would strand the gap the
same way) — so it skips, and the log stays intact. The fail-closed contracts of the
existing compaction tests are **preserved verbatim**: a throwing supplier or a failing
store still propagates and the log is never trimmed — the three
`compactionWith*` tests (38/38 suite) pass unchanged against the new gate.

**(d) The coordinates live in the STATE, not the ephemeral adapter**
(`PartitionMap` gains them; `StateMachineBridge` delegates).

Writing (b)+(c) first and testing exposed this: **S2 and S6 RED'd** (2/2, consistent)
because `StressCluster.restart()` rebuilds the survivor's facade with a **fresh
`StateMachineBridge` at `(0,0)` over the full, live `PartitionMap`** — and the
coordinates/token set were bridge fields. The (b) gate then *correctly* rejected the
rebuilt bridge's `(0,0)` capture (it does not cover the data!), fell back to appends —
and the leader had already compacted, so the fresh node was stuck forever. The gate
worked; the coordinates were in the wrong object. They moved to the state:

- `PartitionMap` owns `appliedPosition` (forward-only: `advanceAppliedPosition` strict,
  `setAppliedPosition` equal-or-below) and the unbounded `appliedWriteTokens` set,
  with synchronized accessors, and the atomic full capture:

  ```java
  public synchronized Snapshot captureState() {
      Map<String, DataVersion> state = new LinkedHashMap<>();
      synchronized (keyMap) { state.putAll(keyMap.capture()); }
      return new Snapshot(appliedPosition.getTerm(), appliedPosition.getIndex(), state, appliedWriteTokens);
  }
  ```

  — data, position, and tokens captured under one lock, one consistent coordinate.
- `StateMachineBridge` delegates every position/token accessor to the map
  (`getSnapshot()` → `partitionMap.captureState()`); its public API is unchanged, and
  the bridge can now die (facade rebuild, restart) without losing the coordinates —
  the data and its applied position survive together in the reused map, which is
  exactly the production shape (`NodeMain` starts fresh for both; the
  data-without-coordinates shape is the harness rebuild, and it is now coherent).

**(e) Torn-capture safety — the boundary is always the LAST thing changed**
(`StateMachineBridge.applyLog` / `adopt`).

A snapshot capture runs on the wire thread, concurrent with the state machine's
apply/adopt on the mailbox thread. The pre-fix `adopt()` (and my first refactor of
it) set the position *first*; the pre-fix `applyLog()` added the token *before* the
data. Either order lets a concurrent capture observe a torn state in the unsafe
direction:

- **new boundary without the new data** (`adopt` position-first): a payload whose
  boundary claims state the data does not hold — BUG-3's exact stranding, in a
  narrower window;
- **the token without the data** (`applyLog` token-first): a payload that suppresses
  (by token) an entry the payload's data never contained — the adopting node's
  replay guard skips re-applying it, and the state it carried is lost.

The fix is the ordering invariant: **data, then tokens, then the position — the
boundary is the last thing changed, so a torn capture can only see a boundary
*behind* the data (a redundant, idempotent re-apply at worst), never ahead of it**:

```java
partitionMap.restore(snapshot.entries());                               // 1. data in place
partitionMap.replaceAppliedWriteTokens(snapshot.appliedWriteTokens());  // 2. tokens
partitionMap.setAppliedPosition(...);                                   // 3. boundary LAST
```

```java
partitionMap.setData(input);                                            // 1. data in place
if (token != null) partitionMap.addAppliedWriteToken(token);            // 2. token records it
```

(`captureState()` takes the map's monitor once, so the capture is atomic *within*
the map; the invariant governs the caller-side mutation sequences it races.)

### Why this is sound (and not a weakening)

- **Every advertised boundary is a coordinate the payload itself carries.** The
  follower saves and compacts to exactly the point the payload is a true image
  through; the gap ahead of it is replayed from the log, idempotently (tokens ride
  the snapshot). No entries can be stranded: for an entry to be lost it would have to
  be (i) not in the payload — i.e. past the capture — and (ii) trimmed by the
  follower's compact — i.e. at or before the boundary. With boundary = capture
  coordinate, (i) and (ii) are disjoint.
- **The compaction gate is strictly more conservative than the pre-fix behavior**
  (compact-to-committed with a non-null payload): it compacts exactly when the
  pre-fix code *was* safe, and skips when the pre-fix code was only accidentally
  safe (the leader's synchronous apply). It can only *remove* unsafe compactions,
  never add them; the log is never trimmed in the skip path.
- **Fail-closed is preserved, not relaxed:** throwing supplier → propagation (install
  path: caught and fell back to appends, as before — the *transfer* must not kill the
  tick; compaction path: propagates, log intact). Failing store → propagates, log
  intact. Null / coordinate-free / behind-committed → warn + safe fallback.
- **Nothing about the gate, the checker, or the nemesis was touched.** The
  `negctl` negative control still hard-rejects the stale-read shape and passes the
  valid one — the bar is intact; only the product's boundary choice changed.

## 5. Regression tests and verification

Three RED→GREEN tests pin the fix (all in `raftcache-server`):

- **Leader install** (`RaftNodeBehaviorLeaderInstallSnapshotTest`):
  - `captureBehindCommit_boundaryIsTheCaptureCoordinates_notTheCommitPoint` — the
    RED shape in miniature: the state machine's applied position is at index **4**
    while committed is **6**; the transfer must carry the capture boundary **4**, not
    the committed 6. RED before (b): `expected: <4> but was: <6>`; GREEN after.
  - `payloadWithoutCaptureCoordinates_fallsBackToAppends_neverGuessesABoundary` —
    a coordinate-free payload (a plain `Serializable`) must be treated like a
    declined capture: **no transfer is fabricated**, the laggard resumes the real
    appends path. RED before (b): `expected: <true> but was: <false>` (a transfer
    WAS fabricated, pinned to committed); GREEN after.
- **State relocation** (`StateMachineBridgeTest`):
  - `facadeRebuild_secondBridgeOverTheSameMap_keepsPositionTokensAndSuppression` —
    the S2/S6 shape in miniature: a bridge applies entries (position + tokens), then a
    **second bridge over the same map** (the facade rebuild) must see the applied
    position at the true index, the token set intact, and its replay guard still
    suppressing the already-applied entries. RED with the coordinates bridge-owned:
    `expected: <2> but was: <0>`; GREEN with the coordinates map-owned.

Verification:

- **`RaftNodeBehaviorLeaderInstallSnapshotTest` 38/38 GREEN** — including the three
  fail-closed compaction tests (`compactionWithThrowingSnapshotSupplier_*`,
  `compactionWithFailingSnapshotStore_*`, and the boundary pinning
  `allFollowersAtCommittedPoint_snapshotIsPersistedBeforeCompact`): the new gate
  changes nothing where the old code was safe, and adds the skip path where it was
  only accidentally safe.
- **`MembershipStage4Test` GREEN** — its capture is pinned to the commit point, so
  the gate passes and the behavior is identical to the pre-fix path.
- **Stress scenarios S2 + S6 GREEN (2/2)** — the two restart-convergence shapes that
  RED'd against (b)+(c) alone now converge: the S2 log shows the working install —
  `transferring 297067 bytes of snapshot ... (boundary (1, 19255))` →
  `Installed snapshot (term=1, index=19255, entries=2714)` →
  `S2 VERIFIED — 4096 keys sound on all 3 live nodes`.
- **Full `raftcache-server` suite: 608 tests (605 base + 3 new), 0 failures / 0
  errors, BUILD SUCCESS.**
- **`negctl` negative control: PASS** post-fix — the bar still hard-rejects the
  stale-read shape (flags key 1) and accepts the valid one.
- **`endurance-extreme` re-run #1 (fresh cluster, post-#5 image):** started
  2026-12-14T16:21 local, 90 min wall. **RED** — but with a *different* signature than
  RED #1: **17 stale-read keys, zero `:fail`, zero liveness churn**, one key serving a
  value *older than the committed burst*. The untouched gate proved this was **not** #5
  recurring but a **new, distinct defect** — §8 (HOLLOW-NODE STALE READ / COMMITTED-INDEX VOTE RULE).
  Evidence: `jepsen/jepsen-data/endurance-extreme/2026-12-14T16:21:27.970013929-05:00/`.
- **`endurance-extreme` re-run #2 (fresh cluster, post-#5 **and** #6 image):** the closeout
  gate for both defects — started 2026-12-14T21:24 UTC, 90 min wall; result recorded here at
  closeout.

This satisfies the closeout rule: on RED, fix the **product** and add regression
tests; do **not** weaken the nemesis, the gate, or the checker.

## 6. What this is NOT (to keep the next triage fast)

- **Not a recurrence of #1 or #2.** The verified-match-index and
  tail-adoption fixes are intact and in force; #3 is on the *boundary* the leader
  advertises, a site neither touched. The post-#2 install handshake worked exactly as
  designed here — it faithfully installed what the leader labeled.
- **Not a liveness bug in the hard-`:fail` sense.** `:fail` is 0 on both axes; 20
  retry-then-`:ok` ops total. The cluster stayed available throughout; the single
  counterexample is a pure-consistency wound from one mislabeled install.
- **Not a partition artifact, not an election bug, not a checker false-positive.**
  The partition had healed before the violating write; the read was served by the
  reinstalled victim's stale state; the counterexample is reproducible from
  one-client-clock times + return values; `negctl` still adjudicates the class.
- **Not a `RaftLogs` defect.** `compact` refused the illegal boundaries (below start,
  past committed) exactly as specified; the defect was handing it a boundary the
  payload did not cover while the log still had room to make the mistake.

## 7. Follow-up

- **Closeout gate:** the `endurance-extreme` re-run GREEN (zero WGL, `:fail` 0) on a
  fresh cluster with the post-#5 **and** #6 image — see §5 and §8. Then
  `python3 jepsen/report_gen.py` to regenerate `jepsen/REPORT.md` with the GREEN row.
  **Outcome (2026-12-15T00:16 run, the ground-truth re-run): RED — but 17 → 3 failing
  keys (82% reduction), the vote rule measurably effective yet not closing the defect.**
  Full record + residual-mechanism analysis + G8 escalation: **§9**.
- **Docs:** keep the achieved-throughput note honest — `endurance-extreme` targeted
  180 ops/s and **measured 131.94 ops/s on this host** in the RED run (host
  load-dependent; not a product regression axis).
- **Higher-stress runs:** with the top of the current ladder closed GREEN, the
  planned next step is the higher-stress campaign per the objective (longer / higher
  rate / broader surface than `endurance-extreme`), same closeout discipline:
  RED → product fix + RED→GREEN regression tests → `negctl` → re-run GREEN →
  postmortem → commit + push.
- **Latent-shape note (no action required):** a state machine whose capture lags
  committed by *many* entries (a slow apply bus) would widen the §3 gap window; the
  fix is unaffected (boundary = capture coordinates is correct at any lag), but such
  a shape would make *install + gap replay* the dominant convergence path — worth
  keeping in mind if a future variant ever makes apply deliberately async-batched.

---

## 8. Second RED — HOLLOW-NODE STALE READ (the behind-node leader) / COMMITTED-INDEX VOTE RULE

The post-#5 `endurance-extreme` re-run #1 (fresh cluster, 2026-12-14T16:21 UTC) **RED'd
again** — but with a signature *different* from RED #1: **17 stale-read keys, zero `:fail`,
zero liveness churn**, and (the decisive fact) a value *OLDER than the committed burst*.
The untouched gate adjudicated it as a **new, distinct defect**, not a recurrence of #5:

**Run analyzed (RED #2):**
- `jepsen/jepsen-data/endurance-extreme/2026-12-14T16:21:27.970013929-05:00/` —
  **100 keys, 180 ops/s target, 10 concurrent clients**, ~4210 s of the 5400 s window,
  measured **109.66 ops/s**, at the 320 MB per-node heap ceiling.
- `:linearizability {:valid? false ... :failures [17 keys]}` — **17** non-linearizable
  keys (every one a *stale read* — a read returning a value older than a prior committed
  write). `:perf {:valid? true}`.
- Liveness gate: **zero `:fail`** on both axes, zero liveness churn. Available throughout;
  the wounds are pure consistency, all on the read path.
- **Key-3 history (the sharpest counterexample):** `write 602` → `:ok` @4152.1 s;
  `write 624` → `:ok` @4200.3 s (the burst); then a **`read` @4211.06 s returned 545** —
  *older than 602*, i.e. older than the value that was already committed **before** the
  burst. 0 flush/delete ops in the whole run (so the only legal read result was ≥ 624).

### 8.1 The violation shape (why #5's fix did not cover this)

#5 was a *boundary-labelling* hole: the install delivered a payload that did not cover its
advertised boundary, so the installing node's state was missing committed writes — a
**correctness hole in the payload's label**, on the *install* path. RED #2 is different:
the serving node's log and state were *internally self-consistent* (its committed point
equalled its applied point; a self-consistency check `appliedIndex >= own committedIndex`
PASSES), yet it was **behind the *cluster's* committed point** — it simply never received
the burst. This is a **leadership/read-servability** defect, not an install defect: a
*hollow* node won a quorum and led from pre-commit state.

### 8.2 Root cause (proven from the violating second, 22:31:38.8–39.0 Z)

1. **Simultaneous split-brain.** In the violating sub-second there were **3/5 leaders at
   once** (node-3 t2108, node-5 t2109/t2111, node-4 t2099→t2112). The nemesis was mid-storm
   (`kill :node2`→`start`, `kill :node1`→`start`, `kill :node3`→`start` all within ~2 s).
2. **The serving leader was a "hollow" node.** node-4 led with a **HIGH log tail** (a
   snapshot boundary, `(2080, 523003)`) but a committed point **far below** the
   cluster's: `committed = (2051, 518676)`, `log head = (2080, 523003)`. Its log head
   sat *above* its committed point — the boundary/data decoupling #5's invariant governs,
   but here the node was the *recipient* of the gap, not the sender. Its state machine
   held **pre-burst data** (it served 545).
3. **How a hollow node wins.** Raft §5.4.2's up-to-date rule is evaluated on **LOG TAIL**
   (`RaftNodeBehaviorFollower.onVoteRequest` L261: `grantVote = candidateTail.compareTo(ownTail) >= 0`).
   `docker start` is a **FRESH** node (in-memory design → empty log, `(0,0)`), so a fresh
   node's empty tail compares as *less up-to-date than any non-empty candidate* and
   **rubber-stamps its vote to any candidate**. The hollow node (node-4) assembled a
   quorum from **itself + fresh/restarted peers** and won (t2099→t2112), then served
   reads from pre-commit state. A *tail* comparison cannot see through a high-tail /
   low-committed node; a *committed-point* comparison can.

### 8.3 The fix (committed-index vote rule, enforced at the vote gate)

A tail check is structurally blind to this; the fix keys off the **committed point the
candidate actually reports**, compared by the **voter against its own committed point** —
at the **vote gate**, the decision point where the cluster chooses who leads. (The first
implementation tried a different shape — a two-gate "LEADER-COMPLETENESS" mechanism on a
monotonic observed-committed watermark. It was correct on paper but **livelocked the
cluster in a live 5-node test**; it was removed. §8.6 keeps the record.)

**Candidate side** (`RaftNodeBehaviorCandidate`, `VoteRequest`, `wire.proto`): the vote
request now **additionally** carries the candidate's **own committed point**
(`committed_term_index = 4`, an OPTIONAL wire field — proto3 message-type presence). The
§5.4.1/§5.4.2 tail report is unchanged; this is additive. A frame from an older build that
reports no committed point decodes to `null` (never a phantom `(0,0)`) — the voter's
compatibility clause is keyed on exactly that distinction.

**Voter side** (`RaftNodeBehaviorFollower.onVoteRequest`): the vote is granted iff BOTH
clauses pass:

1. **Tail clause (the baseline, unchanged):** the candidate's last log entry is at least
   as up-to-date as the voter's own (§5.4.2).
2. **Committed clause (new):** the candidate's committed **INDEX** is at least the
   voter's committed index. Committed log entries are immutable, so the committed index
   alone orders committed data — a higher index is strictly more committed data, and the
   term axis adds nothing (a fresh node at `(0,0)` must not read a voter at `(1,0)` as
   ahead of it, and a high-term/low-index point holds *less* committed data and must not
   displace a low-term/high-index one).

Consequences that stay correct:

- **A voter holding no committed data (index 0) cannot be refused** by this clause — a
  fresh/restarted peer still rubber-stamps a non-empty candidate, which is how it
  re-joins and how any election can start (the behavior the defect exploited, deliberately
  kept; the clause only bites when the voter HOLDS committed data the candidate lacks).
- **A denial does not burn the vote:** a denial leaves `votedForNodeId` unset, so a more
  up-to-date candidate arriving later in the same term is still granted (the §5.4.1
  one-vote-per-term semantics are preserved).
- **Legacy compatibility:** a committed-absent (legacy) frame is judged on the tail clause
  alone. Rolling upgrade must not strand old candidates behind new voters.

### 8.4 Why this is sound (and not a weakening)

- **A strictly stricter grant rule is safe by construction.** The committed clause can
  only *remove* grants the tail clause allowed — every quorum a candidate can assemble
  under this rule is a *subset* of one it could assemble under the tail-only rule, so any
  leader this rule elects is one the old rule would have elected too: the rule can only
  prevent hollow wins, never manufacture a new kind of leader. A candidate that is
  genuinely committed-ahead (committed index at or beyond every data-holder's) is granted
  by every data-holder and still wins.
- **At most a liveness cost, and that cost is bounded to the hollow node itself.** The
  only new refusal is a candidate *behind* a voter's committed data — exactly the hollow
  node. A voter holding no committed data cannot refuse on this clause, so elections
  among fresh/restarted peers (the re-join path) are untouched.
- **At-par is granted, not refused.** Holding the same committed set `{1..index}` means
  the candidate is NOT behind; refusing at par would strand elections in a cluster whose
  nodes all sit on the same committed point. The clause is
  `candidate.committedIndex >= voter.committedIndex` — the discriminator test pins it.
- **Partition semantics are unchanged.** A node can only be refused by a voter it can
  reach; in a minority partition the rule degrades to the old behavior (a stale leader on
  the minority side is standard Raft partition semantics). The clause can only make a
  hollow win *harder*, never easier.
- **Nothing about the nemesis, the gate, or the checker was touched.** Only the
  candidate's report and the voter's grant rule changed. `negctl` (untouched) still
  hard-rejects the stale-read shape — the bar is intact.
- **Orthogonal to #5.** #5 fixes what the leader *advertises* on install; #8 fixes who
  may *win the election* when any data-holder can see the request. Both are required: a
  node could pass #5's boundary invariant and still be hollow.

**Residual exposure (honest note).** The rule blocks a hollow node whenever a
**data-holder can see its vote request**. In a pure-churn window — every data-holder
mid-re-acquisition (fresh logs, committed 0) while the hollow node still holds its high
tail — the rule cannot prevent a behind-win; under the in-memory contract such a node
re-acquires from its peers, so the exposure window is brief. If the closeout re-run shows
this residual firing, the next lever is **durability of applied state across restarts
(G8)** — the ceiling of the in-memory contract, not a vote-rule bug.

### 8.5 Regression tests (6 pins, `raftcache-server`)

`RaftNodeBehaviorCommittedVoteRuleTest` (the four gate tests of the removed mechanism went
away with it; this suite pins the vote-gate rule that replaces them):

- **THE DISCRIMINATOR (the exact defect #6 shape):**
  `voter_deniesHollowCandidate_aheadOnTail_behindOnCommitted_denialDoesNotBurnVote` — a
  hollow candidate (tail `(1,100)` *ahead* of the voter's `(1,5)`, committed `(1,3)`
  *behind* the voter's `(1,5)`) is **denied even though the tail clause passes** — the very
  grant the pre-fix tail-only rule gave (RED pre-fix: granted). And the denial does not
  burn the vote: a legitimate same-term candidate (tail `(1,6)`, committed `(1,5)` at par)
  is still granted. GREEN post-fix.
- **No over-refusal at par:**
  `voter_grantsCandidate_atParOnCommitted_andAheadOnTail` — holding the same committed set
  `{1..5}` is NOT behind; the grant must hold (election liveness at the same committed
  point).
- **Legacy compatibility clause:**
  `voter_grantsLegacyCandidate_committedPointAbsent_tailClauseAlone` — a three-argument
  (legacy) frame whose committed point is ABSENT is judged on the tail clause alone.
- **Election liveness:**
  `freshVoter_grantsCandidate_withCommittedData` — a fresh voter (empty log, committed
  `(0,0)`) still rubber-stamps a non-empty candidate; the committed clause cannot deny a
  voter that holds no committed data.
- **The clauses are ANDed, not ORed:**
  `tailClause_stillDenies_candidateAheadOnCommitted_behindOnTail` — the §5.4.2 tail clause
  still denies a behind-tail candidate even when the committed clause is at par.
- **Candidate side:**
  `candidate_reportsOwnCommittedPoint_inVoteRequest` — the request the candidate sends
  carries its OWN committed point (the datum the voters' clause compares against).

Verification: full `raftcache-server` suite **618/618 GREEN**; full reactor `mvn test`
**679/679 GREEN (BUILD SUCCESS)**; `negctl` **PASS**; image rebuilt via
`./bin/docker-image.sh`. The closeout gate is the post-#5-and-#6 `endurance-extreme`
re-run on a fresh cluster — see §7.

### 8.6 Rejected first implementation (LEADER-COMPLETENESS two gates) — the record

The first implementation fixed the same hole with a **two-gate "LEADER-COMPLETENESS"
mechanism**: a per-node monotonic **observed-committed watermark** (raised from the
leader's `leaderCommit` in `AppendEntries`, the committed tail each voter reports in a
`VoteResponse`, and the node's own commits as a floor), plus (a) a **leader read-refusal
gate** (own committed index below the watermark → refuse the read with retryable
`NOT_LEADER`) and (b) a **post-majority step-down gate** (a candidate that reached a vote
majority but sits below the watermark refuses to lead and steps down). It was correct on
paper — fail-safe, index-ordered, and its four unit tests went RED→GREEN — but it
**livelocked the cluster in a live 5-node test**: the observe signals are a stream that
never quiets down, so a node that has *ever* observed a higher committed point spends its
entire remaining life refusing reads/leadership whenever its own committed point is below
that watermark — including while it is legitimately catching up, and after the cluster has
settled. A "once behind, always refuse" watermark is a liveness bomb; the refusal was
state, so it could not un-happen.

It was removed (the mechanism, its observe sites, and its four gate tests) in favor of the
vote-gate rule in §8.3, which encodes the same safety property — *a voter that holds
committed data refuses a candidate that is behind it* — at the decision point where the
cluster actually chooses a leader, with **no persistent state and no post-hoc refusal**.
Do not re-attempt the watermark shape without a mechanism for the observation to expire.

---

## 9. Closeout re-run (ground truth, 2026-12-15T00:16) — RED, 17 → 3, same shape, sharper mechanism → G8

The post-#5-AND-#6 image (vote rule shipped, two-gate mechanism removed) was re-run on a
fresh cluster. It is the **ground-truth adjudication** of the §8 fix.

**Run:** `jepsen/jepsen-data/endurance-extreme/2026-12-15T00:16:15.659737943-05:00/`
- `:linearizability {:valid? false ... :failures [83 84 98]}` — **3** non-linearizable
  keys (every one a *stale read* — a read returning a value older than a prior committed
  write). `:perf {:valid? true}`.
- Liveness: **zero `:fail`** on both axes. 629,355 data completions — read 315,048 `:ok` /
  0 `:fail`, write 314,307 `:ok` / 0 `:fail`. Available throughout; the wounds are pure
  consistency, all on the read path. Duration 5,404.8 s (full 5,400 s window).
- **Quantification vs RED #2 (17 keys): 17 → 3 = an 82% reduction in failing keys.**
  The committed-index vote rule is *measurably effective* — it removed 14 of the 17
  wounds — but it did **not** close the defect. Per the objective, RED → quantify +
  escalate. This section is that record.

### 9.1 The three wounds (one shape, not three bugs)

All three are the identical shape: a **committed write at a LOWER log index** (with an
idempotency token), followed by a **stale read at a HIGHER index** that returns a value
*older than* that committed write. The write was committed before the read was served, yet
the serving node did not reflect it.

| key | committed write (idx, token) | stale read (idx) | checker |
|-----|------------------------------|------------------|---------|
| 83  | 742 @ 818666 `bd98d607…`     | 166 @ 818839     | `742≠166` |
| 84  | 538 @ 818668 `7fef565e…`     | 316 @ 818848     | `538≠316` |
| 98  | 335 @ 818672 `e94a4e89…`     | 181 @ 818872     | `335≠181` |

The reads are at indices *above* the writes (818839 > 818666, etc.), so the writes were
committed and should have been applied before the reads were served. The serving node
returned pre-write values for all three — a state machine that was **missing committed
write data** at read time.

### 9.2 What it is NOT (refuting the "frozen apply" hypothesis)

The §8 framing (and the RED #2 read of it) implied a *behind/frozen* state machine — a
hollow node whose apply had stalled far below its log tail. **Run 4 disproves that.**
Snapshot-install lines in the wound window show `appliedTokens` tracking healthily right
behind the log index — a consistent ~2:1 ratio:

```
06:01:18 node-5  Installed snapshot (term=297, index=409358, appliedTokens=204221)
06:01:19 node-5  Installed snapshot (term=297, index=409445, appliedTokens=204266)
06:01:32 node-5  Installed snapshot (term=300, index=411533, appliedTokens=205296)
06:01:33 node-5  Installed snapshot (term=300, index=411830, appliedTokens=205424)
```

Apply was *not* stalled; the map was applying. So the residual is **not** an
apply-liveness freeze. It is a **token/data consistency divergence**: the serving node
held the write's **idempotency token** in its applied-token set (so
`StateMachineBridge.applyLog` took the "idempotent no-op" branch and *skipped the
mutation*, lines 147–155) but did **not** hold the write's **data** — so
`getData(key)` returned the stale value, and the read entry (which pins
`getData(key)` at apply time, line 197) served it. Token present, data absent: the
apply path's own single-node invariant (BUG-3, data-first token-second, lines 157–169)
guarantees `token ⟹ data` *on a node that applied the write itself*, but not on a node
that *adopted* the token set without the matching data under churn.

### 9.3 The context it fires in (the leader-rotation storm)

The wound window (06:01:10–06:03:29 UTC) is an extreme **leader-rotation storm**:
leadership flips every 1–2 s across all five nodes (node-1 term 293→354, node-2
287→350, node-3 299→320, node-4/node-5 interleaved), with a continuous stream of
`Stepped down from leader before entry was committed — replying NOT_LEADER (retryable)`.
A read is served by *whichever node is leader at that instant*, pinning the value from
**its own** state machine. The committed-index vote rule bounds a *winner's* committed
point only by the voters who actually cast — a low-committed candidate can still take a
term when the high-committed nodes are mid-election/mid-churn, then serve reads from a
state machine that diverges from the cluster's committed log. The rule cut the
population of such leaders (17 → 3) but cannot prevent the residual one from serving a
token-suppressed-but-data-missing key.

### 9.4 Disposition — escalate to G8 (durability/consistency of applied state)

- **Defect #6 (HOLLOW-NODE STALE READ) is REDUCED, not CLOSED.** The committed-index
  vote rule is the correct, sound, non-weakening election-gate fix for the *behind-node
  leader* population; it is committed and effective (82% fewer wounds). Do not revert it.
- **The residual 3 wounds are the same defect-#6 shape** (stale read; lower-index
  committed write skipped) with a **sharper mechanism**: cross-node token/data
  divergence of *applied state* under extreme leader-rotation churn — a node adopts an
  applied-write-token set without the matching data, then suppresses a committed write
  it never actually materialized. This is **G8 territory** (durability/consistency of
  the applied state / snapshot token-data atomicity across the churn surface), not a
  quick safe patch, and not the §8.6 watermark shape (do not re-attempt that).
- **G8 target (for the next campaign):** make the adopted applied-token set and the
  adopted data *atomically consistent* on the install/adopt path (the adopter must never
  hold a token whose data it does not have), or refuse/skip-suppression when the token is
  present but the entry's data is not — whichever keeps apply exactly-once without the
  §8.6 liveness bomb. Same closeout discipline: RED→GREEN regression test, `negctl`,
  full reactor, re-run GREEN, postmortem, commit + push.
- **Report:** on GREEN, `python3 jepsen/report_gen.py` regenerates `jepsen/REPORT.md`.
  The run-4 row is RED and must not be recorded as a closeout; record it as the
  vote-rule quantification (17 → 3).
- **Documentation of record (this residual, committed):**
  - `design/KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md` — the exact issue (the violated
    invariant, the 3 wound pairs, proven-vs-hypothesized, and the full **repro recipe**
    to run `endurance-extreme` again and read the result).
  - `design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md` — the **G8 spec**: the invariant to
    enforce (I-APPLY/I-SUPPRESS), root-cause candidates (H1/H2/H3), candidate designs
    (A verify-on-adopt, B atomic adopt, C suppression guard, D durability), the
    "reflects-the-effect" predicate (the crux), the RED→GREEN test plan, acceptance
    criteria, and risks.

## 10. G8 — APPLIED-STATE CONSISTENCY: the residual is CLOSED (GREEN, 2026-12-15T12:01 EST)

The G8 campaign (spec `design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md`) closed the residual.
Closeout re-run `endurance-extreme` (test version `794dfc4`, fresh cluster, the untouched
nemesis/gate/checker): **GREEN — `:linearizability {:valid? true}`, `:failures []`, zero
`:fail`** (read 245048 ok / 84 info / 0 fail; write 243607 ok / 55 info / 0 fail; 248
nemesis ops; 5400 s). **Run 4's 3 wounds → 0 (100% reduction).**

### 10.1 The invariant (spec §2)

> **(I-APPLY)** On every node, at all times: `hasAppliedWriteToken(T) ⇒ the data
> reflects the effect of the write whose token is T`.
>
> Equivalently **(I-SUPPRESS)**: `applyLog` may skip a write W (token T) **iff**
> `getData(key(W))` already reflects W's effect — otherwise it **must** apply W.

Run 4's wounds were exactly the false direction: token present, data absent, the retry
suppressed on token presence alone, the pinned read serving the stale value.

### 10.2 The fix (spec §4 options C + B + A — one shared decision rule)

The suppression decision is about the **effect** of the applied write, not the token
alone. `PartitionMap` now records, with the token set, under the same monitor as the
data:

- `tokenEffects` — token → (key, exact data, stamped version);
- `keyMutationVersions` — key → version of the last put/delete/expire;
- `lastFlushVersion` — the flush marker (a flush is a superseding mutation of every key
  and consumes no version — the no-op-flush pin holds).

**C — the suppression guard** (`PartitionMap.shouldSuppressWrite`, called from
`StateMachineBridge.applyLog`): suppress a retried write iff its token is applied AND
either its recorded effect is still in the data, or a LATER mutation (newer write /
delete / expire / flush — the order record) superseded it. Otherwise — the effect is
**missing and un-superseded** (the run-4 wound) or the token has **no effect record**
(the pre-G8 payload shape, undecidable) — it **applies** the entry: the safe,
idempotent direction. A false negative degrades to a redundant apply; a false positive
is impossible by construction (every suppression is proven by the recorded effect or
the order record). Sound suppression is *proven, not assumed* — which is why BUG-2's
pins (retry after intervening write/delete/flush stays a no-op) all hold unchanged.

**B — atomic adopt** (`PartitionMap.installSnapshot`): the install — data, token
records, applied position — is ONE critical section, mutually exclusive with an
in-flight apply. The H1 apply↔adopt interleaving (spec §3) is closed at the map, not
assumed away by the adopt's "no in-flight applications" expectation.

**A — verify-on-adopt**: before the boundary advances, the installed state is
RECONCILED against (I-APPLY): per key, the highest-version carried effect is the
settled one (versions are the sender's strictly-increasing application order); it is
materialized iff missing from the sender's data and not superseded by the sender's
order record. A wound state (token present, data absent) is never published on the
adopting node.

Supporting changes: `Snapshot` carries the effect/order records (serialVersionUID 3L;
a 2L payload deserializes to the pre-G8 shape and takes the safe direction; the
3-arg/4-arg convenience constructors are kept); `setData`/`deleteData`/`expireData`/
`flush` are synchronized and record their order; `setAppliedPosition` (a position-only
writer that bypassed the atomic install) is removed — `advanceAppliedPosition` and
`installSnapshot` are the only position writers.

**Liveness:** the guard only ADDS an apply that was wrongly skipped — no persistent
refusal, no watermark. It is not the §8.6 shape: a fresh voter is never refused (the
vote rule is untouched and its 6 pins stay GREEN), a sound suppression stays a no-op
that the applied position advances past, and a legitimate catch-up is not blocked.
Nemesis, gate, and checker are untouched; `negctl` re-proves the gate (stale read
`:valid? false`, valid run `:valid? true`).

### 10.3 RED→GREEN (the discriminator, `G8AppliedStateConsistencyTest`)

- **H1 post-state** (apply↔adopt interleave, constructed deterministically): the retry
  over the wound state was suppressed stale (read served the pre-write value) —
  **RED pre-fix → GREEN post-fix**.
- **H2/H3** (adopt of a payload whose token set is not reflected in its data, boundary
  past the original entry so the original is compacted out and the retry is the only
  heal): **RED pre-fix → GREEN post-fix**.
- **Liveness pin** (sound suppression stays a no-op; the position advances; a
  subsequent write and a fresh-node catch-up are not blocked): GREEN both sides.

Commits: RED `cc7a7f7`, fix `794dfc4`.

### 10.4 Gates (all GREEN)

- `G8AppliedStateConsistencyTest` 3/3 · `StateMachineBridgeTest` 37/37 (BUG-2 pins P1-P6)
  · `PartitionMapTest` 18/18 · `WireSerializationTest` 19/19 (the new `Snapshot` shape
  round-trips) · `RaftNodeBehaviorCommittedVoteRuleTest` 6/6 (defect #5's vote rule).
- Full `raftcache-server` module: BUILD SUCCESS, 66 test classes, 0 failures.
- Full reactor `mvn test`: **BUILD SUCCESS**, 0 failures.
- `negctl`: **PASS** (the gate is intact).
- Closeout `endurance-extreme` on the G8 image, fresh cluster: **GREEN** (above).

### 10.5 What this is NOT

- **Not the §8.6 watermark** — no persistent refusal, no two-gate observed-committed
  mechanism; the guard is a per-entry decision with the safe direction as the default.
- **Not a nemesis/gate/checker change** — all untouched; `negctl` re-proves the bar.
- **Not Option D (durability)** — the in-memory contract now holds (I-APPLY) on every
  path that mutates applied state (apply, adopt, replay). D remains the documented
  ceiling for a future campaign, not something this defect required.
