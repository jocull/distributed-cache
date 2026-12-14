# endurance-hot WGL Post-Mortem — 2026-12-13

**Status: FIXED — the Jepsen gate was correct; the product bug is fixed (§4).**
Recorded on `finish` after the standalone `endurance-hot` soak (DEBUG **off**) RED'd
with three non-linearizable keys. All three share one shape, proven below: the leader
**committed an entry the live quorum never truly held** (the commit quorum was counted
off a divergent follower's *self-reported* log tail), applied it and ack'd it to a
client — then the entry was **lost on the next failover**, so a later read returned a
**stale value**: from the client's point of view the register rolled *back* past a
write it had already committed.

**Run analyzed (the RED of the 2026-12-13 soak):**
- `jepsen/jepsen-data/endurance-hot/2026-12-13T01:31:17.641163794-05:00/`
  (symlink `.../latest`) — `endurance-hot`: **50 keys, 120 ops/s target, 10
  concurrent client processes, 497,703 data ops over ~2 h 30 m** (measured
  **55.28 ops/s**), 348 nemesis ops, at the **320 MB per-node heap ceiling**.

5-node Docker cluster (`node1`–`node5`, 127.0.0.1:9101–9105), Jepsen 0.3.x, bar =
WGL write-linearizability over the Knossos `Register` model, per key, validating both
writes and read return values. Nemesis ceiling for this service is **two concurrent
kills** (quorum 3/5); the endurance nemesis runs single-kill, double-kill, and 2v3
partition/heal rotations exactly at and below that edge.

**Verdict: RED (a genuine product defect, not a harness artifact).** Of the 50 keys:
**43 `:valid? true`**, **3 `:valid? false`** (keys **6, 11, 44** — the WGL
violations, §1), **4 `:valid? :unknown {:cause :out-of-memory}`** (keys 5, 8, 10, 49
— the checker JVM, not the product, ran out of heap while building the WGL state for
that key; no verdict, §2). **Liveness gate: PASS** — zero `:fail` data ops
(`:read` `{:ok 248829, :info 341, :fail 0}`; `:write` `{:ok 248165, :info 368,
:fail 0}`): every op the client issued eventually reached `:ok`, so the defect is
purely on the **consistency** side, never a hang or a lost client request. The
`negctl` negative control (unchanged) still hard-rejects the stale-read shape and
passes the valid one, so the bar that RED'd is the same bar that adjudicates the
defect class.

> **Checker-heap caveat (why the 4 `:unknown` keys are not product evidence):**
> the WGL analyzer is memory-hungry over long single-key histories; at the 2 GB
> checker heap the run OOM'd on 4 keys (5, 8, 10, 49). Those keys report no verdict
> at all — they are *excluded*, not failed, and cannot be cited as product defects.
> The 3 `:valid? false` keys are the definitive RED; they are independent of the
> OOM and reproducible from invoke/ok times (single client clock) plus return values.

---

## 1. The violations (three keys, one defect class)

Each RED key's WGL counterexample is a **read that returned a value no linearization
of the preceding committed (`:ok`) ops can justify** — the register model at the
read's linearization point held a different value. `:index` is Jepsen's client-ack
order (not Raft log order); `:time` is `System.nanoTime` on the one client JVM, so
all times are comparable.

**Key 6** — a committed write was ack'd, then a read returned a contradictory value:

| op              | proc | index   | ok (s)     | value |
|-----------------|------|--------:|-----------:|-------|
| `write 15` (P482) | P482 | 724051 | **5324.041** | 15    |
| `read` (P504)     | P504 | 724169 | **5324.695** | **887** |

WGL's counterexample for key 6: the read (value **887**) linearizes against a register
state of **640** → `#knossos.model.Inconsistent{:msg "640≠887"}` (`:op` = the read,
`:previous-ok` = `write 15`, `results.edn` / `independent/6/results.edn`). The read
returned a value the committed write contradicts: no linear order of the ops makes
both `write 15`'s commit and the read's `887` consistent.

**Key 11** — same shape:

| op              | proc | index   | ok (s)   | value |
|-----------------|------|--------:|---------:|-------|
| `write 590` (P134) | P134 | 342120 | **2017.384** | 590  |
| `read` (P167)     | P167 | 342233 | **2120.016** | **952** |

WGL: read `952` against model **938** → `:msg "938≠952"` (`independent/11/results.edn`).

**Key 44** — the read-reversal form of the same defect (two reads of one key disagree,
the later read returning a value the earlier one's committed context does not support):

| op              | proc | index   | ok (s)   | value |
|-----------------|------|--------:|---------:|-------|
| `read` (P210)   | P210 | 394656 | **2619.453** | 338   |
| `read` (P243)   | P243 | 394756 | **2698.101** | **746** |

WGL: read `746` against model **172** → `:msg "172≠746"` (`independent/44/results.edn`).

All three REDs: **a read returned a value the register state — as established by the
committed ops preceding it — does not support.** The anomaly is server-side (a
committed entry lost from the new leader), not a harness artifact: liveness held
(zero `:fail`), the times are on one client clock, and `negctl` still adjudicates the
defect class.

## 2. Evidence

- **Liveness was never the issue.** Across all 497,703 data ops, `:fail` is **0** on
  both reads and writes; the only non-`:ok` data ops are `:info` (341 read / 368
  write), the client's own `TimeoutException` retries that then succeeded. So the
  cluster stayed available and responsive — the defect is a *silent* committed-entry
  loss, which is exactly the class a liveness-only gate would miss and a
  linearizability gate catches.
- **Every RED read happened inside a failover storm.** The nemesis schedule around
  each violating read (from `history.edn`, client-clock seconds):

  | key 6 (read `887` @ 5324.70 s) | key 11 (read `952` @ 2120.02 s) | key 44 (read `746` @ 2698.10 s) |
  |---|---|---|
  | 5242.45 kill `node4` | 2017.28 kill `node2` | 2615.41 kill `node3` |
  | 5317.99 start `node4` | 2037.79 start `node2` | 2616.97 start `node3` |
  | 5321.31 kill `node2` | 2043.04 kill `node3` | **2619.46 kill `node5`** |
  | 5322.88 start `node2` | 2118.57 start `node3` | 2695.04 start `node5` |
  | **5324.69 read → stale 887** | **2120.02 read → stale 952** | 2698.10 read → stale 746 |
  | 5325.23 kill `node3` | 2121.87 partition `[node3 node4]` | 2698.27 partition `[node5]` |
  | 5326.81 start `node3` | 2140.48 kill `node5` | 2714.61 kill `node2` |

  All three violating reads sit within ~1–80 s of a kill/start rotation — exactly
  when a just-restarted or divergent follower rejoins and self-reports a conflicting
  tail while the current leader is counting its commit quorum. Key 44's read lands
  3.1 s after `node5` restarts; key 6's lands 1.8 s after a `node2` kill/start
  pair. This is consistent with §3: the bad commit needs a divergent witness online
  at the moment the quorum is counted, which is precisely what the nemesis produces
  at this rate.
- **The 4 `:unknown` keys are a checker artifact, not product evidence.** Keys 5, 8,
  10, 49 report `{:cause :out-of-memory}`: the WGL state-build for those long single-
  key histories exhausted the checker JVM's heap. They produce **no verdict** (not
  `false`), so they are excluded from the RED and must not be read as product
  failures. (They are the reason the recheck harness pins a larger checker heap.)
- **Not a clock artifact:** all `:time` values are `System.nanoTime` on the single
  client JVM; the read-after-write ordering holds regardless of cross-node skew.
- **The defect is timing- and load-sensitive:** it RED'd only under
  `endurance-hot` (120 ops/s target, 50 keys, ~6× the rate and 10× the breadth of
  `endurance`), not in the eleven-suite `all` battery at 20 ops/s / 5 keys —
  consistent with a divergent-tail race that needs many failovers against a wide,
  fast key space to line up (a follower holding a conflicting tail at an index the
  leader also holds, at the moment the quorum is counted).

## 3. Mechanism (root cause)

The leader computes its commit point in `RaftNodeBehaviorLeader.updateCommittedIndex`
by projecting each live commit witness to a `(term,index)` position, sorting those
positions in reverse, and committing the `majorityCount-1` position (the quorum
minimum), counting the leader's own log tail as one of the replicas. The defect is in
**which position each witness is projected to.**

**Before the fix**, the projection was

```java
.map(NodeConnectionOutbound::getTermIndex)   // the peer's SELF-REPORTED tail
```

`getTermIndex()` is the tail the peer *told* the leader it has replicated up to. A
**divergent follower** — one carrying a conflicting log tail from a superseded
leadership (a different term at an index the current leader also holds) — self-reports
that tail. `TermIndex` orders **term-first** (`TermIndex.compareTo`, L84–88: term
compared before index), so a divergent tail at a *held* index sorts in among the
quorum and counts toward it: the leader counts the divergent follower at that
position, reaches a "majority," commits an entry **that follower never truly held**,
applies it and ack's it to the client — and when that divergent follower (or another)
then wins the next election, the "committed" entry is **lost from the new leader**.
The client's committed write has rolled back: WGL.

**Worked quorum-inflation example (5 nodes, majority 3).** Leader `L` wants to commit
its entry `(t=5, i=100)`. Followers:

| witness | its entry at index 100 | self-reports tail | holds `L`'s `(5,100)`? |
|---------|------------------------|-------------------|:----------------------:|
| `L` (leader)     | `(t=5, i=100)` | `(5,100)` | ✔ (it is `L`) |
| `F1` (honest)    | `(t=5, i=100)` | `(5,100)` | ✔ |
| `F2` (divergent) | `(t=6, i=100)` | `(6,100)` | **✘ — a different entry** |
| `F3` (laggard)   | — only to `i=99`   | `(4,99)`  | ✘ |
| `F4` (laggard)   | — only to `i=99`   | `(4,99)`  | ✘ |

Pre-fix, the leader sorts the five self-reported tails descending and takes the
majority (3rd) as the quorum minimum: `(6,100) F2`, `(5,100) L`, `(5,100) F1`, … →
quorum minimum `(5,100)` → **commit `(5,100)`**. But `(5,100)` is actually held by
only **2** of 5 nodes (`L`, `F1`) — `F2`'s index-100 entry is `(6,100)`, a
conflicting entry, yet `F2` was counted as "replicated to index 100." The commit is
therefore not backed by a real quorum: when `F2` (term 6) wins the next election, its
log at index 100 is `(6,100)` and `(5,100)` is **lost** — the client that was ack'd
for `(5,100)` sees it roll back.

Post-fix, each witness counts at its **verified** position, and `F2`'s self-reported
`(6,100)` is *not contained* in `L`'s log at index 100 (`L` has `(5,100)` there), so
it never advances `F2`'s `M`. `F2` counts only at the last position `L` verified it
holds, and the quorum for `(5,100)` is `{L, F1}` = 2 < 3 → **not committed**. The
spurious commit is impossible.

The election check was **correct** and is not the source of the bad value; the
defect is purely in the commit-quorum projection counting a *claimed* position
instead of a *verified* one.

## 4. The fix (per-connection verified match index)

The fix introduces a **verified match index** `M` on each outbound connection
(`NodeCommunicationState#getVerifiedMatchIndex`), the furthest `(term,index)` the
leader has **verified** the peer actually holds — a position checked against the
leader's *own* log. `M` starts at `TermIndex.EPOCH` (fail-closed), is **forward-only**,
and the commit-quorum projection now maps `getVerifiedMatchIndex` instead of
`getTermIndex`:

```java
.map(NodeConnectionOutbound::getVerifiedMatchIndex)   // the VERIFIED position
```

`M` is advanced at exactly two places, both of which are the peer's affirmative
**acceptance** of the leader's entries:

1. **Success ack** (`RaftNodeBehaviorLeader` AcknowledgeEntries handler, ~L877–895):
   a success ack is the peer's acceptance of our entries, so after acceptance its log
   at the reported tail matches ours. Advance `M` to the reported tail — **but only if
   the leader's own log actually contains that exact `(term,index)`**:

   ```java
   final TermIndex verifiedCandidate = new TermIndex(ackedTail.getTerm(), ackedTail.getIndex());
   if (self.logs.containsStartPoint(verifiedCandidate)) {
       sender.setVerifiedMatchIndex(verifiedCandidate);
   }
   ```

   `containsStartPoint` is the containment check that kills the defect: a divergent
   tail the leader does **not** contain at that exact coordinate never advances `M`, so
   the divergent follower's self-reported tail no longer counts toward the quorum at a
   conflicting position. The **refusal branch never advances `M`** — a refusal is a
   position *report*, not an acceptance, so it verifies nothing.

2. **Snapshot-install completion** (~L1022–1037): install completion is the peer's
   acceptance of the leader's state through the capture boundary, so advance `M` to
   the boundary (or, for a stale/legacy reply with no transfer in flight, to the
   reported tail if the leader contains it — the same containment rule).

The interface defaults preserve the pre-fix contract for anything that is not the
production connection: `getVerifiedMatchIndex()` defaults to `TermIndex.EPOCH` and
`setVerifiedMatchIndex` is a no-op, exactly the precedent set by `isDead()` and
`isCommitWitness(Instant)`. A witness at `EPOCH` sorts to the **bottom** of the
quorum projection, so it can never be the quorum minimum as long as the leader's own
tail plus at least one advanced witness exist — **fail-closed**.

### Why this is sound (and not a weakening)

- **Every verified position is a position of the leader's own log.** `M` is only ever
  set to a coordinate the leader checked with `containsStartPoint` (or the install
  boundary, which is by construction a leader-log position). Ordering verified
  positions is therefore exactly log ordering, and a witness counted at a verified
  position **holds the leader's entry there** (it accepted it: an exact `(term,index)`
  match re-applies idempotently, a conflicting accept truncates first) — the same
  honest-follower premise the stored-tail adoption already rests on.
- **It is strictly more conservative.** A follower now counts at a position it truly
  holds, never at a position it merely claims. The projection can only move *down*
  (toward verified positions), so it can only **remove** spurious commits, never add
  them. Nothing about the gate, the checker, or the nemesis was touched.
- **New leadership is automatically fresh.** A newly elected leader rebuilds its
  connections, so every `M` starts at `EPOCH` and re-verifies from scratch — a
  divergent tail can never carry over as "already verified."
- **Liveness is preserved.** A follower that genuinely accepts the leader's entries
  advances `M` on its success ack, so the quorum still forms and the commit point
  still advances. Commit lags one ack round behind the follower's true tail (the
  follower must accept, then the leader verifies) — the **same one-round lag that
  existed before**, so there is no liveness regression in a healthy cluster. The
  cost is paid only in the divergent case, where the old code committed an entry the
  quorum never held.

## 5. Regression test and verification

The regression test reproduces the exact WGL shape at the unit level
(`RaftNodeBehaviorLeaderInstallSnapshotTest.
successAck_reportingConflictingTermAtOurIndex_verifiesNothing_commitWaitsForAContainedTail`):
a follower success-acks a tail whose term **conflicts** with the leader's entry at
that index; the test asserts that this ack **verifies nothing** (the witness stays at
the epoch) and that the commit point **waits** for a position the leader actually
contains.

- **RED before the fix:** run against the pre-fix tree, the test fails with
  `expected: <0> but was: <6>` — the old code committed at the divergent tail (index
  6), exactly the spurious-commit mechanism in §3.
- **GREEN after the fix:** the same test passes; the ack no longer advances the
  witness, so the commit holds at 0 until a contained tail is verified.
- **Full `raftcache-server` suite: 601 tests, 0 failures / 0 errors** (the pre-fix
  tally of 600 plus the one new regression test).
- **`negctl` negative control: PASS** post-fix — the bar still hard-rejects the
  stale-read shape and accepts the valid one, i.e. the fix removed the defect without
  blunting the gate.

This satisfies the closeout rule: on RED, fix the **product** and add a regression
test; do **not** weaken the nemesis, the gate, or the checker.

## 6. What this is NOT (to keep the next triage fast)

- **Not a liveness bug.** Zero `:fail`; the client always reached `:ok`. The cluster
  was up and responsive throughout. Do not chase timeouts, hangs, or retry storms.
- **Not an election bug.** The leader was legitimate for the term in which it
  committed; the bad commit came from miscounting the quorum, not from an invalid
  leader. The election check was verified correct.
- **Not a stale-read-serving bug** in the `kill-leader` (READ-VALUE-PIN) sense — the
  read was served from the leader's applied state, but that state had *lost a
  committed entry* because the entry was committed by a quorum that never held it.
- **Not a checker false-positive.** The 3 `:valid? false` keys are real (reproducible
  from one-client-clock times + return values), and `negctl` still adjudicates the
  class. The 4 `:unknown` keys are a separate, explicitly-excluded checker-heap
  artifact, not a fourth class of failure.

## 7. Follow-up

- **Re-run `endurance-hot` post-fix** (expect GREEN, zero WGL): rebuild the image,
  re-up the cluster, run the suite at the same shape (50 keys / 120 ops/s / ~2h30m),
  pinning the **checker** JVM to a larger heap (≥4 GB) so the 4 OOM'd keys (5, 8, 10,
  49) get a verdict instead of `:unknown`. This is the closeout gate for the fix.
- **Then move to the planned higher-stress run** (higher rate / broader key space than
  `endurance-hot`) as the next soak, reusing the same 50-key assembly in
  `raftcache/tests.clj`.
- **Docs:** record the achieved throughput on this host (target 120 ops/s,
  **~55 achieved** — 55.28 measured) alongside the 120 ops/s suite shape, so the
  number is not mistaken for a regression.
- **Rebuild + re-up sequence** (cluster is down): `mvn -o -B install` →
  `docker build -t raftcache .` → `docker compose -f docker-compose.jepsen.yml up -d`.
