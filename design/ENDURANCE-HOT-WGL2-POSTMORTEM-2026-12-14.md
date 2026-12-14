# endurance-hot WGL — Second Defect Post-Mortem (INSTALL-RESPONSE TERM POISONING) — 2026-12-14

**Status: FIXED — the Jepsen gate was correct again; a second, distinct product bug is fixed (§4).**
Recorded on `finish` after the **rerun** of the 2026-12-13 `endurance-hot` soak, executed
*after* the SPURIOUS-COMMIT fix (`b40692c`) from
[ENDURANCE-HOT-WGL-POSTMORTEM-2026-12-13.md](ENDURANCE-HOT-WGL-POSTMORTEM-2026-12-13.md)
was committed. The rerun RED'd again, but with a **different failure signature** than #1,
and the root cause pinned here is a **separate defect in the same install-snapshot /
tail-adoption area**. Fix #1 was necessary but not sufficient.

**Run analyzed (the post-#1 RED rerun):**
- `jepsen/jepsen-data/endurance-hot/2026-12-13T23:23:51.976447644-05:00/` — `endurance-hot`:
  **50 keys, 120 ops/s target, 10 concurrent client processes**, 597,301 data ops over
  ~2 h 30 m (9035.5 s), measured **66.106 ops/s**, at the 320 MB per-node heap ceiling.
- `:linearizability {:valid? false ... :failures [22 29]}` — **two** non-linearizable
  keys (22 and 29). `:perf {:valid? true}`.
- Liveness gate: `:fail 0` on both axes (`:read {:ok 297855, :info 452, :fail 0}`;
  `:write {:ok 298556, :info 438, :fail 0}`). **890** ops timed out once and were
  retried to `:ok` (452 + 438); zero hard `:fail`. So the cluster stayed available, but
  the churn was severe enough to burn retries — this is the churn-heavy signature that
  distinguishes this RED from #1's pure-consistency (0 non-`:ok` data ops) RED.

5-node Docker cluster (`node1`–`node5`, 127.0.0.1:9101–9105), Jepsen 0.3.x, bar = WGL
write-linearizability over the Knossos `Register` model. Nemesis ceiling unchanged: two
concurrent kills (quorum 3/5). `negctl` (unchanged) still hard-rejects the stale-read
shape and passes the valid one, so the bar that RED'd is the same bar that adjudicates
the defect class.

---

## 1. The violations (two keys, the committed-write-rollback shape)

Both RED keys are the **read-after-committed-write returns a different value** form —
the register rolled *back* past a write the client was already ack'd for:

**Key 22** — committed `write 247`, then a read returns **482**:

| op                 | proc | index   | ok (s)     | value |
|--------------------|------|--------:|-----------:|-------|
| `write 247` (P87)  | P87  | 259890  | **1455.67** | 247   |
| `read` (P100)      | P100 | 259996  | **1533.15** | **482** |

**Key 29** — committed `write 161`, then a read returns **646**:

| op                 | proc | index   | ok (s)     | value |
|--------------------|------|--------:|-----------:|-------|
| `write 161` (P116) | P116 | 443605  | **2428.87** | 161   |
| `read` (P147)      | P147 | 443707  | **2523.62** | **646** |

Same defect class as #1 (a committed write, then a read contradicting it), but a
different mechanism (§3) and, unlike #1, accompanied by the 890 retry-then-`:ok` churn.

## 2. How this differs from the #1 SPURIOUS-COMMIT defect

Both live in the leader's handling of a follower's tail and both manifest as WGL, so it
is worth stating the boundary explicitly to keep the next triage fast:

- **#1 (SPURIOUS-COMMIT, `b40692c`):** the commit quorum was projected from each
  witness's *self-reported* tail; a divergent follower's conflicting tail sorted into the
  quorum and the leader committed an entry the quorum never truly held, lost on the next
  failover. Pure consistency — **0 non-`:ok` data ops** in that run. Fixed by the
  per-connection **verified match index** (count only positions the leader has verified
  the peer holds).
- **#2 (this, INSTALL-RESPONSE TERM POISONING):** the follower *genuinely installed our
  snapshot*, but then gets **wedged behind** in a self-perpetuating append-rejection
  loop (it can never catch up). Under the nemesis churn that wedge lets a committed
  write be served stale. The signature is **consistency + heavy churn** (890
  retry-then-`:ok` ops). Fixed in the install-completion reply and the leader's tail
  adoption (§4).

#2 is *not* a regression of #1: the verified-match-index fix is intact and still in
force; #2 is a second, orthogonal defect the rerun exposed.

## 3. Mechanism (root cause)

Three coordinated pre-fix behaviors, each locally defensible, together self-perpetuating
an **append-rejection loop** that wedges a follower behind forever:

1. **The follower's install-COMPLETION reply packed its OWN election term** with the
   new tail index. `RaftNodeBehaviorFollower` (pre-fix):

   ```java
   self.logs.compact(boundary, payload);
   final TermIndex newTail = self.logs.getCurrentTermIndex();   // the boundary (41, 129944)
   sender.sendInstallSnapshotResponse(
           new InstallSnapshotResponse(term, newTail.getIndex(), totalBytes));
                               //  ^^^^ the FOLLOWER's election term (42), NOT the tail's real term (41)
   ```

   After `compact`, the tail IS the boundary `(41, 129944)`, but the reply wire-carried
   **(42, 129944)** — pairing the follower's term (it voted for the installing leader in
   term 42 while holding term-41 entries) with an index whose real entry term is 41.

2. **The leader adopted the pair verbatim**, with no containment check.
   `RaftNodeBehaviorLeader.onInstallSnapshotResponse` completion branch (pre-fix):

   ```java
   final TermIndex previous = sender.getTermIndex();
   sender.setTermIndex(new TermIndex(responseTerm, responseIndex));   // stores (42, 129944)
   ```

   The connection's **stored view** is the leader's belief about that follower's tail,
   and it drives the `prev` of every subsequent `AppendEntries` to the follower. It is
   now poisoned: the leader believes the follower holds `(42, 129944)`.

3. **The follower's true refusal report was dropped** by the term-first
   `adoptIfNotLower`. The leader sends `prev = (42, 129944)`; the follower's real entry
   at index 129944 carries term **41**, so it **refuses** (prev-term mismatch) and
   replies with its **true** tail `(41, 129944)`. `adoptIfNotLower` (pre-fix) compared
   term-first:

   ```java
   if (candidate.compareTo(previous) >= 0) { ... }   // (41,129944) vs (42,129944): 41 < 42 -> "lower" -> DROPPED
   ```

   The true report was classified as a "lower tail" (a stale answer) and discarded; the
   stored view stayed `(42, 129944)`. The leader re-sends `prev = (42, 129944)`, the
   follower re-refuses, the true report is re-dropped — **the loop is self-perpetuating**
   and the follower can never advance.

**Consequences.** The wedged follower never catches up, so (a) the cluster churns
repeatedly around it (failovers) and (b) under that churn a committed write is served
stale — the `write 247 → read 482` / `write 161 → read 646` counterexamples. The churn
also burns client retries (the 890 `:info` ops). Because the wedge is on the *append*
path (not the commit-quorum projection), the #1 verified-match-index fix does not reach
it: the leader's commit bookkeeping was never the defect here — the defect is that a
legitimately-rejoined follower is made unreachable to the leader by its own stored view.

> **Why the loop is self-perpetuating and not merely a one-off miscount:** every step is
> *locally consistent*. The follower honestly reports its true tail; the leader honestly
> (under the pre-fix rules) treats a lower-term, same-index report as stale. The only
> message carrying the truth (the follower's `(41, 129944)`) is exactly the one the
> adoption rule is designed to discard. Nothing in the loop is a fault of a single
> message or a single node — it is the composition of the reply-shape, the verbatim
> adoption, and the term-first ordering.

## 4. The fix (three coordinated changes, each a regression test)

The wire `InstallSnapshotResponse` carries exactly one `(term, index)` pair plus a byte
offset, so the fix is the pairing, not the message shape. Three changes:

**(a) The follower packs the TAIL ENTRY'S OWN term, not its election term**
(`RaftNodeBehaviorFollower`, install-completion reply):

```java
sender.sendInstallSnapshotResponse(new InstallSnapshotResponse(newTail.getTerm(), newTail.getIndex(), totalBytes));
```

After `compact`, `newTail` is the boundary, whose `getTerm()` is the boundary's **real**
term (41) — the same pair a refusal ack reports via `getCurrentTermIndex()`, so the
completion reply is now consistent with the ack path. (The refusal/cursor replies are
*unchanged*: they still carry the follower's own term, which is the correct term-ladder
signal a stale leader steps down on.)

**(b) The leader adopts the term from ITS OWN log, the containment ground truth**
(`RaftNodeBehaviorLeader.onInstallSnapshotResponse` completion branch). The leader is
the only node that knows the true term at a reported index it shares (Log Matching): a
peer holding an entry at that index holds it under the term the leader carries there. So:

```java
final TermIndex ownAtReported = self.logs.termAtIndex(responseIndex);
final int adoptedTerm;
if (ownAtReported != null && ownAtReported.getTerm() > 0) {
    adoptedTerm = ownAtReported.getTerm();        // our log is ground truth (real term >= 1)
    ...
} else {
    adoptedTerm = responseTerm;                    // beyond our log / the epoch: fall back to the report
}
sender.setTermIndex(new TermIndex(adoptedTerm, responseIndex));
```

`RaftLogs.termAtIndex(long)` (new) is the O(log n) containment lookup by index (it
returns the record's own `(term,index)`, or `null` when the log does not carry that
index — never appended, or compacted below it). The `getTerm() > 0` guard is essential:
the log is seeded by the EPOCH position-marker `(0, 0)`, and `termAtIndex(0)` answers
with it — but the epoch is never content, so it carries **no real term to adopt** (a
tail reply at index 0 is the empty-log state; adopting the epoch's term 0 would poison
the view in the same direction as the election term). Only a record with a real term
(a logged entry or a compact boundary) is Log-Matching ground truth. A `(term,index)`
our log does not carry verifies nothing, so the verified-match-index (the #1 fix) is
left at its fail-closed epoch — the quorum never commits on it.

**(c) `adoptIfNotLower` is INDEX-first, not term-first**
(`RaftNodeBehaviorLeader.adoptIfNotLower`, used by both `onAcknowledgeEntries`
branches):

```java
if (candidate.getIndex() >= previous.getIndex()) {   // was: candidate.compareTo(previous) >= 0
    sender.setTermIndex(candidate);
    return;
}
```

A **same-index** report with a different term is the peer reporting the TRUE term of
the entry it holds there — not a rewind. While we remain leader of this term, the peer's
tail index is monotonically non-decreasing (a lower index is still a stale answer and is
kept as-is, preserving bug #2), and the term of the peer's entry at a given index is
constant (changing it requires a higher-term append, which raises the peer's term and
steps us down in the handler's first guard). So a same-index report always carries the
truth and is adopted as a **correction**, while a genuinely lower index is still
discarded as stale.

(a)+(b)+(c) are defense in depth: (a) makes the reply correct in the first place; (b)
makes the leader immune to any reply that pairs the wrong term with a shared index; (c)
makes the leader self-correct from the follower's own true report even if a bad pair
were stored. Any one of (b) or (c) independently breaks the loop; (a) removes the source.

### Why this is sound (and not a weakening)

- **Every adopted position is a position the leader's own log carries, or a position it
  provably does not contain.** (b) only ever writes a term the leader verified at that
  index (or, when it cannot verify, the reported term for an index beyond its log — a
  position the leader does not share, so it cannot be a poisoned shared index). The
  stored view therefore always describes the follower's *real* tail, and the `prev`s
  built from it match what the follower actually holds.
- **It is strictly more conservative on the shared-index case** and neutral otherwise.
  It can only *remove* the spurious rejections (a `prev` now matches the follower's
  real entry), never add them. Nothing about the gate, the checker, or the nemesis was
  touched.
- **Bug #2 (no-rewind on a lower *index*) is preserved.** The index-first gate still
  rejects a lower-index report as stale; it only stops treating a same-index,
  lower-term report as a rewind, which is exactly the case that was wrong.
- **Liveness is the point of the fix.** A follower that genuinely installed our snapshot
  can now advance (its `prev`s are accepted, its true reports are adopted), so the
  quorum forms, the commit point advances, and the cluster stops churning around a
  permanently-wedged replica.

## 5. Regression tests and verification

Six RED→GREEN tests pin the three changes (all in the `raftcache-server` module):

- **Follower** (`RaftNodeBehaviorFollowerInstallSnapshotTest`):
  - `completionReplyAfterASameTermInstall_carriesTheBoundaryTerm_notTheFollowerTerm` —
    the poison shape in miniature: a term-7 follower completes a same-wire-term install
    with boundary `(4, 30)`; the reply carries the boundary's own term **4**, not the
    follower's election term **7**. RED before (a); GREEN after.
  - Three reply-term assertions flipped from the pre-fix expectation (the follower's
    term) to the correct one (the boundary entry's own term): the two completion replies
    at the `(5,10)` / `(9,20)` installs now expect `5` / `9` instead of the wire term,
    and the bound higher-term install's completion reply expects the boundary term `9`.
    The **refusal/cursor** assertions (which correctly carry the follower's own term)
    were left unchanged — confirming the fix touches only the completion reply's term.
- **Leader** (`RaftNodeBehaviorLeaderInstallSnapshotTest`, over a `newTerm2Leader`
  helper — a term-2 leader still holding term-1 entries, the exact RED shape):
  - `refusalAck_sameIndexLowerTerm_adoptsTheTruePair_asCorrection_notDroppedAsRewind` —
    a stored `(2, 6)` view (the poison) plus a refusal ack reporting the true `(1, 6)`
    now **adopts** `(1, 6)` (the old term-first gate dropped it); a genuinely lower
    index is still rejected (bug #2 preserved).
  - `installCompletionReply_reportedTermOutrunsOwnLogTerm_adoptsOwnLogTerm_notTheFollowerElectionTerm` —
    the poison reply `(2, 6)` (the entry at 6 really carries term 1) now stores
    **`(1, 6)`**, and because `(2, 6)` is not contained in the log it verifies nothing
    (the quorum stays at the epoch, nothing commits).
  - `installCompletionReply_indexBeyondOwnLog_fallsBackToTheReportedTerm` — a reply at
    an index beyond the log (no containment ground truth) falls back to the reported
    term, as before.
  - `aNegativeTermOrIndexInAReply_isClampedToZero_andAdoptedWithoutEscaping` (existing
    clamp pin) still passes: a clamped tail at index 0 is the **epoch** and must adopt
    the reported term, not the epoch's term 0 — the `getTerm() > 0` guard in (b) is what
    keeps it GREEN.

Verification:
- **Full `raftcache-server` suite: 605 tests, 0 failures / 0 errors, BUILD SUCCESS.**
- **`negctl` negative control: PASS** post-fix — the bar still hard-rejects the
  stale-read shape (flags key 1) and accepts the valid one, i.e. the fix removed the
  defect without blunting the gate.

This satisfies the closeout rule: on RED, fix the **product** and add regression tests;
do **not** weaken the nemesis, the gate, or the checker.

## 6. What this is NOT (to keep the next triage fast)

- **Not a recurrence of #1.** The verified-match-index spurious-commit fix is intact;
  this is a second, orthogonal defect on the *append* path, not the commit-quorum
  projection.
- **Not a liveness bug in the hard-`:fail` sense.** `:fail` is 0 on both axes; the
  client always reached `:ok`. The 890 `:info` ops are the churn's timeouts-retried, the
  *symptom* of the wedge, not a separate defect.
- **Not an election bug, not a stale-read-serving bug in the READ-VALUE-PIN sense, not a
  checker false-positive.** The two `:valid? false` keys are real (reproducible from
  one-client-clock times + return values); `negctl` still adjudicates the class.

## 7. Follow-up

- **Re-run `endurance-hot` post-fix** (expect GREEN, zero WGL, low churn): rebuild the
  image, re-up the cluster, run the suite at the same shape (50 keys / 120 ops/s /
  ~2 h 30 m), checker JVM at a larger heap so no key is `:unknown`. This is the closeout
  gate for *this* fix (on top of #1's gate).
- **Then move to the planned higher-stress run** (higher rate / broader key space than
  `endurance-hot`) as the next soak, reusing the same 50-key assembly in
  `raftcache/tests.clj`.
- **Docs:** keep the achieved-throughput note (target 120 ops/s, **~55–66 achieved on
  this host** — 55.28 on the #1 run, 66.106 on this rerun) alongside the suite shape so
  the number is not mistaken for a regression.
- **Rebuild + re-up sequence** (cluster is down): `mvn -o -B install` →
  `docker build -t raftcache .` → `docker compose -f docker-compose.jepsen.yml up -d`.
