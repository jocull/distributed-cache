# Follow-up #2 — Durable Raft Log (spec)

**Status:** SPEC — implementation **ON HOLD** (user decision, 2026-12-16;
hold reaffirmed 2026-12-24 with a narrower scope: spec + plan, no build).
**2026-12-24:** the user gave go-ahead for the spec and the P1 plan — the P1
detail spec `F2-P1-WAL-STORE-SPEC.md` is written and **under review** (its
§10 decisions — byte-oriented store, position in the payload, streaming
replay — await the user's sign-off); **no code written**, and code start
stays gated on that review. **2026-12-26 (user):** out of scope for today —
total quorum loss (all nodes down) is not an intended durability goal; the
no-disk stack shipped in the default config (auto-reconnect, read-index,
leader catch-up, trigger-512) is the durability envelope, and the
holders-down residual is an accepted limitation, not a defect to fix. Hold
stands; the spec stays on record as the structural option. This is **Follow-up #2**
of `SCOPE.md` (repo root; the user-deferred durable store), promoted to the active
campaign by the `endurance-storm` closeout: defect **#7** (stale-read-after-
committed-write, 29 keys) is an **accepted known limitation** of the
in-memory-log model (deferral decision + the n1–n5 election-mechanism
walkthrough: `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §10), and the
first fix attempt (the durable committed-frontier watermark) was **REJECTED**
by the decisive re-run and reverted. The durable Raft log remains the only
candidate that closes #7 by construction without re-attempting the watermark
shape the 2026-12-14 postmortem forbids. **2026-12-16:** the 2-kill boundary
test `two-kill-storm` also RED'd as **defect #8** (stale leader via split
quorum-wipe) — the split shape is **closed in the product by auto-reconnect
(landed 2026-12-17, ON by default)**; F2's argument (§5.7) closes the same
RED and the residual defect-#7 class, so the hold covers the 3+-restart shape
(#7) and that residual. **2026-12-23:** both storm gates GREEN on a fresh
cluster (the trigger-512 campaign,
`design/SNAPSHOT-TRIGGER-LIVENESS-2026-12-23.md`) — the #7/#8 class shapes
did not reproduce in those runs; the in-memory-log model is unchanged, so F2
remains the structural close.

**Context documents (read in order):**
- `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` — the RED, the root
  cause, the rejected fix, the self-defeat mechanism, the §8.6 warning
  vindicated.
- `design/HIGHER-STRESS-STORM-SPEC.md` §5–6 — the two runs (RED; re-run
  rejection) and the verdict.
- `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §8.6 — the standing
  rule: *"Do not re-attempt the watermark shape without a mechanism for the
  observation to expire."*
- `design/STRESS-CHAOS.md` §5 (scope) and §6 stage **H2** — the disk-
  durability stage this work unblocks.
- `SCOPE.md` (repo root) Follow-up #2 — the original deferral and the clarified
  intent (data out of memory onto disk, consistent).

---

## 1. The two durability gaps (code facts)

1. **The Raft log is purely in-memory.** `RaftLogs` is an `ArrayList`
   (`RaftLogs.java:35`); `RaftLog<T> { TermIndex; T entry }`
   (`RaftLog.java:5-27`); no size field, no disk. On restart
   (`RaftNodeImpl.startInternal`, `RaftNodeImpl.java:119-139`), the log starts
   at `TermIndex.EPOCH` unless a snapshot store seeds it.
2. **The snapshot store is built and tested — but never wired in production.**
   `RaftNodeImpl.snapshotStore` defaults to `null` (`RaftNodeImpl.java:78`);
   `setSnapshotStore` is called **only from tests**. Neither `NodeMain` nor
   `Main` references `FileSnapshotStore` or `InMemorySnapshotStore`. So in
   production today the compaction save (`RaftNodeBehaviorLeader.java:750-751`)
   and the install save (`RaftNodeBehaviorFollower.java:825-826`) are
   **no-ops**, and `seedFromSnapshotStore()` (`RaftNodeImpl.java:147-178`)
   finds nothing. **Restart = total loss** — the container filesystem survives
   the nemesis (`docker kill`/`docker start`), but nothing is written to it
   (no volume mounts, no data dir — confirmed in the Dockerfile and `NodeMain`).

Both gaps are required for #7: the in-memory log is the wound (defect #7), and
the unwired snapshot store means the existing, already-tested recovery
machinery (save-before-compact, adopt-then-compact, seed-on-startup) is
**dead in production**. Follow-up #2 = the missing durable half + wiring the
existing half.

## 2. What F2 is / is not

**Is:** a durable append-only write-ahead log (the **WAL**) of log entries and
the node's own committed watermark, replayed at startup; the existing
`FileSnapshotStore` **wired in production**; WAL truncation mirroring
compaction/adopt. Result: a restarted node reloads the committed **data** and
its committed frontier is backed by entries it actually holds — the defect-#6
committed-index vote rule then needs **no change** and becomes canonical-Raft-
sound.

**Is not (hard scope, per the standing rules and the §8.6 warning):**
- No new vote rule, no new gate, no persistent refusal state. Persistence may
  only **supply data** — never a remembered frontier that refuses (the §8.6
  liveness bomb, vindicated by the rejected watermark in
  `ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §8).
- No changes to the checker, the client, the nemesis effect functions, or
  `negctl` (the bar that RED'd is the bar that adjudicates).
- No changes to the G8 atomic-adopt path, the capture-coordinate invariant
  (BUG-3), the compaction trigger, the apply-then-ack ordering, or the
  liveness witness gate.
- No out-of-memory KV store / eviction engine — the clarified Follow-up #2
  intent ("data out of memory onto disk, consistent") is satisfied by the
  state being **reconstructable from disk** (snapshot + WAL). A dedicated KV
  spill remains a separate, later scope.
- No changes to in-JVM test defaults: the store stays **opt-in** (see §5.5).

## 3. The invariant to restore (one sentence)

**A node that ack'd or committed a log entry must not forget it across a
restart** — i.e. *an acked entry is durable in the acker* — so that the
canonical Raft leader-completeness proof holds: a committed entry is durable in
a quorum of logs, no restarted peer regresses below the data it holds, and the
up-to-date (tail) + committed-index vote clauses operate on references backed
by actual log entries rather than by memory that was lost.

## 4. Why the naive variants fail (design constraints)

**Commit-time-only WAL (the tempting one).** Persist entries only when a node
commits them. **Rejected:** a follower that acked entry E (so E counts toward
the commit quorum) but crashes before learning of the commit never wrote E to
its WAL; on replay it has forgotten a committed entry while a quorum
durable-ly holds it. The restarted node then regresses to before E — exactly
the defect-#7 wound, narrower but real. The durability point must be the
**ack**, not the commit.

**Remembered-frontier watermark (the rejected one).** Persist "what did I
commit?" as a number the vote gate compares against. **Rejected** (adjudicated
2026-12-16): asymmetric by construction (voter armed, candidate honestly
hollow after mass restart), self-livelocked (~20k terms, −62% throughput), and
exactly the §8.6 shape that "can never expire, so it is a liveness bomb under
mass restart".

**Candidate step-down on the observed committed point (the "n2 cancels on
rejection" shape).** The candidate wins, reads a voter's higher committed point
out of the `VoteResponse` (wire field 2, populated on both grant and deny —
`RaftNodeBehaviorFollower:314`), and steps down. **Not adopted — already built
and removed.** This is the former BUG-4 gate, recorded in the candidate's own
vote path (`RaftNodeBehaviorCandidate:177-186`: "A post-majority step-down …
livelocked the cluster (observe-based refusal after winning) and has been
removed"). It is the §8.6 shape: a refusal keyed on an observation (the voter's
committed point) that never expires, because it is real data the voter holds.
Under mass restart the best node is a *follower* (it holds the data but waits
for a leader); the low-state candidates keep winning out of rubber-stamp votes
and stepping down, and nobody leads — an election storm. It is implementable on
the current wire, but it trades a safety gap for a liveness gap, and the
liveness gap is the one that was measured to be the worse.

**Leader catches up the committed prefix before serving (the safety-only,
no-persistence variant).** On becoming leader, the leader queries all peers
for their committed points, fetches up to the max from the holder, and serves
reads only after. **Considered as an F2 alternative; now a standalone spec** —
`design/LEADER-CATCHUP-SPEC.md` (flag-gated, pending sign-off) — because it
closes #7 in the reachable-holder shape with no disk writes and no §8.6
livelock. As an *F2 alternative* it is the weaker option, and the comparison
stands: it closes #7 (the behind leader
pulls E from n1/n4 before serving) with no per-node persistence and without the
§8.6 livelock (the leader stays leader rather than stepping down). But it is
bounded by the same reachability limit that bounds F2 for the disk-death / H2
shape (holders down → it cannot fetch, and either blocks the read — liveness —
or serves stale — safety), and it does nothing for the durability invariant
(no lost writes) or the H2 total-loss stage. F2 supplies the data *to the
acker* (durable in the acker), the premise both the safety and the durability
invariants need; this variant supplies it only to the leader, only on takeover,
only while a holder is reachable.

**The WAL restores the premise instead of adding a gate:** after replay, the
node's log and committed reference are what the node **holds**, so the
*unchanged* vote rule is the enforcement. A node that lost its WAL (or never
had one) is a fresh node at EPOCH — honestly behind, honestly electable, never
a persistent refuser.

## 5. Design

### 5.1 The store: `WALStore` + `FileWALStore`

- Interface `WALStore` (new, `lib/raft/`), mirroring the `SnapshotStore`
  shape: `append(RaftLogEntry record)`, `recordCommit(TermIndex)`,
  `truncateBefore(TermIndex boundary)`, `replay(RecordConsumer)`, `close()`.
- `FileWALStore` (new): one file per node, `<dataDir>/raft-wal.log`.
  **Precedent:** `FileSnapshotStore` — write-to-temp + atomic move for
  destructive rewrites (truncation); the only durable-write primitive in the
  codebase today.
- **Record framing** (file-local format — NOT a `WireMessage` oneof change;
  the oneof 1–24 stays frozen): file header magic `RAFTWAL1` + version byte;
  then records: `[u8 type][u32 payloadLen][payload][u32 CRC32]`.
  - `type 1` — the **existing** `RaftLog` protobuf message
    (`raftcache-core/src/main/proto/wire.proto:138`: `term_index` + entry
    oneof of the exact payload types the state machine applies) — so entry
    encoding reuses the frozen wire contract; no new message.
  - `type 2` — the **existing** `TermIndex` protobuf message — the node's own
    committed watermark.
- **Buffering:** `FileChannel` with a bounded buffer; **flush (to the OS) is
  mandatory before the ack/commit that depends on it** (the invariant of §3);
  **fsync (`force()`) is policy**: a configurable flag, **default OFF** — the
  nemesis is `docker kill`, whose host page cache survives; the documented
  durability scope is *survives process/container restart*, not host crash.
  (A host-crash durability claim is a separate, explicit decision — see §8.)
- **Torn tail:** replay stops at the first bad CRC / short record; anything
  after is unrecorded. A torn *commit* record at the tail means that commit
  was never durably recorded, and because the commit record is flushed **before**
  apply/ack, the client was never ack'd — fail-closed by ordering.

### 5.2 The write path (invariant: an acked entry is durable in the acker)

- **Follower** (`RaftNodeBehaviorFollower.onAppendEntries`, after the
  `logs.appendLog(...)` loop at ~:556, before the ack reply): append the batch
  to the WAL + flush. **WAL failure → reply `ack=false`** (the entry stays
  uncommitted; the leader retransmits). The node survives; nothing committed
  is lost.
- **Leader** (the `submit(...)` machinery — append to own log, then
  replicate/commit): WAL append + flush at the leader's own append, before the
  entry counts. **Failure → the submit future is failed** (safe refusal: the
  client knows the write did not commit — the same family as the existing
  fail-closed guards).
- **Commit record** (both commit sites): leader
  (`RaftNodeBehaviorLeader.updateCommittedIndex`, after `logs.commit(...)`,
  before the `LogsCommitted` publish / `notifyCommitted`); follower
  (`RaftNodeBehaviorFollower.onAppendEntries`, after `logs.commit(
  effectiveCommitIndex)`, before `notifyCommitted`). WAL commit-record +
  flush. **Failure → the commit is not acked** (client future fails / the
  follower does not advance) — the safe direction, and the node stays alive.
- **Ordering preserved:** apply-then-ack stays intact (WAL commit record is
  written *before* the client is acked, *after* the entry records — the entry
  records were already flushed at append/ack time).

### 5.3 Replay at startup

In `RaftNodeImpl.startInternal`, after `seedFromSnapshotStore()` (now actually
wired, §5.5) and before the behavior is built:

1. Seed state from the latest snapshot (existing path — G8 atomic install).
2. Replay WAL records in order:
   - `AppendRecord` with index ≤ snapshot boundary → **skip** (the snapshot
     state covers it — G8 guarantees the state as of the boundary).
   - `AppendRecord` beyond the boundary → `logs.appendLog(...)` (sequential —
     no conflict walk needed on a fresh log).
   - `CommitRecord` → candidate for the committed reference.
3. Final committed reference = `min(last CommitRecord, replayed tail)` (always
   ≥ the snapshot boundary). Entries ≤ boundary: in the snapshot state.
   Entries in (boundary, tail]: in the replayed log. **Committed ≤ tail, and
   every entry up to the committed point is in the node's log** — the vote
   rule's committed clause is now backed by data the node holds.
4. **Boundedness:** the WAL suffix is bounded by the compaction trigger
   (`COMPACTION_TRIGGER_ENTRIES = 512`) + the 200-entry replication batch cap
   + in-flight — at most a few thousand records; replay is **streaming**
   (read one record, apply, advance — no bulk load), keeping the 320 m per-
   node heap budget intact.

### 5.4 Truncation (mirror the in-memory compaction)

- Leader compaction (`RaftNodeBehaviorLeader.java:750-755`, save-before-
  compact): after `logs.compact(boundary, payload)` succeeds,
  `walStore.truncateBefore(boundary)` — atomic (suffix rewrite to temp +
  rename, the `FileSnapshotStore` precedent).
- Follower adopt (S4 order, `RaftNodeBehaviorFollower.java:831-832`): same
  after `logs.compact(boundary, payload)`. Soundness: the G8 atomic install
  materializes the state as of the boundary in ONE critical section, so a node
  that adopts at B "holds" all entries ≤ B (as state) and may truncate them
  from its WAL; its committed reference becomes `max(B, own watermark)`.
- Full-install case (kept == 0): the WAL is fully replaced; the start point
  becomes the boundary.
- **Truncation failure → keep the old WAL.** Truncation is an optimization
  (replay stays correct — it just skips records covered by the snapshot); a
  failed truncation is a liveness-neutral no-op, never a safety event.

### 5.5 Wiring — opt-in (the watermark lesson, now a design principle)

- `RaftNodeImpl.walStore` (and `snapshotStore`) default to `null` → **exactly
  today's in-memory behavior**: the in-JVM test suite (617 tests, incl. the
  three cluster tests) keeps hermetic, non-persistent nodes — a **legitimate
  configuration** (a node that persists nothing), not a disabled fix.
- `NodeMain` wires `FileWALStore` **and** `FileSnapshotStore` when
  `node.dataDir` is set — reusing the opt-in seam the watermark attempt
  established (and keeping it: surefire runs every test class in ONE JVM
  sharing ONE cwd, so an always-on `<cwd>` store lets one test class's entries
  and committed frontier be **loaded** by a later class's fresh nodes — the
  shared-cwd failure that made the watermark opt-in; the in-JVM tests
  deliberately model non-persistent nodes).
- Jepsen deployment opts in: `docker-compose.jepsen.yml`
  `-Dnode.dataDir=/app/data` (one directory per node container; the container
  filesystem survives `docker kill`/`docker start` — proven by the watermark
  attempt's files).
- **Deployment note (documented):** a container *rebuild* (not just restart)
  loses `/app/data` unless it is a mounted volume — real deployments mount one.
  A node whose data dir is gone is a fresh node at EPOCH: honest, safe, and
  the same failure mode as today's restart (no worse).

### 5.6 Why this satisfies the §8.6 standing rule

The persisted state is (a) the node's **own log entries** — immutable once
committed, present or not present by data, and (b) the node's **own commit
watermark** — derived from entries it ack'd/committed, not from anything it
**observed**. Nothing persisted can refuse a candidacy or a read: the vote
gate is **unchanged** (tail clause + committed clause on in-memory references
that replay has made honest); there is no "once behind, always refuse" state,
because there is no behind-state at all — a node either holds its entries (and
reports a committed point backed by them) or it is fresh. Expiry is
unnecessary because persistence supplies only data, the kind of thing a node
legitimately keeps forever.

### 5.7 Correctness argument (the #7 scenario re-run under F2)

Setup from the RED forensics (postmortem §3): entry E@114073 committed (a
quorum acked it — under F2 each acker persisted E to its WAL **before**
ack'ing, so E is durable in ≥ 3 WALs). Nemesis kills n3/n5/n4; they restart.

- **n3/n4 replay:** E is in their WALs (they acked it) → after replay E is in
  their logs — committed if they had learned the commit, uncommitted if not;
  **either way their tail ≥ 114073**.
- **n2 (tail 114072, committed 114072) runs for the term:** the tail clause
  refuses it on n3 and n4 (their tails ≥ 114073 > 114072); only nodes whose
  replay left them behind may grant. n2 ≤ 2 of 5 — **no quorum**.
- **n1 (tail 114206, committed ≥ 114073, all backed by its own log)** is
  electable and wins; the read serves the committed value.
- **General form:** (i) a committed entry is durable in a quorum of logs
  (acked ⇒ durable in the acker; commit ⇒ durable in the committing quorum);
  (ii) no node forgets an entry it acked; (iii) therefore the election-quorum /
  commit-quorum overlap node holds the entry at vote time, and the up-to-date
  clause lifts it into the winner — the canonical leader-completeness proof,
  restored by the premise, not by a new gate.

**Defect #8 (2026-12-16, `two-kill-storm` RED) is closed by the same
argument.** In that RED the committed FLUSHALL survived only on the split-off
node-3 — its other two copies (node-4/node-5, quorum {3,4,5}) were wiped by
the kill, which is exactly the "forgets an entry it acked" that clause (ii)
forbids. Under F2 the restarted node-4/node-5 reload the FLUSHALL (tail
`(3,≥2025)`), **refuse** the behind node-2 (`(2,2008)`) on the tail clause, and
node-2 reaches at most {1,2} = 2 < 3 votes — no stale leader. (The alternate
fix, the `NETWORKING.md` 6.1 auto-reconnect — **landed 2026-12-17 (A1–A5),
ON by default: `design/AUTO-RECONNECT-SPEC.md`** (§7 carries the F2-vs-
reconnect tradeoff table) — closed the defect-#8 split shape by keeping the
group connected; its residual is the defect-#7 class this spec closes.) See
postmortem §10.4 and `JEPSEN.md` §7, #8.

### 5.8 Unchanged (scope discipline)

The defect-#6 vote rule and its 6 pins; the pre-vote `isUpToDate`; the G8
atomic-adopt and capture-coordinate machinery (and the G8 pins); the
compaction trigger and snapshot-transfer protocol; apply-then-ack; the
liveness witness gate; the heap budget (the WAL adds only a bounded buffer);
the checker, client, nemesis, and `negctl`.

### 5.9 Performance note (the watermark lesson, applied)

The hot path gains one buffered append + flush per replication batch (follower)
and per submit (leader), plus one commit record per commit advance. Flush ≠
fsync (page cache) — the write lands in the OS page cache at memory speed, and
`force()` (the physical-disk write) is default OFF, scoped to "survives
process/container restart" (the nemesis is `docker kill`, whose page cache
survives), not host crash. That per-batch flush-before-ack is the *minimum* I/O
the §3 invariant allows: the durability point is the ack, so the flush must
precede it, and deferring it past the ack is the §4 commit-time-only rejection;
the physical-disk writeback is background and asynchronous, not on the hot path
— so F2 adds no hot-path disk I/O. The 2026-12-16 re-run proved the earlier
collapse was election churn, not disk I/O — but because that distinction cost a
75-minute run to learn, **acceptance criterion A3 is an explicit throughput
guard** (§6). Note the page cache *delays* the physical write, it does not
remove it: on media with a finite write budget (SD card, consumer flash) the
deferred writeback still burns PE cycles, so the binding budget there is total
bytes-written, not hot-path I/O — see §5.10.

### 5.10 Design consideration: write endurance of the deployment target

Not all disks are meant to be write-heavy. The page cache delays physical
writeback; it does not remove it. On media with a finite write budget (SD
card, consumer flash) total bytes written over the device's life is a
first-order constraint, and F2's pattern — continuous small appends per
replication batch plus a bursty suffix-rewrite per compaction (write to temp
+ rename, the `FileSnapshotStore` precedent) — is among the heaviest an
append-only store has. The §5.9 answer is therefore correct for *latency* but
not for *wear*: on such media the binding budget is total bytes written, and
the mechanism that protects against restart loss also accelerates the
disk-death failure F2 does not protect against.

Consequences for the design:

- The F2 vs. safety-only-variant (§4) choice is partly a function of the
  target's endurance, not only of the invariant: on high-endurance storage the
  write cost is negligible; on low-endurance media it may dominate the
  device's life, and the trade shifts toward the no-per-node-write variant.
- A ring-buffer WAL (instead of truncation-rewrite) removes the heaviest
  pattern, the rewrite burst; that is the preferred store shape on any
  constrained medium.
- On a specific target, compare measured bytes-written/day at the real
  workload to the medium's endurance rating before committing — the number,
  not the hardware label, decides.

## 6. GOALS — implementation (the #7 closeout)

**Phases (each lands with its gate green, commit per phase):**

- **P1 — the store.** `WALStore` + `FileWALStore` + framing/CRC/torn-tail
  handling; `FileWALStoreTest` (append/flush/replay, atomic truncation, torn
  tail stops at the last complete record, empty/EPOCH WAL, header version).
  Detail spec + the live-write analysis: `F2-P1-WAL-STORE-SPEC.md`.
- **P2 — the write path.** Follower before-ack, leader submit, commit record
  at both commit sites; failure-mode tests: WAL failure **refuses** the
  ack/commit (safe), the node stays alive, subsequent commits proceed.
- **P3 — replay + truncation + the defect-#7 discriminator**
  (`RaftNodeDurableLogRecoveryTest`, in-process, the same convention as the
  prior campaigns' RED→GREEN tests):
  - **D1 (RED shape — no WAL):** a node that acked E, restarted → empty log,
    committed regressed → **grants** a behind candidate (reproduces the #7
    rubber-stamp).
  - **D2 (GREEN — WAL wired):** the same node after restart holds E (committed
    or uncommitted) → the **tail clause refuses** the behind candidate.
  - **D3 (liveness — no over-refusal):** a genuinely fresh node (no WAL, never
    held E) still **grants** an honest at-par candidate.
  - **D4 (at-par under replay):** candidate committed == the voter's replayed
    committed → **grants** (the defect-#6 at-par property preserved through
    replay).
  - **D5 (client safety):** a torn commit record at the WAL tail → the client
    future is **not** acked (fail-closed by ordering).
- **P4 — wiring + production claim.** `NodeMain` opt-in (WAL +
  `FileSnapshotStore` together); compose `-Dnode.dataDir=/app/data`; the
  in-JVM cluster tests stay GREEN (hermetic path); full gates.

**Gates (invariant, every phase):** `raftcache-server` module (all tests,
incl. the 6 defect-#6 vote pins, the 3 G8 pins, BUG-2 P1–P6) · `raftcache-core`
· full reactor 6/6 · `negctl` **PASS** (stale shape still rejected — the bar
is not vacuous).

**Acceptance criteria (the closeout bar — ALL must hold):**

- **A1 — safety (the decisive gate):** fresh cluster, **full `endurance-storm`
  re-run GREEN** — `:linearizability {:valid? true}`, `:failures []`; the
  29-key RED → 0.
- **A2 — liveness:** `:fail 0` on both axes (available throughout).
- **A3 — throughput guard (the watermark lesson):** sustained throughput
  within 20 % of the pre-fix RED baseline (108.8 ops/s → **≥ ~87 ops/s**); a
  repeat of the −62 % collapse is a REJECT, not a note.
- **A4 — no election storm:** max observed term and the grant/denial ratio in
  the node logs stay in the RED-run's normal range (the rejected fix hit
  ~20k terms and a ~5 : 1 denial dominance — either is a REJECT).
- **A5 — the recovery actually ran:** node-log evidence that restarted nodes
  replayed (seed boundary + replayed tail + committed reference) — a green
  verdict with zero replays is a vacuous pass.
- **A6 — heap:** no OOM at the 320 m per-node ceiling (bounded WAL buffer,
  streaming replay).

**Closeout sequence (the standing discipline):** RED→GREEN discriminator
(P3) → product fix (P1–P4) → module + reactor gates → `negctl` → fresh
cluster → **A1–A6** → postmortem (this spec's §3 invariant marked CLOSED, with
the run evidence) → commit (excluding `HANDOFF.md`) + push.

## 7. GOALS — H2 total-loss stage (after F2 is closed)

The stage `design/STRESS-CHAOS.md` has queued since 2026-12 as "blocked on
Follow-up #2":

- **Stage:** **total loss** — ALL 5 nodes die, then the cluster is brought
  back up. With no survivor holding committed state, recovery MUST come from
  disk (snapshot + WAL). This is the only stage that isolates the F2
  property — every H1-family stage (kill/partition/churn) had a survivor.
- **Nemesis shape:** `:total-loss` — kill all 5 → hold **T < 30 s** (the
  client's per-op retry deadline: ops in the window must be able to retry to
  `:ok` after recovery — a hold past the deadline would produce `:fail` data
  ops, a liveness RED under the driver contract, which the stage must not
  induce by construction) → start all 5 → settle.
- **Bar (the unchanged gate, new window):** WGL over the whole history
  **including the recovery window** — a write committed before the total loss
  must be readable with its value after recovery (the new disk-durability
  claim); zero `:fail`; the cluster commits new writes after recovery
  (liveness after total loss).
- **Acceptance:** suite GREEN on a fresh cluster (`:linearizability
  {:valid? true}`, `:failures []`, `:fail 0`); node-log evidence that **all
  five** nodes replayed (no survivor existed to re-replicate from — A5-style
  evidence, all nodes); throughput/latency recorded; then
  `design/STRESS-CHAOS.md` §5/§6 updated: disk durability moves from "out of
  scope — no disk sink to test" to **scoped: committed data survives total
  node loss (process restart), disk sink = WAL + snapshot**.
- **Ordering:** strictly after F2's closeout A1–A6 is GREEN — H2 without F2 is
  a vacuous RED (there is nothing on disk to recover from).

## 8. Risks / open questions

- **fsync default OFF** (page-cache durability only). Justified by the
  nemesis (`docker kill`) and the documented scope. If a host-crash
  durability claim is ever required, this becomes a documented policy flip —
  with a throughput re-measurement against A3.
- **Record format versioning:** the file-local header (magic + version) makes
  a future format change detectable; the payloads reuse the frozen `RaftLog`
  / `TermIndex` protobufs — no wire oneof allocation needed (1–24 stay frozen).
- **Shared-cwd surefire hazard:** handled by the opt-in (§5.5); the
  discriminator and store tests use temp directories.
- **Replay cost at a large suffix:** bounded by the compaction trigger
  (512) + batch cap (200) + in-flight — acceptable under A6; re-measure if the
  trigger ever grows.
- **Disk retention:** one WAL + one snapshot per node (the store is
  latest-only, truncation follows compaction) — bounded; the container's
  `/app` is writable (proven by the watermark attempt's files).
- **Torn writes mid-record:** handled by CRC-bounded replay + the
  commit-before-ack ordering (D5 pins it).

## 9. References

- `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` (§3 root cause, §7–8 the
  rejection and mechanism, §9 revert state)
- `design/HIGHER-STRESS-STORM-SPEC.md` §5 (both runs), §6.4 (the verdict)
- `design/JEPSEN.md` §7 (defect #7 ledger entry, 2026-12-15/16)
- `design/ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14.md` §8.6 (the standing
  rule), §7 (closeout discipline)
- `design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md` (the adopt invariants F2
  relies on, unchanged)
- `design/STRESS-CHAOS.md` §5 (durability scope), §6 (H2)
- `SCOPE.md` (repo root) Follow-up #2 (the deferral and clarified intent)
- Code: `RaftLogs.java`, `RaftNodeImpl.java` (`startInternal`,
  `seedFromSnapshotStore`), `RaftNodeBehaviorFollower.java`
  (`onAppendEntries` ack path, `onInstallSnapshot` S4, the vote gate
  `onVoteRequest`), `RaftNodeBehaviorLeader.java` (`updateCommittedIndex`,
  compaction `:722-770`, `onCachePut` submit path), `FileSnapshotStore.java`
  (the durable-write precedent), `FileSnapshotStoreTest.java` (the test
  precedent), `raftcache-core/src/main/proto/wire.proto` (`RaftLog` :138,
  `TermIndex` :46)
