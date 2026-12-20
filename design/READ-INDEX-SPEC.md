# Read-Index (spec)

**Status:** **LANDED 2026-12-19 — the default read path** (the A4 gate, §6,
passed and the default flipped per §5.5). Branch `finish`: A1 `fc4f542`,
A2+A3 `cd5d1ba`, the A4 gate `07783c8` (`docker-compose.jepsen.yml` flag ON;
full battery GREEN, `negctl` PASS, `two-kill-storm` residual only in the
documented defect-#7 shape — 4 keys, converging, no lost writes, strictly
narrower than the pre-read-index 25–34 band; zero read entries in the log,
node-log evidence in that commit), the closeout `7f257fb` (default ON,
opt-out flag, docs to the final state; 675 tests green). Reads are
leader-committed and linearizable **by default** via read-index (fresh
quorum-confirmation round + local committed state, no per-read log entry, no
clock assumption); `-Dnode.readIndex=false` is the opt-out to the
reads-via-Raft log-entry path (`JEPSEN.md` §6, still strictly linearizable).
This is the read-path item tracked across the REMOTE-CLIENT track (parent
§4.1, B §B5, C §6, D §6): reads were **already linearizable** (reads-via-Raft,
`JEPSEN.md` §6, landed 2026-12-09); this spec removes the per-read
committed-log-entry cost while keeping the no-stale-read guarantee.

**Context documents (read in order):**
- `design/JEPSEN.md` §6 (reads-via-Raft: the current model, authoritative)
  and §7 (the defect ledger; the A5 residual shape recorded under
  `AUTO-RECONNECT-SPEC.md` §6/A5).
- `design/AUTO-RECONNECT-SPEC.md` — the style template, the flag/rollout
  pattern (A1–A5) this spec mirrors, and the defect-#8 shape this spec's
  freshness gate must keep closed.
- `design/REMOTE-CLIENT.md` §4.1 (the cross-cutting read-consistency item,
  as originally scoped), `REMOTE-CLIENT-B-CLIENT-RPC.md` §4.3/§B5,
  `REMOTE-CLIENT-C-LEADER-FORWARDING.md` §6,
  `REMOTE-CLIENT-D-PROCESS-BOUNDARY.md` §6 (the deferral entries this spec
  re-scopes).
- Code: `RaftNodeBehaviorLeader.java` (leader read at `onCacheRead`,
  heartbeat loop, `updateCommittedIndex`), `RaftNodeBehavior.java`
  (non-leader read), `NodeConnectionOutboundImpl.java` /
  `NodeCommunicationState.java` (witness + verified-match machinery),
  `RemoteCacheClient.java` (read hop + NOT_LEADER rotation),
  `negctl.clj` (the gate that must stay a hard reject).

## 1. The demonstrated cost (code facts)

Reads are **leader-committed, linearizable** — a read is a read-only log entry
that commits by majority and is acked after apply, with the value **pinned at
the read entry's own apply position** (the KILL-LEADER READ-VALUE-PIN fix,
2026-12-09):

1. **Every read costs a committed log entry.**
   `RaftNodeBehaviorLeader#onCacheRead` submits a `KeyDataReadInput` via
   `self.submit(...)`; the future completes only after commit-by-majority AND
   apply. `JEPSEN.md` §6 records the cost: *"read throughput bounded by commit
   throughput."*
2. **Read entries bloat the log and every replay.** Each read consumes a log
   index, advances `lastApplied`, is replayed by a follower on recovery, and
   interacts with the snapshot/compaction boundary machinery
   (`SNAPSHOT_TRIGGER_ENTRIES`, `COMPACTION_TRIGGER_ENTRIES`) — a high-read
   workload pushes the compact/replay cycle for entries that carry no state.
3. **The value-pin machinery exists solely for this path.** The bridge must
   pin the key's value at the read entry's apply position and stash it on the
   entry (`StateMachineBridge.applyLog`, `G8AppliedStateConsistencyTest`,
   `StateMachineBridgeTest` read-entry tests), and the leader's read handler
   must serve the pinned value (never the live map at ack time — the
   READ-VALUE-PIN bug) or fail closed.
4. **The pin leaves a WGL-ordering residual.** The read's linearization point
   is fixed at the read entry's commit index *before* the response is sent.
   A write that commits after the read entry but whose client ack lands before
   the read's response forces (under the WGL checker) a read-after-write
   ordering the pinned value violates. The 2026-12-18 `two-kill-storm`
   residual (34/50 invalid keys, *all* the stale-read shape "a `:ok` read
   after a newer `:ok` write", recorded under `AUTO-RECONNECT-SPEC.md` §6/A5)
   is exactly this shape in the post-heal storm window. A mechanism whose
   linearization point is *the response itself* removes this class
   structurally (see §5.4).
5. **The confirmation machinery the fix needs already exists.** The leader
   heartbeats every 50 ms (`heartbeatTimeoutMillis`); every live follower
   acks within the witness window (`isCommitWitness`, 200 ms,
   `NodeConnectionOutboundImpl`); every connection carries a forward-only
   **verified match index** (the WGL fix, 2026-12-13: a position the leader
   checked against its own log) that the commit quorum already counts
   (`updateCommittedIndex`); the leader's own state is **exactly the committed
   state** (commit → synchronous apply → client ack, the apply-then-ack
   ordering). A fresh confirmation round is a *reuse* of all of it.

**The cost in one sentence:** reads are already safe; each one still buys its
safety with a log entry, a replay, a pin, and a commit-ordering window — all
four removable.

## 2. What read-index is / is not

**Is:** a **leader-only, flag-gated** read path: a read arriving at the leader
runs a **fresh quorum-confirmation round** — the existing heartbeat/ack
machinery proves, *after the read arrives*, that a majority of the cluster is
live and verified at the leader's committed position — and then the leader
serves the key from its **local committed state** (`cacheReader()`). No log
entry, no apply, no pin, no index consumption.

**Is not (hard scope, per the standing rules):**
- **No follower read serving.** The non-leader handler stays exactly as it is
  (`RaftNodeBehavior#onCacheRead` → NOT_LEADER + leader hint; the client
  re-targets). The confirmation/serve logic lives on the leader only —
  the smallest surface, and the follower path is the shape that closed the
  local-serving hole.
- **No new wire message, no new frame, no new oneof case.** The round rides
  the existing `AppendEntries` heartbeat frame the leader already sends; the
  follower's existing `AcknowledgeEntries` reply is the ack. `wire.proto`'s
  frozen oneof 1–24 (incl. `RaftLog.key_data_read = 8`, which stays for the
  flag-OFF path and mixed-version clusters) is untouched.
- **No new thread.** The round is evaluated on the node's existing
  single-threaded executor (`RaftNodeImpl.nodeExecutor`,
  `ScheduledThreadPoolExecutor(1)`), at the existing 50 ms heartbeat
  granularity.
- **No clock assumption.** Freshness is an *ordering* fact (an ack that
  landed after the round started), never a wall-clock expiry. This is the
  whole reason the lease candidate was rejected (§4).
- **No changes to the checker, the client, the nemesis effect functions, or
  `negctl`.** The bar that RED'd the pre-reads-via-Raft tree is the bar that
  adjudicates this one; `negctl` must still hard-reject the stale-read shape.
- **No vote-rule change, no gate, no persistent state.** The round compares
  only the leader's existing per-connection book-keeping
  (`verifiedMatchIndex`, `lastEntriesAcknowledged`, `isDead()`); it adds
  nothing a node remembers.
- **Not a safety fix for defect #7** (restarted-voter committed-reference;
  in-memory-log catch-up limit) — F2 remains the closer there. This item is
  independent of F2 and of auto-reconnect.

## 3. The invariant (one sentence)

**A read is served only at a moment when a majority of the cluster — the
leader plus live peers verified to hold the leader's committed log position —
has acknowledged the leader *after the read arrived*, so the value served is
committed state that every future leader must hold, and the read's
linearization point is the moment of service, not an earlier log position.**

## 4. The candidate mechanisms (the decision, and why)

| Mechanism | Per-read cost | Log bloat / replay | Clock assumption | Stale-read window | Jepsen-safe? |
|---|---|---|---|---|---|
| **Reads-via-Raft (current)** | 1 quorum RTT + apply | Yes (read entries) | None | None (fails on minority) | Yes |
| **Read-index (this)** | 1 quorum round (fresh) | **No** | **None** | **None** (fails on minority) | **Yes** |
| **Lease** | Amortized (cheapest) | No | **Yes** (wall-clock) | **Residual window after partition loss** | **Likely NO** |

**Read-index = fresh quorum-confirmation round per read, then serve local
state. Lease = "I confirmed at time T, valid until T+W, serve locally"
(reusing an *old* confirmation).** The two are the same idea at different
freshness, and freshness is the whole game.

### 4.1 Why the lease is rejected (the concrete failure — defect #8's mode)

3-node cluster A (leader) / B / C — the exact shape Jepsen's
partition + failover nemeses probe:

1. A commits `k=1`; all nodes hold `k=1`. A's last confirmation was at this
   moment — its lease window is open until `T + W`.
2. A partitions from {B, C} — **A is now a minority**, can no longer commit.
3. {B, C} elect C. A client writes `k=2` to C; C commits with B. `k=2` on B,
   C; **A still `k=1`**.
4. A client reads `k` from **A** (the ghost):
   - **Lease:** "I confirmed at step 1, window still open" → serves stale
     `k=1`. **VIOLATION** (should be 2).
   - **Read-index:** a fresh round can't get a majority ack from {B, C} — they
     now hold a higher term and **refuse** A's lower-term append → no majority
     → **the read fails** (NOT_LEADER shape, the client rotates). ✓
   - **Reads-via-Raft (now):** can't commit the read entry (no quorum) →
     **the read fails**. ✓

The lease reintroduces exactly the limbo stale-read that reads-via-Raft
closed: its safe window is the residual lease after it loses quorum, and
`partition` + `kill` are precisely the nemeses that hit it. Shrinking `W`
only pushes the cost back toward read-index without gaining safety. A lease is
acceptable only if bounded staleness is acceptable — which contradicts the
"no stale read, ever" bar the linearizability checker enforces.

### 4.2 Why read-index is the right lever

- **Safe:** fresh round per read → a ghost that can't reach quorum can't
  complete it → **the read fails, it never serves stale.** No clock
  assumption; no residual window.
- **Cheaper than today in the ways that matter:** removes the log entry, the
  apply, the consumed index, the follower replay, and the value-pin logic.
  (Same one quorum round-trip as today — read-index does **not** cut per-read
  RTT; the honest framing is "removes log-entry overhead and the
  commit-ordering residual", not "faster". The real RTT win was the lease,
  and that's the unsafe one.)
- **Smaller surface than reads-via-Raft:** one proven quorum-round mechanism,
  reused; no second read-entry type to plumb through log/apply/bridge/
  snapshot.

Read-index is the only candidate that is **both** Jepsen-safe **and** an
actual optimization over the current model.

### 4.3 Framing note

The original user phrasing — *"assert by the next heartbeat cycle it's still
current, then respond without further weight on the commit log"* — **is**
read-index ("assert it's *still* current" = a *fresh* confirmation). This spec
implements that wording, not the lease reading of it.

## 5. Design

### 5.1 The round (leader-only)

A read arriving at the leader (`RaftNodeBehaviorLeader#onCacheRead`, the
flag-ON branch) starts a **confirmation round**:

1. **Snapshot the bar:** `roundStart = now`; `required = logs.getCommittedTermIndex()`
   (the leader's committed position at round start); `quorum =
   clusterTopology.getMajorityCount()`.
2. **Elicit fresh acks (no new traffic needed):** the leader's heartbeat loop
   already sends an empty-entries `AppendEntries` to every live, bound
   replica every 50 ms and already re-probes connections that have not
   acknowledged; live followers reply with `AcknowledgeEntries` carrying
   their real tail. The round simply *waits for the proof the loop is
   producing* — no forced pass, no new frame, no pacing interference. (If the
   loop is ever restructured, the round's requirement is "acks keep arriving
   while the cluster is healthy" — pinned in A1, see §6.)
3. **Evaluate, on the node executor, every ~50 ms until the deadline:** the
   round **confirms** iff

   ```
   1 (the leader itself — it always holds its own committed log)
     + count(c : !c.isDead()
             && c.getVerifiedMatchIndex() ≥ required      // term-first
             && c.getLastEntriesAcknowledged() > roundStart)
     ≥ quorum
   ```

   - `verifiedMatchIndex` is the WGL-fix projection: a position the leader
     *checked against its own log* (a success ack whose tail the leader
     contains, or a completed snapshot install). A refusal ack stamps
     liveness but verifies nothing — correctly excluded here, exactly as the
     commit path excludes it from verification.
   - **The `> roundStart` freshness test is the load-bearing term.** A witness
     whose last ack *predates* the round is not proof the cluster is
     connected to this leader *now* — the ghost scenario of §4.1 has exactly
     such stale-acked peers (their acks may even sit inside the 200 ms
     `isCommitWitness` window). A peer that has since voted for a higher-term
     leader **refuses** the leader's fresh lower-term append, so it never
     contributes a post-`roundStart` ack: the round fails, the read fails.
   - Catch-up peers (mid snapshot-install) count only at their verified
     position, as in the commit path: one verified past `required` counts;
     one still at the epoch does not.
4. **Deadline:** `READ_CONFIRM_TIMEOUT_MS` (candidate 500 ms; package-visible,
   test-shrinkable) — ≫ the healthy ack cadence (50 ms tick + sub-ms RTT in
   this cluster; a few ms on a real network), ≪ the client's 10 s per-request
   budget, so a failed read still leaves the client time to rotate to the
   next candidate. On deadline, or on leader step-down
   (`isTerminated()` mid-round), the round **fails**.

**Why a fresh-acked quorum proves the serve is safe** (the argument the
checker will hold us to):

- Each counting witness *verified-holds* every entry at or below
  `required` (accepted them; committed entries are never overwritten — the
  standard Raft safety argument, which the commit path's witness gate keeps
  applicable). The leader holds them all.
- The round's confirming set (leader + fresh-acked witnesses) is a majority;
  any subsequently elected leader's vote quorum intersects it. The overlap
  member either is the leader (the new leader was shown the leader's log at
  vote time) or is a verified witness (holds the entries; the new leader's
  log is at least as up-to-date as the witness's at vote time). Either way
  the new leader holds every entry ≤ `required`.
- `required` is a *committed* position (it was committed under the same
  witness gate before the round started), so the value served from it is a
  value in the true total order — a linearizable outcome at service time.

### 5.2 Serving

On confirmation, the leader serves the key from its **local committed state**:
`self.cacheReader()` — the function `DistributedCache` wires to
`key -> partitionMap.getData(key).orElse(null)`.

- The leader's `PartitionMap` **is exactly the committed log state**: every
  commit goes through `updateCommittedIndex()` → synchronous
  `LogsCommitted` publish (apply) → `notifyCommitted` (client ack), all on
  the node executor. No uncommitted entry can be in the map; no committed
  entry can be out of it.
- **No pin, no index book-keeping:** the value is sampled at service time,
  after the round. The pin machinery (§1.3) stays in the tree untouched as
  the flag-OFF path.
- A leader whose `cacheReader()` is `null` (a test double with no state
  machine) **fails closed with NOT_LEADER** (the retryable shape), not
  "not-found" — a missing reader must not be answered with fabricated misses.

### 5.3 The failure shape (unchanged for the client)

Round failure (no quorum by the deadline, step-down, partition) → the leader
replies **`NOT_LEADER`** — the exact shape the current read path already uses
when a read entry fails to commit, and the exact shape the non-leader path
uses. The client's existing `readHop` machinery (abandon the leadership
claim, follow the hint if named, rotate to the next candidate, each node
dialed ≤ once, surface the typed failure when none remain) does the rest,
unchanged. On the minority side of a partition the read therefore **fails** —
never serves stale — exactly as it does today.

**No client changes. No wire changes. `negctl` untouched.**

### 5.4 Why the WGL residual class goes away (testable in A4)

With reads-via-Raft the read's linearization point is fixed at the read
entry's commit index *before* the response is sent; a write that commits
after the read entry but acks before the read's response is a WGL violation
the pinned value cannot satisfy (§1.4) — the A5 residual shape.

With read-index the serve is an **atomic step on the single node executor**,
serialized against the write's commit→apply→notify (also one executor step):

- write step before read step → the served state **includes** the write, and
  the write's ack already went out → read-after-write sees the write ✓
- read step before write step → the served state excludes the write, and the
  read's reply is already on the wire → the read legally linearizes before
  the write ✓

Either interleaving is WGL-legal *by construction*, so the
"read responded after a newer write's ack but returned the older value"
class cannot form. **A4 must confirm this empirically** (the two-kill-storm
gate); if the residual persists in the *defect-#7* shape (kill-wipe /
in-memory catch-up limit) rather than this one, it is documented per the
standing residual rule, F2 being its closer.

### 5.5 The flag (mirrors auto-reconnect A1→A5)

- `RaftNodeImpl#readIndex` (volatile), `RaftNode#setReadIndex(boolean)`
  (default no-op) + `RaftNode#readIndex()` (default `false`),
  `-Dnode.readIndex` read in `NodeMain` — the exact pattern of
  `autoReconnect` (`NodeMain.java:196-198`, `RaftNodeImpl.java:893-898`).
- **A1–A3: default OFF = zero behavior change.** The read-entry path
  (`KeyDataReadInput` submit + pin) is untouched and remains the default;
  the flag-ON path is additive. The IT-assertion lesson holds: flag OFF must
  leave every existing read assertion green.
- **A4: the gate runs with the flag ON** (`docker-compose.jepsen.yml` states
  `-Dnode.readIndex=true` explicitly, the way it states
  `-Dnode.autoReconnect=true`).
- **A4 closeout (parity proven): default flips to ON; the flag becomes the
  opt-out** (`-Dnode.readIndex=false`), and the flag-OFF pins (the
  read-entry bridge tests, G8) set the flag **explicitly** (explicit opt-outs,
  not implicit defaults) — the A5 pattern.
- Mixed-version clusters are safe: the flag is per-node; a flag-OFF leader
  still emits read entries (the wire type stays frozen in use), and a
  flag-ON leader's round uses only heartbeats, which every follower version
  already acks.

### 5.6 What it removes vs today (flag ON, steady state)

- No `KeyDataReadInput` entry per read — no consumed log index, no `lastApplied`
  advance, no follower replay of reads, no compaction-boundary interaction.
- No apply of a read entry; no value pin consulted.
- No read entry in the log under a read workload (A3 evidence).
- Retained (flag-OFF path + wire): the `KeyDataReadInput` type, the
  `RaftLog.key_data_read = 8` oneof case, the bridge's read-entry apply,
  the pin logic, `G8`'s read-entry pins — all still exercised by their
  existing tests with the flag OFF.

## 6. GOALS — implementation (phases, each with a green gate)

> The gate battery for every phase: `mvn -o -B install` (all modules) full
> suite GREEN; existing pins (BUG-2 P1–P6, G8, the 6 vote-rule pins, the
> read-entry bridge tests) unchanged with the flag at its default.

**A1 — the round primitive + the flag-gated read path.**
`confirmReadQuorum(deadline)` on the leader (the §5.1 evaluation, executor-
scheduled at heartbeat granularity, no new thread); the flag-ON read branch
(round → serve-or-NOT_LEADER); the flag-OFF branch is *exactly* today's
read-entry path. **Pins** (new unit tests, same package):
1. healthy 3-node: a round started after fresh heartbeat acks confirms (self +
   ≥ 1 verified witness past `required`);
2. **the ghost discriminator:** a witness whose `lastEntriesAcknowledged`
   sits *inside the 200 ms witness window but before `roundStart`* (and no
   fresh acks arrive) — the round must **fail** (this is the §4.1 lease-shape
   ghost, and it fails here *despite* passing `isCommitWitness(now)`);
3. minority partition: no quorum by the deadline → round fails → NOT_LEADER
   reply (never a served value);
4. leader step-down mid-round → round fails;
5. single-node cluster: self alone satisfies quorum 1 → confirms immediately
   (reads keep working on a single-node cluster, flag ON);
6. the non-leader path is byte-for-byte unchanged (NOT_LEADER + hint; the
   existing pins stay).
**Gate:** full suite GREEN with the flag OFF by default (zero behavior
change).

**A2 — serve-from-local + the failure path, end-to-end.**
The §5.2 serve (incl. the null-reader fail-closed pin); the NOT_LEADER
failure path through the client's existing rotation (a minority-side read
fails, rotates, and succeeds on the leader when one is reachable — a wire-
level IT, flag ON). **Pins:** read-your-own-write under flag ON (an acked put
is visible to a subsequent get on the leader — the confirmed position includes
it); a miss returns not-found, not an error; the concurrent-write ordering of
§5.4 (a read whose round confirms *after* a write's commit serves the new
value — the unit-level form of the A5 residual shape). **Gate:** full suite
GREEN (flag OFF); the new flag-ON ITs GREEN.

**A3 — zero read entries in the steady state (flag ON).**
Under a read-heavy wire workload with the flag ON: the leader emits **zero**
`KeyDataReadInput` entries (node-log evidence: no "submitting the read entry
to the commit log" lines; the log index advances only with writes), and the
bridge's read-entry apply path is never exercised (flag-OFF evidence path
untouched). **Gate:** full suite GREEN; the read-entry pins (bridge tests,
G8) green with the flag OFF — the removal is of the *path*, not of the
mechanism.

**A4 — the Jepsen gate (flag ON) + the default flip.**
`docker-compose.jepsen.yml` states `-Dnode.readIndex=true`; fresh `up -d`
before the suite (the standing harness rule: full reset after any
aborted/partition run; never abort mid-partition; teardown after; RED-run
node logs archived to the run dir's `node-logs/`):
1. the **`all` battery (11 suites) GREEN** under the WGL/Register
   linearizability checker;
2. **`negctl` PASS** — the stale-read shape still hard-rejected, the valid
   shape still accepted (the gate must stay a hard reject; never weakened);
3. **`two-kill-storm` GREEN** — the §5.4 hypothesis: read-index structurally
   removes the A5 residual shape ("a `:ok` read after a newer `:ok` write");
   if a residual persists it must be the *defect-#7* shape (kill-wipe /
   in-memory catch-up limit) and is documented per the standing residual
   rule, F2 remaining its closer;
4. node-log evidence per §5.6 (zero read entries in the log);
5. BUG-2 P1–P6 + G8 + the 6 vote-rule pins unchanged (flag OFF).
**Closeout (after GREEN, same commit series):** flip the default to ON
(`RaftNodeImpl#readIndex` default `true`; `NodeMain` default ON,
`-Dnode.readIndex=false` restores the read-entry path); the flag-OFF pins set
the flag explicitly; the stale doc lines of the HANDOFF §3.2 list (and the
`RemoteCacheClient` class javadoc) updated to the final state: *reads are
leader-served, linearizable, by fresh quorum confirmation (read-index) — no
per-read log entry, no clock assumption; the read-entry path remains the
documented opt-out.*

## 7. Tradeoffs

| Dimension | Read-index (this) | Reads-via-Raft (current) | Lease (rejected) |
|---|---|---|---|
| **Per-read cost** | 1 fresh quorum round (acks the heartbeats already elicit) — 1 RTT class | 1 quorum commit + apply + pin | amortized (cheapest) |
| **Log** | no entry, no replay, no index consumed | a committed entry per read | none |
| **Clock** | none (ordering-based freshness) | none | **wall-clock expiry** |
| **Stale-read window** | none (fails on minority) | none (fails on minority) | **residual after partition loss** |
| **WGL ordering** | serve-time linearization (§5.4) — the A5 residual class removed structurally | pin at commit index — the A5 residual shape exists | n/a (rejected) |
| **Failure on minority** | NOT_LEADER after `READ_CONFIRM_TIMEOUT_MS` (≤ 500 ms candidate) | NOT_LEADER after the submit budget | **serves stale** |
| **Behavior-change surface** | the steady-state read path, flag-gated (OFF = zero change) | — | — |
| **Leaves open** | defect #7 (F2) | the A5 residual (defect #7-class trigger + pin-ordering shape) | — |

**Honest framing:** read-index does not make reads *faster* (same quorum
round-trip class); it makes them *cheaper* (no log entry, no replay, no pin),
*smoother* (no commit-ordering residual), and *smaller* (one reused
mechanism instead of a second entry type). The lease was the faster one — and
the unsafe one (§4.1).

## 8. Risks / open questions

1. **Deadline tuning.** 500 ms candidate: ≫ healthy ack cadence (50 ms tick
   + RTT), ≪ client budget (10 s) and ≪ the Jepsen `invoke!` retry budget
   (30 s). Re-tune against a real network (cross-host RTTs are no longer
   sub-ms) before any multi-host claim — same rule as the auto-reconnect
   backoff constants.
2. **Heartbeat-loop dependence.** The round assumes the existing 50 ms loop
   keeps eliciting acks while the cluster is healthy (the RC2 fix keeps it
   alive even when `replicas` empties). If that loop is ever restructured,
   the round must keep getting fresh acks — the A1 "confirms on a healthy
   cluster" pin is the guard, and the round's requirement ("acks keep
   arriving while healthy") must be stated wherever the loop changes.
3. **GC pauses vs freshness.** A long STW on a witness looks like "no fresh
   acks" — the round simply waits and, past the deadline, fails the read
   (NOT_LEADER, retryable). Bounded and honest: a read that can't confirm is
   a read that isn't served. No channel is torn down by the round (contrast
   the auto-reconnect eviction path, which *does* act on staleness).
4. **Catch-up witnesses.** A mid-install peer verified past `required`
   counts; one at the epoch does not (§5.1). In a storm where the commit
   point itself is capped, reads that can't confirm fail — consistent with
   the cluster not being able to commit. Fail-closed, no new gate.
5. **Clock nemeses.** The harness runs kill + partition nemeses (no
   `clock-jump` effect in this tree); the mechanism is clock-free by
   construction, so a clock nemesis has nothing to grab — the lease's
   exposure, not read-index's.
6. **Mixed versions / rollbacks.** The wire type stays (frozen oneof), the
   flag-OFF path stays live, and the flag-ON round is heartbeat-only — a
   mixed flag fleet interops; rolling back is a flag flip.
7. **Never weaken the gate.** `negctl` stays a hard reject; the suites keep
   the `knossos.model/register` + `jepsen.checker/linearizable` bar. A GREEN
   under a softened bar is a RED.

## 9. References

- `design/JEPSEN.md` §6 (reads-via-Raft, authoritative; the cost recorded at
  §6 "read throughput bounded by commit throughput"), §7 (defect ledger)
- `design/AUTO-RECONNECT-SPEC.md` (style template; the A1–A5 rollout pattern
  this mirrors; the A5 residual shape §5.4 targets)
- `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §10.4 (defect #8: the
  ghost shape §4.1 keeps closed)
- `design/REMOTE-CLIENT.md` §4.1; `REMOTE-CLIENT-B-CLIENT-RPC.md` §4.3/§B5;
  `REMOTE-CLIENT-C-LEADER-FORWARDING.md` §6; `REMOTE-CLIENT-D-PROCESS-BOUNDARY.md` §6
  (the deferral entries re-scoped by this spec)
- Code: `RaftNodeBehaviorLeader.java` (`onCacheRead` read path,
  `appendEntries` send loop + probe, `updateCommittedIndex` quorum
  projection, `onAcknowledgeEntries` verified-match + liveness stamps),
  `RaftNodeBehavior.java` (non-leader `onCacheRead`),
  `NodeConnectionOutboundImpl.java` / `NodeCommunicationState.java`
  (`isCommitWitness`, `getVerifiedMatchIndex`, `isCatchingUp`),
  `RaftNodeImpl.java` (single-threaded `nodeExecutor`, the `autoReconnect`
  flag pattern, `cacheReader`), `RemoteCacheClient.java` (`readHop`,
  NOT_LEADER rotation), `negctl.clj` (the hard-reject gate)
- `jepsen/src/clj/raftcache/tests.clj` (`two-kill-storm`, the `all`
  battery), `jepsen/src/clj/raftcache/client.clj` (the 30 s `invoke!`
  retry budget the failure shape must fit)
