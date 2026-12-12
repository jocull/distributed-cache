# revert-from-retry Linearizability Post-Mortem — 2026-12-10

**Status: FIXED — the Jepsen gate was correct; the product bug is fixed (§9).**
Recorded on `finish` after the 46-run campaign (DEBUG **off**) RED'd the
`double-kill` and `mixed` suites. Both REDs share one shape, proven below: a
client's committed write had its ack lost across a failover; the client retried
the *same logical write* and the retry was applied as a **fresh log entry after
an intervening write**, reverting the register to the older value. The leader
then served that reverted value to a reader — including, in both REDs, the very
client that had just committed the newer value (a read-your-writes violation).

**Runs analyzed (the two post-fix REDs of the campaign):**
- `jepsen/jepsen-data/double-kill/2026-12-09T23:34:11.727580537-05:00/` — key 3,
  proven in §1.
- `jepsen/jepsen-data/mixed/2026-12-09T23:55:40.456041683-05:00/` — key 2, the
  corroborating second instance (§2).

5-node Docker cluster (`node1`–`node5`, 127.0.0.1:9101–9105), Jepsen 0.3.16,
bar = WGL write-linearizability over the Knossos `Register` model, per key,
validating both writes and read return values. Nemesis ceiling for this service
is **two concurrent kills** (quorum 3/5); `double-kill` and `mixed` run exactly
at that edge.

**Verdict: RED (a genuine product defect, not a harness artifact).** In both
runs WGL reports one key non-linearizable; the contradiction is hand-reproducible
from invoke/ok times (single client clock) plus return values. The `negctl`
negative control (unchanged) still hard-rejects an identical stale-read shape and
passes the valid one, so the bar that RED'd is the same bar that adjudicates the
defect class.

> **DEBUG caveat (why the campaign, not a debug run, is the evidence):** the
> scoped `jepsen/logback-debug.xml` profile changes run timing. With it mounted,
> `double-kill` produced 8+ spurious GREENs (2026-12-10 04:11–04:15 dirs); with
> it **off** — the campaign's configuration — `double-kill` RED'd 7/8 and `mixed`
> RED'd 1/12. Final verification must be DEBUG off.

---

## 1. The violation (double-kill, key 3 — proven)

Nemesis for the run (server `kill`/`start`, from the history):

| t (s)  | action        |
|-------:|---------------|
| 0.456  | kill `node5`  |
| 1.110  | kill `node3`  |
| 5.427  | start `node5` |
| 5.672  | start `node3` |
| 10.012 | kill `node5`  |
| 10.359 | kill `node1`  |
| 14.651 | start `node5` |
| 14.924 | start `node1` |

Data ops for key 3 (P4/P5 are Jepsen client *processes*; `ns` is
`System.nanoTime` on the one client JVM, so all comparable):

| op             | proc | invoke (s) | ok (s)     | value |
|----------------|------|-----------:|-----------:|-------|
| `write 244`    | P5   | **0.486**  | **10.771** | 244   |
| `write 743`    | P4   | 10.703     | **10.749** | 743   |
| `read`         | P4   | 10.749     | **10.770** | **244** |
| `write 875`    | P4   | 10.770     | 10.795     | 875   |

The read-your-writes fact (a client issues its next op only after observing the
prior `ok`):

```
P4: write743 (ok 10.749) < read (ok 10.770)
```

So P4 committed `743` and then, reading the key it had just written, observed
**244** — the value of *P5's* write, whose own commit (`ok 10.771 s`) is
**~1 ms after** P4's read. In Raft terms the served value (244) is ordered
**after** the read's linearization point in client-commit order. WGL's own
counterexample agrees: linearizing the read gives register state `{value 244}`
against a preceding write of `743` → `#knossos.model.Inconsistent{:msg "743≠244"}`
(`:op` index 52, `:previous-ok` = `write 743` index 46, `results.edn`).

**No linearization exists** for key 3. The register reverted `743 → 244`.

## 2. The corroborating instance (mixed, key 2)

Same shape, different nemesis (`kill node4` @0.253 s / `start` @2.737 s;
`partition [node1 node2]` @4.980 s; `kill node5` @11.938 s / `start` @14.262 s):

| op             | proc | invoke (s) | ok (s)     | value |
|----------------|------|-----------:|-----------:|-------|
| `write 541`    | P3   | **0.405**  | **10.565** | 541   |
| `write 703`    | P2   | 10.507     | **10.551** | 703   |
| `read`         | P2   | 10.551     | **10.576** | **541** |

P2 committed `703` (ok 10.551 s) and then read **541** — P3's value, whose own
commit (`ok 10.565 s`) is after P2's read. WGL counterexample: read `541`
(index 95, ok 10576477288 ns) vs preceding `write 541` (index 92) and
`write 703` on the final path (`results.edn`).

Both REDs: **the same client that committed the newer value read the older
value back.** The anomaly is server-side (a served value at the wrong durable
position), not a harness artifact.

## 3. Evidence

- **The stale value's writer had a ~10 s op.** double-kill: P5 `write 244`
  spanned `10.771 − 0.486 = 10.285 s`; mixed: P3 `write 541` spanned
  `10.565 − 0.405 = 10.160 s`. Both are just over
  `RemoteCacheClient.DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(10)` — the
  client's own per-request bound firing, then a retry.
- **Both straddled a failover.** double-kill: `node5`+`node3` killed at 0.456 s
  / 1.110 s (both before P5's 244 could ack at 10.771 s). mixed: `node4` killed
  at 0.253 s (before P3's 541 acked at 10.565 s), plus a live partition of
  `node1`/`node2`.
- **Not a clock artifact:** all timestamps are on the one client JVM
  (`System.nanoTime`); the ordering facts hold regardless of cross-node skew.
- **DEBUG masks it:** with the scoped DEBUG profile mounted, `double-kill` was
  GREEN 8+ consecutive (04:11–04:15); the campaign ran DEBUG off and RED'd.
  The defect is timing-sensitive, as §4 implies.

## 4. Mechanism (root cause)

The client is strict and was not the source of the bad value — it correctly
retried a write whose ack it never saw:

- **Writes are strict** — a `put` is not considered done until the client sees
  an ack; on a silent/timeout peer the per-request 10 s bound fires and the
  client retries (20–100 ms backoff, ≤30 s deadline; one stable
  `:idempotency-token` per logical write, generated **before** the retry loop
  — `jepsen/src/clj/raftcache/client.clj` `invoke!`).
- **The defect is server-side re-application.** Pre-fix, a retried write was
  applied as a **fresh log entry** even when the *same logical write* had
  already been applied and committed. So:

  ```
  1. P5 write244 committed + applied (state = 244). Ack LOST across the
     node5/node3 failover.
  2. P4 write743 committed + applied (state = 744→743, the newer value).
  3. P5's client hits its 10 s timeout and RE-SENDS write244.
  4. The retry is applied as a NEW log entry after write743, re-setting the
     register to 244 (state REVERTS 743 → 244).
  5. P4's read (served from the reverted state) returns 244.
  ```

  The register **last-write-wins by apply order**, and the retry landed *after*
  the newer write in apply order — so the "last" write was the *older* value.
  A retried write is not a new logical write; applying it again is what broke
  the linearization.
- **The commit-quorum liveness angle.** Under two-concurrent-kill + restart
  churn, a node that was killed and restarted is a *fresh incarnation* with a
  reset view; counting such a stale/restarting node in the commit quorum (or
  adopting a lower reported tail from it) can let a "commit" that spans a dead
  node be used to justify the re-application in step 4. The liveness witness
  gate (§9) closes that path.

The invariant the product must hold (and now does, §9): **a write that the
client has already committed — i.e. whose idempotency token was already applied
— must not be applied again as a fresh entry; a retried delivery of the same
logical write is a no-op, and the register never reverts an already-committed
newer value.**

## 5. Why the gate caught it (this is the gate working, not failing)

- **Nemesis differentiation.** `double-kill` (two *simultaneous* kills at the
  quorum edge, then restart) and `mixed` (kill + live partition + kill) are the
  two strongest suites and run exactly at the service's two-kill ceiling. They
  raise the odds of an in-flight write's ack being lost across a leader change
  — precisely the race in §4. The gentler suites (`register`, `soak`,
  `register-multi`, `churn`, `partition-*`) do not reliably hold two nodes
  down at once, so they stay GREEN.
- **`negctl` (unchanged).** Feeds a synthetic stale-read history through the
  *exact* composed checker (WGL/Register + informational perf) and asserts
  `:valid? false` for the stale shape, `:valid? true` for the valid shape. A
  degraded `:valid? :unknown` does **not** count as a pass. These REDs are the
  *real* WGL verdict on *real* traffic, the same bar `negctl` exercises on
  synthetic traffic.
- **DEBUG off.** The campaign ran with DEBUG off (the profile changes timing
  and masked the RED); the evidence here is the DEBUG-off campaign, not a debug
  run.

## 6. Reproduction

The race is non-deterministic; it reproduces under two-simultaneous-kill churn
at the quorum edge. Cluster up (5 nodes, 9101–9105, **DEBUG off**), then:

```sh
CP="$(cat <jepsen-classpath>):jepsen/src/clj"
# the two suites that RED'd (re-run until one REDs)
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner double-kill
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner mixed
# negative control — must PASS (one command), proves the bar adjudicates
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner negctl
```

Evidence: the two run dirs named in the header — `independent/3/history.edn`
(key 3, §1) + `independent/3/results.edn` (WGL counterexample), and
`independent/2/history.edn` (key 2, §2) + `results.edn`.

## 7. What this is NOT (to keep the next triage fast)

- **Not a WGL false positive.** The §1/§2 contradictions are hand-provable from
  invoke/ok times + return values; WGL finds the same cycle.
- **Not the perf checker.** `perf/info-perf` never throws and cannot affect the
  verdict; the top-level `:valid?` is WGL's.
- **Not a client "trusted a NOT_LEADER payload" bug.** The client discards
  NOT_LEADER payloads and retries a lost-ack write *correctly*; the defect is
  the server *re-applying* a committed write as a fresh entry.
- **Not the harness no-op'ing.** `negctl` proves the same composed checker
  hard-rejects a stale read and accepts a valid one.
- **Not a durability regression.** Production runs on a volatile log (no disk
  snapshot store is wired in `NodeMain`); kill = that node's copy is lost. That
  is the documented durability contract of the service under test, not a defect.

## 8. Follow-up

The product fix landed 2026-12-10 — see §9.

## 9. Fix (2026-12-10)

**REVERT-FROM-RETRY.** A retried write can no longer re-apply an already
applied logical write, and a commit quorum only counts live witnesses.

1. **Client idempotency token + apply-time dedup (the direct fix).**
   - The client attaches **one stable** `:idempotency-token` per logical write,
     generated **before** the retry loop (`client.clj` `invoke!`); every retry
     of the same write carries the same token.
   - The token rides the wire (protobuf `idempotency_token` on the write input,
     `wire.proto` / `KeyDataInput`) and is recorded by the state machine at
     **apply time on every node**. A write entry whose token was already applied
     is a **no-op** — the log index still advances, but the register is not
     re-set. This is exactly the "retry is a fresh entry" hole in §4: the retry
     now carries the token of the already-applied original, so it cannot revert
     the newer value.
   - The applied-token set is carried in the `Snapshot` (a new component) so a
     node that installs a snapshot does not lose the dedup history.
   - *Documented tradeoff:* the applied-token set is **not pruned** — it grows
     with the number of distinct writes. This bounds correctness (a pruned
     token could let a late retry re-apply), so the growth is accepted; the set
     is small relative to the key space for this service.
2. **Commit-quorum liveness witness gate (defects a + b).**
   - **Defect (b):** a follower counts toward the commit quorum only if it is a
     *commit witness* — it has acknowledged entries recently
     (`isCommitWitness(Instant)`, `COMMIT_WITNESS_WINDOW = 200 ms`). A dead or
     restarting node that has not recently acknowledged is excluded from the
     quorum, so a "commit" spanning a dead node can't justify re-application.
     Unregistered/unbound client links (null `remoteNodeId`, termIndex (0,0))
     are exempted so the gate does not WARN-flood on ordinary traffic.
   - **Defect (a):** the leader's ack-tail adoption is **no-rewind** — it adopts
     a reported tail only if it is ≥ the stored one (keeps the higher stored
     tail, never rewinds to a lower reported one). This stops a restarted peer
     reporting a lower tail from pulling the leader's tail backwards.

Changed (all in the product; the harness, nemesis, gate, and checker are
untouched):

- `raftcache-client/.../cache/RemoteCacheClient.java` — stable per-logical-write
  idempotency token (javadoc).
- `raftcache-core/.../communication/KeyDataInput.java`,
  `raftcache-core/.../raft/messages/WireCodec.java`,
  `raftcache-core/.../proto/wire.proto` — token model + wire field 3
  `idempotency_token` on the write input (null ↔ proto3 `""`).
- `raftcache-server/.../data/StateMachineBridge.java` — apply-time dedup by
  token (a retried token is a no-op; index still advances).
- `raftcache-server/.../data/Snapshot.java` — applied-token set as a snapshot
  component (3-arg convenience ctor → empty set; `serialVersionUID` 1L→2L).
- `raftcache-server/.../communication/NodeCommunicationState.java` —
  `isCommitWitness(Instant)` (default-true for non-outbound links).
- `raftcache-server/.../raft/NodeConnectionOutboundImpl.java` — witness
  override: live iff it acknowledged within `COMMIT_WITNESS_WINDOW`.
- `raftcache-server/.../raft/RaftNodeBehaviorLeader.java` — witness filter in
  `updateCommittedIndex` (commit-quorum stream + compaction-gate replica filter)
  with the null-id exemption; no-rewind `adoptIfNotLower` on the ack tail in
  both ack branches.

Regression tests (all green in the 46/46 targeted batch and the 600-test
`raftcache-server` build):

- `StateMachineBridgeTest` (36) — a retried token after an intervening write is
  a **suppression** (the postmortem shape); distinct tokens both apply; a
  suppressed token survives delete/flush; a null-token put is not deduped; the
  suppression is identical across an adopting node; the snapshot event carries
  the token set; the snapshot record stores it.
- `RaftNodeBehaviorLeaderInstallSnapshotTest` (32) — a stale witness reporting
  a tail past the live witness is **excluded from the commit quorum**; a stale
  laggard does not block compaction of the caught-up log; refusal/success acks
  reporting a *lower* tail keep the stored higher tail (no-rewind, both
  branches); a null acked tail is refused without throwing.
- `WireSerializationTest` (18) + `KeyDataInputTest` (5) — the token survives a
  full wire round-trip (null ↔ empty).
- `RemoteCacheClientTest` (13) — the per-logical-write token is stable across
  the client's own retry path (t13 SO_LINGER fix included).

Verification (DEBUG off):

- 600/600 `raftcache-server` unit tests pass (`mvn -B clean install`,
  `BUILD SUCCESS`, 9:58 min) — the full reactor is green.
- `double-kill` / `mixed` / `churn` re-run GREEN with DEBUG off (image rebuilt
  from the fixed code, 5-node cluster recreated) — §"Next moves" below.
- `negctl` negative control **PASS** — the untouched gate still hard-rejects a
  synthetic stale read and accepts the valid shape.
- `jepsen/REPORT.md` regenerated → GREEN, exit 0.
