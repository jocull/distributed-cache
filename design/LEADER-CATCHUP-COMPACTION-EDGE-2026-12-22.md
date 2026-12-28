# Leader catch-up, compaction edge — in-memory state fallback (2026-12-22)

Extends `LEADER-CATCHUP-SPEC.md` §4/§11.4. The spec named the compaction edge
as the "documented residual" and Inverse-InstallSnapshot as the follow-up
trigger "if the endurance gate shows compacted holders hitting it." The gate
showed exactly that. This is the scoped fix, under an explicit constraint.

## Event: the flag-ON endurance-storm RED (2026-12-22)

`endurance-storm` with `node.leaderCatchup` ON went RED on 29 stale reads.
Classification (node logs, primary-source):

- The frontier write committed at index **31570** (term 1883).
- Its only full holder — **node2** — was **down** for the takeover.
- **node4** was reachable but had **compacted** its log to start @31570, so
  the missing prefix `[30390..31569]` lived in its **snapshot state** (applied
  to 31570), not its log.
- Leader **node3** took over at committed **30389**. No reachable holder's
  *log* covered the prefix → the fetch answered `covered=false` → the catch-up
  degraded to C (spec §11.4) → 29 stale reads in a single failover burst.

Flag-ON and flag-OFF produced the **identical** 29-key single-burst shape
(0.66 s vs 0.89 s); flag-ON throughput was **up** (137.15 vs 40.8 ops/s).
So the flag is not broken and not a regression — it simply does not reach the
compacted-holder shape, which the spec already documented as residual.

## Decision: adopt the holder's in-memory state, disk-write-free

Full Inverse-InstallSnapshot (the spec's "proper fix") persists the adopted
state via `FileSnapshotStore` — a disk write. The constraint here is to close
the band **without disk I/O** in the path. The holder's data already lives in
its in-memory `PartitionMap` (it applied to `M`), so the state does not need
the disk to move:

- **Wire (additive):** `LogFetchResponse` gains `snapshot_payload` (field 5)
  and `snapshot_applied_index` (field 6). Fields 1–4 untouched; the envelope
  variant (26) is this session's own, so no new `WireMessage` case. Old
  holders answer without the fields → the leader degrades exactly as before.
- **Holder (responder):** on `covered=false` only, it offers its
  `snapshotSupplier()` state when it is a `Snapshot` — `captureState()` is a
  pure in-memory read, so the §8.6 side-effect rule holds by construction. A
  covered holder offers nothing (the fast path is byte-identical to before).
- **Leader (degrade fallback):** when no candidate covered `[C+1..M]` as
  entries, adopt the first responder whose applied index reached `M`, using
  the exact S4 sequence the follower install already uses
  (`RaftNodeBehaviorFollower` final-chunk path) — driven by the catching-up
  leader, minus the disk write:
  1. `logs.rollback()` — truncate-first, as the entries path (spec §11.2);
  2. `eventBus.publish(new SnapshotInstalled(term, M, snapshot))` — the bridge
     adopts the state in memory (`PartitionMap.installSnapshot`);
  3. `logs.compact((term, M), snapshot)` — re-anchoring the log to the
     boundary (in-memory);
  4. `logs.commit((term, M))` — the boundary is now the tail, so the committed
     pointer advances exactly to M.

`compact` never advances committed (and refuses past it — which holds, C < M);
step 4 does, explicitly. Nothing in the path touches `FileSnapshotStore`.

## Trade-off: the adopt is not crash-persistent

If the catching-up leader crashes before its own next compaction, it reverts
to its durable boundary on restart (its `.snap` still sits at the old
position) — the adopted state survives only in memory. That is acceptable
here: **no acknowledged write is lost** is a cluster property, and it holds —
the data was committed by a quorum, and the quorum still holds it; the node
simply re-derives it on the next catch-up or snapshot install, exactly as a
follower that never installed the snapshot does. The durable version (a
`snapshotStore.save(M, payload)` in step 2.5) is one line but **is** a disk
write, so it is deliberately out of scope under this constraint. If the
flag's default is ever flipped, this line belongs in the same change.

Secondary bound: the offered state rides one frame (64 MiB cap). A state
larger than that fails to send, the response never lands, and the leader
degrades to the proceed path — no worse than before the change.

## Acceptance

- Pins (`RaftNodeBehaviorLeaderCatchupTest`, both new): a compacted holder
  with a snapshot source offers its state (and a covered one does not — the
  fast path stays clean); a leader whose only candidate answers
  `covered=false` + state-at-M adopts it — committed advances to M, the state
  is in the machine, and the read path serves the caught-up value (the exact
  #7 stale read, closed).
- The old `compactedHolder_degradesToProceed` pin still holds: a holder with
  no state to offer (or a below-M one) degrades, as the documented residual.
- **Gate (met → flipped ON):** the flip condition was `endurance-storm`
  (flag ON) closing the #7 band and `two-kill-storm` showing no regression.
  Both are GREEN below, so `node.leaderCatchup` is now **default ON**
  (opt out with `-Dnode.leaderCatchup=false`, same `-D` convention as
  `node.readIndex`). The still-open residual is unchanged and narrower: a
  holder whose *applied* position is below M **and** whose log is compacted
  (committed-but-unapplied prefix), plus the holders-down class (H2, F2's).

## Gate results (2026-12-22/23, flag ON, this build — the two-stage one)

- Six leader-kill classes: **GREEN 24/24** (ON + two-stage bound; the same
  six were 3F+6E ON pre-fix and 24/24 OFF — the A/B that isolated the gate).
- Full `raftcache-server` suite: **GREEN 685/685**.
- `two-kill-storm` (the non-majority boundary, 30-min gate): **GREEN** —
  `:valid? true`, `:failures []`, 0 `:fail` ops (reads 86,767 ok / 33 info,
  writes 86,136 ok / 37 info), 1818 s, 48 nemesis ops, 95.15 ops/s — within
  this suite's same-day run band (101.3 / 106.4 ops/s on the pre-fix builds;
  the 106.7 baseline is a single point in that band, and the nemesis timing
  and abort mix move it run to run).
- `endurance-storm` (the 75-min gate, 234 nemesis ops): **GREEN** — `:valid?
  true`, `:failures []`, 0 `:fail` ops (reads 257,899 ok / 194 info, writes
  258,879 ok / 190 info), 4522 s, **114.36 ops/s — 2.8× the 40.8 flag-OFF
  baseline**. The 29-stale-read band (RED 2026-12-15; the #7 shape re-opened
  by the both-stages-at-500 ms cut, RED 2026-12-22) is closed. (The pre-fix
  flag-ON runs measured 137.15 / 78.96 under different load mixes.)
- `demo3nodes.sh` live smoke (3-node local JVM cluster): **PASS 6/6** — build,
  nodes + first write, client journey byte-equal, leader kill + failover
  (surviving quorum accepts and serves), bench (38.7 ops/s, p99 10.2 ms, soft
  SLO MET), clean teardown.
- **Gate-incident note:** the first two-stage `endurance-storm` run crashed
  in setup — a pre-existing post-chaos election/snapshot livelock (the
  documented #7/#8 residual class observed NON-converging: 2 h 45 min, 42k+
  terms, the straggler's 5-entry gap locked behind a term-inverted install
  path; liveness lost, consistency intact, the catch-up flip exculpated).
  Recorded in `ELECTION-STORM-NONCONVERGENCE-2026-12-22.md` with the ledger
  pointer in JEPSEN.md §7. Per the standing harness rule the cluster was
  reset and the gate re-ran clean — the GREEN above is that re-run.

## Closeout (2026-12-22)

- **Default flipped ON.** The gate above met the flip condition, so
  `node.leaderCatchup` is now ON by default (`RaftNodeImpl` field + the
  `NodeMain` `-D` default), mirroring the `node.readIndex` precedent: ON by
  default, opt out per JVM with `-Dnode.leaderCatchup=false`. This closes the
  live strong-reads violation (the defect-#7 reachable-holder shape) in the
  default configuration. The flip is a strict safety improvement: it degrades
  to the flag-OFF behavior in every shape it does not fix, and it does not
  regress durability.
- **No durable save added — deliberately.** The one-line
  `snapshotStore.save(boundary, payload)` that the compaction and follower
  install paths carry is **not** added to the adopt path. It is a no-op in the
  current fleet (`RaftNodeImpl.snapshotStore` is `null` in production —
  `NodeMain` never wires it, `FileSnapshotStore` is only constructed in tests;
  `FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md` §1.2: "restart = total loss"), so
  it would perform zero disk writes today and contribute nothing to the stale
  read it is often conflated with. Durability of the adopt is exactly at parity
  with the rest of the in-memory design (the F2 wound), and the durable store
  is F2's domain: **when F2 lands, it adds the save call to the adopt path**
  (a durability change, not a consistency one). Adding it now would be a
  forward-compat convenience at best and would blur the consistency/durability
  split, so it is left to F2.
- **Liveness hardening (flip-enabling).** Flipping the default ON means every
  `convertToLeader()` runs the committed-point fan-out, which calls
  `peer.sendStateRequest(...)` **synchronously** (outside a `thenComposeAsync`
  lambda — the one sibling that is). A peer that throws synchronously (a closing
  channel, or a test stub) previously escaped `convertToLeader()` and sank the
  takeover. The fan-out now catches a per-peer synchronous throw and degrades it
  to a non-responder — the same treatment as a timed-out peer, per the fan-out's
  stated intent ("a non-responding peer is simply absent from the answers"). The
  production `sendStateRequest` is bounded by `NodeRequests`'s 5 s cancellation,
  so this is a no-op in the real fleet and only guards the contract-violating
  case.
- **Gate peer deadline (flip-enabling), two-stage.** With the default ON, the
  takeover gate (`catchUpFuture`) exposed a liveness regression the OFF default
  had hidden: the committed-point fan-out settled on **all** peer futures
  (`allOf`), so a killed peer still sitting in `activeConnections` held the
  gate hostage for its full 5 s request timeout — longer than every client
  budget in the suite (2 s driver request timeout, 5 s canary budget). Reads
  chained behind the gate and writes refused NOT_LEADER for that whole window:
  9 tests across the six leader-kill classes (`StressScenarioS1/S4`,
  `CrossClientRYW`, the three `RemoteCacheClient*` classes) went red with the
  flip and green without it (isolated A/B, same classes, same seeds, same
  machine).
  The fan-out now bounds **each stage differently**:
  - the **state-query stage** (a liveness probe) by the **gate peer deadline**
    (`CATCHUP_STATE_STAGE_DEADLINE_MS = 500`): a live peer answers a pure
    state read in milliseconds — the repo's own soft SLO is a 250 ms p99 ack —
    so the deadline captures every live answer while a dead peer degrades to a
    non-responder, the documented §3/M==C residual at a tighter bound than the
    request timeout.
  - the **log-fetch stage** (the holder answering from its log) by the full
    **request timeout** (`CATCHUP_FETCH_STAGE_TIMEOUT_MS = 5_000`, matching
    `NodeRequests`'s 5 s cancellation).
  The first cut bounded **both** stages at 500 ms. That closed the suite RED,
  but the 75-min `endurance-storm` then went **RED** — 23 keys failing WGL
  linearizability. The trace is unambiguous: a leader (node1) committed entry
  23944 and was killed holding it; one live peer (node3) still had the entry;
  the two fresh leaders that took over (node2, node5) both saw "peers committed
  to 23944," fanned out the fetch, and degraded at **exactly** the 500 ms mark
  (00:06:59.209 vs 00:06:58.702, 00:06:59.093 vs 00:06:58.588) with "no
  reachable holder covered the committed range [23944..23944]" — the live
  holder's fetch response arrived between 500 ms and 5 s (the cluster was
  mid 2.8 MB snapshot transfers, so its executor was busy), got cut off, and
  both leaders proceeded at 23943 and served stale reads. Bounding the state
  stage at 500 ms is right (a dead peer must not hold the gate); bounding the
  fetch stage there is wrong (a slow live holder carries the committed state).
  The two-stage bound is the fix: the suite's dead-peer stall stays cut at
  500 ms (the failing shape was the state stage), while a slow live holder's
  fetch keeps its full 5 s. The gate still settles deterministically in every
  shape, so a chained read cannot hang and the §8 bar (leader up ≤ 5 s after
  the kill) holds.
- **t7 contract (test-side, one line).** `RemoteCacheClientTest.t7` asserted a
  *single* NOT_LEADER→retry for the acceptance write — stricter than the
  contract B §3.5 actually promises (bounded retry on a retryable NOT_LEADER,
  the same contract t8/t9 already take). With the takeover gate live, the
  fresh leader's first retry can legitimately fall inside its bounded window
  and be refused retryable. t7's acceptance write now takes the same
  `putEventually(…, 8, 250ms)` bounded-retry contract; the redirect
  choreography it pins (NOT_LEADER + leader hint carrying the write to the
  higher-term leader) is unchanged.

## `applied < M` combined fetch (2026-12-27, `2a2516b`)

The compacted-holder shape the closeout above left as the fallback — a
reachable holder whose *applied* position `A` lags the committed point `M`
(`A < M`), previously discarded because `snapshotAppliedIndex >= best`
filtered it and `adoptFromSnapshot` rejected below `M` — is now served in
memory: on `covered=false` the holder sends its snapshot at `A` plus the
trailing entries `(A+1..M]` (existing `entries` field, no `.proto` change).
The leader adopts the snapshot, appends the tail with contiguity validation,
and commits to `M`. Degrades to the snapshot-only offer when the tail is
unservable or the frame would exceed 64 MiB. Holders-down (`M == C`) is
unchanged: leader proceeds.

Verified: `RaftNodeBehaviorLeaderCatchupTest` 12/12 (two new pins beside
`compactedHolder_degradesToProceed`, which stays green),
`mvn test -pl raftcache-server` 700/700, full `mvn test` green,
`bin/demo3nodes.sh` 6/6.

