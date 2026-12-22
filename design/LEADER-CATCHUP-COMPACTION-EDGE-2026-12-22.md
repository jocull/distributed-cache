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
- **Gate (unchanged):** `node.leaderCatchup` stays default OFF until
  `endurance-storm` (flag ON) closes the #7 band and `two-kill-storm` shows
  no regression. The still-open residual after this change is narrower: a
  holder whose *applied* position is below M **and** whose log is compacted
  (committed-but-unapplied prefix), plus the holders-down class (H2, F2's).

## Gate results (2026-12-22, flag ON, this build)

- `endurance-storm` (the 75-min gate, 234 nemesis ops): **GREEN** — full
  time box (4530 s), 178,240 reads / 178,895 writes all `:ok` (0 `:fail`,
  302 `:info` aborts), `:failures []`, all 200 registers WGL-valid. The
  29-stale-read band (RED 2026-12-15, RED 2026-12-22 pre-fix) is closed.
  Throughput 78.96 ops/s — above the 40.8 flag-OFF baseline (no regression;
  the pre-fix flag-ON run measured 137.15 under a different load mix).
- `two-kill-storm` (the non-majority boundary, 30-min gate): **GREEN** —
  full time box (1800 s), all 53 checks valid, 0 `:fail` ops (10 `:info`
  aborts), throughput 106.40 ops/s vs the 106.7 baseline (no regression).
- `storm-smoke` (the endurance-storm path, ~7 min): **GREEN** — `:valid? true`,
  75k ops, 14 nemesis ops.

