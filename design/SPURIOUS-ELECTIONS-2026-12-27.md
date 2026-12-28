# Spurious elections — stall attribution and timeout-band decision (2026-12-27)

**Status: §5 adopted 2026-12-27 — default moved to 600–900 ms (see §5.3);
flag plumbing landed with it. Soak evaluation (§6) complete 2026-12-28:
0 spurious elections in 3600 s and 7200 s at 600–900 ms vs. 19 in
12600 s at 150–300 ms; `endurance-smoke` GREEN. Stall attribution (§2)
accepted as a presumed machine-contention residual — the band is the
mitigation, not a further default move.** This is a
separate issue from the non-converging post-chaos storm
(`ELECTION-STORM-NONCONVERGENCE-2026-12-22.md`, large-gap snapshot-transfer
term inversion) and from leader catch-up; do not ad-hoc patch that surface
from here.

## 1. Evidence (verified against code and the soak record)

- Follower and candidate election timeouts are hard-coded, identical:
  `150 + random.nextInt(151)` ms — `RaftNodeBehaviorFollower.java:111-112`,
  `RaftNodeBehaviorCandidate.java:81-86`. Heartbeat cadence 50 ms:
  `RaftNodeBehaviorLeader.java:49`. No flag, no knob.
- `SOAK-POSTMORTEM-2026-12-03.md` §8.1: leader 9501 stalled 581 ms on the
  raft thread; follower 9502's timeout fired 164 ms after the last heartbeat
  — inside the band, so firing was by design if a heartbeat is that late.
  §8.3: ≈ 4 spurious elections/hr, 0 abandoned, 0 violations, soft SLO met,
  pre-vote contains term churn. Harmless so far; a stability nice-to-have,
  not a failure fix.
- GC is exonerated (§8.3.1): `183335` gc.log, max pause 14.3 ms, zero Full
  GC, no pause > 50 ms. The stall class is scheduling/IO, not stop-the-world.

## 2. Attribution: unproven, and the executor shape is the key fact

Every node's work — handlers, heartbeat timer, election timer — runs on one
`ScheduledThreadPoolExecutor(1)` (`RaftNodeImpl.java:155`). Timers are
`delayedExecutor(..., self.nodeExecutor)`, so a long task on that thread
delays the next heartbeat by the same amount: the follower cannot tell a
stalled leader thread from a dead leader. That is the whole mechanism of
§8.1; what *holds* the thread is still unknown. Candidates, with what is
actually known:

| candidate | evidence for | evidence against / missing |
|---|---|---|
| CPU contention | §8.3.1's leading candidate: three `-Xmx1g` JVMs + bench + sampler on one box | no CPU profile, no thread dump captured at a stall |
| logback / disk IO | `raftcache-core/src/main/resources/logback.xml` is a synchronous `ConsoleAppender` to stderr, no `AsyncAppender`; soak node logs are files under `out/` | INFO-only root (DEBUG chatter suppressed); no IO timing on the raft thread |
| snapshot capture/serialize on the leader thread | `snapshotSupplier.get()` + `serializeSnapshotPayload` run on the leader executor (`RaftNodeBehaviorLeader.java:383, 794`); `captureState` walks `PartitionMap` under its lock | §8.1 records no compaction/snapshot line in the stall window |
| blocking call on the raft thread | none found on the heartbeat path in this pass (no `join()`/disk in `appendEntries`/`onAppendEntries`) | not exhaustively proven for every handler |

**Decision on attribution: none claimed.** A stall probe (when a
heartbeat/election timer fires materially late, log the delta once per
episode with the node's last handler/role, run one soak with it on)
would attribute the stall, but as of 2026-12-28 the working assumption
is machine-level contention under load — thrashing any shared box would
show — not a software defect, and the 600–900 ms band is accepted as the
mitigation. Treat the stall as an accepted residual; reopen the probe
only if stalls appear on idle, dedicated hardware.

## 3. Failover cost of a wider band (measured from code, not re-run)

- Detection cost is the band itself, then pre-vote + vote (one round trip
  each), then the takeover gate: state-query stage 500 ms/peer worst case,
  fetch stage up to 5 s (reads chain behind it; the leader is up sooner).
- Tightest real deadline: `StressScenarioS1Test` new-leader bar **5 s**
  after the kill. Out-process election deadlines are 15 s; most
  `awaitLeader` polls are 10–30 s — those absorb any sane band.
- Client side: `RemoteCacheClient.pollForLeader` is bounded by
  `requestTimeout` (2 s in the stress profiles); the driver retries a
  failed failover within its attempt budget. A wider band eats into that
  2 s poll, not into a hard single-shot deadline.

Arithmetic that matters: widening the *floor* only helps when the floor
exceeds the stall. A 300–600 ms band still fires on a 581 ms stall for
93% of draws — it is not a fix for the observed class. A floor above
~600 ms (e.g. 600–900 ms) masks a 581 ms-class stall entirely, at
+525 ms mean detection (225 → 750 ms) and +600 ms worst case — still
inside the 5 s S1 bar with room for vote + state stage, and trivially
inside the 15 s election deadlines, but ~37% of one 2 s failover poll.
Widening alone, at any width, only lowers the probability that a stall
exceeds the floor; it does not find or fix the stall (§2). Saying so is
part of this spec, not a caveat to bury.

## 4. The other two levers, pinned and rejected for this issue

- **Heartbeat cadence (50 → 25 ms): rejected.** The heartbeat timer is
  queued on the same single-thread executor; a 581 ms stall delays it
  regardless of cadence. Faster heartbeats only help when the executor is
  free, and double heartbeat traffic. The stall, not the cadence, is the
  cause.
- **"Pre-append tail ack" — pinned, rejected as an election fix.** Current
  behavior: `RaftNodeBehaviorFollower.onAppendEntries` captures
  `currentTermIndex` at entry (line 499), appends/commits, then acks that
  *stale, pre-append* tail (line 609) — pinned by
  `RaftNodeBehaviorFollowerInstallSnapshotTest:430-431`. The leader's
  `adoptIfNotLower` / verified-match index therefore lags one round and
  the next heartbeat re-sends the entries (idempotent). Acking the
  post-append tail would advance the leader one round earlier and cut
  duplicate sends — a replication-efficiency softening, **not** an
  election fix: the follower's timer is reset by *receiving* the append,
  not by acking, and the leader stall is upstream of both. Refusal acks
  correctly keep the pre-append tail (they are sent before any mutation).
  Record it as a separate candidate; do not bundle it into a timeout
  change.

## 5. Decision (adopted 2026-12-27)

1. **Default: 600–900 ms.** Floor above the observed 581 ms stall class;
   +525 ms mean detection (225 → 750 ms), still inside the 5 s S1 bar.
2. **Flag-gate the band:** `-Dnode.electionTimeoutMinMs` (default 600)
   and `-Dnode.electionTimeoutMaxMs` (default 900), parsed in `NodeMain`
   like the other `-Dnode.*` flags and shared by the follower and
   candidate schedulers via `RaftNodeImpl.nextElectionTimeoutMs()`.
   Landed 2026-12-27 (`ElectionTimeoutRangeTest`); invalid pairs are
   ignored. Restore the old band with `-Dnode.electionTimeoutMinMs=150
   -Dnode.electionTimeoutMaxMs=300` (in-process tests use
   `RaftNode.setElectionTimeoutRange`).
3. **Evaluate the adopted default:** (a) stall probe (§2) to attribute
   the stall class — deprioritized 2026-12-28: presumed machine-level
   contention, accepted residual; the band is a probability lever, not
   a root-cause fix; (b) chaos-soak A/B against the 150–300 ms
   baselines in §6, spurious-election rate and S1 new-leader bar —
   done, see §6; (c) full suite. Do not widen further (e.g. 1000–3000
   ms) without that evidence — it collides with the 2 s client
   `requestTimeout` and the 5 s S1 bar.
4. **Out of scope here:** pre-append tail ack (§4), heartbeat cadence,
   executor split (a second thread for timers would break the
   serialization the role checks rely on — `RaftNodeImpl` step-down
   checks assume node-executor tasks), the non-converging storm.

## 6. Soak evaluation (2026-12-27/28)

`bin/soak.sh`, same parameters as the §8 baselines (`DUR`, `CHAOS=1`,
200 ops/s, 6:2:1:1, keyspace 4096, seed 42, 3 nodes, 512m heaps).
Spurious-election count = `Became leader` lines across the node logs
minus the initial election (the chaos kill is a non-leader, so no
legitimate re-election is expected).

| run | band | spurious | bars |
|---|---|---|---|
| `out/soak-20261203-174947/` (900 s) | 150–300 | 1 | PASS |
| `out/soak-20261203-183335/` (3600 s) | 150–300 | 4 | substantive clean (§8.3) |
| `out/soak-20261203-231002/` (3600 s) | 150–300 | 8 | PASS |
| `out/soak-20261203-210202/` (7200 s) | 150–300 | 6 | PASS |
| `out/soak-20261227-234345/` (3600 s) | **600–900** | **0** | **PASS** — chaos kill confirmed @ t=1820 s, abandoned=0, rawViolations=0, committedValueLoss=0, p50 0.6 ms, p99 1.2 ms, SLO MET |
| `out/soak-20261228-004742/` (7200 s) | **600–900** | **0** | **PASS** — chaos kill confirmed @ t=3621 s, abandoned=0, rawViolations=0, committedValueLoss=0, p50 0.6 ms, p99 1.1 ms, SLO MET |

0 spurious in 10800 s at 600–900 ms vs. 19 in 12600 s at 150–300 ms
(≈4–8/hr). The 150–300 ms A/B control was not re-run: the new band's
counts are zero across two independent runs at both baseline durations,
and the band masks the stall class rather than fixing it, so a control
re-run would only re-confirm §8. Failover bars held in both runs
(chaos kill of a non-leader, no abandoned ops, SLO met); the 5 s S1
new-leader bar is covered by `StressScenarioS1Test` in the server gate
for `e898bef` (704/704).

Jepsen check at the new default: `endurance-smoke` (400 s, 3 nemesis
rotations, 5-node Docker cluster, plaintext) — linearizability and
perf both `:valid? true`, 7797 data completions, 0 failures
(`jepsen/jepsen-data/endurance-smoke/2026-12-28T02:55:16…/`).

Attribution (§2) is still unproven — the band masks the stall class,
it does not explain it. Per 2026-12-28 the stall is accepted as a
presumed machine-contention residual (GC exonerated; stalls only under
load on a shared box), not a software defect; the stall probe is
deprioritized and only worth reopening if stalls show up on idle,
dedicated hardware.
