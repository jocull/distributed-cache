# Stress & chaos engineering — automated reliability harness

Status: **✅ SIGNED OFF (2026-11-29) — stage 1 LANDED 2026-11-29** (commits `0dc44ba` →
`ec2f68d` → `b2f120f`: S0 green as specced; the shared driver additionally got its
retryability fix + the regression test that pinned it — see the quick read below),
**stage 2 LANDED 2026-11-30** (commit `fa67e54`: `ChaosDirector` (test-scope, seeded,
phase-fraction scheduled — never wall-clock timestamps) wired to `hardStop`/`restart`;
**S1** kills the leader mid-steady at 0.60D — new leader ≤ 5 s (measured in-action,
mid-workload), in-flight ops resolve cleanly, reads OK after, fold survives; **S2** kills
a non-leader mid-burst at 0.95D — cluster keeps ACKing, then `restart(K)`s the victim
into the cluster and verifies 100% convergence over all three live slots; any bar miss
funnels through one dump + `AssertionError` so `target/chaos-dump-<scenario>.txt` always
lands — the forensics path was exercised on a deliberately-failing local run and cleaned
up, full suite 509 tests / 0 failed / 1 skip, wall 04:24), **stage 3 LANDED 2026-11-30**
(commits `d4a7c74` → `8df0174` → `83fdf0b`: the seal family — **S3** seals a non-leader at
0.60/0.70 (quorum intact ⇒ commit continues; the sealed node falls behind and catches up on
restore); **S4** seals the leader (old leader a quorum-less LEADER zombie at the old term, a
new leader commits through the whole window — pinned by an in-window canary write — and steps
down on restore with **no torn value on any key**); **S5** seals two nodes (quorum lost,
1 of 3) — **zero new write ACKs during the window** (the §8 hard bar, asserted on the
in-window resolved-writes delta vs the in-flight grace — observed, not inferred), verbs fail
and are counted (abandons expected, reported, never a bar), cluster re-live on restore, then
the S1-style durability pass over the window boundary (the verifier's sound per-key
invariant); at-most-one-leader-per-term
holds after every restore — full suite **512 tests / 0 failed / 1 skip** (the skip is
pre-existing), wall 05:58), **stage 4 LANDED 2026-11-30** (commit `d258afd` adds
`StressScenarioS6Test` + the fixes below: **S6** churn soak — R = 3 kill/restart rounds
on the seeded phase-fraction schedule, each round ending exactly one leader / ≤ 1 leader
per term with zero impossible values, and the post-soak sound per-key invariant green on
all 4096 keys across all three live slots (0 retries, 0 abandoned; p99 ack 13–14 ms vs
the ≤ 250 ms soft SLO — MET). Landing required two production fixes: (1) the dialer side
no longer crashes on a peer re-dialing with a fresh address after a hard stop — an
Introduction/Announce for a connection whose handler is already dispatched is dropped
with a WARN and the channel kept up (fail-closed otherwise); (2) the leader no longer
sends AppendEntries to a connection whose remote identity is still unestablished (the
"Expected Acknowledgement … got InstallSnapshot" peer-state desync). It also exposed the
pre-landing red run's root cause, which was **harness-side**: `StressCluster.restart()`
closed the survivors' facades *before* rebuilding them, opening a zero-bridge window on
the leader's event bus in which a commit could be ACKed, apply nowhere, and compact out
of reach — now each survivor's replacement facade (bridge subscribed) is built before its
old one is closed. The verifier's bar 3 was generalized at the same time: the byte-exact
last-ACK-wins fold was unsound under concurrent same-key writes (the leader dispatches
ACKs asynchronously, so ACK order is not commit order) and is retired in favor of the
sound per-key invariant — convergent (present, value) on every live node, no value the
run never put, a resolved put with no resolved delete implies presence, the last two
gated on no-abandoned. Considered and **skipped**: making the leader's snapshot-send
boundary sticky beyond the payload position — `EventBus.publish` is synchronous, so on
the leader `applied == committed` whenever a bridge is subscribed, and the one path to
a boundary beyond the payload was exactly the zero-bridge window the harness fix
closes. Full suite **513 tests / 0 failed / 1 skip**, wall 06:56, scenario clocks
4:00 on the soft harness budget). **Stage 5 (S7) LANDED 2026-12-28** — the main-scope latency knob + `StressScenarioS7Test`. **The consistency-hardening plan (`HARDENING-PLAN.md`)
LANDED 2026-12-03** — P1 `59f19b9` (cross-client read-your-write under bounded
convergence; its OOP twin needed the peer-await / `awaitStopped` harness gate
`28ccd28`), P2 `aa86d9e` (single-key hammer barrier staleness), P3 `da54906` (the
issued-seq position frontier — documented option-D deviation), P4 `e5081d4` (the
leader-kill read-overlap bar), P5 `0a480a2` (burst S0), P6 `788fbd8` (5-node S0,
opt-in), soak `7ae8bab` (`bin/soak.sh`). Every bar that required a mutation proof has
one; final gate 558 tests / 0 failures / 2 skips. `HARDENING-PLAN.md` carries a Landed
note per phase. **2026-12-08 (client stale-channel fix, S1 regression):** the long-lived
client's stale-channel fix (evict a dead cached side and re-dial — the CLI-REPL
`state: ? (unreachable)` wedge after a node restart) makes a dead peer *fail its dial fast*
instead of wedging on it — which broke S1's zero-abandoned bar: the driver's tight
no-backoff retry loop then burned its whole 3-attempt budget *inside* the cluster's
~200–500 ms post-kill election window (pre-fix the first attempt accidentally burned the
full request timeout as backoff, which is why S1 had been green). Fix, in the driver:
a short linear backoff between write attempts (`requestTimeout/8 × attempt`, §4 policy),
so the budget has a time dimension again.
Companion to `REMOTE-CLIENT-D-PROCESS-BOUNDARY.md` (the two share the workload driver).

## Quick read (TLDR) — what it is, what's live, how to run it

**One paragraph.** It stands up a production-shaped 3-node Raft cache **over real sockets**,
drives it with a concurrent mixed workload (put / get / delete / expire over 4096 keys, 4
writer threads, values derived deterministically as `key ‖ seq ‖ seed`), and verifies against
a per-operation journal: every byte the clients wrote is journaled, and each key's state is
checked against that journal after quiesce (the sound per-key invariant — see §5 bar 3) on
**every live node across the entire key space** (no sampling). It proves **Raft-level
durability** — an ACKed op survives failover — not disk durability (the state machine is
in-memory; the durable-store work is user-deferred).

**What is live today (stages 1–4):** scenarios **S0–S6** — the *healthy cluster* baseline (S0),
the kill family (S1 leader, S2 non-leader), the seal family (S3 non-leader, S4 leader,
S5 quorum lost), and the S6 churn soak (§6). S0 in words: a 30 s mixed load, then verify.
On top, the consistency hardening (2026-12-03, `HARDENING-PLAN.md`): cross-client
read-your-write under bounded convergence (P1), the single-key hammer barrier-staleness
bar (P2), the position-based read-vs-issued-seq frontier in the driver (P3), the
leader-kill read-overlap bar (P4), burst S0 — S0B (P5), the opt-in 5-node S0 — S0F (P6) —
and `bin/soak.sh` for the long runs.
The hard bars (§5) — each fails its test on a violation (bar 1 spells out where the gating
differs by scenario):

1. **abandoned writes** — zero on S0–S4 (the soundness premise of the per-key invariant);
   expected inside S5's sealed window (a minority must fail verbs); reported, not gated, on
   S6 (a write racing a kill may exhaust its retry budget); the per-key invariant (§5 bar 3)
   is gated per-key on the key having no abandoned op;
2. **zero impossible values** — every readback/GET only ever returned a value this run
   put; plus the position-based twin (hardening P3): a read whose seq is above the max seq
   the run *issued* for that key is a value the run never sent and must never be served
   (the driver's `maxIssuedSeq` frontier — §5);
3. **at-most-one-leader-per-term** — the split-brain net;
4. **convergence** — every node applied to the leader's applied index;
5. **the sound per-key invariant over the entire key space** (no sampling) — every live node
   agrees on (present, value); a present value is one this run's resolved puts established;
   a resolved put with no resolved delete implies presence.

Plus a **soft SLO** (p99 write-ACK ≤ 250 ms), which is *reported, never gated* (`SCOPE.md` #4).

**Also landed with stage 1 (shared driver, D-track):** the retryability fix and the
regression test that pinned it — `WorkloadDriverRetryTest` seals a healthy 3-node cluster
after the first resolved PUT and asserts every abandoned write whose failure chain carries
a retryable cause was retried. It is RED against the old driver: a silent-peer timeout is
typed at the *terminal* frame under the client's unchecked `IllegalStateException` wrapper
(`RemoteCacheClient#unwrap`), and the old single-frame `isRetryable` saw the wrapper and
abandoned that write on attempt 1 with zero retries. The driver now walks the whole cause
chain (cycle-safe).

The same stage-1 audit caught and pinned one more defect in the shared driver:
`DriverOptions.fromFlags` marked "unspecified" by *value* (`0` for `--rate`/`--keyspace`/
`--threads`/`--attempts`, `Long.MIN_VALUE` for `--seed`), so an explicitly typed `0` — or a
`Long.MIN_VALUE` seed, which is a perfectly valid seed — was silently replaced by the default
instead of rejected or honored; the parser now marks *presence* instead of value (the
constructor's own validation surfaces on the bad values), and `DriverOptionsTest` pins the
flag grammar (red before, green after).

**S1–S6** (leader kill, non-leader kill under burst, seals incl. the split-brain headline,
quorum-loss, churn soak) are specced in §6 and **landed in stages 2–4** — all seven scenario
tests (S0–S6) run in the default suite. **S7** (slow leader) **LANDED 2026-12-28** (§9 stage 5):
the main-scope `SocketChannelMiddleware#setNodeLatency` knob plus `StressScenarioS7Test`
over real sockets.

**How to run it today** (Java 17+, dependencies already in the local repo):

```
mvn -B test -Dtest='com.github.jocull.raftcache.lib.cache.StressScenarioS*'
    # the whole harness, S0–S6 — scenario clocks ~4:00 (S0–S5 ~30 s each, S6 60 s soak),
    # plus per-scenario bring-up, quiesce and verification

mvn -B test -Dtest=com.github.jocull.raftcache.lib.cache.StressScenarioS0Test
    # S0 alone — wall ~45 s (31 s is the test: 30 s workload + bring-up/quiesce/verification)

mvn -B test
    # full suite — 558 tests / 0 failed / 2 skips (the pre-existing one + the opt-in
    # 5-node S0, gated by -Dstress.n), wall ~16 min. This is the gate for any landing;
    # S0–S6 + the hardening bars run inside it.

mvn -B test -Dtest=OutProcessS0FiveTest -Dstress.n=5
    # the 5-node S0 (S0F) — skipped in the default run, ~33 s on its own
```

**Knobs today:** the scenarios run on fixed `DriverOptions` profiles — S0/S1/S3/S4/S5 on
`defaults()` (30 s duration, 300 ops/s steady, mix 6:2:1:1, 4096 keys, 4 writer threads,
3 write attempts, no burst, 2 s per-request timeout), S2 on the same profile plus
`--burst 10` (final 10% of the run at 2× rate), and S6 on the soak profile —
`--duration 60s --burst 10`, so its last churn kill lands under the elevated rate.
One suite-side switch is live: `-Dstress.repeat` sets S6's churn round count R
(default 3; R = 1 is the runner-pressure escape valve, §7). The full flag grammar already
exists in `DriverOptions.fromFlags` (`--duration` required, `--rate`,
`--mix put:get:delete:expire`, `--seed`, `--keyspace`, `--threads`, `--attempts`,
`--burst <percent>`, `--timeout`) — the one parser shared with the upcoming
`ClientMain bench` (D-track).

**When it fails:** the assertion names the bar and shows samples, and the harness writes
`target/chaos-dump-<scenario>.txt` (one per scenario — `chaos-dump-S0.txt` through
`chaos-dump-S6.txt`) with the per-node term/index/role tail, the violating key's full
ledger tail, the op histogram by outcome, and the node-view diff. A flake that cannot be
read in 30 seconds is a harness bug, not a flake.

**What it does not do:** no throughput benchmarking (modest load on purpose — this is
correctness-under-chaos), no SLO gating, no disk-durability claims, and no free-running random
chaos (scenarios are seeded, deterministic scripts).

## 1. What this proves — and what it honestly does not

The harness stands up a production-shaped multi-node cluster **over real sockets**, drives
concurrent client load that writes (and reads, deletes, expires), inflicts chaos (kill a
node, isolate a node's network, shape the load), and asserts cluster properties. The
properties are named precisely so nobody overclaims:

| Property | Claim this harness makes |
|---|---|
| **Durability (Raft-level)** | A verb the cluster **ACKed** (its future completed successfully) is readable with its value after the leader dies, a failover occurs, and partitions heal. *This is committed-entry durability over the in-memory state machine.* Disk durability is **out of scope**: Follow-up #2 (spill to a durable store) is user-deferred, and there is no disk sink to test (recorded, STRESS-CHAOS §6 stage H2) |
| **Safety** | No key ever holds a value that was never part of its operation history (no torn/impossible values); **at most one leader per term** survives every scenario — including every restore (`assertAtMostOneLeaderPerTerm`, already in `ClusterKit`) |
| **Quorum discipline** | While a minority is isolated (quorum unreachable), the cluster **stops ACKing** new verbs; verbs fail with a timeout and those failures are counted, never silently lost-into-a-wrong-value |
| **Liveness** | While a quorum is reachable, the cluster keeps committing under load and under single-node faults; a killed/sealed non-leader does not stop writes |
| **Convergence** | After any fault is removed and the cluster quiesces, every live node's local view of the keyspace is identical |

**What it does not prove** (recorded, not forgotten): multi-host / real hardware-network
faults (faults are in-JVM socket-level, same mechanism `SocketChannelMiddleware.interrupt`
provides production); true OS-level `kill -9` of a node JVM (harness `hardStop` is a harness
teardown — unclean-death simulation is a stage-H candidate); client-process crashes (the
clients live in the harness JVM; the out-of-process variant exists as `ClientMain bench`
once D lands).

## 2. Inventory — the tree already has 80% of the chaos kit

Everything below is **committed code**, cited by path; the harness is mostly composition:

- **`src/test/java/com/github/jocull/raftcache/lib/cache/ClusterKit.java`** — the reference
  harness: 3 nodes over real sockets, each with its own `SocketChannelMiddleware`,
  `InMemoryTopologyDiscovery`, `RaftManager`, `RaftNode`, `PartitionMap`, `DistributedCache`.
  Chaos + observation API: `interrupt(i)` / `restore(i)` (partition), **`hardStop(i)` /
  `restart(i)`** (kill / re-join), `awaitLeader`, `awaitNewLeader`, `awaitSingleLeader`,
  `awaitApplied(i, idx)`, `awaitAppliedAll(idx)`, `localViewOf(i, key)` / `localHas(i, key)`
  (per-node views for convergence checks), `assertAtMostOneLeaderPerTerm()` (safety net),
  plus a `ClusterKit(MutableClock)` constructor for deterministic TTL.
- **`SocketChannelMiddleware.interrupt(addr)` / `restore(addr)` / `isInterrupted(addr)`**
  (main scope) — *network seal*: the node's outbound sends drop at the door and its inbound
  deliveries are discarded, checked on every hop, for every side. This is the production-
  honest partition primitive; the harness uses it, not a fake.
- **`PassThruMiddleware.setNodeLatency(addr, ms)` / packet-loss setter** (main scope) — the
  in-repo slow/flaky-node precedent and its pinned tests
  (`RaftNodeFlakySlowNodeTest`: slow follower catches up under a live quorum; slow leader
  keeps the cluster live and safe). `SocketChannelMiddleware#setNodeLatency` (LANDED
  2026-12-28) ports the latency half over real sockets — deadline-held writer + delivery
  thread, handshake exempt (§3); packet loss was not ported.
- **`RemoteCacheClient`** (main scope) — the production client the driver will use: verbs
  over real sockets, leader discovery via `StateRequest`, Redirect-hint recovery,
  refused-set anti-loop (B §3.5), `DEFAULT_REQUEST_TIMEOUT = 10 s` (acceptance tests run a
  2 s budget under kill/failover and pass), typed `NoLeaderException` / `TimeoutException`.
- **`RemoteCacheClientAcceptanceTest`** (B4) — the single-verb-story precedent this
  harness generalizes: full verb journey over sockets, leader-kill → new leader → leader
  write still lands, restore → converge. The harness = the same claims under **concurrent
  mixed workload**, in **more scenarios**, with an automated verification layer.
- **Protobuf wire (Follow-up #11, done)** — all of the above already runs over the real
  cross-language wire (envelopes 15–20), so the claims are not in-JVM-object artifacts.

## 3. Gaps to build (all new; test-scope unless noted)

| Piece | Scope | What it is |
|---|---|---|
| `StressCluster` | test | Generalization of `ClusterKit`: node count as a constructor parameter (default **3**; 5 available for scale runs). Same surface. Mechanical — the fixed `NODE_COUNT = 3` constant becomes a field; nothing else changes. Rationale for keeping 3 the default: quorum-2 makes *both* interesting regimes reachable (seal 1 → quorum intact, live-commit-under-partition; seal 2 → quorum lost, quorum-discipline), at the existing test-suite cost |
| `WorkloadDriver` + `DriverOptions` | **main** (shared) | Concurrency + load-shaping engine, §4. Main scope by necessity — a main-scope `ClientMain bench` cannot reference a test-scope class — owned by D-track (D4, `REMOTE-CLIENT-D-PROCESS-BOUNDARY.md` §2.5); this harness (test scope) imports it. One implementation, one shared flag parser, no second implementation |
| `DurabilityLedger` + `Verifier` | test | The operation journal + the end-of-scenario and continuous checks, §5 |
| `ChaosDirector` | test | A scenario = an explicit, seeded, wall-clock script of cluster events (§6). Deterministic by construction; no free-running random chaos in the suite |
| slow-node latency knob on `SocketChannelMiddleware` ✅ LANDED 2026-12-28 | **main** | `PassThruMiddleware`'s latency profile ported as a per-node, swappable, thread-safe floor on the socket middleware (same pattern as the existing `interrupt` set — read on every hop from unrelated threads). Outbound frames are held by the connection's writer until their send-time deadline, inbound frames by its delivery thread until their read-time deadline, so neither node executors nor readers park and the frame cadence is preserved; handshake exempt. Packet loss was not ported (S7 needs latency only). Enabler for S7; pinned by `SocketChannelMiddlewareLatencyTest` |

## 4. Workload model (`WorkloadDriver`)

- **Clients:** T writer threads (default T = 4), each owning **its own `RemoteCacheClient`**
  (one client per thread by default — shared-instance thread safety is unaudited, see §7).
  This models "a collection of stress apps hitting the servers", not one connection.
- **Keyspace / values:** K = 4096 keys (configurable); values ≤ 256 B, **deterministically
  derived**: `value(key, seq) = hex(key) ‖ seq ‖ seed`. Every byte a client writes exists in
  its ledger, so verification is exact against the journal (the sound per-key invariant,
  §5 bar 3) — no sampling needed.
- **Operation mix** (driven by a `SecureRandom(seed)` stream): `put` 60% / `get` 20% /
  `delete` 10% / `expire` 10%. **TTLs are set ≥ run + 60 s** so expiration never flips a
  key's expected state mid-scenario; the expiration *path* itself is pinned deterministically
  by the existing TTL tests on the `ClusterKit(MutableClock)` variant. (Keeping expiry out of
  the mixed workload is a deliberate determinism choice, recorded.)
- **Load shaping** — phase machine per scenario:
  1. **ramp** (≤ 20% of duration): linear rate 0 → target;
  2. **steady**: target aggregate ops/s (modest by design — this is *correctness under
     chaos*, not a throughput benchmark; default 200–500 ops/s over localhost 3-node,
     tunable via `-Dstress.rate`);
  3. **burst** (optional, ~10% of duration, scenarios that want it): 2× steady;
  4. **quiesce**: drain in-flight, no new ops, verifier runs.
  Chaos events are scheduled **on the phase timeline** (e.g. "at the start of burst"), not
  at wall-clock timestamps — reproducible regardless of runner speed.
- **Verb resolution policy (the rule that keeps the ledger honest):** the driver retries a
  timed-out write (same key, fresh `seq`) up to `maxAttempts` (default 3) before giving up —
  with a short **linear backoff between attempts** (`requestTimeout/8 × attempt`: S0 ⇒ 250 ms
  then 500 ms). The budget is a policy with a time dimension, not just a count: with a
  fast-failing dial at a just-killed node a tight no-backoff loop would burn the whole budget
  inside the ~200–500 ms election window and abandon writes that one more probe round would
  have resolved (S1 regression, 2026-12-08);
  *quorum-loss windows are different* — the director pauses new ops and retries on those
  windows are suppressed (a minority must be allowed to fail verbs, that is the assertion).
  The ledger therefore records only **resolved** ops (ACKed) plus a bounded count of
  abandoned ones, and models the key's expected final state as the last-wins fold of
  resolved ops. This is a deliberate, *documented* harness policy (a cache write retried to
  a fresh value is benign last-writer-wins), not a protocol claim — the protocol's actual
  "timed-out-but-maybe-committed" semantics are exercised and counted, never hidden. The
  *verifier* does not demand that exact fold: the leader dispatches ACKs asynchronously, so
  ACK order is not commit order, and it checks the sound invariant over the ledger instead
  (§5 bar 3) — which holds whenever the true committed state is the ledger's, and adds the
  no-impossible-value and direction bars on top.

## 5. Verification layer

Continuous (throughout every scenario):

1. **Read-after-write:** sampled `get` immediately after each ACKed `put/delete` returns the
   just-ACKed state (leader applies before it ACKs — the property B4 pins, now under load);
2. **No impossible values:** every value ever returned by any `get` equals a value in that
   key's operation history (catches torn reads and split-brain stale answers at the moment
   they happen, not just at the end).

**Position twin of check 2 (hardening P3, in `WorkloadDriver`):** a stronger,
position-based check the value-based one cannot express — a read whose seq decodes above
the max seq the run *issued* for that key (`maxIssuedSeq`, recorded the moment a write is
issued, before its client call) is a value the run never sent: a ghost write, a wrong
key/value mapping, or a seq-derivation error — and is counted as a `rawViolation` (the
guard: `ConcurrentReadFrontierTest`). Recorded at *issue* rather than ACK (the option-D
deviation from the plan's literal ACK-time frontier, documented in `WorkloadDriver` §5
and the guard's javadoc): on a healthy cluster every served value was committed, and every
committed value was issued before its call went out, so the issue frontier is sound —
while an ACK-time record races the ACK delivery itself and would flag fully legal
committed values.

**Committed-value safety (hardening P7, in `WorkloadDriver`):** the per-write bar —
an ACKed write never disappears or regresses to a pre-commit state. After each ACKed
`put`/`delete`, the driver read-backs the key from the serving leader: for an ACKed PUT
with no resolved DELETE, absence — or a decodable seq below the ACKed seq — is a
committed-value loss; for an ACKed DELETE, a present value is a regression of the
deletion. It is a *separate* counter from the impossible-value bar and is never folded
into it: a committed value is a real value this run wrote (or absence), not an
impossible one — so an undecodable readback, or one whose seq exceeds the max-ACKed
seq, is still a `rawViolation`, and a *failed* readback (a `RuntimeException`, e.g.
racing the kill) is not a loss either: the read may have failed for availability
reasons, so it is warned, not counted. The bar is sound only in the single-key/
single-writer context, where ACK order is commit order (§4.5): in the multi-writer
workload the leader dispatches ACKs asynchronously and concurrent writers legitimately
overwrite each other (the LWW lag *is* the read model), so the driver fires the bar only
when `keySpace==1 && threads==1` (`committedValueBarEnabled`) — vacuously green in every
other profile, which is what keeps the soak's `committedValueLoss` counter at zero by
construction. The counter is fanned out to the ledger (with bounded samples in the
failure dump) and gated by the verifier (bar 4) and `bin/soak.sh` (a hard verdict bar).
Its guard is the mutation proof in `CommittedValueLossChaosTest` — an injected
committed-value loss must make the bar fire.

End-of-scenario (after quiesce, on the live leader, then cross-node):

3. **Durability + correctness — the sound per-key invariant** (entire key space, no
   sampling): (a) every live node agrees on (present, value); (b) a present value is one
   this run's resolved PUTs established; (c) a resolved PUT with no resolved DELETE implies
   presence. (b) and (c) are gated on the key having *no abandoned* op — an abandoned
   write may still have committed, and the client cannot recover the cluster's commit
   order. (The byte-exact last-ACK-wins fold was unsound under concurrent same-key writes —
   the leader dispatches ACKs asynchronously, so ACK order is not commit order — and is
   retired; these bars catch every true violation it did.)
4. **Convergence:** `localViewOf(i, key)` identical across all **live** nodes
   (`awaitAppliedAll` first, then the view scan — a view mismatch where apply indexes match
   is a real bug, reported with the diff);
5. **At-most-one-leader-per-term:** `assertAtMostOneLeaderPerTerm()` after **every** scenario
   (including ones that "passed" the others) — the split-brain net;
6. **Quorum discipline (quorum-loss scenarios only):** during the sealed window, zero new
   ACKs beyond the in-flight grace (≤ ops in flight at seal time) — counted and asserted.

**Failure forensics:** on any assertion failure, the harness emits a structured dump
(WARN log + `target/chaos-dump-<scenario>.txt`): per-node term/index/role tail, the
violating key's full ledger tail, op histogram by outcome, the impossible-value and
committed-value-loss samples (bounded), and the node-view diff where applicable. A flake
that cannot be read in 30 seconds is not a flake, it's a harness bug.

## 6. Scenarios

All on `StressCluster(N=3)` unless noted. `K` = node index; "leader" = the `awaitLeader`
winner at scenario start. Pass = all applicable §5 assertions + SLO within budget (§8).

| id | Setup | Chaos event (on phase timeline) | Headline assertion |
|---|---|---|---|
| **S0** | 3 nodes, steady 30 s, mixed workload | none | Baseline: all ops resolved, durability + convergence + RAW 100%; the suite's "healthy" invariant |
| **S0B** ✅ hardening P5 (2026-12-03, `0a480a2`) | the S0 profile with the driver's burst tail: final 20% of the run at 2× rate (`burstPercent=20`), in-JVM and OOP | none | S0's bars under the elevated peak load — `abandoned=0 rawViolations=0`, p99 reported (MET, soft); the driver's burst shaping finally exercised in the suite |
| **S0F** ✅ hardening P6 (2026-12-03, `788fbd8`) | 5 nodes, the S0 profile | none | S0's bars at N = 5 (quorum 3); opt-in — `-Dstress.n=5`, skipped in the default run to keep the gate flat (32.7 s targeted) |
| **S1** | steady | **kill the leader** mid-steady (B4, generalized) | new leader within budget; in-flight ops either ACK (correct value) or fail loudly — no silent loss; reads succeed immediately after; durability fold survives |
| **CVL** ✅ hardening P7 (2026-12-04, `d2d3256`) | bar-enabled profile: `keySpace=1, threads=1`, S0 shape (30 s, 300 ops/s, mix 6:2:1:1) | **hard-stop the leader** mid-steady (0.60·D) | the §5 committed-value-safety bar under a real leader loss: zero lost committed values (ACKed PUTs still present, no regression below the max-ACKed seq) over the two survivors, with S1's other bars; new leader ≤ 5 s (measured mid-run on the chaos thread); plus the deterministic mutation proof — inject a committed-value loss and the bar must fire (`CommittedValueLossChaosTest`) |
| **S2** | ramp → **burst** | **kill a non-leader during the burst** | cluster keeps ACKing through the burst; after `restart(K)` + quiesce: convergence 100%, at-most-one-leader-per-term |
| **S3** | steady | **seal a non-leader** `interrupt(K)` for a hold window, then `restore(K)` | quorum intact ⇒ commit continues (ACK rate ~steady); sealed node falls behind; on restore it catches up (convergence) — the Pre-Vote era property, over real sockets |
| **S4** | steady | **seal the leader** | old leader loses quorum, its verbs fail or redirect and **never ACK a minority write**; new leader commits throughout; on `restore`: old leader steps down, cluster converges, **no torn value on any key** — this is the split-brain headline |
| **S5** | steady | **seal two nodes** (quorum lost, 1 of 3) | zero new ACKs during the window (quorum discipline, graced); verbs fail and are counted; on restore: cluster re-live within budget, then an S1-style durability pass over the window boundary |
| **S6** | soak | **churn loop** × R (default R = 3, `-Dstress.repeat`): kill a random node → wait → `restart` → hold steady → repeat, with an occasional burst overlaid | after *each* round: convergence + one-leader-per-term; across rounds: zero correctness violations; total wall ≤ budget. This is the "run it and watch it not break" scenario |
| **S7** ✅ LANDED 2026-12-28 | steady | **slow the leader** (socket latency knob, 200 ms/hop floor) at 0.60, reset at 0.85 (phase clock anchored on the first resolved write — `run()`'s preflight probe precedes the phase clock) | cluster stays live and safe while the leader is slow (the `RaftNodeFlakySlowNodeTest` claim, re-pinned over real sockets): writes resolve inside the window, zero abandoned / impossible values; convergence after reset |
| **H1** ✅ **LANDED 2026-12-02** (`OutProcessH1Test`, OOP matrix stage A+B `3fa86dc`) | — | **unclean death of 1 of 3** (no `close()`, OS-level kill), restart of the victim | rejoin from the **live quorum**: the restarted node re-replicates (log, or snapshot after compaction) and the fold survives — the same Raft-level durability as S1/S2, but over the real OS-process boundary (orphaned sockets, port reuse), which S1/S2's in-process `hardStop` cannot see. **No disk involved** — with a survivor holding the committed log, no durable store is needed. Green in the default suite (42.6 s in the 2026-12-02 gate) |
| **H2** *(horizon — not built)* | — | **total loss**: all 3 JVMs die, then the cluster is brought back up | **disk durability** — with the state machine *and* the log in-memory, no survivor means nothing to re-replicate from; only a durable sink of committed entries recovers it. **Blocked on Follow-up #2** (durable store, user-deferred); listed here so the stage is visibly queued, not dropped |

## 7. Decisions recorded during this spec

- **3 nodes by default over 5:** the two regimes (commit-under-partition *and* quorum-lost)
  are both reachable at N = 3 and every existing test + `ClusterKit` surface already assumes
  it; N = 5 stays a one-line `StressCluster(5)` option — **confirmed as default by the user
  2026-11-29**, to be used only for named scenarios that need a regime 3 cannot reach —
  concretely "a minority of ≥ 2 live nodes together, still quorum-less" (commit-under-
  partition *and* quorum-lost are both already reachable at 3: seal 1 / seal 2)
- **In-JVM client threads over subprocess clients in the suite:** tighter assertions (shared
  ledger, zero IPC), same socket path (clients dial real server sockets — subprocesses change
  nothing about the protocol under test); the *out-of-process* variant still exists as the
  human/soak path (`ClientMain bench` against `NodeMain` ×3) once D lands.
- **Deterministic chaos, seeded RNG, wall-clock phases** (see §4): reproducible flakes are
  the only kind of flake this suite accepts; `@Timeout(2× budget)` on every test so a hung
  scenario fails CI instead of freezing it.
- **`mvn -B test` stays the gate; scenarios run in the default suite** (consistent with
  B4 already running multi-node socket tests in-suite), with the SLO budgets in §8 chosen
  so the whole harness adds ≤ ~3–4 min of wall time. If a runner cannot hold that, S6
  defaults to R = 1 there via the same `-Dstress.repeat` switch, not a profile split.

## 8. SLOs (initial budgets — measure on the first green pass, then ratchet; correctness bars never ratchet)

| Metric | Initial budget | Notes |
|---|---|---|
| p99 ACK latency, steady, S0 | ≤ 250 ms (localhost, 3 nodes, ≤ 500 ops/s) | soft — measured and reported; no SLO violation fails S0 |
| p99 ACK latency, S0B burst tail | same ≤ 250 ms (2× rate over the final 20% of the run) | soft — measured and reported; P5's first green run MET |
| New leader elected after kill (S1/S2) | ≤ 5 s | election-timeout scale; B4 already passes a 2 s *request* budget, so headroom is large |
| Cluster live again after restore (S3/S5) | ≤ 10 s | includes catch-up to convergence |
| Quorum-lost window: spurious ACKs (S5) | 0 (beyond in-flight grace) | hard |
| Correctness (durability / no-impossible-value / committed-value-safety / convergence / one-leader-per-term) | 0 violations, **every** scenario | hard, never ratcheted; committed-value-safety applies to the bar-enabled profiles (single-key/single-writer — §5) and is a hard verdict bar in `bin/soak.sh` |
| Total harness wall (S0–S6 at defaults) | ≤ 3–4 min | soft; budget for `mvn -B test` hygiene |

## 9. Staged plan (each stage lands green: `mvn -B test`)

| Stage | Deliverable | Acceptance bar |
|---|---|---|
| 1 ✅ LANDED | `StressCluster` (generalized kit), `WorkloadDriver`, `DurabilityLedger` + verifier; **S0** | S0 green: 30 s mixed workload, all ops resolved, 100% byte-exact fold check, convergence; suite wall increase ≤ 1 min |
| 2 ✅ LANDED | `ChaosDirector` wired to `hardStop`/`restart`; **S1 + S2** | leader-kill + non-leader-kill-under-burst pass all §5 assertions within SLOs; dump file produced on a deliberately-failing local run (forensics path exercised) |
| 3 ✅ LANDED | seal family **S3 / S4 / S5** | all three green, incl. S4 no-torn-value and S5 zero-spurious-ACK; at-most-one-leader-per-term holds after every restore |
| 4 ✅ LANDED | **S6** churn soak (`-Dstress.repeat`), SLO report printout, final suite hygiene | S6 green at R = 3 (R = 1 allowed under runner pressure); total harness ≤ 3–4 min; full suite green |
| 5 ✅ LANDED 2026-12-28 | S7 slow-leader over sockets (main-scope `setNodeLatency` knob) | S7 green (2 runs: 18/20 writes in-window, live again ≤ 201 ms after reset); existing flaky tests unchanged |
| H1 ✅ LANDED 2026-12-02 | unclean death of 1 of 3 + rejoin from the live quorum, over the OS-process boundary (landed with the OOP matrix, stage A+B `3fa86dc`) | re-replication (log/snapshot) rebuilds the victim; fold survives. D-track has landed → `OutProcessH1Test` over real `NodeMain` processes (42.6 s in the 2026-12-02 gate); **not** the durable store |
| P7 ✅ LANDED 2026-12-04 `d2d3256` (hardening) | the §5 committed-value-safety bar in the driver + `CommittedValueLossChaosTest` (chaos-green under a leader kill, at the bar-enabled profile) | `committedValueLoss=0` ∧ `abandoned=0 rawViolations=0` over the two survivors, new leader ≤ 5 s; the injected-mutation test makes the bar fire (the counter is not a no-op); full suite green |
| H2 | *(horizon)* total-loss recovery (all nodes dead → restart) | disk durability — blocked on Follow-up #2 |

**✅ Out-of-process matrix (NodeMain ×3 + `ClientMain bench` under the same chaos scripts)
LANDED 2026-12-02, as soon as D-track stages 1–3 had landed** — same scenarios, new
transport boundary: stage A+B `3fa86dc` (S0, H1, S1, S2) + stage C `a8b1383` (S3–S6, plus
the transport fixes the real-process runs exposed: dead-connection skip + eviction in the
leader send loop, snapshot resend pacing, bounded per-connection writer queue, non-parking
client discovery, candidate self-vote log line). All eight OOP tests green in the default
suite (550 tests / 0 failures / 1 pre-existing skip; wall S0 26.5 s, H1 42.6 s, S1 43.5 s,
S2 50.7 s, S3 31.5 s, S4 51.8 s, S5 50.4 s, S6 77.7 s). The consistency hardening
(2026-12-03) then landed four more OOP bars on the same matrix: cross-client
read-your-write under bounded convergence (`OutProcessCrossClientRYWTest`, P1 `59f19b9`),
the leader-kill read-overlap bar (`OutProcessLeaderKillReadTest`, P4 `e5081d4`), burst S0
(`OutProcessBurstS0Test`, P5 `0a480a2`), and 5-node S0 (`OutProcessS0FiveTest`, P6
`788fbd8` — skipped by default; run with `-Dstress.n=5`). Final gate: 558 tests /
0 failures / 2 skips. Then (2026-12-04, `d2d3256`): the §5 committed-value-safety bar with
`CommittedValueLossChaosTest` (P7 — in-JVM, chaos-green under a leader kill plus a
deterministic mutation proof), and the `OutProcessLeaderKillReadTest` overlap witness
re-anchored to progress (see the P4 follow-up in `HARDENING-PLAN.md`).

## 10. Risks / open questions

- **Runner wall clock:** chaos tests are the slowest class in the suite. Mitigation is the
  modest-rate decision (§4) + the phase-timeline chaos (§4) + the ≤ 3–4 min budget with the
  R-knob escape valve; if a future scenario set breaches the budget, the fix is "drop the
  rate", not "drop the assertion".
- **`hardStop`/`restart` are harness teardown, not OS crash** — the unclean-death stages are
  the honest version: **H1** (1 of 3 dies; rejoin from the live quorum) is queued behind
  D-track, not behind the durable store — the survivor's committed log/snapshot is the
  rebuild source and no disk is needed; **H2** (total loss) is queued behind the
  durable-store item, recorded, not implied.
- **TTL under chaos** is excluded from the mixed workload by rule (§4); the one place it
  interacts (expiration landing while a node is sealed) is exactly the non-determinism the
  ledger's resolved-ops rule exists to avoid — keeping them out of scope is the feature.
- **Log growth during S6 soak:** long runs cross the snapshot/compaction path (SNAPSHOTS.md)
  — this is *intended* coverage (chaos interleaved with compaction is a hard real-world
  combination); the verifier checks state (not raw log tails), so compaction is invisible to
  the assertions, which is the point.
- **`RemoteCacheClient` shared-instance thread safety** is unaudited; the per-thread-client
  default (§4) sidesteps it. If an audit later blesses sharing, the driver keeps one client
  per thread anyway (it matches the "many apps" model better).
- **N = 5 scale runs** — landed with hardening P6 (`ProcessCluster.ofNodeCount`, S0F
  opt-in via `-Dstress.n=5`, skipped by default); the default stays 3 (§7) and S0F is the
  named scenario that needed 5.
