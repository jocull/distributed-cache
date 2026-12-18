# Auto-Reconnect (spec)

**Status:** **IMPLEMENTED — A1+A2+A3+A4+A5 all landed (2026-12-17).** A1
`7e86b15` (not-live predicate + limbo eviction), A2 `336718f` (re-dial policy +
§8.1 double-dial breaker), A3 `dbdb597` (bounded connect + §8.1 ping-pong
replacement + catch-up witness exemption; full suite **647/647 GREEN**;
`negctl` **PASS**), A4 `657a9f3` (boundedness + zero steady-state cost; full
suite **658/658 GREEN**), A5 (the policy is now **ON by default** — opt out with
`-Dnode.autoReconnect=false` — plus the **reach-out liveness fix**: the §8.1
double-dial decision moved from accept time (keyed on the untrustworthy
presented address) to **bind time** (keyed on the `Introduction` sender), and
the leader's empty-replicas commit-shortcut no longer freezes the heartbeat
loop; full suite **658/658 GREEN**). **The safety half (commit-quorum witness
exclusion) was always on and is unchanged; a healthy cluster pays zero per the
A4 steady-state pin.**
**A3 gate outcome (2026-12-17):** the defect-#8 *mechanism* — a healed
split that never heals, a stale leader holding a wiped quorum — is **closed**
(the split now heals and the stale leader is dethroned). The `two-kill-storm`
gate, however, is still RED in a **different, narrower shape**: 25 failing
keys (vs **31** in the A1+A2 baseline run `2026-12-17T00:59:48`; the original
defect-#8 run `2026-12-16T16:34:43` failed **1 key — key 5** — in the *more
severe* split-permanence shape, now closed) — all **transient stale reads
in the post-heal election-storm window** (17:23–17:40 UTC), **no lost
writes** (every key converges to its final value), and the cluster **does
converge** (no failures after 17:40). Note the shape change is the point: the
severe defect-#8 failure (a stale leader resurrecting a value that a committed
FLUSHALL had erased, on a wiped quorum) is gone; auto-reconnect turned it into
a bounded, self-healing
election storm (A1+A2: 31 keys) that A3 trims to 25. Residual root cause: the
in-memory-log catch-up limit (defect #7 class) — `SNAPSHOT_TRIGGER_ENTRIES=5`
forces a full 6.35 MB state snapshot for any gap ≥5 entries, and the
transfer restarts on every leadership rotation, so the storm self-sustains.
Full closure requires the F2 durable log (deferred 2026-12-16) — the same
treatment defect #7 received.
**Close approved 2026-12-17 (user):** commit A3 with the residual
documented, rather than holding A3 for F2 or chasing a churn-only fix.
---
**Original spec status (2026-12-16):** SPEC — DEFERRED / ON HOLD. This is the
**`NETWORKING.md` §6.1 recorded follow-up** ("Auto-reconnect … Policy
(backoff, who-dials-whom) remains a follow-up"), promoted from a recorded
note to a full spec on 2026-12-16 because **defect #8 demonstrated the gap**:
the `two-kill-storm` RED
(`jepsen/jepsen-data/two-kill-storm/2026-12-16T16:34:43.377783855-05:00`)
is a stale-read-after-ACKed-FLUSHALL caused by a healed network that left the
group split — no auto-reconnect + a 2-kill wiping the other copies of the
committed FLUSHALL. Postmortem §10.4: "Either fix alone closes it: F2 … or
auto-reconnect (NETWORKING 6.1) — the pair would resync after the heal, and
node-3's newer term would dethrone any stale leader on first contact."

**Context documents (read in order):**
- `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §10.4 — the defect #8
  RED: the seven-link chain, the code-level limbo mechanism, the
  reproduction recipe, the standing harness rule. §10.3.3 — the
  single-connected-group premise of the 2-kill safety proof.
- `NETWORKING.md` — §2 (bounded sends, the "dropped frames are safe to lose"
  design), §6.1 (this follow-up, as recorded).
- `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md` — the complementary fix (F2).
  §5.7 addendum: the same defect #8 scenario re-run under F2.

## 1. The demonstrated gap (code facts)

The system's re-establishment mechanism **exists but is policy-less and, in
the defect-#8 shape, structurally blocked**:

1. **The API exists, called once at boot.** `RaftNode.connectWithTopology()`
   / `connectTo(NodeAddress)` (`RaftNode.java:47-75`, `RaftNodeImpl.java:465-471`)
   are idempotent and executor-enqueued (`RaftManager.java:172`); they are
   invoked **only at startup** (`NodeMain.java:214` phase 4; `Main.java:164`).
   `RaftNode.java:69-70` documents the gap: "no auto-reconnect;
   re-establishment is an explicit `connectWithTopology()`/`connectTo()`".
2. **The detection signal exists, is used for one purpose, and the action is
   missing.** The leader heartbeats every 50 ms
   (`RaftNodeBehaviorLeader.java:49` `heartbeatTimeoutMillis`); each outbound
   connection tracks `lastEntriesAcknowledged`
   (`NodeConnectionOutboundImpl.java:46,115-120`); and the existing
   liveness predicate `isCommitWitness(now)` =
   `!isDead() && lastEntriesAcknowledged.plus(200ms).isAfter(now)`
   (`NodeConnectionOutboundImpl.java:23,389`). The leader already *acts on*
   this — but only to **exclude stale peers from the commit quorum**
   (`RaftNodeBehaviorLeader.java:640`: "Witness node-1 is not live (last ack
   …, dead=false) — excluding from commit quorum"). In the defect-#8 run the
   node logged exactly this for node-1/node-2, then **did nothing else**:
   no re-dial, no channel replacement. Detection present; policy absent.
3. **A limbo channel blocks reconnection structurally.**
   `RaftNodeImpl.newConnection` (`RaftNodeImpl.java:263-269`) throws
   `IllegalStateException("Node … already has a connection")` if any
   connection to that remote exists; the only removal path evicts
   `isDead()==true` connections (`RaftNodeBehaviorLeader.java:476-496`,
   "the peer must re-dial"). A limbo channel — kernel retransmit limbo:
   writes accepted, never delivered, no error surfaced, `isDead()==false`
   (postmortem §10.4, link 3) — is **never evicted, so it can never be
   re-dialed**. The peer "must re-dial," and the re-dial that must happen is
   on the side holding the limbo channel. Neither side ever dials.
4. **The bounded-send design already makes re-dial safe.** Dropped /
   undelivered frames are "safe to lose: raft traffic is ack-gated and
   retransmitted" (`SocketChannelMiddleware.java` bounded-sends javadoc:
   `MAX_PENDING_FRAMES=128`, `SEND_OFFER_TIMEOUT_MS=10`, drop-newest). A
   replacement channel loses only what the old one never delivered — which
   the protocol retransmits or the client re-invokes. Re-dial does not
   weaken any existing guarantee.

**The gap in one sentence:** a healed (or persistent) transport split is
invisible to the policy layer — the node *knows* the peer is not live
(it logs it), *cannot* replace the channel that can't deliver (limbo guard),
and *has no rule* telling it when and how to dial again.

## 2. What auto-reconnect is / is not

**Is:** a transport **liveness policy** over the existing
`connectWithTopology`/`connectTo`/`disconnectFrom` machinery:

- a **not-live predicate** generalizing the existing witness window (dead
  OR ack-stale beyond a bounded not-live period — §5.1);
- **limbo-channel replacement**: the not-live predicate feeds the eviction
  path, unblocking re-dial (§5.2);
- a **re-dial policy** (who-dials-whom + per-peer exponential backoff with
  jitter, bounded, reset on a successful handshake — §5.3).

It restores the **connectivity premise** of the canonical Raft
safety/liveness arguments (the §10.3.3 single-connected-group premise)
*by supplying the environment* — exactly the F2 posture ("restore the
premise instead of adding a gate", F2 spec §4), applied to the transport
premise instead of the persistence premise.

**Is not (hard scope, per the standing rules):**
- **No vote-rule change, no new gate, no persistent refusal state.**
  Reconnection supplies connectivity; it is never compared in a vote, and a
  node that failed to reconnect is simply *unreachable* — honest, no
  self-livelock, no §8.6-shaped remembered state (the
  `ENDURANCE-EXTREME-WGL-POSTMORTEM` §8.6 standing rule applies by analogy:
  persistence/connectivity may only **supply**, never refuse).
- **No new wire message.** The re-established channel reuses the existing
  `Introduction` handshake frame (`RaftNodeImpl.java:283-288`);
  `wire.proto` oneof 1–24 stays frozen.
- **No changes to the checker, the client, the nemesis effect functions, or
  `negctl`.** The bar that RED'd is the bar that adjudicates.
- **No changes to the bounded-send design** (`MAX_PENDING_FRAMES`,
  `SEND_OFFER_TIMEOUT_MS`, drop-newest), the liveness-witness gate, the
  commit-quorum replica filter, or the leader's existing dead-connection
  eviction (which this spec *extends*, not replaces).
- **Not a safety fix for defect #7.** A kill still wipes an in-memory log;
  reconnection does not restore lost copies. F2 closes #7 **and** #8;
  auto-reconnect closes **#8 only**. They are complementary, independent code
  paths (transport vs. log persistence), and both may land.
- **Opt-in default-OFF** (the watermark/IT lesson, F2 spec §5.5): the
  partition ITs in `NETWORKING.md` (N4/N5) and the stage-D IT 7 assert the
  *documented* "a dead channel stays dead" behavior; flipping it by default
  would re-derive those assertions. The policy sits behind a flag (see §5.4).

## 3. The invariant to restore (one sentence)

**A peer channel that can no longer deliver — dead, or ack-stale beyond a
bounded period — is replaceable and is re-dialed by policy within a bounded
time**, so that a healed split converges to a single connected Raft group
without an operator action, while a persistent split stays quiet (bounded
backoff, no hot dial loop).

## 4. The two failure modes (the policy must cover both)

| Mode | Transport state | Detected by | Today's behavior | Defect-#8 role |
|---|---|---|---|---|
| **(a) transport-dead** | channel marked dead (`isDead()==true`) | the dead flag; writer thread error | evicted (leader path only) with "the peer must re-dial" — and the re-dial never comes | the post-run storm's stuck channels; the same mechanism at smaller scale |
| **(b) limbo / alive-stuck** | `isDead()==false`; writes accepted by the kernel, never delivered; no error | **only the application-level ack signal** (`lastEntriesAcknowledged` stale while heartbeats flow) | *nothing* — never evicted, never re-dialed, excluded from commit quorum only | **the defect-#8 mode** — node-1/node-2 vs node-3 for the whole 65-s window |

Mode (b) is the hard one and the one the spec exists for: the transport
layer *cannot* tell the node the channel is bad, so the policy must key off
the Raft-level liveness signal the node already maintains. A fix that only
"reconnects when the channel is dead" leaves defect #8 open.

## 5. Design (sketch — decisions finalized in the goal phases)

### 5.1 Detection — generalize the existing liveness signal

- **Predicate:** `notLive(now) := isDead() || lastEntriesAcknowledged
  .plus(NOT_LIVE_PERIOD).isBefore(now)`. `NOT_LIVE_PERIOD` is a **new,
  larger** constant (distinct from the 200 ms `COMMIT_WITNESS_WINDOW`, which
  is tuned for the commit-witness role, not for reconnection) — candidate
  order of seconds, configurable; it must be ≫ the 50 ms heartbeat cadence
  and ≪ any test window that asserts "still split".
- **Why the ack signal is sound in a quiet cluster:** the leader heartbeats
  every 50 ms (empty `AppendEntries`, still ack-gated), so a *healthy*
  follower's `lastEntriesAcknowledged` keeps advancing even with zero
  workload. Staleness is therefore a split/limbo signal, not an idle-cluster
  artifact. (Confirm in P1 that the follower acks heartbeat frames — the
  defect-#8 logs show acks tracking AppendEntries traffic; heartbeats are
  the same frame type.)
- **Trigger on both sides.** Leader: the existing "Witness … is not live"
  path is the natural call site (it already evaluates the predicate per
  replica). Follower: the election-timeout path already observes
  "no `AppendEntries` received"; the re-dial policy piggybacks on the same
  tick (a follower that is storming pre-votes is, by definition, not
  receiving from the leader it believes in — the defect-#8 node-1 was doing
  exactly this for 28 minutes).

### 5.2 Replacement (unblock the limbo channel)

- Extend the leader's dead-connection eviction
  (`RaftNodeBehaviorLeader.java:476-496`) from `isDead()`-keyed to
  `notLive(now)`-keyed — same mechanism (drop under the list monitor, close
  outside it), same log line, plus the limbo case. The follower-side
  equivalent lives wherever that node's peer set is maintained
  (`RaftNodeImpl.activeConnections`).
- After eviction, `connectTo(remote)` passes the
  "already has a connection" guard (`RaftNodeImpl.java:263-269`) — the
  structural block of §1.3 is removed by construction.
- **Undelivered-queue safety:** nothing new to prove — §1.4. The replacement
  channel starts at the node's current `TermIndex`; the peer's
  `prevLogEntry` check retransmits from the divergence point (the
  S6 zombie/transfer path, `RaftNodeBehaviorLeader.java:470-475` comment,
  already depends on exactly this).

### 5.3 Policy (who-dials-whom, backoff)

- **Who-dials-whom — full mesh, each side independent** (recommended): every
  node re-dials its own not-live peers. Rationale: with a deterministic
  split ("lower id dials higher"), a pair where the designated dialer is
  down cannot reconnect until it is up — coupling recovery to node
  identity. Full mesh costs one extra handshake per healed pair; dials are
  cheap (handshake budget 3 s, `HANDSHAKE_TIMEOUT_MS`; sub-millisecond on
  loopback) and each side's backoff is independent, so recovery of any pair
  depends on exactly one node being up — the minimum possible.
  Double-dial race (both sides dial each other, or a dial meets the peer's
  inbound) resolves in the existing accept/bind flow — **open question, P2**
  (§8.1).
- **Backoff:** per-peer exponential with jitter (e.g. 100 ms base → 2 s
  cap), reset on a successful handshake + `Introduction` exchange.
  **Boundedness requirements** (acceptance A4): a *persistent* split yields
  a dial every ≥ base·2^k (bounded rate, quiet cluster — the defect-#8
  lesson is that a split can last 28+ minutes; the policy must not burn CPU
  or log volume in that window); a *healed* split converges in one dial
  round (≤ cap + handshake).
- **No "is the peer down?" heuristic.** A killed peer and a split peer are
  indistinguishable from the ack signal (both go silent). Re-dialing a down
  peer costs one dial per backoff step — bounded and harmless. Do not add a
  down/up oracle; it would be new state the standing rules forbid.

### 5.4 Wiring — a flag, ON by default (A5)

- A configuration flag on the node (`RaftNodeImpl#autoReconnect`,
  `RaftNode#setAutoReconnect`, `-Dnode.autoReconnect`). **A5 flipped the
  default to ON**: a healed split now re-links without operator action. The
  documented `NETWORKING.md` "a dead channel stays dead" behavior is preserved
  behind the explicit **`-Dnode.autoReconnect=false`** opt-out.
- The flag-OFF behavior is still pinned: the `flagOff_*` unit tests and the A4
  throughput A/B's OFF arm now call `setAutoReconnect(false)` **explicitly**
  (explicit opt-outs, not implicit defaults), and `RaftNodeDisconnectTest` uses
  explicit `disconnectFrom`/`connectWithTopology`, independent of the flag.
- The Jepsen harness states the flag explicitly (`-Dnode.autoReconnect=true` in
  `docker-compose.jepsen.yml`); the two-kill-storm RED→GREEN discriminator §6.A4
  is now verifiable at the default.
- The default flip does **not** change the safety half — the commit-quorum
  witness exclusion (`RaftNodeBehaviorLeader.isCommitWitness`) has zero
  `autoReconnect` references and was already always on. A healthy cluster pays
  zero (the A4 steady-state pin).
- **The A5 policy fix (the reach-out liveness defect):** the §8.1 double-dial
  reconciliation no longer runs at ACCEPT time keyed on the presented socket
  address (a client may present a member's address — the flip tore down a live
  client, `ClientBWireServiceTest` 7/7 RED). Accept is now unconditional; the
  decision runs at **BIND time** in `RaftNodeBehavior#onIntroduction` →
  `RaftNodeImpl#reconcileIncomingBind`, keyed on the **`Introduction` sender**
  (the only identity a channel cannot forge; a client never sends one). And
  the leader's empty-replicas commit-shortcut reschedules its heartbeat when
  the policy is ON (flag OFF keeps the legacy loop-stop exactly — the RC2
  freeze: a partitioned leader that never saw the heal). See the A5
  regression-fix record in §6 for the full shape and pins.

### 5.5 Why this satisfies the standing rules

- Supplies the **environment** (connectivity), never a gate: the predicate
  drives *re-establishment only*; no vote compares it; no node remembers a
  refusal; a node that can't reach a peer is unreachable — the protocol's
  existing liveness machinery (elections, leader dethronement by term)
  handles the rest, as the defect-#8 analysis predicts ("node-3's newer
  term would dethrone any stale leader on first contact").
- No wire, checker, nemesis, or gate changes; the frozen oneof untouched.

## 6. GOALS — implementation (phases, each with a green gate)

> **Outcome (2026-12-17):** A1, A2, and A3 all landed. A1 and A2 hit their
> green gates as written. A3's defect-#8 *shape* (split-permanence) is closed
> and the defect-#8 mechanism is no longer reachable — but the gate suite
> `two-kill-storm` (flag ON) is still RED in a **narrower, transient shape**:
> 25 failing keys (vs **31** in the A1+A2 baseline `2026-12-17T00:59:48`; the
> original defect-#8 RED `2026-12-16T16:34:43` failed **1 key — key 5** — in the
> more severe split-permanence shape, now closed), **all transient stale
> reads in the post-heal election-storm window (17:23–17:40 UTC), no lost
> writes (every key converges), and the cluster converges by 17:40**. The
> residual is the in-memory-log catch-up limit (defect #7 class), not the
> reconnect policy; full closure requires the F2 durable log (deferred).
> **Close approved 2026-12-17 (user): A3 committed with the residual
> documented.** See the Status block at the top for the full record.

**A1 — the predicate + limbo eviction.** `notLive(now)` on
`NodeConnectionOutbound` (generalizing `isCommitWitness`); the leader's
eviction path extended to `notLive`; the follower-side equivalent.
**Pins:** a limbo (alive-stuck) connection is evicted after
`NOT_LIVE_PERIOD`; a new connection to the same remote can then be
established (the §1.3 structural block is gone); a healthy quiet-cluster
pair is **not** evicted (heartbeat acks keep the signal fresh — the
false-positive guard); existing suite GREEN (flag OFF: zero behavior change).

**A2 — the re-dial policy.** per-peer backoff + full-mesh trigger; the
double-dial race resolved and pinned (§8.1). **Pins:** healed split
converges in ≤ one backoff cap + handshake; persistent split stays at the
backoff cap rate (bounded dial count in a fixed window — the anti-storm
pin); dialing a genuinely down peer wastes exactly one dial per step;
existing suite GREEN (flag OFF).

**A3 — the defect-#8 scenario end-to-end (the discriminator) — LANDED 2026-12-17.**
Set the flag ON; stage the postmortem §10.4 recipe (leaked marathon-shape
partition, or REJECT/tcp-reset split held until channels die, heal,
`two-kill-storm`). **Expected: GREEN** — the pair resyncs after the heal; the
stale pair can no longer form a quorum without the frontier holder (or is
dethroned on first contact). This is the **RED→GREEN discriminator for
defect #8** — and note it is satisfied by *either* fix (F2 or this), per
postmortem §10.4: the discriminator adjudicates the shape, not the mechanism.
Full suite GREEN, `negctl` PASS, G8 pins + BUG-2 P1–P6 + the 6 vote-rule pins
unchanged.
**Landed (2026-12-17):** bounded connect (`CONNECT_TIMEOUT_MS = 200` in
`SocketChannelMiddleware.openChannel`); §8.1 ping-pong breaker (a re-dial
replaces a not-live connection instead of throwing, the live one wins the
bind); and the catch-up witness exemption (an actively-catching-up follower —
in-flight snapshot install — is exempt from the 200 ms "acked recently"
commit-witness test, so it is not wrongly excluded from the commit quorum
while it advances). 5 new pins: 3 predicate pins in
`AutoReconnectEvictionTest` (now 12) + 2 leader-level pins in
`RaftNodeBehaviorLeaderInstallSnapshotTest` (now 40) — the 12-17 shape
(commit (1,5) via leader+catching-up, not (1,3)/(6)) and the wedge-lapse
(bug #2 intact). Gates: full suite **647/647 GREEN**, `negctl` **PASS**,
G8 + BUG-2 P1–P6 + the 6 vote-rule pins unchanged. **The defect-#8 shape is
closed**; the gate suite's residual (25 transient stale reads in the
post-heal storm window, no lost writes, converging) is the in-memory-log
catch-up limit (defect #7 class) — full closure pending the F2 durable log.
Runs: A3 `jepsen/jepsen-data/two-kill-storm/2026-12-17T12:17:01.457428568-05:00`
(1828 s, 25 failing keys, ~80.4 ops/s, 73645 read / 73301 write ok, zero
`:fail`, 48 nemesis ops); A1+A2 baseline
`.../2026-12-17T00:59:48.245031955-05:00` (31 failing keys); original
defect-#8 RED `jepsen/jepsen-data/two-kill-storm/2026-12-16T16:34:43.377783855-05:00`
(1 key — key 5 — the more severe split-permanence shape, now closed).

**A4 — boundedness + performance — LANDED 2026-12-17.**
Throughput guard on a healthy run (F2-spec A3 analogue): reconnection adds
zero steady-state cost when the group is healthy (the predicate is checked on
the existing heartbeat tick; no new threads, no new I/O beyond the existing
frames). Re-measure if `NOT_LIVE_PERIOD` or the backoff constants are ever
retuned.
**Landed (2026-12-17):** (1) **fan-out cap** — `ReconnectPolicy.tick` dials
at most `MAX_DIALS_PER_TICK = 1` peer per tick: the first due (iteration
order) wins the slot and advances ≥ the base step, so a multi-peer outage
round-robins across ticks instead of bursting every peer at once (the
spec-§6 anti-storm bound, now at the policy level); (2) `CONNECT_TIMEOUT_MS`
200 → **100 ms** (≫ a healthy dial, ≪ the follower election timeout
`150 + random(151)` ms, so a failed dial cannot by itself push a healthy
follower into an election); (3) **§8.7 rate-limited not-live logging** —
per-connection `lastWitnessExclusionWarn` stamp + `WITNESS_WARN_PERIOD = 30 s`
(package-visible, test-shrinkable), `NodeCommunicationState.
shouldWarnWitnessExclusion(Instant)` (default true keeps stub behavior),
gating only the `RaftNodeBehaviorLeader` witness WARN — a long split is
~56 lines per excluded witness instead of ~33,000; (4) **no-new-threads
pin + throughput A/B guard** (`AutoReconnectSteadyStateGuardTest`): a flag-ON
healthy cluster spawns no reconnection threads across real heartbeat ticks,
and a partition-heal episode spawns only the `socket-mw-*` connection daemons
of the re-dialed pair, with writes at ≥ 90 % of flag-OFF throughput.
**Episode-test discovery (the half-open re-dial):** a re-dial that lands
while the peer is half-open leaves a *stuck handshake* — unbound (the
Introduction/announce never completes), skipped by the send loop (no
`remoteNodeId`), yet counted "usable", so the pair's next re-dial is
structurally blocked (`hasNodeConnection`) and a partitioned OLD LEADER
never hears the new term — split-brain after the heal (episode test RED).
Fix (flag-gated, §8.5 client-safe): a SEND-direction `introductionSentAt`
stamp in `NodeConnectionOutboundImpl` (set by the sole `sendIntroduction`
caller — the dialer; an incoming link or a B4 wire client never sets it) +
`NodeCommunicationState.isStuckHandshake(Instant)` (default false,
stub-safe): unbound + Introduction sent + `NOT_LIVE_PERIOD` elapsed →
`notLive`; `evictUnusableConnections` evicts it (the limbo case keeps its
bound gate, so the unbound client stays out — the send stamp is what
protects it) and that frees `hasNodeConnection` for the pair's next re-dial —
with both sides up, the bind completes. In-flight handshakes are protected:
a healthy bind is one round trip, far inside the window. **Pins:**
`AutoReconnectEvictionTest` (now 18) — stuck vs in-flight vs client
predicate pin, flag-ON eviction pin (exactly the stalled handshake, the
fresh bind and the client stay), and the structural unblock pin (a zombie no
longer blocks `connectTo` after the tick evicts it). **Gates:** full suite
**658/658 GREEN** (the 647 A3 baseline + 11 A4 pins); the episode test is
RED→GREEN — the log shows the intended chain: zombie evicted as "its
handshake stalled (the introduction never completed)", re-dial binds, the
old leader steps down, the single leader converges.

**A5 — ON by default (the default flip) — LANDED 2026-12-17.**
The policy is now **enabled by default**: a not-live / stuck connection is
evicted and its peer re-dialed on the existing ticks, so a healed split
re-links without operator action. The flag is kept as the **opt-out** (and the
test seam for the legacy "a dead channel stays dead" behavior):
- `RaftNodeImpl#autoReconnect` default `false` → `true`; the
  `RaftNode#autoReconnect()` interface default `false` → `true`; `NodeMain`
  reads `-Dnode.autoReconnect` as an explicit override (default ON;
  `-Dnode.autoReconnect=false` restores the legacy posture).
- The four `flagOff_*` unit tests and the A4 throughput A/B's OFF arm now set
  the flag `false` **explicitly** (explicit opt-outs, not implicit defaults),
  so the legacy path stays fully pinned.
- **Scope of the flip:** the safety half (commit-quorum witness exclusion,
  `RaftNodeBehaviorLeader.isCommitWitness`) has **zero** `autoReconnect`
  references and was already always on — the default change adds only the
  liveness half (evict + re-dial + §8.1 breaker). A healthy cluster pays zero
  (the A4 `AutoReconnectSteadyStateGuardTest` pin: no new threads, no extra
  dials, ≥ 90 % throughput). `docker-compose.jepsen.yml` keeps its explicit
  `-Dnode.autoReconnect=true` (now redundant with the default, kept to state
  intent); the plain `docker-compose.yml` (production shape) now inherits the
  ON default.
- **A5 regression fix (the reach-out liveness defect) — LANDED 2026-12-18.**
  The default flip exposed two defects in the §8.1/leader machinery that the
  flag-OFF runs never exercised:
  - **RC1 — the accept-time close keyed on an UNTRUSTWORTHY identity.** The §8.1
    double-dial decision ran in `RaftNodeImpl#onNewConnection` (at ACCEPT time)
    keyed on the presented socket address. A wire test client
    (`ClientBWireServiceTest.openClient`) deliberately presents a NON-target
    member's address, and the B4 production client presents its own bound
    address — so when the node held a live link to the *presented* address, the
    accept-time close tore down a live **client** (its PUT died, 7/7 RED) and
    could equally strand a racing member re-dial. The trustworthy identity is
    the **`Introduction` sender** (a client never sends one). **Fix:** every
    incoming is now ACCEPTED unconditionally (flag ON or OFF — the flag-OFF
    shape is the pure accept, so §5.4 zero-change for clients holds exactly);
    the §8.1 decision moved to **BIND time** in
    `RaftNodeBehavior#onIntroduction` → `RaftNodeImpl#reconcileIncomingBind`:
    THE LIVE ONE WINS THE BIND (existing working link kept; the redundant
    incoming torn down without a reply or a bind); INCOMING SUPERSEDES A
    NOT-LIVE OUTBOUND (the limbo is torn down so the fresh, path-proven link
    wins); AN IN-FLIGHT HANDSHAKE NEVER WINS AND IS NEVER EVICTED (the
    2026-12-17 ping-pong breaker, unchanged). Only a connection that
    INTRODUCES A MEMBER can trigger it — clients are never closed or evicted.
  - **RC2 — the leader froze when `replicas` emptied mid-reconnect.** The
    send-pass commit-shortcut (`RaftNodeBehaviorLeader`, `replicas.isEmpty()`)
    returned **without rescheduling** the heartbeat timer. With the policy ON,
    the eviction of the not-live links is exactly what empties that list
    (leaving only the unbound in-flight re-dial — its `Introduction` sealed in
    flight by the DROP partition), and the shortcut then stopped the leader's
    loop forever: no tick, no eviction, no re-dial, no election — a
    partitioned term-1 leader that never saw the heal
    (`AutoReconnectSteadyStateGuardTest` RED: node3 silent for the full
    30 s after the partition lifted). **Fix:** the shortcut now reschedules
    at one full heartbeat period (the same all-stale fallback the non-empty
    path uses — not the 0 ms reschedule that spun the executor in the
    REMOTE-CLIENT-D incident), keeping the evict + re-dial ticks alive until a
    re-dial binds; a pure single-node cluster still takes the commit shortcut
    on every pass (`RaftNodeTest` single-node pin unchanged). Flag-gated:
    flag OFF keeps the legacy loop-stop exactly (spec §5.4 zero-change).
  - **Pins:** the four §8.1 pins in `AutoReconnectRedialTest` (supersede /
    flag-OFF / live-one-wins / ping-pong breaker) now observe the decision at
    bind time (the outcome assertions follow the handshake decision, not the
    accept); `ClientBWireServiceTest` 7/7; the guard partition-heal test
    GREEN (node3's leader loop survives its empty-replicas window and the
    pair converges after the heal). **Gate (resulted 2026-12-18):** full
    suite **658/658 GREEN** (image `sha256:63b904d3abb5…`); the `flagOff_*`
    pins and the throughput A/B still pass (the OFF arm is now explicit);
    Jepsen **`all` battery (11 suites) GREEN, `negctl` PASS, report verdict
    GREEN**, all with the default ON; `two-kill-storm` (default ON) still
    RED in the documented residual shape — **34/50 invalid keys, all 34 the
    stale-read shape** (a `:ok` read after a newer `:ok` write, WGL
    `Inconsistent`), **zero `:fail` ops, no lost writes** (every value
    converges), best final convergence of the three runs (31/50 keys end at
    final read == final write). Observed band across runs: A1+A2 31, A3 25,
    A5 34 (this suite swings ~±10 keys run-to-run; A3 close-approved the
    25-key shape on 2026-12-17). **Close approved 2026-12-18 (user): A5
    committed with this residual documented** — the shape is the in-memory-
    log catch-up limit (defect #7 class), full closure pending the F2
    durable log (deferred), same treatment #7 and the A3 residual got.

## 7. Tradeoffs (the decision-relevant differences vs F2)

| Dimension | Auto-reconnect (this) | F2 (durable log) |
|---|---|---|
| **Disk** | **None.** No files, no fsync, no retention, no write-path I/O. | One WAL per node; flush (≠ fsync) per batch; fsync **default OFF** (page-cache scope); throughput guard A3 (F2 spec §5.1/§5.9/§8) |
| **What it restores** | the **connectivity** premise (splits heal themselves) | the **persistence** premise (a restarted node holds what it ack'd) |
| **Defects closed** | #8 (split quorum-wipe). Liveness side-benefits: stale-leader dethronement, partition healing, the post-run storm class | **#7 and #8** (kill-wipe shapes) |
| **Cost paid** | network: one handshake per not-live peer per backoff step (≤ 3 s budget); policy state in-memory (per-peer backoff counters) | I/O on the hot path (bounded); disk retention (bounded, F2 spec §8); replay cost at startup (bounded, F2 spec §8) |
| **Behavior-change surface** | the documented "dead channel stays dead" becomes "dead/limbo channel is replaced" — **only when the flag is ON** (opt-in, §5.4); partition ITs untouched at default | production restarts reload state — the *intended* change; in-JVM tests unchanged (opt-in) |
| **Leaves open** | #7 (a kill still wipes memory) | the split shape stays possible *in principle* (mitigated: a split-off holder is no longer the only copy) — but postmortem §10.4 holds that F2 alone closes the #8 *shape* |
| **Risk class** | liveness/transport (bounded by backoff; no safety surface) | durability/consistency (bounded by the ack-gated write path; the §8.6 shape is structurally excluded, F2 spec §5.6) |

**If only one may be funded, F2 is the higher-leverage fix** (closes both
defects, and its correctness argument — F2 spec §5.7 — is the canonical
Raft leader-completeness proof, not a scenario argument). Auto-reconnect is
the fix for the **split class** and the liveness class (post-run election
storms, unhealed partitions), and it is what makes the §10.3.3 safety proof
hold *without* harness discipline. They do not conflict and may both land.

## 8. Risks / open questions

1. **Double-dial / channel-replacement semantics.** If both sides re-dial
   (or a re-dial meets the peer's inbound `onNewConnection`), the node may
   briefly hold two connections to one remote — the `newConnection` guard
   (`RaftNodeImpl#newConnection`) throws on that. **RESOLVED (A2, refined in
   the A5 policy fix):** the replacement rule (incoming supersedes a not-live
   outbound; the live one wins the bind; an in-flight handshake never wins and
   is never evicted) is pinned in `AutoReconnectRedialTest` — and the A5 fix
   moved the decision from ACCEPT time (keyed on the presented socket address,
   which is untrustworthy: a client may present a member's address) to **BIND
   time** in `RaftNodeBehavior#onIntroduction` → `RaftNodeImpl#reconcileIncomingBind`,
   keyed on the **`Introduction` sender** — the only identity a channel cannot
   forge. Accept is now unconditional, so a client (no Introduction) is never
   closed or evicted by the policy.
2. **`NOT_LIVE_PERIOD` tuning.** Must be ≫ 50 ms heartbeat (else healthy
   pairs flapped by a GC pause get re-dialed) and ≪ any test window that
   asserts a split still holds. Candidate: seconds, configurable; the 200 ms
   `COMMIT_WITNESS_WINDOW` is a floor, not the value.
3. **GC pauses vs limbo.** A long STW pause on one side looks like "no
   acks" to the other. Bounded re-dial is safe (the existing S4/S6
   post-mortems pinned that paused processes are handled by the bounded-send
   design); the eviction predicate must not be so aggressive that a 2-s GC
   pause tears down and rebuilds healthy channels — another argument for
   `NOT_LIVE_PERIOD` ≫ the worst observed pause.
4. **Interaction with the leader's existing eviction** (both mutate
   `activeConnections`): same list monitor, same "drop under the monitor,
   close outside" discipline (`RaftNodeBehaviorLeader.java:473-481`); no new
   lock ordering.
5. **B4 wire clients** (non-replica, unbound connections —
   `RaftNodeBehaviorLeader.java:500-503`) must be excluded from the peer
   re-dial policy (they are not raft peers; their liveness is the client's
   own business).
6. **Cross-JVM / multi-host:** same design; dials cross real `host:port`.
   Backoff constants should be re-tuned against a real network (handshake
   latency is no longer sub-millisecond) before any multi-host claim.
7. **Log volume.** The defect-#8 run's 28-minute split produced a
   high-volume "Witness … is not live" warn stream. The policy's not-live
   handling must be **rate-limited logging** (one warn per not-live
   transition + periodic re-warn), not per-tick.

## 9. References

- `design/ENDURANCE-STORM-POSTMORTEM-2026-12-15.md` §10.4 (defect #8: chain,
  limbo mechanism, repro recipe, standing harness rule), §10.3.3 (the
  single-connected-group premise this restores)
- `design/JEPSEN.md` §7 (defect #8 ledger entry; status line)
- `NETWORKING.md` §6.1 (this follow-up as recorded), §2 (bounded sends),
  §3 invariants N1–N6
- `design/FOLLOWUP-2-DURABLE-RAFT-LOG-SPEC.md` (the complementary fix;
  §5.7 addendum)
- Code: `SocketChannelMiddleware.java` (lifecycle, bounded sends),
  `NodeConnectionOutboundImpl.java:23/46/115-120/386-389` (liveness signal),
  `RaftNodeBehaviorLeader.java:49/470-503/640` (heartbeat, eviction,
  commit-quorum witness), `RaftNodeImpl.java:263-296/465-476` (connect API,
  `newConnection` guard), `RaftNode.java:47-75` (the documented gap)
- `jepsen/src/clj/raftcache/tests.clj` `two-kill-storm` (the A3
  discriminator suite; docstring carries the defect #8 record)
