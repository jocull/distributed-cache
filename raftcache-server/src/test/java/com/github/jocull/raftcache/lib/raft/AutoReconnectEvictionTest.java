package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.raft.messages.*;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A1 of {@code design/AUTO-RECONNECT-SPEC.md} — the not-live predicate + the limbo-channel
 * eviction, with the spec's A1 pins:
 *
 * <ul>
 *   <li>a limbo (alive-stuck) connection is evicted once ack-stale beyond
 *       {@code NodeConnectionOutboundImpl.NOT_LIVE_PERIOD} (the defect-#8 shape:
 *       {@code isDead()} false, never delivering);</li>
 *   <li>a new connection to the same remote can then be established — the spec §1.3
 *       structural block ("already has a connection") is gone;</li>
 *   <li>a healthy quiet-cluster pair is NOT evicted (heartbeat acks keep the signal fresh —
 *       the false-positive guard, spec §5.1/§8.2);</li>
 *   <li>flag OFF: zero behavior change — a limbo channel is never evicted, and the leader
 *       evicts only dead connections exactly as before (the documented {@code NETWORKING.md}
 *       §6.1 gap stays the default).</li>
 * </ul>
 *
 * <p>Both trigger sites are pinned: the leader's send pass (the extended eviction, §5.2) and
 * the follower's election-timeout tick (the follower-side equivalent, §5.1) — the latter
 * before the pre-vote fan-out, so the stale link is out of the way when the round restarts.
 */
class AutoReconnectEvictionTest {

    /** "Acked once, long ago": the ACKED_ONCE shape of the leader-snapshot tests (just past
     *  the epoch, so a real ack happened, but far stale against {@code Instant.now()} — under
     *  any sane not-live period). */
    private static final Instant ACKED_ONCE = Instant.EPOCH.plusMillis(1L);

    // A channel side whose transport liveness is under the test's control: the "limbo" shape
    // (defect #8, postmortem §10.4) is isDead()==false with every send accepted and none
    // delivered — exactly what this side models, with the close() calls recorded.
    static final class FakeChannelSide implements ChannelMiddleware.ChannelSide {
        private final NodeAddress address;
        private final List<Object> sent = new ArrayList<>();
        private volatile boolean dead = false;
        private volatile boolean closed = false;

        FakeChannelSide(NodeAddress address) {
            this.address = address;
        }

        @Override
        public NodeAddress getAddress() {
            return address;
        }

        @Override
        public void send(Object message) {
            if (!closed && !dead) {
                sent.add(message);
            }
        }

        @Override
        public void setReceiver(Consumer<Object> receiver) {
            // The test side never delivers: its receiver is set and ignored (a limbo
            // channel's peer side is unreachable, and nothing in these tests needs a reply).
        }

        @Override
        public void close() {
            closed = true;
        }

        @Override
        public boolean isDead() {
            return dead;
        }
    }

    // No delivery, no receiver dispatch: these tests never drive frames off the stubs.
    private static final NodeCommunicationReceiverProvider NO_DISPATCH = fn -> { };

    private static NodeConnectionOutboundImpl newConnection(FakeChannelSide side,
                                                            String remoteNodeId,
                                                            Instant lastEntriesAcknowledged) {
        final NodeConnectionOutboundImpl connection = new NodeConnectionOutboundImpl(NO_DISPATCH, side);
        if (remoteNodeId != null) {
            connection.setRemoteNodeId(remoteNodeId);
        }
        connection.setLastEntriesAcknowledged(lastEntriesAcknowledged);
        return connection;
    }

    // ---- the predicate (spec §5.1) ----

    @Test
    void notLive_predicate_pins_dead_neverAcked_and_the_staleness_boundary() {
        final NodeAddress remote = new NodeAddress("remote");

        // A dead transport is notLive regardless of the ack signal.
        assertTrue(newConnection(dead(remote), "peer", Instant.EPOCH).notLive(Instant.now()),
                "a dead channel is notLive, whatever the acks");

        // Alive but NEVER acknowledged: an in-flight handshake (lastEntriesSent advancing,
        // the first ack not yet landed) — never notLive. Evicting it would tear down a live
        // Introduction; only the "was healthy, then silent" shape is the defect-#8 limbo.
        assertFalse(newConnection(new FakeChannelSide(remote), "peer", Instant.EPOCH).notLive(Instant.now()),
                "a never-acked (still establishing) channel must not be declared notLive");

        // Acked once and then silent: live right up to the not-live period, notLive just past
        // it — the boundary tracked against the constant itself (so a retune moves the pin).
        final Instant ackedAt = Instant.EPOCH.plus(Duration.ofMillis(10_000L));
        final NodeConnectionOutboundImpl limbo = newConnection(new FakeChannelSide(remote), "peer", ackedAt);
        assertFalse(limbo.notLive(ackedAt.plus(NodeConnectionOutboundImpl.NOT_LIVE_PERIOD.minusMillis(1L))),
                "a peer acking within the not-live period must not be declared notLive");
        assertTrue(limbo.notLive(ackedAt.plus(NodeConnectionOutboundImpl.NOT_LIVE_PERIOD.plusMillis(1L))),
                "a peer silent beyond the not-live period must be declared notLive (the defect-#8 limbo)");

        // The false-positive guard: a healthy pair (fresh ack, quiet cluster) is notLive false.
        assertFalse(newConnection(new FakeChannelSide(remote), "peer", Instant.now()).notLive(Instant.now()),
                "a healthy pair must never be declared notLive");
    }

    @Test
    void notLive_stuckHandshake_sentIntroUnboundPastThePeriod_isNotLive_theInFlightAndClientsAreNot() {
        final NodeAddress remote = new NodeAddress("remote");
        final Instant ref = Instant.EPOCH.plus(Duration.ofSeconds(1_000L));

        // A connection that never sent an Introduction (an incoming link, or an unbound B4
        // wire client) is never stuck, whatever its age — spec §8.5.
        assertFalse(newConnection(new FakeChannelSide(remote), null, Instant.EPOCH)
                        .isStuckHandshake(ref.plus(Duration.ofHours(1L))),
                "a connection that never sent an Introduction is never stuck, whatever the age");

        // Sent, unbound, FRESH: in flight, not stuck — and therefore not notLive (evicting
        // it would tear down a live bind, the §8.1 shape the A2/A3 work pinned).
        final NodeConnectionOutboundImpl inFlight = newConnection(new FakeChannelSide(remote), null, Instant.EPOCH);
        inFlight.sendIntroduction(new Introduction("self", new NodeAddress("self-addr"), new com.github.jocull.raftcache.lib.raft.messages.TermIndex(1, 1L)));
        assertFalse(inFlight.isStuckHandshake(Instant.now()), "an in-flight handshake is never stuck");
        assertFalse(inFlight.notLive(Instant.now()),
                "an in-flight handshake is not notLive — its bind may still land");

        // Sent, unbound, stalled PAST the period: stuck (the A4 half-open re-dial zombie —
        // the re-dial landed while the peer was half-open, so the bind ran on neither side).
        // Same boundary discipline as the staleness pin above.
        final NodeConnectionOutboundImpl stuck = newConnection(new FakeChannelSide(remote), null, Instant.EPOCH);
        stuck.sendIntroduction(new Introduction("self", new NodeAddress("self-addr"), new com.github.jocull.raftcache.lib.raft.messages.TermIndex(1, 1L)));
        stuck.setIntroductionSentAt(ref);
        assertFalse(stuck.isStuckHandshake(ref.plus(NodeConnectionOutboundImpl.NOT_LIVE_PERIOD.minusMillis(1L))),
                "inside the not-live period a stalled handshake is still in flight");
        assertTrue(stuck.isStuckHandshake(ref.plus(NodeConnectionOutboundImpl.NOT_LIVE_PERIOD.plusMillis(1L))),
                "a handshake stalled beyond the not-live period is stuck (the A4 half-open zombie)");
        assertTrue(stuck.notLive(ref.plus(NodeConnectionOutboundImpl.NOT_LIVE_PERIOD.plusMillis(1L))),
                "a stuck handshake is notLive — that is what frees hasUsableConnectionTo");

        // Bound (the handshake completed): never stuck, whatever the age or the acks.
        final NodeConnectionOutboundImpl bound = newConnection(new FakeChannelSide(remote), "peer", Instant.EPOCH);
        bound.setIntroductionSentAt(ref);
        assertFalse(bound.isStuckHandshake(ref.plus(Duration.ofHours(1L))),
                "a completed bind is never stuck, whatever the age");
    }

    private static FakeChannelSide dead(NodeAddress address) {
        final FakeChannelSide side = new FakeChannelSide(address);
        side.dead = true;
        return side;
    }

    @Test
    void notLive_interface_default_is_false_for_channelless_stubs() {
        // The documented stub-safety guarantee (NodeCommunicationState#notLive): test doubles
        // without a transport always report live, preserving the pre-fix behavior exactly —
        // the same precedent as isDead() and isCommitWitness().
        assertFalse(StubConnection.INSTANCE.notLive(Instant.now()),
                "the interface default must report live for channel-less stubs");
    }

    // ---- the catch-up predicate (2026-12-17, two-kill-storm A3 staging fix) ----
    // The 200 ms witness window misread a catching-up follower's chunk-cadence acks as
    // death; isCatchingUp exempts a peer the leader is actively installing a snapshot to.

    @Test
    void isCatchingUp_pins_freshStamp_neverStamped_and_deadChannel() {
        final NodeAddress remote = new NodeAddress("remote");
        final Instant now = Instant.now();

        // The 12-17 RED shape: ack far outside the 200 ms witness window, but the leader is
        // actively streaming a snapshot to this peer (fresh install activity). The witness
        // window alone still fails; the catch-up predicate is what keeps it in the quorum.
        final NodeConnectionOutboundImpl installing = newConnection(new FakeChannelSide(remote), "peer", ACKED_ONCE);
        installing.noteSnapshotInstallActivity(now);
        assertFalse(installing.isCommitWitness(now), "a stale ack still fails the 200 ms witness window");
        assertTrue(installing.isCatchingUp(now), "fresh install activity is catching up — the peer is provably alive");
        // notLive is deliberately INSENSITIVE to the install stamp (the design keeps the
        // two disciplines separate: the quorum exemption is about counting, the not-live
        // eviction is about the ack horizon). An epoch-era ack is outside the five-second
        // horizon with or without install activity. In production this synthetic shape
        // cannot persist: the install path refreshes the ack stamp on every reply
        // (RaftNodeBehaviorLeader), so a truly advancing peer is always inside it.
        assertTrue(installing.notLive(now),
                "notLive looks only at the ack horizon: the install stamp does not extend it");

        // Never stamped is never catching up (the fail-closed default, like never-ack'd in notLive).
        assertFalse(newConnection(new FakeChannelSide(remote), "peer", now).isCatchingUp(now),
                "no install activity — not catching up (fail-closed)");

        // A dead transport never witnesses, catching up or not: the bug #2 premise applies
        // in full — the retained position is unbacked, whatever the stamps.
        final NodeConnectionOutboundImpl deadPeer = newConnection(dead(remote), "peer", ACKED_ONCE);
        deadPeer.noteSnapshotInstallActivity(now);
        assertFalse(deadPeer.isCatchingUp(now), "a dead channel is never catching up, whatever the stamps");
        assertFalse(deadPeer.isCommitWitness(now), "and it still fails the witness window (dead never witnesses)");
    }

    @Test
    void isCatchingUp_decaysWithTheWindow_soAWedgedPeerIsExcludedAgain() {
        // The SIGSTOP wedge (2026-12-02): install activity once, then silence. The exemption
        // must LAPSE once the activity is outside the window — a wedged peer is excluded
        // exactly as before the fix (bug #2's protection for peers that are NOT advancing).
        // Shrinking the window to zero models "activity outside the window" deterministically
        // (same precedent as the NOT_LIVE_PERIOD boundary pins above).
        final Duration saved = NodeConnectionOutboundImpl.CATCH_UP_WINDOW;
        NodeConnectionOutboundImpl.CATCH_UP_WINDOW = Duration.ZERO;
        try {
            final NodeAddress remote = new NodeAddress("remote");
            final NodeConnectionOutboundImpl wedged = newConnection(new FakeChannelSide(remote), "peer", ACKED_ONCE);
            wedged.noteSnapshotInstallActivity(Instant.now());
            assertFalse(wedged.isCatchingUp(Instant.now()),
                    "activity outside the window is no longer catching up — the wedge is excluded");
            assertTrue(wedged.notLive(Instant.now()),
                    "and the not-live eviction discipline is untouched: a stale-ack peer is still evictable");
        } finally {
            NodeConnectionOutboundImpl.CATCH_UP_WINDOW = saved;
        }
    }

    @Test
    void isCatchingUp_interface_default_is_false_for_channelless_stubs() {
        // Stub-safety (NodeCommunicationState#isCatchingUp): channel-less test doubles never
        // report catching up, preserving the pre-fix behavior exactly (same precedent as
        // isDead() / isCommitWitness() / notLive()).
        assertFalse(StubConnection.INSTANCE.isCatchingUp(Instant.now()),
                "the interface default must report not-catching-up for channel-less stubs");
    }

    // ---- the witness-exclusion WARN rate limit (spec §8.7, A4) ----
    // The defect-#8 run's 28-minute split emitted the "Witness … is not live" WARN every
    // ~50 ms heartbeat tick per excluded witness. Spec §8.7: one warn per not-live
    // TRANSITION + a periodic re-warn, not per-tick. The exclusion itself (the quorum
    // decision) is applied unconditionally — only the log line is gated.

    @Test
    void shouldWarnWitnessExclusion_firstExclusionWarns_thenOnlyAfterTheRewarnPeriod() {
        final NodeAddress remote = new NodeAddress("remote");
        final NodeConnectionOutboundImpl peer = newConnection(new FakeChannelSide(remote), "peer", ACKED_ONCE);

        // Synthetic time (no real waiting, no global constant mutation): the boundary is
        // tracked against the constant itself, so a retune moves the pin.
        final Duration period = NodeConnectionOutboundImpl.WITNESS_WARN_PERIOD;
        final Instant t0 = Instant.EPOCH.plus(Duration.ofSeconds(1_000L));

        assertTrue(peer.shouldWarnWitnessExclusion(t0),
                "the FIRST exclusion of an episode always warns (one warn per not-live transition)");
        assertFalse(peer.shouldWarnWitnessExclusion(t0.plusMillis(1L)),
                "an exclusion 1 ms later is the SAME episode — suppressed (not per-tick)");
        assertFalse(peer.shouldWarnWitnessExclusion(t0.plus(period.minusMillis(1L))),
                "…and still suppressed one tick before the re-warn period lapses");
        assertTrue(peer.shouldWarnWitnessExclusion(t0.plus(period.plusMillis(1L))),
                "a PERSISTENT exclusion re-warns after the period (a 28-minute split must not go silent)");
        assertFalse(peer.shouldWarnWitnessExclusion(t0.plus(period.plusMillis(2L))),
                "…and the re-warn restarts the window (one warn per period, not per tick)");
    }

    @Test
    void shouldWarnWitnessExclusion_isPerConnection_notSharedAcrossPeers() {
        // The stamp is per-CONNECTION (the flood was per excluded witness): two excluded
        // peers warn independently — one peer's re-warn must not suppress the other's first.
        final NodeAddress remote = new NodeAddress("remote");
        final NodeConnectionOutboundImpl p1 = newConnection(new FakeChannelSide(remote), "p1", ACKED_ONCE);
        final NodeConnectionOutboundImpl p2 = newConnection(new FakeChannelSide(remote), "p2", ACKED_ONCE);
        final Instant t0 = Instant.EPOCH.plus(Duration.ofSeconds(1_000L));
        assertTrue(p1.shouldWarnWitnessExclusion(t0), "p1's first exclusion warns");
        assertTrue(p2.shouldWarnWitnessExclusion(t0),
                "p2's first exclusion warns too — the stamp is per connection, not global");
    }

    @Test
    void shouldWarnWitnessExclusion_interface_default_is_true_for_channelless_stubs() {
        // Stub-safety (NodeCommunicationState#shouldWarnWitnessExclusion): channel-less
        // test doubles keep the pre-rate-limit per-exclusion logging exactly, preserving
        // the pre-fix behavior (same precedent as isDead() / isCommitWitness() / notLive()).
        assertTrue(StubConnection.INSTANCE.shouldWarnWitnessExclusion(Instant.now()),
                "the interface default must keep logging every exclusion for channel-less stubs");
    }

    // ---- node-level eviction: the flag-OFF / flag-ON split ----

    @Test
    void flagOff_evictsOnlyTheDeadConnection_limboStaysTheDocumentedGap() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            node.setAutoReconnect(false); // flag-OFF test: explicitly opt out of the (now default-ON) policy
            assertFalse(node.autoReconnect(), "this test explicitly opts the node OUT of the policy (spec §5.4)");

            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            final FakeChannelSide deadSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl dead = newConnection(deadSide, "B", ACKED_ONCE);
            deadSide.dead = true;
            node.activeConnections.add(limbo);
            node.activeConnections.add(dead);

            final List<NodeConnectionOutbound> evicted = node.evictUnusableConnections(true);

            assertEquals(List.of((Object) dead), evicted,
                    "flag OFF: only the DEAD connection is evicted (the leader's pre-existing behavior)");
            assertTrue(deadSide.closed, "the evicted dead channel is torn down");
            assertTrue(node.getActiveConnections().contains(limbo),
                    "flag OFF: the limbo channel stays (the documented NETWORKING.md §6.1 gap)");
            assertFalse(limboSide.closed, "flag OFF: nothing tears down the limbo channel");
        }
    }

    @Test
    void flagOn_evictsTheLimbo_notTheHealthyPair_notTheUnboundClient() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));

            // The defect-#8 limbo: bound, transport alive, acked long ago and then silent.
            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            // A healthy quiet pair: bound, alive, acked just now (the false-positive guard).
            final FakeChannelSide healthySide = new FakeChannelSide(new NodeAddress("C-addr"));
            final NodeConnectionOutboundImpl healthy = newConnection(healthySide, "C", Instant.now());
            // A B4 wire client: UNBOUND (remoteNodeId null), never acks — must be excluded
            // from the policy entirely (spec §8.5).
            final FakeChannelSide clientSide = new FakeChannelSide(new NodeAddress("D-addr"));
            final NodeConnectionOutboundImpl client = newConnection(clientSide, null, ACKED_ONCE);
            node.activeConnections.add(limbo);
            node.activeConnections.add(healthy);
            node.activeConnections.add(client);

            node.setAutoReconnect(true);
            final List<NodeConnectionOutbound> evicted = node.evictUnusableConnections(true);

            assertEquals(List.of((Object) limbo), evicted,
                    "flag ON: exactly the bound ack-stale limbo is evicted (the healthy pair and the client stay)");
            assertTrue(limboSide.closed, "the evicted limbo channel is torn down");
            assertTrue(node.getActiveConnections().contains(healthy), "the healthy pair stays");
            assertFalse(healthySide.closed, "the healthy pair's channel is untouched");
            assertTrue(node.getActiveConnections().contains(client),
                    "an unbound (B4 wire client) connection is never evicted, stale or not");
            assertFalse(clientSide.closed, "the unbound client's channel is untouched");
        }
    }

    @Test
    void flagOn_evictsTheStuckHandshake_notTheInFlightOne_notTheUnboundClient() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));

            // The A4 half-open re-dial zombie: unbound (the Introduction never completed —
            // the peer was half-open when the re-dial landed), sent by THIS node's dialer,
            // stalled past the period. It must be evicted: otherwise hasNodeConnection keeps
            // blocking the pair's re-dial forever, and a partitioned old leader never hears
            // the new term (split-brain after the heal).
            final FakeChannelSide stuckSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl stuck = newConnection(stuckSide, null, Instant.EPOCH);
            stuck.sendIntroduction(new Introduction("A", new NodeAddress("A-addr"), new com.github.jocull.raftcache.lib.raft.messages.TermIndex(1, 1L)));
            // The in-flight handshake: the same shape but FRESH — its bind may still land, so
            // it must stay (tearing it down would loop the §8.1 double-dial).
            final FakeChannelSide inFlightSide = new FakeChannelSide(new NodeAddress("C-addr"));
            final NodeConnectionOutboundImpl inFlight = newConnection(inFlightSide, null, Instant.EPOCH);
            inFlight.sendIntroduction(new Introduction("A", new NodeAddress("A-addr"), new com.github.jocull.raftcache.lib.raft.messages.TermIndex(1, 1L)));
            // The unbound B4 wire client: never sends an Introduction, stale-looking ack —
            // outside the policy entirely (spec §8.5). ACKED_ONCE keeps this the strong
            // regression guard: dropping the bound gate of the limbo case would evict it.
            final FakeChannelSide clientSide = new FakeChannelSide(new NodeAddress("D-addr"));
            final NodeConnectionOutboundImpl client = newConnection(clientSide, null, ACKED_ONCE);
            node.activeConnections.add(stuck);
            node.activeConnections.add(inFlight);
            node.activeConnections.add(client);

            node.setAutoReconnect(true);
            // Stale the zombie's handshake stamp (the package-private test hook — no real
            // sleep, the same precedent as the NOT_LIVE_PERIOD shrink in the class header).
            stuck.setIntroductionSentAt(
                    Instant.now().minus(NodeConnectionOutboundImpl.NOT_LIVE_PERIOD).minusMillis(1L));
            final List<NodeConnectionOutbound> evicted = node.evictUnusableConnections(true);

            assertEquals(List.of((Object) stuck), evicted,
                    "flag ON: exactly the stalled handshake is evicted (the in-flight bind and the client stay)");
            assertTrue(stuckSide.closed, "the evicted zombie channel is torn down");
            assertTrue(node.getActiveConnections().contains(inFlight),
                    "the in-flight handshake stays — its bind may still land");
            assertFalse(inFlightSide.closed, "the in-flight handshake's channel is untouched");
            assertTrue(node.getActiveConnections().contains(client),
                    "the unbound client stays (spec §8.5) — the bound gate of the limbo case and "
                            + "the send stamp of the stuck case protect it");
            assertFalse(clientSide.closed, "the unbound client's channel is untouched");
        }
    }

    // ---- the §1.3 structural block: eviction unblocks the re-dial ----

    @Test
    void eviction_unblocksTheAlreadyHasConnectionGuard() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNode nodeB = raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);

            // The limbo channel sits in the list: hasNodeConnection reports "already
            // connected" forever (it is not dead), so newConnection must throw — the spec
            // §1.3 structural block, pinned first.
            final NodeAddress bAddress = new NodeAddress("B-addr");
            final FakeChannelSide limboSide = new FakeChannelSide(bAddress);
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            nodeA.activeConnections.add(limbo);

            final CompletionException blocked = assertThrows(CompletionException.class,
                    () -> nodeA.connectTo(bAddress).join(),
                    "a lingering limbo channel must keep blocking the re-dial (spec §1.3)");
            assertTrue(blocked.getCause() instanceof IllegalStateException
                            && String.valueOf(blocked.getCause().getMessage()).contains("already has a connection"),
                    "the structural block must be the 'already has a connection' guard: " + blocked.getCause());

            // Flag ON: evict the limbo; the same connectTo now passes the guard by
            // construction (spec §5.2: "the §1.3 structural block is removed by
            // construction").
            nodeA.setAutoReconnect(true);
            final List<NodeConnectionOutbound> evicted = nodeA.evictUnusableConnections(true);
            assertEquals(List.of((Object) limbo), evicted);
            assertTrue(limboSide.closed);

            final NodeConnectionOutbound replaced = nodeA.connectTo(bAddress).join();
            assertNotNull(replaced, "after eviction a new connection to the same remote can be established");
            assertTrue(nodeA.getActiveConnections().contains(replaced), "the replacement lands in the list");
            assertFalse(nodeA.getActiveConnections().contains(limbo), "the limbo channel is gone from the list");
        }
    }

    @Test
    void eviction_unblocksTheReDialBlockedByTheStuckHandshake() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNode nodeB = raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);

            // The A4 zombie in the list: NOT dead (the half-open peer kept the transport up),
            // never bound — hasNodeConnection reports "already connected" forever, so the
            // re-dial must be blocked (the split-brain shape: node1's zombie to node3).
            final NodeAddress bAddress = new NodeAddress("B-addr");
            final FakeChannelSide zombieSide = new FakeChannelSide(bAddress);
            final NodeConnectionOutboundImpl zombie = newConnection(zombieSide, null, Instant.EPOCH);
            zombie.sendIntroduction(new Introduction("A", new NodeAddress("A-addr"), new com.github.jocull.raftcache.lib.raft.messages.TermIndex(1, 1L)));
            zombie.setIntroductionSentAt(
                    Instant.now().minus(NodeConnectionOutboundImpl.NOT_LIVE_PERIOD).minusMillis(1L));
            nodeA.activeConnections.add(zombie);

            final CompletionException blocked = assertThrows(CompletionException.class,
                    () -> nodeA.connectTo(bAddress).join(),
                    "a lingering stuck-handshake channel must keep blocking the re-dial");
            assertTrue(blocked.getCause() instanceof IllegalStateException
                            && String.valueOf(blocked.getCause().getMessage()).contains("already has a connection"),
                    "the structural block must be the 'already has a connection' guard: " + blocked.getCause());

            // Flag ON: the tick evicts the zombie (stuck past the period); the same
            // connectTo now passes the guard by construction — the pair can re-dial.
            nodeA.setAutoReconnect(true);
            final List<NodeConnectionOutbound> evicted = nodeA.evictUnusableConnections(true);
            assertEquals(List.of((Object) zombie), evicted);
            assertTrue(zombieSide.closed);

            final NodeConnectionOutbound replaced = nodeA.connectTo(bAddress).join();
            assertNotNull(replaced, "after eviction the pair's re-dial can be established again");
            assertTrue(nodeA.getActiveConnections().contains(replaced), "the replacement lands in the list");
            assertFalse(nodeA.getActiveConnections().contains(zombie), "the zombie is gone from the list");
        }
    }

    // ---- the follower-side equivalent (spec §5.1: trigger on both sides) ----

    @Test
    void follower_onElectionTimeout_evictsTheLimbo_beforeThePreVoteFanout_whenFlagOn() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("F", new NodeAddress("F-addr"));
            // A peer, so the majority is 2 and onElectionTimeout takes the pre-vote fan-out
            // branch (not the one-node majority shortcut).
            node.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            node.start().join();
            final RaftNodeBehaviorFollower follower = (RaftNodeBehaviorFollower) node.currentReceiver();

            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            node.activeConnections.add(limbo);

            node.setAutoReconnect(true);
            follower.onElectionTimeout();

            assertFalse(node.getActiveConnections().contains(limbo),
                    "flag ON: the follower's election-timeout tick evicts the limbo link (its natural 'isolated' signal)");
            assertTrue(limboSide.closed, "the evicted limbo channel is torn down");
            assertTrue(limboSide.sent.isEmpty(),
                    "the eviction happens BEFORE the pre-vote fan-out: no frame for the evicted link");
        }
    }

    @Test
    void follower_onElectionTimeout_flagOff_keepsTheLimbo_andStillFansThePreVoteToIt() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("F", new NodeAddress("F-addr"));
            node.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            node.start().join();
            node.setAutoReconnect(false); // flag-OFF test: explicitly opt out of the (now default-ON) policy
            assertFalse(node.autoReconnect(), "this test explicitly opts the node OUT of the policy");
            final RaftNodeBehaviorFollower follower = (RaftNodeBehaviorFollower) node.currentReceiver();

            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            node.activeConnections.add(limbo);

            follower.onElectionTimeout();

            assertTrue(node.getActiveConnections().contains(limbo),
                    "flag OFF: zero behavior change — the follower never evicted a limbo link");
            assertFalse(limboSide.sent.isEmpty(),
                    "flag OFF: the pre-vote still fans out to the limbo link, exactly as before");
        }
    }

    // ---- the leader's send pass: the extended eviction (spec §5.2) ----

    @Test
    void leader_sendPath_flagOn_evictsTheLimbo_andKeepsTheHealthyPair() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("L", new NodeAddress("L-addr"));
            // Two peers so the majority is 2 (the newLeader shape of the snapshot tests):
            // the leader never self-elects, and the send pass below is driven explicitly.
            node.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            node.clusterTopology.register(new NodeIdentifier("C", new NodeAddress("C-addr")));
            node.start().join();
            node.convertToCandidate(1);
            final RaftNodeBehaviorLeader leader = node.convertToLeader();

            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            final FakeChannelSide healthySide = new FakeChannelSide(new NodeAddress("C-addr"));
            final NodeConnectionOutboundImpl healthy = newConnection(healthySide, "C", Instant.now());
            node.activeConnections.add(limbo);
            node.activeConnections.add(healthy);

            node.setAutoReconnect(true);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.TIMEOUT);

            assertFalse(node.getActiveConnections().contains(limbo),
                    "flag ON: the leader's send pass evicts the limbo channel (the extended §5.2 eviction)");
            assertTrue(limboSide.closed, "the evicted limbo channel is torn down");
            assertTrue(node.getActiveConnections().contains(healthy),
                    "the healthy quiet pair is NOT evicted (heartbeat acks keep the signal fresh — the false-positive guard)");
            assertFalse(healthySide.closed, "the healthy pair's channel is untouched");
            assertFalse(healthySide.sent.isEmpty(),
                    "the healthy pair still received its heartbeat/append on the same pass");
        }
    }

    @Test
    void leader_sendPath_flagOff_keepsTheLimbo_andStillEvictsTheDead() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("L", new NodeAddress("L-addr"));
            node.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            node.clusterTopology.register(new NodeIdentifier("C", new NodeAddress("C-addr")));
            node.start().join();
            node.convertToCandidate(1);
            final RaftNodeBehaviorLeader leader = node.convertToLeader();
            node.setAutoReconnect(false); // flag-OFF test: explicitly opt out of the (now default-ON) policy

            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            final FakeChannelSide deadSide = new FakeChannelSide(new NodeAddress("C-addr"));
            final NodeConnectionOutboundImpl dead = newConnection(deadSide, "C", ACKED_ONCE);
            deadSide.dead = true;
            node.activeConnections.add(limbo);
            node.activeConnections.add(dead);

            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.TIMEOUT);

            assertTrue(node.getActiveConnections().contains(limbo),
                    "flag OFF: the limbo channel is never evicted by the send pass (the documented gap stays the default)");
            assertFalse(limboSide.closed, "flag OFF: nothing tears down the limbo channel");
            assertFalse(node.getActiveConnections().contains(dead),
                    "the DEAD connection is still evicted on the send pass (the pre-existing behavior, unchanged)");
            assertTrue(deadSide.closed, "the dead channel is torn down, exactly as before");
        }
    }

    /**
     * A channel-less {@link NodeConnectionOutbound} stub — the kind tests inject into
     * {@code activeConnections} to drive the send path. Its only job here is to pin the
     * documented interface defaults (isDead false, notLive false, witness true, stub-safe).
     * No send method is called by these tests; every one fails loud rather than no-op.
     */
    private static final class StubConnection implements NodeConnectionOutbound {
        static final StubConnection INSTANCE = new StubConnection();

        private String remoteNodeId;

        // ---- NodeCommunicationState (the defaults are the point; these just satisfy the interface) ----

        @Override
        public String getRemoteNodeId() {
            return remoteNodeId;
        }

        @Override
        public void setRemoteNodeId(String remoteNodeId) {
            this.remoteNodeId = remoteNodeId;
        }

        @Override
        public NodeAddress getRemoteNodeAddress() {
            return new NodeAddress("stub");
        }

        @Override
        public TermIndex getTermIndex() {
            return TermIndex.EPOCH;
        }

        @Override
        public void setTermIndex(TermIndex termIndex) {
            // stub
        }

        @Override
        public Instant getLastEntriesSent() {
            return Instant.EPOCH;
        }

        @Override
        public void setLastEntriesSent(Instant lastEntriesSent) {
            // stub
        }

        @Override
        public Instant getLastEntriesAcknowledged() {
            return Instant.EPOCH;
        }

        @Override
        public void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged) {
            // stub
        }

        // ---- NodeCommunicationSender (never called; fail loud) ----

        @Override
        public void sendIntroduction(Introduction introduction) {
            throw unsupported();
        }

        @Override
        public void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology) {
            throw unsupported();
        }

        @Override
        public CompletableFuture<StateResponse> sendStateRequest(StateRequest stateRequest) {
            throw unsupported();
        }

        @Override
        public void sendStateResponse(StateResponse stateResponse) {
            throw unsupported();
        }

        @Override
        public void sendVoteRequest(VoteRequest voteRequest) {
            throw unsupported();
        }

        @Override
        public void sendVoteResponse(VoteResponse voteResponse) {
            throw unsupported();
        }

        @Override
        public void sendPreVoteRequest(PreVoteRequest preVoteRequest) {
            throw unsupported();
        }

        @Override
        public void sendPreVoteResponse(PreVoteResponse preVoteResponse) {
            throw unsupported();
        }

        @Override
        public void sendAppendEntries(AppendEntries appendEntries) {
            throw unsupported();
        }

        @Override
        public void sendAcknowledgeEntries(AcknowledgeEntries acknowledgeEntries) {
            throw unsupported();
        }

        @Override
        public void sendInstallSnapshot(InstallSnapshot installSnapshot) {
            throw unsupported();
        }

        @Override
        public void sendInstallSnapshotResponse(InstallSnapshotResponse installSnapshotResponse) {
            throw unsupported();
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCachePut(CachePutRequest request) {
            throw unsupported();
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheDelete(CacheDeleteRequest request) {
            throw unsupported();
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheExpire(CacheExpireRequest request) {
            throw unsupported();
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheFlush(CacheFlushRequest request) {
            throw unsupported();
        }

        @Override
        public CompletableFuture<CacheReadResponse> sendCacheRead(CacheReadRequest request) {
            throw unsupported();
        }

        @Override
        public void sendCacheWriteResponse(CacheWriteResponse response) {
            throw unsupported();
        }

        @Override
        public void sendCacheReadResponse(CacheReadResponse response) {
            throw unsupported();
        }

        @Override
        public CompletableFuture<FailoverResponse> sendFailoverRequest(FailoverRequest request) {
            throw unsupported();
        }

        @Override
        public void sendFailoverResponse(FailoverResponse response) {
            throw unsupported();
        }

        @Override
        public CompletableFuture<LogFetchResponse> sendLogFetchRequest(LogFetchRequest request) {
            throw unsupported();
        }

        @Override
        public void sendLogFetchResponse(LogFetchResponse response) {
            throw unsupported();
        }

        private static UnsupportedOperationException unsupported() {
            return new UnsupportedOperationException("the stub connection is not a transport");
        }
    }
}
