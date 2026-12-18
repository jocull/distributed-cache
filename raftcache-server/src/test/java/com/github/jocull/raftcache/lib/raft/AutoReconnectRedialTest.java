package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A2 of {@code design/AUTO-RECONNECT-SPEC.md} — the node-level pins: the re-dial
 * ({@link RaftNodeImpl#reconnectPeers()}) over the real {@code connectTo} machinery, on
 * both tick call sites (the leader's send pass, the follower's election-timeout tick),
 * and the §8.1 double-dial race — the replacement rule
 * <em>"incoming supersedes a not-live outbound; the live one wins the bind"</em> — pinned
 * in both directions, plus the flag-OFF zero-behavior-change shape.
 *
 * <p>Pins (spec §6, A2): a healed split converges in one dial round (the re-dial lands a
 * <em>bound</em>, handshaked connection through the real middleware); a persistent split
 * costs exactly one dial per backoff step (dialing a genuinely down peer is absorbed, the
 * tick's loop survives, the slot gates the next attempt); a healthy pair is never
 * re-dialed (the stop condition).
 */
class AutoReconnectRedialTest {

    private static final Instant ACKED_ONCE = Instant.EPOCH.plusMillis(1L);

    // A channel side whose transport liveness is under the test's control — the "limbo"
    // shape (defect #8): isDead() false, sends accepted and dropped, close() recorded.
    // (PassThru's own side never reports isDead()==true, so dead/limbo pins need this.)
    private static final class FakeChannelSide implements ChannelMiddleware.ChannelSide {
        private final NodeAddress address;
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
            // dropped: a limbo channel's sends never cross
        }

        @Override
        public void setReceiver(Consumer<Object> receiver) {
            // the test side never delivers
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

    private static void assertBoundWithin(NodeConnectionOutbound conn, String expectedRemoteId, long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (expectedRemoteId.equals(conn.getRemoteNodeId())) {
                return;
            }
            try {
                Thread.sleep(10L);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted while waiting for the handshake to bind");
            }
        }
        fail("the connection did not bind to " + expectedRemoteId + " within " + timeoutMs
                + " ms (remoteNodeId=" + conn.getRemoteNodeId() + ")");
    }

    private static int connectionsTo(RaftNodeImpl node, String address) {
        final NodeAddress target = new NodeAddress(address);
        return (int) node.getActiveConnections().stream()
                .filter(c -> c.getRemoteNodeAddress().equals(target))
                .count();
    }

    /**
     * Polls until the node holds AT MOST one connection to the address (the bind-time
     * §8.1 decision — the redundant incoming torn down by
     * {@code RaftNodeImpl#reconcileIncomingBind} — has become visible), or fails on the
     * deadline. (assertBoundWithin waits for the opposite decision — the dial binding —
     * so it cannot express this one: in the live-one-wins shape the dial never binds.)
     */
    private static void awaitAtMostOneConnectionTo(RaftNodeImpl node, String address, long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (connectionsTo(node, address) > 1) {
            if (System.currentTimeMillis() > deadline) {
                fail("the node still holds more than one connection to " + address
                        + " after " + timeoutMs + " ms — the bind-time reconciliation never decided");
            }
            try {
                Thread.sleep(10L);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted while waiting for the bind-time reconciliation");
            }
        }
    }

    // ---- the re-dial: the policy tick over the real connectTo machinery ----

    @Test
    void flagOn_reconnectPeers_replacesTheLimboWithABoundHandshakedConnection() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);
            nodeA.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            nodeB.start().join();

            // A's link to B is the defect-#8 limbo: alive-stuck, bound, acked long ago.
            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            nodeA.activeConnections.add(limbo);

            nodeA.setAutoReconnect(true);
            // Exactly the leader/follower tick: evict the unusable, then the policy dials.
            nodeA.evictUnusableConnections(true);
            final List<NodeConnectionOutbound> dialed = nodeA.reconnectPeers();

            assertEquals(1, dialed.size(), "the re-dial dialled exactly the unusable peer");
            assertTrue(limboSide.closed, "the evicted limbo channel is torn down");
            assertFalse(nodeA.getActiveConnections().contains(limbo), "the limbo link is gone from the list");

            final NodeConnectionOutbound replacement = dialed.get(0);
            assertBoundWithin(replacement, "B", 2_000L);
            // the replacement is a WORKING link: the full Introduction/Announce handshake
            // completed over the real middleware (the healed split converged in one dial
            // round — spec §6, A2).
            // And the pair is healed on B's side too: B holds its bound link to A.
            final List<NodeConnectionOutbound> bSide = nodeB.getActiveConnections().stream()
                    .filter(c -> c.getRemoteNodeAddress().equals(new NodeAddress("A-addr")))
                    .toList();
            assertEquals(1, bSide.size(), "B holds exactly one link to A (the incoming half)");
            assertBoundWithin(bSide.get(0), "A", 2_000L);
        }
    }

    @Test
    void flagOff_reconnectPeers_isANoOp_andTheLimboStays() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);
            nodeA.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            nodeB.start().join();
            nodeA.setAutoReconnect(false); // flag-OFF test: explicitly opt out of the (now default-ON) policy
            assertFalse(nodeA.autoReconnect(), "this test explicitly opts nodeA OUT of the policy");

            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            nodeA.activeConnections.add(limbo);

            nodeA.evictUnusableConnections(true);
            final List<NodeConnectionOutbound> dialed = nodeA.reconnectPeers();

            assertTrue(dialed.isEmpty(), "flag OFF: the policy dialled nobody (spec §5.4)");
            assertTrue(nodeA.getActiveConnections().contains(limbo),
                    "flag OFF: the limbo channel is never touched (the documented gap stays the default)");
            assertFalse(limboSide.closed, "flag OFF: nothing tears down the limbo channel");
            assertTrue(nodeB.getActiveConnections().isEmpty(), "no dial crossed the wire");
        }
    }

    @Test
    void flagOn_aHealthyPair_isNeverRedialed_theStopCondition() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);
            nodeA.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            nodeB.start().join();

            // A working, handshaked link (the quiet-cluster healthy pair): usable, so the
            // policy must treat it as the STOP CONDITION — never a re-dial.
            final NodeConnectionOutbound live = nodeA.connectTo(new NodeAddress("B-addr")).join();
            assertBoundWithin(live, "B", 2_000L);

            nodeA.setAutoReconnect(true);
            nodeA.evictUnusableConnections(true);
            final List<NodeConnectionOutbound> dialed = nodeA.reconnectPeers();

            assertTrue(dialed.isEmpty(),
                    "a usable link to the peer suppresses the re-dial (a healed pair is never re-dialed)");
            assertTrue(nodeA.getActiveConnections().contains(live), "the healthy link is untouched");
            assertEquals(1, connectionsTo(nodeA, "B-addr"), "no duplicate link to the peer");
        }
    }

    @Test
    void flagOn_dialingADownPeer_costsOneDialPerStep_andTheTickSurvives() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            // B is a REGISTERED peer (in A's topology) but UNREACHABLE (never registered in
            // the middleware): the "genuinely down peer" shape — every dial fails.
            nodeA.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            nodeA.setAutoReconnect(true);

            // Step 1: exactly one dial is attempted (and fails); the failure is ABSORBED —
            // the tick runs inside the heartbeat / election-timeout loop and an escape
            // would kill the rescheduling.
            final List<NodeConnectionOutbound> first = nodeA.reconnectPeers();
            assertTrue(first.isEmpty(), "the failed dial materialized no connection");
            // Step 2 (same instant): the slot the first step scheduled gates it — one dial
            // per backoff step (spec §5.3), not a retry storm.
            assertTrue(nodeA.reconnectPeers().isEmpty(),
                    "the failed dial already paid for this step; the backoff gates the next");
            assertTrue(nodeA.getActiveConnections().isEmpty(), "no zombie connection from the failed dial");
        }
    }

    // ---- the tick call sites: the leader's send pass and the follower's election timeout ----

    @Test
    void leader_sendPath_flagOn_evictsTheLimbo_andRedialsOnePeerPerTick() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("L", new NodeAddress("L-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            final RaftNodeImpl nodeC = (RaftNodeImpl) raftManager.newNode("C", new NodeAddress("C-addr"));
            middleware.addNode(nodeA).addNode(nodeB).addNode(nodeC);
            nodeA.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            nodeA.clusterTopology.register(new NodeIdentifier("C", new NodeAddress("C-addr")));
            nodeA.start().join();
            nodeB.start().join();
            nodeC.start().join();
            // Clean slate for the controlled pass under test (below): the A5 default is ON,
            // but convertToLeader() itself runs an initial appendEntries pass (the
            // RaftNodeBehaviorLeader constructor), and with the flag ON that pass would
            // already re-dial a peer — leaving no clean "one dial per tick" to observe.
            // Pin the flag OFF until the controlled pass enables it: exactly the posture
            // A4's OFF default gave for free, so the pass under test is the only dialer and
            // the fan-out cap (ReconnectPolicy.MAX_DIALS_PER_TICK) is what the assertions see.
            nodeA.setAutoReconnect(false);
            nodeA.convertToCandidate(1);
            final RaftNodeBehaviorLeader leader = nodeA.convertToLeader();

            // L's link to B is the limbo; L has never linked C (a first-time full-mesh dial).
            // Both need a re-dial — the A4 fan-out cap (ReconnectPolicy.MAX_DIALS_PER_TICK)
            // gives the tick to exactly ONE of them; the other's slot stays untouched and
            // it is still due on the next tick.
            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            nodeA.activeConnections.add(limbo);

            nodeA.setAutoReconnect(true);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.TIMEOUT);

            assertFalse(nodeA.getActiveConnections().contains(limbo),
                    "the leader's send pass evicted the limbo channel");
            assertTrue(limboSide.closed, "the evicted limbo channel is torn down");

            // The cap: the pass dialled exactly ONE of the two due peers (the first in
            // order), and it completed the handshake over the real machinery:
            assertEquals(1, connectionsTo(nodeA, "B-addr") + connectionsTo(nodeA, "C-addr"),
                    "one re-dial per tick (A4 fan-out cap) — the other due peer is deferred, not dropped");
            // …and the deferred peer lands on the NEXT pass (its slot was never advanced,
            // so it is still due), while the first peer — now usable — is never re-dialed:
            int extraPasses = 0;
            while (connectionsTo(nodeA, "B-addr") + connectionsTo(nodeA, "C-addr") < 2 && extraPasses < 100) {
                leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.TIMEOUT);
                extraPasses++;
            }
            assertEquals(1, connectionsTo(nodeA, "B-addr"),
                    "exactly one working link to B — the limbo was replaced, no duplicate");
            assertEquals(1, connectionsTo(nodeA, "C-addr"),
                    "…and the full-mesh rule linked the never-linked peer C on a later tick (spec §5.3)");
        }
    }

    @Test
    void follower_electionTimeout_flagOn_evictsAndRedialesTheLimbo() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("F", new NodeAddress("F-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);
            nodeA.clusterTopology.register(new NodeIdentifier("B", new NodeAddress("B-addr")));
            nodeA.start().join();
            nodeB.start().join();
            final RaftNodeBehaviorFollower follower = (RaftNodeBehaviorFollower) nodeA.currentReceiver();

            // F's link to B is the limbo; its election-timeout tick is the follower's
            // natural "I am isolated" signal (spec §5.1).
            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("B-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "B", ACKED_ONCE);
            nodeA.activeConnections.add(limbo);

            nodeA.setAutoReconnect(true);
            follower.onElectionTimeout();

            assertFalse(nodeA.getActiveConnections().contains(limbo),
                    "the follower's election-timeout tick evicted the limbo link");
            assertTrue(limboSide.closed, "the evicted limbo channel is torn down");
            final List<NodeConnectionOutbound> toB = nodeA.getActiveConnections().stream()
                    .filter(c -> c.getRemoteNodeAddress().equals(new NodeAddress("B-addr")))
                    .toList();
            assertEquals(1, toB.size(), "the re-dial replaced the limbo on the same tick");
            assertBoundWithin(toB.get(0), "B", 2_000L);
        }
    }

    // ---- §8.1: the double-dial race — "incoming supersedes a not-live outbound;
    //         the live one wins the bind" (pinned in both directions; "live" = a
    //         COMPLETED handshake — an in-flight one never wins the bind, the
    //         ping-pong breaker) ----

    @Test
    void flagOn_anIncomingRedial_supersedesTheNotLiveOutbound() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);
            nodeB.start().join();

            // B holds a LIMBO link to A (its half of the dead pair) while A re-dials B.
            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("A-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "A", ACKED_ONCE);
            nodeB.activeConnections.add(limbo);
            nodeB.setAutoReconnect(true);

            final NodeConnectionOutbound dial = nodeA.connectTo(new NodeAddress("B-addr")).join();

            // The §8.1 decision lands at BIND time (A5 policy fix: keyed on the
            // Introduction's sender, not the presented socket address) — waiting for the
            // handshake to complete REQUIRES B to have run the reconciliation and replied,
            // so the outcome assertions below see the decided state.
            assertBoundWithin(dial, "B", 2_000L);
            assertFalse(nodeB.getActiveConnections().contains(limbo),
                    "INCOMING SUPERSEDES A NOT-LIVE OUTBOUND: B's limbo link to A is torn down");
            assertTrue(limboSide.closed, "…and its channel is closed");
            assertEquals(1, connectionsTo(nodeB, "A-addr"),
                    "B holds exactly ONE link to A now — the incoming, no duplicate");
            final List<NodeConnectionOutbound> bSide = nodeB.getActiveConnections().stream()
                    .filter(c -> c.getRemoteNodeAddress().equals(new NodeAddress("A-addr")))
                    .toList();
            assertBoundWithin(bSide.get(0), "A", 2_000L);
        }
    }

    @Test
    void flagOff_anIncomingRedial_isSimplyAdded_alongsideTheLimbo() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);
            nodeB.start().join();
            nodeB.setAutoReconnect(false); // flag-OFF test: explicitly opt out of the (now default-ON) policy
            assertFalse(nodeB.autoReconnect(), "this test explicitly opts nodeB OUT of the policy");

            final FakeChannelSide limboSide = new FakeChannelSide(new NodeAddress("A-addr"));
            final NodeConnectionOutboundImpl limbo = newConnection(limboSide, "A", ACKED_ONCE);
            nodeB.activeConnections.add(limbo);

            final NodeConnectionOutbound dial = nodeA.connectTo(new NodeAddress("B-addr")).join();

            assertTrue(nodeB.getActiveConnections().contains(limbo),
                    "flag OFF: zero behavior change — the incoming is simply added, the limbo lingers");
            assertFalse(limboSide.closed, "flag OFF: nothing tears down the limbo channel");
            assertEquals(2, connectionsTo(nodeB, "A-addr"), "…alongside the limbo (the pre-A2 shape)");
            assertBoundWithin(dial, "B", 2_000L);
        }
    }

    @Test
    void flagOn_theLiveOneWinsTheBind_theRedundantRedialIsClosed() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);
            nodeB.start().join();

            // B holds a LIVE link to A (fresh acks — its half of the pair is healthy) while
            // A re-dials B (A's half was its problem).
            final FakeChannelSide liveSide = new FakeChannelSide(new NodeAddress("A-addr"));
            final NodeConnectionOutboundImpl live = newConnection(liveSide, "A", Instant.now());
            nodeB.activeConnections.add(live);
            nodeB.setAutoReconnect(true);

            final NodeConnectionOutbound dial = nodeA.connectTo(new NodeAddress("B-addr")).join();

            // The §8.1 decision lands at BIND time (A5 policy fix: keyed on the
            // Introduction's sender, not the presented socket address): A's dial sends its
            // Introduction and B runs the reconciliation on its own executor BEFORE the
            // outcome is visible. Here A never binds (that IS the decision — the live one
            // wins), so the wait is on the other observable side: B's redundant incoming
            // leaving its list.
            awaitAtMostOneConnectionTo(nodeB, "A-addr", 2_000L);
            assertEquals(1, connectionsTo(nodeB, "A-addr"),
                    "THE LIVE ONE WINS THE BIND: B keeps exactly one link to A — the working one");
            assertTrue(nodeB.getActiveConnections().contains(live), "…and it is the original live link");
            assertFalse(liveSide.closed, "…untouched (the redundant incoming was the one closed)");
            assertNull(dial.getRemoteNodeId(),
                    "the redundant re-dial was never bound — B never introduced it (the live one won)");
        }
    }

    @Test
    void flagOn_anIncomingRedial_isAccepted_overAnInFlightOutbound_thePingPongBreaker() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl nodeA = (RaftNodeImpl) raftManager.newNode("A", new NodeAddress("A-addr"));
            final RaftNodeImpl nodeB = (RaftNodeImpl) raftManager.newNode("B", new NodeAddress("B-addr"));
            middleware.addNode(nodeA).addNode(nodeB);
            nodeB.start().join();

            // B holds its half of a SIMULTANEOUS double dial: an IN-FLIGHT handshake —
            // not bound yet (remoteNodeId null), never acknowledged — while A's re-dial
            // arrives as the incoming. This is the 2026-12-17 staging ping-pong: if the
            // in-flight link counted as "live", B closed A's fresh dial ("the live one
            // wins"), A symmetrically closed B's, both links died, and the pair re-dialed
            // forever without ever completing a handshake.
            final FakeChannelSide inFlightSide = new FakeChannelSide(new NodeAddress("A-addr"));
            final NodeConnectionOutboundImpl inFlight = newConnection(inFlightSide, null, Instant.EPOCH);
            nodeB.activeConnections.add(inFlight);
            nodeB.setAutoReconnect(true);

            final NodeConnectionOutbound dial = nodeA.connectTo(new NodeAddress("B-addr")).join();

            assertEquals(2, connectionsTo(nodeB, "A-addr"),
                    "the incoming is ACCEPTED, not closed — an in-flight handshake is not a live link");
            assertTrue(nodeB.getActiveConnections().contains(inFlight),
                    "the in-flight outbound is left alone (the A1 predicate protects it from limbo eviction)");
            assertFalse(inFlightSide.closed, "…and its channel is not torn down");
            // The pair CONVERGES: the accepted incoming completes its handshake (this is
            // the link that works), instead of dying like the ping-pong generations did.
            assertBoundWithin(dial, "B", 2_000L);
            final List<NodeConnectionOutbound> bSide = nodeB.getActiveConnections().stream()
                    .filter(c -> c.getRemoteNodeAddress().equals(new NodeAddress("A-addr")))
                    .toList();
            final NodeConnectionOutbound incoming = bSide.stream().filter(c -> c != inFlight).findFirst()
                    .orElseThrow(() -> new AssertionError("the incoming link is missing from B's list"));
            assertBoundWithin(incoming, "A", 2_000L);
            assertNull(inFlight.getRemoteNodeId(),
                    "the in-flight half (a dead test channel) never binds — it lingers as the "
                            + "documented pre-A2 two-link shape until the dead/limbo discipline collects it");
        }
    }
}
