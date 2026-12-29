package com.github.jocull.raftcache.lib.raft.middleware;

import com.github.jocull.raftcache.lib.raft.RaftNodeRegistry;
import com.github.jocull.raftcache.lib.raft.messages.TermIndex;
import com.github.jocull.raftcache.lib.raft.messages.VoteResponse;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/*
 * Latency knob on SocketChannelMiddleware (STRESS-CHAOS.md §3, scenario S7's enabler):
 * PassThruMiddleware#setNodeLatency parity over real sockets — a per-node floor applied
 * on both sides of every hop the node touches, without parking a node executor.
 */
class SocketChannelMiddlewareLatencyTest {

    private static final long LATENCY_MS = 300L;

    @Test
    void knobContract_boundariesAndFluentSetters() {
        try (final SocketChannelMiddleware mw = new SocketChannelMiddleware()) {
            final NodeAddress addr = new NodeAddress("latency-target");
            assertSame(mw, mw.setNodeLatency(addr, 25L), "setNodeLatency must be fluent");
            assertSame(mw, mw.clearNodeLatency(addr), "clearNodeLatency must be fluent");
            assertSame(mw, mw.clearAllNodeLatencies(), "clearAllNodeLatencies must be fluent");

            assertThrows(IllegalArgumentException.class, () -> mw.setNodeLatency(addr, -1L),
                    "negative latency floor must be rejected");
            assertThrows(NullPointerException.class, () -> mw.setNodeLatency(null, 5L),
                    "null address in setNodeLatency must be rejected");
            assertThrows(NullPointerException.class, () -> mw.clearNodeLatency(null),
                    "null address in clearNodeLatency must be rejected");
        }
    }

    @Test
    void senderLatencyDelaysDeliveryWithoutBlockingSend() {
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware();
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware()) {
            final FakeRaftNode nodeA = new FakeRaftNode("nodeA", mwA.getAddress());
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            wire(mwA, nodeA);
            wire(mwB, nodeB);
            final ChannelMiddleware.ChannelSide sideAB = mwA.openChannel(mwA.getAddress(), mwB.getAddress());
            sideAB.setReceiver(nodeA::record);

            mwA.setNodeLatency(mwA.getAddress(), LATENCY_MS);
            final long start = System.currentTimeMillis();
            sideAB.send(frame(1));
            final long sendMs = System.currentTimeMillis() - start;
            assertTrue(sendMs < 100L, "send() must not park on the latency floor, took " + sendMs + " ms");

            // Not yet delivered: the floor has not elapsed.
            awaitMillis(100);
            assertEquals(0, nodeB.received().size(), "frame must be held for the latency floor");
            // Delivered, but no earlier than the floor (timers may overshoot, never undershoot).
            final long elapsed = awaitFramesTimed(start, () -> nodeB.received(), new int[]{1}, "a->b slowed by sender");
            assertTrue(elapsed >= 200L, "delivery must respect the ~" + LATENCY_MS + " ms floor, took " + elapsed + " ms");
        }
    }

    @Test
    void receiverLatencyDelaysDelivery() {
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware();
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware()) {
            final FakeRaftNode nodeA = new FakeRaftNode("nodeA", mwA.getAddress());
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            wire(mwA, nodeA);
            wire(mwB, nodeB);
            final ChannelMiddleware.ChannelSide sideAB = mwA.openChannel(mwA.getAddress(), mwB.getAddress());
            sideAB.setReceiver(nodeA::record);

            // Only the receiver is slowed: the sender's writer is unheld, the peer's
            // delivery thread holds the frame before delivery.
            mwB.setNodeLatency(mwB.getAddress(), LATENCY_MS);
            sideAB.send(frame(7));
            final long elapsed = awaitFramesTimed(() -> nodeB.received(), new int[]{7}, "a->b slowed by receiver");
            assertTrue(elapsed >= 200L, "delivery must respect the ~" + LATENCY_MS + " ms floor, took " + elapsed + " ms");
        }
    }

    @Test
    void clearAndZeroResetRestoreBaselineSpeed() {
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware();
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware()) {
            final FakeRaftNode nodeA = new FakeRaftNode("nodeA", mwA.getAddress());
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            wire(mwA, nodeA);
            wire(mwB, nodeB);
            final ChannelMiddleware.ChannelSide sideAB = mwA.openChannel(mwA.getAddress(), mwB.getAddress());
            sideAB.setReceiver(nodeA::record);

            mwA.setNodeLatency(mwA.getAddress(), LATENCY_MS);
            mwA.clearNodeLatency(mwA.getAddress());
            sideAB.send(frame(1));
            long elapsed = awaitFramesTimed(() -> nodeB.received(), new int[]{1}, "a->b after clearNodeLatency");
            assertTrue(elapsed < 200L, "clearNodeLatency must restore baseline speed, took " + elapsed + " ms");

            mwA.setNodeLatency(mwA.getAddress(), LATENCY_MS);
            mwA.setNodeLatency(mwA.getAddress(), 0L);
            sideAB.send(frame(2));
            elapsed = awaitFramesTimed(() -> nodeB.received(), new int[]{1, 2}, "a->b after setNodeLatency(0)");
            assertTrue(elapsed < 200L, "setNodeLatency(0) must restore baseline speed, took " + elapsed + " ms");
        }
    }

    @Test
    void latencyPreservesStrictFifo() {
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware();
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware()) {
            final FakeRaftNode nodeA = new FakeRaftNode("nodeA", mwA.getAddress());
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            wire(mwA, nodeA);
            wire(mwB, nodeB);
            final ChannelMiddleware.ChannelSide sideAB = mwA.openChannel(mwA.getAddress(), mwB.getAddress());
            sideAB.setReceiver(nodeA::record);

            mwA.setNodeLatency(mwA.getAddress(), 100L);
            final int[] terms = new int[10];
            for (int i = 0; i < terms.length; i++) {
                terms[i] = i;
                sideAB.send(frame(i));
            }
            awaitFrames(() -> nodeB.received(), terms, "slowed a->b burst of 10");
        }
    }

    private static void wire(SocketChannelMiddleware middleware, FakeRaftNode node) {
        middleware.setInboundDispatcher(new RaftNodeRegistry().add(node).asDispatcher());
    }

    private static VoteResponse frame(int term) {
        return new VoteResponse(term, new TermIndex(term, 0), true);
    }

    // Polls until exactly expectedTerms.length frames arrived, then asserts content + order.
    // Returns elapsed ms since the first poll (i.e. since the send, for the timed variants).
    private static long awaitFramesTimed(Supplier<List<Object>> received, int[] expectedTerms, String what) {
        return awaitFramesTimed(System.currentTimeMillis(), received, expectedTerms, what);
    }

    private static long awaitFramesTimed(long start, Supplier<List<Object>> received, int[] expectedTerms, String what) {
        while (true) {
            final List<Object> got = received.get();
            if (got.size() == expectedTerms.length) {
                for (int i = 0; i < expectedTerms.length; i++) {
                    assertTrue(got.get(i) instanceof VoteResponse, what + " — frame " + i + " must round-trip");
                    assertEquals(expectedTerms[i], ((VoteResponse) got.get(i)).getTerm(),
                            what + " — frame " + i + " must arrive in send order");
                }
                return System.currentTimeMillis() - start;
            }
            if (System.currentTimeMillis() - start > 10_000) {
                fail(what + " — expected terms " + java.util.Arrays.toString(expectedTerms)
                        + " but had " + got.size() + " frame(s) after 10s");
            }
            awaitMillis(5);
        }
    }

    private static void awaitFrames(Supplier<List<Object>> received, int[] expectedTerms, String what) {
        awaitFramesTimed(received, expectedTerms, what);
    }

    private static void awaitMillis(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail("Interrupted while waiting");
        }
    }
}
