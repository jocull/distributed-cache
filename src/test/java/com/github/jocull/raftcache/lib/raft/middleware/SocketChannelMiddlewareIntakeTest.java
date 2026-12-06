package com.github.jocull.raftcache.lib.raft.middleware;

import com.github.jocull.raftcache.lib.raft.RaftNodeRegistry;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Non-happy-path intake of the SocketChannelMiddleware facade-intake method line (stage 8(a)).
 *
 * <p>Pre-fix the heads spoke the pre-campaign style: bare
 * {@code Objects.requireNonNull(raftNode)} / {@code (source.getNodeAddress())} /
 * {@code (newReceiver)} — NPEs with {@code null} messages, so the axes were never named.
 * The 8(a) fix moves them to the named 2-arg form in the house method-intake family (the
 * 6(z) line's prose style).
 *
 * <p>Since the module split (MULTI-MODULE-SPLIT §4) the node-registry intake has moved out of
 * the middleware into {@link RaftNodeRegistry} — its {@code add(null)} pin lives with the
 * registry, in {@code RaftNodeRegistryTest}. The middleware's own intakes now name
 * {@code clientAddress} (the handshake's client identity) and {@code newReceiver} (the
 * channel-side intake).
 */
public class SocketChannelMiddlewareIntakeTest {

    // --- Non-happy-path intake pins (stage 8(a)): the method-intake axes must be named (prose family) ---

    @Test
    void testNullClientAddressNamesAxis() {
        // The client-address axis: the handshake presents it as the client identity. A null
        // dies before the dial with a named NPE, so the axis is never silently swallowed by
        // the socket layer (pre-split, a null source node address was caught the same way —
        // the refusal precedes the dial either way, so no socket is opened).
        final SocketChannelMiddleware middleware = new SocketChannelMiddleware();
        try {
            final NullPointerException ex = assertThrows(NullPointerException.class,
                    () -> middleware.openChannel((NodeAddress) null, middleware.getAddress()),
                    "A null client address must be refused before any dial");
            assertEquals("clientAddress must not be null", ex.getMessage(),
                    "A method intake must name the dependency it refuses");
        } finally {
            middleware.close();
        }
    }

    @Test
    void testNullReceiverNamesAxis() {
        // Pre-fix: NPE thrown with a null message — the receiver axis was never named.
        // Receiver install is a public ChannelSide intake (Connection.setReceiver is
        // private); refusal must happen at the intake, not inside delivery.
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware();
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware()) {
            final FakeRaftNode nodeA = new FakeRaftNode("nodeA", mwA.getAddress());
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            mwA.setInboundDispatcher(new RaftNodeRegistry().add(nodeA).asDispatcher());
            mwB.setInboundDispatcher(new RaftNodeRegistry().add(nodeB).asDispatcher());

            final ChannelMiddleware.ChannelSide sideAB = mwA.openChannel(nodeA.getNodeAddress(), mwB.getAddress());
            final NullPointerException ex = assertThrows(NullPointerException.class,
                    () -> sideAB.setReceiver(null),
                    "A null receiver must be refused at the channel-side intake");
            assertEquals("newReceiver must not be null", ex.getMessage(),
                    "A method intake must name the dependency it refuses");
        }
    }

    @Test
    void testValidIntakeSanity() {
        // The legitimate-intake discrimination: a well-formed node still registers (in the
        // registry, which the middleware now stays ignorant of), its channel still opens,
        // and the receiver still installs.
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware();
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware()) {
            final FakeRaftNode nodeA = new FakeRaftNode("nodeA", mwA.getAddress());
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            final RaftNodeRegistry regA = new RaftNodeRegistry().add(nodeA);
            mwA.setInboundDispatcher(regA.asDispatcher());
            mwB.setInboundDispatcher(new RaftNodeRegistry().add(nodeB).asDispatcher());

            assertEquals(nodeA, regA.get(nodeA.getNodeAddress()),
                    "A well-formed node must register at its own address");
            final ChannelMiddleware.ChannelSide sideAB = mwA.openChannel(nodeA.getNodeAddress(), mwB.getAddress());
            sideAB.setReceiver(nodeA::record);
            assertEquals(mwB.getAddress(), sideAB.getAddress(),
                    "A well-formed channel must open and install its receiver");
        }
    }
}
