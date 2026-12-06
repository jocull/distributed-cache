package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.raft.middleware.FakeRaftNode;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Intake and routing of the server-side node registry that backs a
 * {@code SocketChannelMiddleware} (MULTI-MODULE-SPLIT §4): the registry holds the
 * address-to-node map the middleware used to hold, and serves as its
 * {@code InboundDispatcher}.
 *
 * <p>The old facade-intake discipline moves here with the map: a null node is refused with a
 * named NPE, a duplicate registration is refused with a named IAE. The dispatcher pin is the
 * accept-path contract: an unknown target is rejected by closing the side (the old
 * "unknown target" close), a known target gets its receiver installed.
 */
public class RaftNodeRegistryTest {

    @Test
    void testNullRaftNodeNamesAxis() {
        // The old middleware addNode(null) pin, moved here with the registry it now guards:
        // NPE thrown (the guard sits in the right place) with the axis named. Zero side
        // effects: the refusal precedes the registry write.
        final RaftNodeRegistry registry = new RaftNodeRegistry();
        final NullPointerException ex = assertThrows(NullPointerException.class,
                () -> registry.add(null),
                "A null raftNode must be refused at the registry intake");
        assertEquals("raftNode must not be null", ex.getMessage(),
                "A method intake must name the dependency it refuses");
        assertNull(registry.get(new NodeAddress("127.0.0.1:1")),
                "A refused add must leave the registry untouched");
    }

    @Test
    void testDuplicateAddNamesRegisteredNode() {
        final NodeAddress a = new NodeAddress("127.0.0.1:41821");
        final FakeRaftNode nodeA = new FakeRaftNode("nodeA", a);
        final RaftNodeRegistry registry = new RaftNodeRegistry().add(nodeA);

        final IllegalArgumentException duplicate = assertThrows(IllegalArgumentException.class,
                () -> registry.add(nodeA),
                "Adding the same node twice must be rejected");
        assertEquals("Node nodeA already registered!", duplicate.getMessage(),
                "The duplicate refusal must name the registered node");
        assertSame(nodeA, registry.get(a), "The first registration must stand");
    }

    @Test
    void testGetAndRemoveRoundTrip() {
        final NodeAddress a = new NodeAddress("127.0.0.1:41822");
        final NodeAddress b = new NodeAddress("127.0.0.1:41823");
        final FakeRaftNode nodeA = new FakeRaftNode("nodeA", a);
        final FakeRaftNode nodeB = new FakeRaftNode("nodeB", b);
        final RaftNodeRegistry registry = new RaftNodeRegistry().add(nodeA).add(nodeB);

        assertSame(nodeA, registry.get(a), "get must answer the node at its address");
        assertNull(registry.get(new NodeAddress("127.0.0.1:99999")),
                "get must answer null for an unregistered address");

        assertTrue(registry.remove(nodeA), "remove must report removal of a known node");
        assertNull(registry.get(a), "get must answer null after removal");
        assertFalse(registry.remove(nodeA), "a second remove of the same node must report no-op");
        assertSame(nodeB, registry.get(b), "removing one node must not disturb the other");
    }

    @Test
    void testDispatcherClosesSideForUnknownTarget() throws Exception {
        // The accept-path rejection: a handshake for an address with no node behind it is
        // closed (the old "unknown target" close), and the handoff future still completes —
        // the middleware must never hang on a rejected handshake.
        final NodeAddress a = new NodeAddress("127.0.0.1:41824");
        final FakeRaftNode nodeA = new FakeRaftNode("nodeA", a);
        final RaftNodeRegistry registry = new RaftNodeRegistry().add(nodeA);
        final StubSide side = new StubSide();

        final CompletableFuture<Void> done = registry.asDispatcher()
                .dispatch(new NodeAddress("127.0.0.1:41825"), side);
        assertNull(done.get(5, TimeUnit.SECONDS), "A rejected handoff must complete normally");
        assertTrue(side.closed, "An unknown target must close the side");
        assertNull(side.installedReceiver, "No receiver may be installed for an unknown target");
        assertEquals(0, nodeA.getAcceptedSides().size(),
                "No side may be accepted for an unknown target");
    }

    @Test
    void testDispatcherInstallsReceiverForKnownTarget() throws Exception {
        // The accept-path handoff: a handshake for a registered node installs that node's
        // receiver on the side (FakeRaftNode records the side and its sink), and the
        // handoff future completes.
        final NodeAddress a = new NodeAddress("127.0.0.1:41826");
        final FakeRaftNode nodeA = new FakeRaftNode("nodeA", a);
        final RaftNodeRegistry registry = new RaftNodeRegistry().add(nodeA);
        final StubSide side = new StubSide();

        final CompletableFuture<Void> done = registry.asDispatcher().dispatch(a, side);
        assertNull(done.get(5, TimeUnit.SECONDS), "A valid handoff must complete");
        assertNotNull(side.installedReceiver, "A known target must install its receiver");
        assertFalse(side.closed, "A known target must not close the side");
        assertEquals(1, nodeA.getAcceptedSides().size(), "The node must have accepted the side");

        // The installed sink is the node's: a frame through it lands in the node's inbox.
        side.installedReceiver.accept("ping");
        assertEquals(List.of("ping"), nodeA.received(), "The installed sink must record to the node");
    }

    @Test
    void testDispatcherResolvesTargetStringTheNodeNeverUsed() throws Exception {
        // The port fallback: a peer or client dials this node at a host string the node never
        // advertised (its container name vs the dialed form, or a dialed published port) — TCP
        // already delivered the socket here, so the node owning that port is unambiguous, and
        // the handshake still lands on the registered node.
        final NodeAddress identity = new NodeAddress("127.0.0.1:41828");
        final FakeRaftNode nodeA = new FakeRaftNode("nodeA", identity);
        final RaftNodeRegistry registry = new RaftNodeRegistry().add(nodeA);
        final StubSide side = new StubSide();

        final CompletableFuture<Void> done = registry.asDispatcher()
                .dispatch(new NodeAddress("node1:41828"), side);
        assertNull(done.get(5, TimeUnit.SECONDS), "A resolvable handoff must complete");
        assertNotNull(side.installedReceiver, "A same-port target must install its receiver");
        assertFalse(side.closed, "A same-port target must not close the side");
        assertEquals(1, nodeA.getAcceptedSides().size(), "The node must have accepted the side");

        side.installedReceiver.accept("ping");
        assertEquals(List.of("ping"), nodeA.received(), "The installed sink must record to the node");
    }

    @Test
    void testDispatcherClosesSideForUnparseableTarget() throws Exception {
        // A target without a host:port shape cannot be resolved by port either — it is
        // refused exactly like an unknown target: the side is closed, the future completes.
        final NodeAddress a = new NodeAddress("127.0.0.1:41830");
        final FakeRaftNode nodeA = new FakeRaftNode("nodeA", a);
        final RaftNodeRegistry registry = new RaftNodeRegistry().add(nodeA);
        final StubSide side = new StubSide();

        final CompletableFuture<Void> done = registry.asDispatcher().dispatch(new NodeAddress("no-port"), side);
        assertNull(done.get(5, TimeUnit.SECONDS), "A rejected handoff must complete normally");
        assertTrue(side.closed, "An unparseable target must close the side");
        assertNull(side.installedReceiver, "No receiver may be installed for an unparseable target");
        assertEquals(0, nodeA.getAcceptedSides().size(), "No side may be accepted for an unparseable target");
    }

    @Test
    void testDispatcherClosesSideForAmbiguousPort() throws Exception {
        // Two registered nodes on one port is a config error the registry tolerates (the
        // address map is the key) but the dispatcher must not guess between them: a target
        // string that matches neither node exactly is refused.
        final FakeRaftNode nodeA = new FakeRaftNode("nodeA", new NodeAddress("hostA:41831"));
        final FakeRaftNode nodeB = new FakeRaftNode("nodeB", new NodeAddress("hostB:41831"));
        final RaftNodeRegistry registry = new RaftNodeRegistry().add(nodeA).add(nodeB);
        final StubSide side = new StubSide();

        final CompletableFuture<Void> done = registry.asDispatcher()
                .dispatch(new NodeAddress("hostC:41831"), side);
        assertNull(done.get(5, TimeUnit.SECONDS), "A rejected handoff must complete normally");
        assertTrue(side.closed, "An ambiguous port must close the side rather than guess");
        assertEquals(0, nodeA.getAcceptedSides().size(), "No side may land on either same-port node");
        assertEquals(0, nodeB.getAcceptedSides().size(), "No side may land on either same-port node");
    }

    // -----------------------------------------------------------------------

    /** A recorded {@link ChannelMiddleware.ChannelSide}: the dispatcher pins need no transport. */
    private static final class StubSide implements ChannelMiddleware.ChannelSide {
        private Consumer<Object> installedReceiver;
        private boolean closed;

        private final List<Object> sent = new ArrayList<>();

        @Override
        public NodeAddress getAddress() {
            return null;
        }

        @Override
        public void send(Object message) {
            sent.add(message);
        }

        @Override
        public void setReceiver(Consumer<Object> receiver) {
            this.installedReceiver = receiver;
        }

        @Override
        public void close() {
            this.closed = true;
        }
    }
}
