package com.github.jocull.raftcache.lib.raft.middleware;

import com.github.jocull.raftcache.lib.raft.RaftNodeRegistry;
import com.github.jocull.raftcache.lib.raft.messages.TermIndex;
import com.github.jocull.raftcache.lib.raft.messages.VoteResponse;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * TLS + static-password transport security: the handshake carries the password over a
 * TLS (self-signed, trust-all client) channel, and the server refuses a bad or missing
 * password with no ACK. Password-only (no TLS) and TLS-only dials are pinned too.
 */
class SocketChannelMiddlewareSecurityTest {

    private static void wire(SocketChannelMiddleware middleware, FakeRaftNode node) {
        middleware.setInboundDispatcher(new RaftNodeRegistry().add(node).asDispatcher());
    }

    private static VoteResponse frame(int term) {
        return new VoteResponse(term, new TermIndex(term, 0), true);
    }

    private static void awaitFrame(FakeRaftNode node, int term) {
        final long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            final List<Object> got = node.received();
            if (got.size() == 1 && got.get(0) instanceof VoteResponse response
                    && response.getTerm() == term) {
                return;
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted");
            }
        }
        fail("expected a frame with term " + term + " but got " + node.received());
    }

    @Test
    void tlsWithPasswordDeliversFrames() {
        final TransportSecurity security = TransportSecurity.tlsWithPassword("s3cret");
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware(security);
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware(security)) {
            wire(mwA, new FakeRaftNode("nodeA", mwA.getAddress()));
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            wire(mwB, nodeB);
            final ChannelMiddleware.ChannelSide side = mwA.openChannel(mwA.getAddress(), mwB.getAddress());
            side.send(frame(7));
            awaitFrame(nodeB, 7);
        }
    }

    @Test
    void wrongPasswordIsRejectedWithNoAck() {
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware(
                     TransportSecurity.tlsWithPassword("wrong"));
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware(
                     TransportSecurity.tlsWithPassword("s3cret"))) {
            wire(mwB, new FakeRaftNode("nodeB", mwB.getAddress()));
            assertThrows(IllegalStateException.class,
                    () -> mwA.openChannel(mwA.getAddress(), mwB.getAddress()));
        }
    }

    @Test
    void missingPasswordIsRejectedWhenServerRequiresOne() {
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware(TransportSecurity.tls());
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware(
                     TransportSecurity.tlsWithPassword("s3cret"))) {
            wire(mwB, new FakeRaftNode("nodeB", mwB.getAddress()));
            assertThrows(IllegalStateException.class,
                    () -> mwA.openChannel(mwA.getAddress(), mwB.getAddress()));
        }
    }

    @Test
    void plaintextDialerCannotReachTlsServer() {
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware();
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware(TransportSecurity.tls())) {
            wire(mwB, new FakeRaftNode("nodeB", mwB.getAddress()));
            assertThrows(IllegalStateException.class,
                    () -> mwA.openChannel(mwA.getAddress(), mwB.getAddress()));
        }
    }

    @Test
    void passwordOnlyWithoutTlsDeliversAndChecks() {
        final TransportSecurity passwordOnly =
                new TransportSecurity(false, "s3cret", null, null);
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware(passwordOnly);
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware(passwordOnly)) {
            wire(mwA, new FakeRaftNode("nodeA", mwA.getAddress()));
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            wire(mwB, nodeB);
            mwA.openChannel(mwA.getAddress(), mwB.getAddress()).send(frame(3));
            awaitFrame(nodeB, 3);
        }
        try (final SocketChannelMiddleware bad = new SocketChannelMiddleware(
                     new TransportSecurity(false, "nope", null, null));
             final SocketChannelMiddleware good = new SocketChannelMiddleware(passwordOnly)) {
            wire(good, new FakeRaftNode("nodeB", good.getAddress()));
            assertThrows(IllegalStateException.class,
                    () -> bad.openChannel(bad.getAddress(), good.getAddress()));
        }
    }

    @Test
    void keystoreBackedServerAcceptsTlsDialer() throws Exception {
        final KeyStore store = SelfSignedCertificate.generate();
        final Path keystore = Files.createTempFile("raftcache-keystore", ".jks");
        try (final var out = Files.newOutputStream(keystore)) {
            store.store(out, new char[0]);
        }
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware(TransportSecurity.tls());
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware(
                     new TransportSecurity(true, null, keystore.toString(), null))) {
            wire(mwA, new FakeRaftNode("nodeA", mwA.getAddress()));
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            wire(mwB, nodeB);
            mwA.openChannel(mwA.getAddress(), mwB.getAddress()).send(frame(9));
            awaitFrame(nodeB, 9);
        }
    }

    @Test
    void tlsOnlyDialerAcceptedByTlsOnlyServer() {
        try (final SocketChannelMiddleware mwA = new SocketChannelMiddleware(TransportSecurity.tls());
             final SocketChannelMiddleware mwB = new SocketChannelMiddleware(TransportSecurity.tls())) {
            wire(mwA, new FakeRaftNode("nodeA", mwA.getAddress()));
            final FakeRaftNode nodeB = new FakeRaftNode("nodeB", mwB.getAddress());
            wire(mwB, nodeB);
            mwA.openChannel(mwA.getAddress(), mwB.getAddress()).send(frame(1));
            awaitFrame(nodeB, 1);
            assertTrue(mwA.security().tlsEnabled());
        }
    }
}
