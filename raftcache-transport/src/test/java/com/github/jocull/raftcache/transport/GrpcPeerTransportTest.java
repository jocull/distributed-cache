package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.proto.peer.v1.Hello;
import com.github.jocull.raftcache.proto.peer.v1.PeerFrame;
import com.github.jocull.raftcache.proto.peer.v1.PeerServiceGrpc;
import com.github.jocull.raftcache.proto.peer.v1.StreamClosed;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GrpcPeerTransportTest {
    private static final Path TLS = Path.of("src", "test", "resources", "tls");
    private static final int FRAME = 1024 * 1024;
    private final List<AutoCloseable> closeables = new ArrayList<>();

    static TlsConfig tls(String name) {
        return new TlsConfig(TLS.resolve(name + ".pem"), TLS.resolve(name + "-key.pem"), TLS.resolve("ca.pem"));
    }

    private GrpcPeerTransport start(String id, String cluster, int port, TlsConfig tls,
                                    LinkedBlockingQueue<Message> inbox) {
        final GrpcPeerTransport t = new GrpcPeerTransport(GrpcPeerTransport.Config.of(id, cluster, port, tls, FRAME),
                inbox::add);
        closeables.add(t);
        return t;
    }

    @AfterEach
    void closeAll() throws Exception {
        for (AutoCloseable c : closeables) {
            c.close();
        }
    }

    /** Sends until something arrives: the first sends are dropped while the connection comes up. */
    private static Message sendUntilReceived(GrpcPeerTransport from, Message m, LinkedBlockingQueue<Message> inbox)
            throws InterruptedException {
        for (int i = 0; i < 250; i++) {
            from.send(m);
            final Message got = inbox.poll(20, TimeUnit.MILLISECONDS);
            if (got != null) {
                return got;
            }
        }
        return null;
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; i < 250 && !condition.getAsBoolean(); i++) {
            Thread.sleep(20);
        }
        assertTrue(condition.getAsBoolean());
    }

    @Test
    void peersExchangeEveryMessageTypeOverMutualTls() throws Exception {
        final LinkedBlockingQueue<Message> inbox1 = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Message> inbox2 = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n1 = start("n1", "c1", 0, tls("n1"), inbox1);
        final GrpcPeerTransport n2 = start("n2", "c1", 0, tls("n2"), inbox2);
        n1.setPeerAddress("n2", "127.0.0.1:" + n2.port());
        n2.setPeerAddress("n1", "127.0.0.1:" + n1.port());

        final Message hb = new Message.Heartbeat("n1", "n2", 1, 0, 0);
        assertEquals(PeerCodec.encode(hb), PeerCodec.encode(sendUntilReceived(n1, hb, inbox2)));
        inbox2.clear();
        for (Message m : PeerCodecTest.samples()) {
            n1.send(m);
        }
        for (Message m : PeerCodecTest.samples()) {
            final Message got = inbox2.poll(5, TimeUnit.SECONDS);
            assertEquals(PeerCodec.encode(m), got == null ? null : PeerCodec.encode(got));
        }
        final Message back = new Message.HeartbeatResponse("n2", "n1", 1, 0);
        assertEquals(PeerCodec.encode(back), PeerCodec.encode(sendUntilReceived(n2, back, inbox1)));
    }

    @Test
    void aPeerWithACertificateFromAnotherCaIsRefused() throws Exception {
        final LinkedBlockingQueue<Message> inbox = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n2 = start("n2", "c1", 0, tls("n2"), inbox);
        final TlsConfig rogue = new TlsConfig(TLS.resolve("rogue.pem"), TLS.resolve("rogue-key.pem"), TLS.resolve("ca.pem"));
        final GrpcPeerTransport intruder = start("n1", "c1", 0, rogue, new LinkedBlockingQueue<>());
        intruder.setPeerAddress("n2", "127.0.0.1:" + n2.port());
        assertEquals(null, sendUntilReceived(intruder, new Message.TimeoutNow("n1", "n2", 99), inbox));
        assertEquals(0, n2.stats().received());
        assertEquals(0, intruder.stats().sent(), "the TLS handshake never completed");
    }

    @Test
    void aPeerMustBeNamedByItsCertificate() throws Exception {
        final LinkedBlockingQueue<Message> inbox = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n2 = start("n2", "c1", 0, tls("n2"), inbox);
        // A cluster certificate for n3, claiming to be n1: refused at the Hello.
        final GrpcPeerTransport impostor = start("n1#7", "c1", 0, tls("n3"), new LinkedBlockingQueue<>());
        impostor.setPeerAddress("n2", "127.0.0.1:" + n2.port());
        for (int i = 0; i < 50; i++) {
            impostor.send(new Message.TimeoutNow("n1#7", "n2", 99));
            Thread.sleep(10);
        }
        assertEquals(0, n2.stats().received());
        assertTrue(n2.stats().handshakesRejected() > 0);

        // An incarnation of n3 with n3's certificate is fine.
        final GrpcPeerTransport n3 = start("n3#4", "c1", 0, tls("n3"), new LinkedBlockingQueue<>());
        n3.setPeerAddress("n2", "127.0.0.1:" + n2.port());
        assertTrue(sendUntilReceived(n3, new Message.TimeoutNow("n3#4", "n2", 99), inbox) != null);

        // Outgoing: n3 thinks n1 lives at n2's address. n2's certificate doesn't name n1, so
        // the handshake fails and nothing is sent.
        final LinkedBlockingQueue<Message> inbox2 = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n2b = start("n1", "c1", 0, tls("n2"), inbox2);
        n3.setPeerAddress("n1", "127.0.0.1:" + n2b.port());
        assertEquals(null, sendUntilReceived(n3, new Message.TimeoutNow("n3#4", "n1", 99), inbox2));
    }

    @Test
    void aPeerFromAnotherClusterIsRefusedAtTheHello() throws Exception {
        final LinkedBlockingQueue<Message> inbox = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n2 = start("n2", "c1", 0, null, inbox);
        final GrpcPeerTransport stranger = start("n1", "c2", 0, null, new LinkedBlockingQueue<>());
        stranger.setPeerAddress("n2", "127.0.0.1:" + n2.port());
        for (int i = 0; i < 50; i++) {
            stranger.send(new Message.TimeoutNow("n1", "n2", 99));
            Thread.sleep(10);
        }
        assertEquals(0, n2.stats().received());
        assertTrue(n2.stats().handshakesRejected() > 0);
    }

    @Test
    void reconnectsWhenAPeerRestarts() throws Exception {
        final LinkedBlockingQueue<Message> inbox = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n1 = start("n1", "c1", 0, null, new LinkedBlockingQueue<>());
        GrpcPeerTransport n2 = start("n2", "c1", 0, null, inbox);
        final int port = n2.port();
        n1.setPeerAddress("n2", "127.0.0.1:" + port);
        final Message hb = new Message.Heartbeat("n1", "n2", 1, 0, 0);
        assertTrue(sendUntilReceived(n1, hb, inbox) != null);

        n2.close();
        for (int i = 0; i < 20; i++) {
            n1.send(hb); // fails, backs off
            Thread.sleep(10);
        }
        inbox.clear();
        n2 = start("n2", "c1", port, null, inbox);
        assertTrue(sendUntilReceived(n1, hb, inbox) != null, "reconnected to the restarted peer");
        assertTrue(n1.stats().streamsOpened() >= 2);
    }

    @Test
    void invalidMessagesAreDroppedAndCounted() throws Exception {
        final LinkedBlockingQueue<Message> inbox = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n2 = start("n2", "c1", 0, null, inbox);
        final ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", n2.port()).usePlaintext().build();
        closeables.add(channel::shutdownNow);
        final CountDownLatch done = new CountDownLatch(1);
        final StreamObserver<PeerFrame> raw = PeerServiceGrpc.newStub(channel).stream(new StreamObserver<>() {
            @Override
            public void onNext(StreamClosed value) {
            }

            @Override
            public void onError(Throwable t) {
                done.countDown();
            }

            @Override
            public void onCompleted() {
                done.countDown();
            }
        });
        raw.onNext(PeerFrame.newBuilder().setHello(Hello.newBuilder().setMinProtocolVersion(1).setMaxProtocolVersion(1)
                .setClusterId("c1").setFromNodeId("n1").setToNodeId("n2")).build());
        final Message good = new Message.Heartbeat("n1", "n2", 3, 0, 0);
        raw.onNext(PeerFrame.newBuilder().setMessage(PeerCodec.encode(good).toBuilder().setTerm(-5)).build());
        raw.onNext(PeerFrame.newBuilder().setMessage(PeerCodec.encode(good).toBuilder().setFrom("n3")).build());
        raw.onNext(PeerFrame.newBuilder().setMessage(PeerCodec.encode(good)).build());
        raw.onCompleted();
        assertTrue(done.await(5, TimeUnit.SECONDS));

        final Message got = inbox.poll(5, TimeUnit.SECONDS);
        assertEquals(PeerCodec.encode(good), got == null ? null : PeerCodec.encode(got));
        assertTrue(inbox.isEmpty());
        await(() -> n2.stats().rejected() == 2);
    }

    @Test
    void anOversizedMessageIsDroppedBeforeSending() throws Exception {
        final LinkedBlockingQueue<Message> inbox = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n1 = start("n1", "c1", 0, null, new LinkedBlockingQueue<>());
        final GrpcPeerTransport n2 = start("n2", "c1", 0, null, inbox);
        n1.setPeerAddress("n2", "127.0.0.1:" + n2.port());
        assertTrue(sendUntilReceived(n1, new Message.Heartbeat("n1", "n2", 1, 0, 0), inbox) != null);
        final long droppedBefore = n1.stats().dropped();
        n1.send(new Message.AppendEntries("n1", "n2", 1, 0, 0, List.of(new com.github.jocull.raftcache.core.Entry(1, 1,
                new com.github.jocull.raftcache.core.Entry.Command(new byte[FRAME + 1]))), 0));
        assertEquals(droppedBefore + 1, n1.stats().dropped());
    }

    /**
     * After a long outage the link must come back within its own backoff (at most 2 s here,
     * {@code maxBackoffMs}), not gRPC's channel backoff, which grows to two minutes: a healed
     * partition otherwise leaves one direction silent long after the network is back.
     */
    @Test
    void aLinkComesBackPromptlyAfterALongOutage() throws Exception {
        final LinkedBlockingQueue<Message> inbox = new LinkedBlockingQueue<>();
        final GrpcPeerTransport n1 = start("n1", "c1", 0, null, new LinkedBlockingQueue<>());
        final GrpcPeerTransport first = start("n2", "c1", 0, null, inbox);
        final int port = first.port();
        n1.setPeerAddress("n2", "127.0.0.1:" + port);
        final Message hb = new Message.Heartbeat("n1", "n2", 1, 0, 0);
        assertTrue(sendUntilReceived(n1, hb, inbox) != null);

        first.close(); // n2 is down: every reconnect is refused, and gRPC's backoff grows
        final long downUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < downUntil) {
            n1.send(hb); // Raft keeps sending heartbeats meanwhile
            Thread.sleep(10);
        }
        inbox.clear();
        start("n2", "c1", port, null, inbox);
        final long back = System.nanoTime();
        Message got = null;
        while (got == null && System.nanoTime() - back < TimeUnit.SECONDS.toNanos(30)) {
            n1.send(hb);
            got = inbox.poll(10, TimeUnit.MILLISECONDS);
        }
        final double seconds = (System.nanoTime() - back) / 1e9;
        assertTrue(got != null && seconds < 3, "the link took " + seconds + " s to come back");
    }
}
