package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.core.MembershipPolicy;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.proto.peer.v1.Hello;
import com.github.jocull.raftcache.proto.peer.v1.PeerFrame;
import com.github.jocull.raftcache.proto.peer.v1.PeerServiceGrpc;
import com.github.jocull.raftcache.proto.peer.v1.StreamClosed;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * The peer transport over gRPC: one client stream per peer for outgoing messages, and a server
 * accepting the streams of every peer for incoming ones (docs/PROTOCOL.md, "Peer streams").
 *
 * <ul>
 *   <li><b>Backpressure:</b> when a stream can't take more (HTTP/2 flow control), messages for
 *   that peer are dropped and counted. Raft retries what matters.
 *   <li><b>Reconnects:</b> a broken stream is reopened on the next send after an exponential
 *   backoff with full jitter, so peers recovering from a partition don't reconnect in lockstep.
 *   Keepalive pings detect dead connections.
 *   <li><b>Frame limit:</b> incoming messages over {@code maxFrameBytes} are refused by gRPC;
 *   outgoing ones over it are dropped here (that would be a configuration bug: see
 *   RaftConfig.maxPayloadBytes).
 *   <li><b>Validation:</b> a stream must open with a valid Hello, and every message is checked by
 *   {@link PeerCodec} before {@code inbound} sees it.
 *   <li><b>Identity:</b> with TLS, a peer's certificate must name it. A Hello claiming to be
 *   {@code name#incarnation} is refused unless {@code name} is a DNS name in the sender's
 *   certificate, and outgoing connections verify the receiver's certificate against the name
 *   of the peer they are meant for, whatever address it is reached at. Otherwise any node with
 *   a certificate from the cluster CA could claim any id.
 * </ul>
 *
 * <p>{@code inbound} runs on a network thread and must not block: hand the message to the
 * node's own thread.
 */
public final class GrpcPeerTransport implements PeerTransport {
    public static final int PROTOCOL_VERSION = 1;
    private static final Logger log = LoggerFactory.getLogger(GrpcPeerTransport.class);

    /**
     * @param bindHost      address to listen on
     * @param port          port to listen on; 0 picks a free one (see {@link #port()})
     * @param tls           mutual TLS between peers; null for plaintext (tests only)
     * @param maxFrameBytes largest message accepted or sent
     */
    public record Config(String nodeId, String clusterId, String bindHost, int port, TlsConfig tls,
                         int maxFrameBytes, long minBackoffMs, long maxBackoffMs, long keepAliveMs) {
        public Config {
            Objects.requireNonNull(nodeId);
            Objects.requireNonNull(clusterId);
            Objects.requireNonNull(bindHost);
            if (maxFrameBytes < 1024 || minBackoffMs < 1 || maxBackoffMs < minBackoffMs || keepAliveMs < 10) {
                throw new IllegalArgumentException("bad transport limits");
            }
        }

        public static Config of(String nodeId, String clusterId, int port, TlsConfig tls, int maxFrameBytes) {
            return new Config(nodeId, clusterId, "127.0.0.1", port, tls, maxFrameBytes, 50, 2_000, 10_000);
        }
    }

    /** Counters, for metrics and tests. */
    public record Stats(long sent, long dropped, long received, long rejected, long handshakesRejected,
                        long streamsOpened) {
    }

    private final Config config;
    private final Consumer<Message> inbound;
    private final Server server;
    private final Map<String, Link> links = new ConcurrentHashMap<>();
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong received = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong handshakesRejected = new AtomicLong();
    private final AtomicLong streamsOpened = new AtomicLong();
    private volatile boolean closed;

    public GrpcPeerTransport(Config config, Consumer<Message> inbound) {
        this.config = Objects.requireNonNull(config);
        this.inbound = Objects.requireNonNull(inbound);
        final NettyServerBuilder sb = NettyServerBuilder
                .forAddress(new InetSocketAddress(config.bindHost(), config.port()))
                .maxInboundMessageSize(config.maxFrameBytes())
                .permitKeepAliveTime(Math.max(1, config.keepAliveMs() / 2), TimeUnit.MILLISECONDS)
                .permitKeepAliveWithoutCalls(true)
                .directExecutor() // handlers only validate and hand off
                .addService(io.grpc.ServerInterceptors.intercept(new PeerService(), TlsIdentity.interceptor()));
        try {
            if (config.tls() != null) {
                sb.sslContext(config.tls().serverContext(true));
            }
            this.server = sb.build().start();
        } catch (IOException e) {
            throw new UncheckedIOException("cannot listen for peers on " + config.bindHost() + ":" + config.port(), e);
        }
    }

    /** The port actually listened on. */
    public int port() {
        return server.getPort();
    }

    public Stats stats() {
        return new Stats(sent.get(), dropped.get(), received.get(), rejected.get(), handshakesRejected.get(),
                streamsOpened.get());
    }

    @Override
    public void setPeerAddress(String nodeId, String hostPort) {
        links.computeIfAbsent(nodeId, Link::new).setAddress(hostPort);
    }

    /** Forgets a peer that left the configuration, closing its connection. */
    public void removePeer(String nodeId) {
        final Link link = links.remove(nodeId);
        if (link != null) {
            link.close();
        }
    }

    /** The peers this transport has addresses for. */
    public java.util.Set<String> peers() {
        return java.util.Set.copyOf(links.keySet());
    }

    @Override
    public void send(Message m) {
        final Link link = links.get(m.to());
        if (closed || link == null) {
            dropped.incrementAndGet();
            return;
        }
        final PeerFrame frame = PeerFrame.newBuilder().setMessage(PeerCodec.encode(m)).build();
        if (frame.getSerializedSize() > config.maxFrameBytes()) {
            log.warn("dropping a {}-byte {} to {}: over the {}-byte frame limit (check RaftConfig.maxPayloadBytes)",
                    frame.getSerializedSize(), m.getClass().getSimpleName(), m.to(), config.maxFrameBytes());
            dropped.incrementAndGet();
            return;
        }
        link.send(frame);
    }

    @Override
    public void close() {
        closed = true;
        links.values().forEach(Link::close);
        server.shutdownNow();
        try {
            server.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // region Incoming

    private String checkHello(PeerFrame frame, javax.net.ssl.SSLSession session) {
        if (!frame.hasHello()) {
            return "the first frame must be a Hello";
        }
        final Hello h = frame.getHello();
        if (h.getMinProtocolVersion() > PROTOCOL_VERSION || h.getMaxProtocolVersion() < PROTOCOL_VERSION) {
            return "no common protocol version: peer speaks " + h.getMinProtocolVersion() + ".."
                    + h.getMaxProtocolVersion() + ", this node " + PROTOCOL_VERSION;
        }
        if (!h.getClusterId().equals(config.clusterId())) {
            return "wrong cluster: " + h.getClusterId();
        }
        if (!h.getToNodeId().equals(config.nodeId())) {
            return "this is " + config.nodeId() + ", not " + h.getToNodeId();
        }
        try {
            PeerCodec.checkId("sender", h.getFromNodeId());
        } catch (PeerCodec.InvalidMessageException e) {
            return e.getMessage();
        }
        if (config.tls() != null) {
            final String name = MembershipPolicy.nameOf(h.getFromNodeId());
            final java.util.Set<String> names = session == null ? java.util.Set.of() : TlsIdentity.dnsNames(session);
            if (!names.contains(name)) {
                return "sender claims to be " + h.getFromNodeId() + " but its certificate names " + names;
            }
        }
        return null;
    }

    private final class PeerService extends PeerServiceGrpc.PeerServiceImplBase {
        @Override
        public StreamObserver<PeerFrame> stream(StreamObserver<StreamClosed> response) {
            final javax.net.ssl.SSLSession session = TlsIdentity.SSL_SESSION.get();
            return new StreamObserver<>() {
                // gRPC calls these one at a time, but not always on the same thread
                private volatile String from;
                private volatile boolean refused;

                @Override
                public void onNext(PeerFrame frame) {
                    if (refused) {
                        return;
                    }
                    if (from == null) {
                        final String problem = checkHello(frame, session);
                        if (problem != null) {
                            refused = true;
                            handshakesRejected.incrementAndGet();
                            log.warn("{} refused a peer stream: {}", config.nodeId(), problem);
                            response.onError(Status.FAILED_PRECONDITION.withDescription(problem).asRuntimeException());
                            return;
                        }
                        from = frame.getHello().getFromNodeId();
                        return;
                    }
                    if (!frame.hasMessage()) {
                        rejected.incrementAndGet();
                        return;
                    }
                    final Message m;
                    try {
                        m = PeerCodec.decode(frame.getMessage(), from, config.nodeId());
                    } catch (PeerCodec.InvalidMessageException e) {
                        rejected.incrementAndGet();
                        log.debug("{} dropped an invalid message from {}: {}", config.nodeId(), from, e.getMessage());
                        return;
                    }
                    received.incrementAndGet();
                    inbound.accept(m);
                }

                @Override
                public void onError(Throwable t) {
                    // the peer went away; it reconnects on its own
                }

                @Override
                public void onCompleted() {
                    if (!refused) {
                        response.onNext(StreamClosed.newBuilder().setReason("closed by sender").build());
                        response.onCompleted();
                    }
                }
            };
        }
    }

    // endregion

    // region Outgoing

    /** The connection to one peer. Senders and gRPC callbacks race on it, hence the lock. */
    private final class Link {
        private final String peerId;
        private final Object lock = new Object();
        private String address;
        private ManagedChannel channel;
        private ClientCallStreamObserver<PeerFrame> stream;
        private Watcher watcher;
        private int failures;
        private long retryAtNanos;

        Link(String peerId) {
            this.peerId = peerId;
        }

        void setAddress(String hostPort) {
            synchronized (lock) {
                if (hostPort.equals(address)) {
                    return;
                }
                closeChannel();
                address = hostPort;
                failures = 0;
                retryAtNanos = 0;
            }
        }

        void send(PeerFrame frame) {
            synchronized (lock) {
                if (stream == null) {
                    if (address == null || System.nanoTime() < retryAtNanos) {
                        dropped.incrementAndGet();
                        return;
                    }
                    open();
                    if (stream == null) {
                        dropped.incrementAndGet(); // failed at once (peer down); backing off
                        return;
                    }
                }
                if (!stream.isReady()) {
                    dropped.incrementAndGet(); // not connected yet, or flow control says the peer is behind
                    return;
                }
                stream.onNext(frame);
                sent.incrementAndGet();
                failures = 0;
            }
        }

        private void open() {
            if (channel != null) {
                // This link's own backoff (at most maxBackoffMs, jittered) decides when to try
                // again. Without this, a channel that failed to connect waits out gRPC's backoff
                // too, which grows to two minutes: after a long partition heals, this direction
                // would stay silent long after the network is back.
                channel.resetConnectBackoff();
            } else {
                final NettyChannelBuilder cb = NettyChannelBuilder.forTarget(address)
                        .maxInboundMessageSize(64 * 1024)
                        .keepAliveTime(config.keepAliveMs(), TimeUnit.MILLISECONDS)
                        .keepAliveTimeout(config.keepAliveMs(), TimeUnit.MILLISECONDS)
                        .keepAliveWithoutCalls(true)
                        .directExecutor();
                if (config.tls() != null) {
                    try {
                        cb.sslContext(config.tls().clientContext())
                                // Verify the receiver's certificate names the peer we mean to reach.
                                .overrideAuthority(MembershipPolicy.nameOf(peerId));
                    } catch (javax.net.ssl.SSLException e) {
                        throw new IllegalStateException("bad TLS configuration", e);
                    }
                } else {
                    cb.usePlaintext();
                }
                channel = cb.build();
            }
            watcher = new Watcher();
            // Calls attach() before returning, and with direct executors may already have
            // failed (and called broken()) by the time it returns.
            PeerServiceGrpc.newStub(channel).stream(watcher);
            streamsOpened.incrementAndGet();
            if (stream == null) {
                return;
            }
            stream.onNext(PeerFrame.newBuilder().setHello(Hello.newBuilder()
                    .setMinProtocolVersion(PROTOCOL_VERSION).setMaxProtocolVersion(PROTOCOL_VERSION)
                    .setClusterId(config.clusterId()).setFromNodeId(config.nodeId()).setToNodeId(peerId)).build());
        }

        private void attach(Watcher w, ClientCallStreamObserver<PeerFrame> requestStream) {
            synchronized (lock) {
                if (watcher == w) {
                    stream = requestStream;
                }
            }
        }

        private void broken(Watcher w, Throwable cause) {
            synchronized (lock) {
                if (watcher != w) {
                    return; // an older stream
                }
                watcher = null;
                stream = null;
                failures++;
                final long ceiling = Math.min(config.maxBackoffMs(), config.minBackoffMs() << Math.min(failures, 20));
                retryAtNanos = System.nanoTime()
                        + TimeUnit.MILLISECONDS.toNanos(ThreadLocalRandom.current().nextLong(ceiling + 1));
                if (cause != null && !closed) {
                    log.debug("{} -> {} stream broke ({} in a row): {}", config.nodeId(), peerId, failures,
                            Status.fromThrowable(cause));
                }
            }
        }

        void close() {
            synchronized (lock) {
                closeChannel();
            }
        }

        private void closeChannel() {
            if (stream != null) {
                try {
                    stream.onCompleted();
                } catch (RuntimeException ignored) {
                    // already failed
                }
            }
            stream = null;
            watcher = null;
            if (channel != null) {
                channel.shutdownNow();
                channel = null;
            }
        }

        /** Hears how one outgoing stream ends. */
        private final class Watcher implements ClientResponseObserver<PeerFrame, StreamClosed> {
            @Override
            public void beforeStart(ClientCallStreamObserver<PeerFrame> requestStream) {
                attach(this, requestStream);
            }

            @Override
            public void onNext(StreamClosed value) {
            }

            @Override
            public void onError(Throwable t) {
                broken(this, t);
            }

            @Override
            public void onCompleted() {
                broken(this, null);
            }
        }
    }

    // endregion
}
