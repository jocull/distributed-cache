package com.github.jocull.raftcache.lib.raft.middleware;

import com.github.jocull.raftcache.lib.raft.messages.WireCodec;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.google.protobuf.InvalidProtocolBufferException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * A real-socket {@link ChannelMiddleware} (phase 3, see {@code NETWORKING.md} 2.2): messages
 * cross a {@link ServerSocket}/{@link Socket} on {@code 127.0.0.1} using length-prefixed frames
 * of JDK-serialized payloads, satisfying the exact same {@link ChannelSide} contract as
 * {@link PassThruMiddleware} so anything running over PassThru runs unchanged over sockets
 * (invariant N1).
 *
 * <p>One middleware hosts the transport for one logical node: the host installs an
 * {@link InboundDispatcher} (typically {@code RaftNodeRegistry#asDispatcher()}) that routes
 * accepted handshakes to the node behind this middleware's bound address, so the middleware
 * itself never names the raft layer. The bound {@code host:port} (ephemeral) is the node's
 * wire address, exposed via {@link #getAddress()}; a remote node dials this address through
 * {@link #openChannel}.
 *
 * <p>Handshake (N1): {@code openChannel} dials, writes a {@link Handshake} frame
 * (client + target node addresses), and blocks until it reads back an {@link Acknowledgement}
 * — bounded by a handshake timeout ({@link #HANDSHAKE_TIMEOUT_MS}), so a peer that completes
 * the TCP handshake but never ACKs (frozen accept loop, dying rebind race) fails the dial
 * instead of parking the dialer. The timeout is cleared again before the persistent reader
 * starts, so a live-but-idle channel never times out.
 * The server handler reads the handshake, writes the ACK <em>first</em>, and only then hands
 * the channel to the installed {@link InboundDispatcher} (which resolves the target node and
 * runs {@code acceptConnection(side)} — installing the peer's receiver — non-blockingly). A
 * middleware with no dispatcher rejects the handshake with a clean close (no ACK), which is
 * the load-bearing behavior for a dialer probing an address with no node behind it. A frame
 * the dialer sends before that install lands is buffered by the channel and flushed in order
 * when the receiver is set, so per-channel delivery order still holds; and {@code openChannel}
 * no longer waits on the peer's executor (the old join-before-ACK wedged two simultaneously
 * dialing nodes).
 *
 * <p>Fault injection (N3, PassThru parity): {@link #interrupt(NodeAddress)} seals a logical
 * node: its outbound sides drop {@code send()} at the door, and its inbound sides keep consuming
 * frames from the socket but discard the deserialized payload — the byte stream never
 * desynchronizes (reader discipline N3). {@link #restore(NodeAddress)} ends the sealing and
 * traffic resumes in order. {@link #setNodeLatency(NodeAddress, long)} slows every hop the
 * logical node touches by a latency floor on both sides — outbound frames are held by the
 * connection's writer until their deadline, inbound frames by its delivery thread — so
 * neither the node's executor nor a connection's reader ever parks on the fault, and a
 * slowed hop keeps its frame cadence instead of throttling to one frame per floor.
 * Neither knob touches the wire framing itself.
 *
 * <p>Lifecycle: a dead socket marks the channel dead (later sends are dropped and logged, reads
 * end); re-establishment is the node's own {@code connectWithTopology}/{@code connectTo} paths
 * (auto-reconnect policy is a recorded follow-up, {@code NETWORKING.md} 6.1).
 * {@link #close()} is idempotent and tears down the server socket plus every channel; all
 * threads are daemons so a JVM can always exit.
 *
 * <p><b>Bounded sends.</b> A side's {@code send()} never blocks on the peer's ability to
 * drain: the frame is encoded and offered onto the connection's bounded outbound queue
 * ({@link #MAX_PENDING_FRAMES}), and a per-connection writer thread performs the actual
 * (blocking) socket write. A peer that cannot read (e.g. a SIGSTOPped OS process — the
 * kernel receive buffer fills and stays full) parks only its own writer thread and costs
 * the caller at most {@link #SEND_OFFER_TIMEOUT_MS} per overflowed frame; the channel
 * stays open and framed, and the moment the peer drains again the writer resumes in
 * order. This is what keeps a single stalled peer from wedging a node's single executor
 * thread: a synchronous blocking write on the sender thread, to a buffer that can never
 * drain, is exactly the clog captured on 2026-12-02 (OOP S4 — an 8.5 s leader freeze
 * until CONT). Dropped frames are safe to lose: raft traffic is ack-gated and
 * retransmitted by term/index/offset guards, and client requests are retried by the
 * client.
 *
 * <p><b>Bootstrap discipline.</b> {@code openChannel} blocks its caller (typically a node's
 * single-threaded executor) only until the peer's {@link Acknowledgement} arrives; the server
 * writes that ACK before touching its own executor, so two nodes <em>may</em> dial each other
 * from their executors simultaneously (the PassThru-era prohibition on simultaneous mutual
 * dials was an artifact of the old join-before-ACK ordering and no longer applies).
 */
public class SocketChannelMiddleware implements ChannelMiddleware, AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(SocketChannelMiddleware.class);
    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger();
    /**
     * How long the handshake (write + wait for the peer's {@link Acknowledgement}) may block
     * before the dial is failed. A healthy peer answers in single-digit milliseconds; a peer
     * whose accept loop is frozen (e.g. a SIGSTOPped OS process — the kernel backlog still
     * completes the TCP handshake, but no handler ever runs to ACK) would otherwise block the
     * handshake read forever.
     */
    static final int HANDSHAKE_TIMEOUT_MS = 3_000;

    /**
     * How long the TCP connect of {@link #openChannel} may block before the dial is failed.
     * A peer behind a DROP partition (or a host whose route black-holes SYNs) makes the
     * KERNEL retry the SYN for 60–127 s (tcp_syn_retries) — and {@code openChannel} runs on
     * the node's single executor in the auto-reconnect re-dial
     * ({@code RaftNodeImpl#reconnectPeers}), so an unbounded connect freezes the WHOLE node:
     * heartbeats stop, peer handshakes stall, pre-vote replies go late and are dropped.
     * 100 ms is ≫ a healthy in-cluster dial (single-digit milliseconds on the docker bridge)
     * and ≪ the follower election timeout (150–300 ms,
     * {@code RaftNodeBehaviorFollower}), so even a failed re-dial dial — at most one per
     * tick ({@code ReconnectPolicy.MAX_DIALS_PER_TICK}) — blocks the node executor too
     * briefly to starve a heartbeat or a pre-vote reply; a {@code SocketTimeoutException}
     * is an {@code IOException}, so it takes the same failure path as any other connect
     * fault. A failed dial stays a cheap "one dial per step" (spec §5.3,
     * {@code design/AUTO-RECONNECT-SPEC.md}). Re-tune per spec §8.6 for a real WAN
     * before any multi-host claim.
     */
    static final int CONNECT_TIMEOUT_MS = 100;

    /**
     * How many encoded frames may wait in a connection's outbound queue. It bounds memory
     * for a channel whose peer cannot drain (a stopped process parks the writer on the
     * first unsendable frame and the queue absorbs the rest); once full, {@code send()}
     * waits briefly ({@link #SEND_OFFER_TIMEOUT_MS}) and then drops the newest frame.
     * The size is generous enough that a HEALTHY peer — which drains within a millisecond
     * or two on loopback — never sees a drop, and a burst (1000 small frames in the
     * FIFO test) drains while the producer is still filling.
     */
    static final int MAX_PENDING_FRAMES = 128;

    /**
     * How long {@code send()} blocks waiting for queue space before dropping the newest
     * frame. Bounded backpressure, not the old unbounded blocking write: a healthy peer
     * never makes the caller wait at all (the queue never fills), while a peer that cannot
     * drain (a SIGSTOPped process) costs the caller at most this many milliseconds PER
     * OVERFLOW FRAME — the raft executor can never wedge for seconds on one stalled peer.
     */
    static final long SEND_OFFER_TIMEOUT_MS = 10;

    /**
     * How long the writer thread blocks waiting for the next frame before re-checking the
     * dead flag, so {@code close()} (or a failed write) always terminates it.
     */
    static final long WRITER_POLL_TIMEOUT_MS = 100;

    private final ServerSocket serverSocket;
    /** TLS / static-password settings for this middleware's listener and dials. */
    private final TransportSecurity security;
    /** Client-side TLS context (trust-all, self-signed acceptable); null when TLS is off. */
    private final SSLContext clientSslContext;
    /** The bound host:port — this middleware's (its node's) wire address. */
    private final NodeAddress ownAddress;
    private final Thread acceptorThread;
    /** Inbound handler for accepted handshakes; null = reject every handshake with a clean close (no ACK). */
    private volatile InboundDispatcher inboundDispatcher;
    /** Every connection this middleware participates in, on either side. */
    private final Set<Connection> connections = ConcurrentHashMap.newKeySet();
    /** Logical nodes currently sealed (partitioned). Checked on every send/deliver of every side. */
    private final Set<NodeAddress> interruptedNodes = ConcurrentHashMap.newKeySet();
    /** Per-node latency floors (ms), read on every hop from unrelated threads. Absent == 0. */
    private final Map<NodeAddress, Long> nodeLatencies = new ConcurrentHashMap<>();
    private volatile boolean closed = false;

    /**
     * Pay the codec's one-time protocol-buffers class-initialization cost HERE, on the setup
     * thread, before the first wire frame can be encoded: class loading +
     * descriptor-pool bootstrap takes a few hundred ms, and if the first
     * KeyData-bearing encode paid it on the node executor thread mid-send-pass, replication
     * stalls long enough for a healthy peer to elect a new leader — failing the in-flight
     * client write. Static init precedes every {@code serialize}, so no hot path ever
     * inherits the cost. See {@link com.github.jocull.raftcache.lib.raft.messages.WireCodec#warmUp()}.
     */
    static {
        com.github.jocull.raftcache.lib.raft.messages.WireCodec.warmUp();
    }

    /**
     * Bind an ephemeral port on {@code 127.0.0.1}, plaintext, no password. The bound
     * address is the wire address this middleware's node is reachable at; other nodes
     * dial it with {@link #openChannel}.
     */
    public SocketChannelMiddleware() {
        this("127.0.0.1", TransportSecurity.plaintext());
    }

    /**
     * Bind an ephemeral port on {@code host}, plaintext, no password.
     *
     * @throws IllegalStateException if the socket cannot be bound
     */
    public SocketChannelMiddleware(String host) {
        this(host, TransportSecurity.plaintext());
    }

    /** Bind an ephemeral port on {@code host} under the given transport security. */
    public SocketChannelMiddleware(String host, TransportSecurity security) {
        this(host, 0, security);
    }

    /** Bind an ephemeral port on {@code 127.0.0.1} under the given transport security. */
    public SocketChannelMiddleware(TransportSecurity security) {
        this("127.0.0.1", security);
    }

    /**
     * Bind the server socket to an explicit host:port. The bound address is the wire address
     * this middleware's node is reachable at (REMOTE-CLIENT-D §2 D1).
     *
     * <p>{@link #getAddress()} returns exactly {@code host:port} — not the actual local port —
     * so the advertised {@link NodeAddress}, the discovery list, and the dial target all match
     * one string. A bind conflict fails fast: a node must never silently appear at a different
     * address, so there is no retry and no fallback.
     *
     * @throws IllegalArgumentException if {@code port} is outside 1..65535
     * @throws IllegalStateException   if the socket cannot be bound (e.g. the port is already
     *         in use) — the message names the full {@code host:port}
     */
    public SocketChannelMiddleware(String host, int port) {
        this(host, checkedPort(port), TransportSecurity.plaintext());
    }

    private static int checkedPort(int port) {
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be in 1..65535, got " + port);
        }
        return port;
    }

    /** Bind an explicit host:port under the given transport security (TLS and/or password).
     * Port 0 is allowed here only as the ephemeral path used by the security-only
     * constructors; the public {@code (host, port)} form above refuses it. */
    public SocketChannelMiddleware(String host, int port, TransportSecurity security) {
        Objects.requireNonNull(host, "host");
        Objects.requireNonNull(security, "security");
        if (port != 0 && (port < 1 || port > 65535)) {
            throw new IllegalArgumentException("port must be in 1..65535, got " + port);
        }
        this.security = security;
        this.clientSslContext = security.tlsEnabled() ? clientSslContext() : null;
        final ServerSocket bound;
        try {
            bound = bindSocket(host, port);
        } catch (IOException e) {
            throw new IllegalStateException("Could not bind server socket on " + host
                    + (port == 0 ? "" : ":" + port), e);
        }
        this.serverSocket = bound;
        this.ownAddress = new NodeAddress(host + ":" + bound.getLocalPort());

        final Thread acceptor = new Thread(this::acceptLoop,
                "socket-mw-acceptor-" + THREAD_COUNTER.getAndIncrement());
        acceptor.setDaemon(true);
        acceptor.start();
        this.acceptorThread = acceptor;
    }

    /** This middleware's transport-security settings (TLS on/off, password presence). */
    public TransportSecurity security() {
        return security;
    }

    private ServerSocket bindSocket(String host, int port) throws IOException {
        final ServerSocket bound;
        if (security.tlsEnabled()) {
            final SSLServerSocket ssl = (SSLServerSocket) serverSslFactory().createServerSocket();
            ssl.setEnabledProtocols(new String[]{"TLSv1.3", "TLSv1.2"});
            ssl.setNeedClientAuth(false);
            bound = ssl;
        } else {
            bound = new ServerSocket();
        }
        bound.setReuseAddress(true);
        bound.bind(new InetSocketAddress(host, port));
        return bound;
    }

    private SSLServerSocketFactory serverSslFactory() {
        try {
            final KeyStore store = security.keystorePath() == null
                    ? SelfSignedCertificate.generate()
                    : loadKeystore(security.keystorePath(), security.keystorePassword());
            final KeyManagerFactory keyManagers = KeyManagerFactory.getInstance(
                    KeyManagerFactory.getDefaultAlgorithm());
            keyManagers.init(store, security.keystorePassword() == null
                    ? new char[0] : security.keystorePassword().toCharArray());
            final SSLContext context = SSLContext.getInstance("TLS");
            context.init(keyManagers.getKeyManagers(), null, new SecureRandom());
            return context.getServerSocketFactory();
        } catch (Exception e) {
            throw new IllegalStateException("Could not build TLS server context", e);
        }
    }

    private static KeyStore loadKeystore(String path, String password) throws IOException {
        final String type = path.toLowerCase().endsWith(".p12") || path.toLowerCase().endsWith(".pfx")
                ? "PKCS12" : "JKS";
        try (InputStream in = Files.newInputStream(Path.of(path))) {
            final KeyStore store = KeyStore.getInstance(type);
            store.load(in, password == null ? null : password.toCharArray());
            return store;
        } catch (Exception e) {
            throw new IOException("Could not load keystore " + path, e);
        }
    }

    private static SSLContext clientSslContext() {
        try {
            // Accept any self-signed certificate (the default server identity) and do
            // not verify hostnames: the identity is transport encryption, not peer
            // authentication — the static password is the authentication.
            final X509TrustManager trustAll = new X509TrustManager() {
                @Override
                public void checkClientTrusted(X509Certificate[] chain, String authType) {
                }

                @Override
                public void checkServerTrusted(X509Certificate[] chain, String authType) {
                }

                @Override
                public X509Certificate[] getAcceptedIssuers() {
                    return new X509Certificate[0];
                }
            };
            final SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, new TrustManager[]{trustAll}, new SecureRandom());
            return context;
        } catch (Exception e) {
            throw new IllegalStateException("Could not build TLS client context", e);
        }
    }

    /**
     * @return this middleware's bound wire address (the address remote nodes should dial).
     */
    public NodeAddress getAddress() {
        return ownAddress;
    }

    /**
     * Installs the handler for accepted handshakes: each accepted channel is handed to
     * {@link InboundDispatcher#dispatch}, which resolves the handshake's target and installs
     * the receiver (or rejects — the middleware then closes the channel). A middleware with no
     * dispatcher rejects every handshake with a clean close (no ACK), which is the behavior a
     * client-only (dial-out) middleware must have, and the one that lets a dialer detect
     * "no node behind this address" as a handshake failure.
     *
     * @param dispatcher the dispatcher to install (must not be null)
     */
    public void setInboundDispatcher(InboundDispatcher dispatcher) {
        Objects.requireNonNull(dispatcher, "dispatcher must not be null");
        this.inboundDispatcher = dispatcher;
    }

    // Fault injection — PassThru parity over sockets (NETWORKING.md 2.2/3, invariant N3)

    /**
     * Seal the logical node: its outbound sends drop at the door and its inbound frames are
     * consumed but discarded, so the wire stays framed and the far side never desynchronizes.
     * Mirrors {@link PassThruMiddleware#interrupt}.
     */
    public void interrupt(NodeAddress nodeAddress) {
        Objects.requireNonNull(nodeAddress, "nodeAddress must not be null");
        if (interruptedNodes.add(nodeAddress)) {
            LOGGER.info("Socket network: interrupting node {}", nodeAddress.getAddress());
        }
    }

    /** End a partition started by {@link #interrupt(NodeAddress)}; traffic resumes in order. */
    public void restore(NodeAddress nodeAddress) {
        Objects.requireNonNull(nodeAddress, "nodeAddress must not be null");
        if (interruptedNodes.remove(nodeAddress)) {
            LOGGER.info("Socket network: restoring node {}", nodeAddress.getAddress());
        }
    }

    public boolean isInterrupted(NodeAddress nodeAddress) {
        return nodeAddress != null && interruptedNodes.contains(nodeAddress);
    }

    /**
     * Make every hop touching {@code nodeAddress} at least {@code extraLatencyMillis}
     * slower, on both sides of the hop: outbound frames are held by the connection's
     * writer until their send-time deadline, inbound frames by its delivery thread
     * until their read-time deadline — so neither the node's executor nor a connection's
     * reader ever parks, and the frame cadence is preserved. The handshake is exempt —
     * only steady traffic is slowed.
     * {@code 0} resets the floor for the node. Mirrors
     * {@link PassThruMiddleware#setNodeLatency(NodeAddress, long)}.
     */
    public SocketChannelMiddleware setNodeLatency(NodeAddress nodeAddress, long extraLatencyMillis) {
        Objects.requireNonNull(nodeAddress, "nodeAddress must not be null");
        if (extraLatencyMillis < 0) {
            throw new IllegalArgumentException("extraLatencyMillis must be >= 0, got " + extraLatencyMillis);
        }
        if (extraLatencyMillis == 0) {
            nodeLatencies.remove(nodeAddress);
        } else {
            nodeLatencies.put(nodeAddress, extraLatencyMillis);
        }
        return this;
    }

    /** Remove the latency floor for {@code nodeAddress}; hops resume at baseline speed. */
    public SocketChannelMiddleware clearNodeLatency(NodeAddress nodeAddress) {
        Objects.requireNonNull(nodeAddress, "nodeAddress must not be null");
        nodeLatencies.remove(nodeAddress);
        return this;
    }

    /** Remove latency floors for every node. */
    public SocketChannelMiddleware clearAllNodeLatencies() {
        nodeLatencies.clear();
        return this;
    }

    private long latencyFor(NodeAddress nodeAddress) {
        final Long latency = nodeLatencies.get(nodeAddress);
        return latency == null ? 0L : latency;
    }

    // ChannelMiddleware

    /**
     * Open a client-side channel to {@code targetAddress} presenting {@code clientAddress} as
     * the client identity — for callers that are not a registered node behind this middleware
     * (e.g. the remote cache client, or a node dialing a peer's wire address). The dial
     * sequence: handshake, ACK, reader started. When this returns the peer has acknowledged
     * the handshake and will install its receiver; frames sent in the gap are buffered and
     * delivered in order.
     *
     * @param clientAddress the address the handshake presents as its client (must not be null)
     * @param targetAddress the peer's bound {@code host:port} (must not be null)
     * @return the client-side {@link ChannelSide}
     * @throws IllegalStateException if this middleware is closed, the dial fails, or the
     *         handshake does not complete
     */
    public ChannelSide openChannel(NodeAddress clientAddress, NodeAddress targetAddress) {
        Objects.requireNonNull(clientAddress, "clientAddress must not be null");
        Objects.requireNonNull(targetAddress, "targetAddress must not be null");
        if (closed) {
            throw new IllegalStateException("This middleware is closed");
        }

        final int sep = targetAddress.getAddress().lastIndexOf(':');
        if (sep < 0) {
            throw new IllegalArgumentException("Expected host:port node address, got " + targetAddress);
        }
        final String host = targetAddress.getAddress().substring(0, sep);
        final int port;
        try {
            port = Integer.parseInt(targetAddress.getAddress().substring(sep + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected host:port node address, got " + targetAddress);
        }

        Socket socket = null;
        try {
            socket = security.tlsEnabled()
                    ? clientSslContext.getSocketFactory().createSocket()
                    : new Socket();
            // BOUND the connect itself ({@link #CONNECT_TIMEOUT_MS}): the blocking
            // {@code new Socket(host, port)} constructor has no timeout, and a DROP-partitioned
            // peer makes it kernel-retry for minutes — fatal when this runs on the node
            // executor (see the constant's javadoc). A healthy peer connects in single-digit
            // milliseconds, so the bound is pure headroom against the down/unreachable case.
            socket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
            socket.setTcpNoDelay(true);
            // BOUND the handshake below: a peer whose accept loop is frozen (SIGSTOPped process)
            // still kernel-completes the TCP connect but never ACKs — without a SoTimeout the
            // handshake read would block the dialer forever. A SocketTimeoutException IS an
            // IOException, so it takes the same failure path as any other handshake fault.
            socket.setSoTimeout(HANDSHAKE_TIMEOUT_MS);
            if (socket instanceof SSLSocket ssl) {
                ssl.startHandshake(); // the TLS handshake precedes the frame handshake
            }
        } catch (IOException e) {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // best effort: the failure below is what matters
                }
            }
            throw new IllegalStateException("Could not connect to " + targetAddress, e);
        }

        final Connection connection = new Connection(socket, clientAddress, targetAddress);
        connections.add(connection);
        try {
            connection.sendLocked(new Handshake(clientAddress, targetAddress, security.password()));
            final Object ack = connection.readFrame();
            if (!(ack instanceof Acknowledgement)) {
                throw new IllegalStateException(
                        "Expected Acknowledgement from " + targetAddress + ", got " + ack);
            }
        } catch (IOException e) {
            connections.remove(connection);
            connection.closeQuietly();
            throw new IllegalStateException("Handshake with " + targetAddress + " failed", e);
        }
        // The persistent reader loop (startReader) must read with NO timeout: an idle-but-alive
        // channel is legitimate, and readFrame is shared between the handshake and the reader —
        // a lingering SoTimeout would kill healthy channels on idle (runReaderLoop's generic
        // Throwable arm would dead-mark them). Clear it before the reader thread starts.
        try {
            socket.setSoTimeout(0);
        } catch (SocketException e) {
            // A socket that cannot shed its handshake timeout cannot serve the reader loop —
            // fail the dial exactly like any other handshake fault.
            connections.remove(connection);
            connection.closeQuietly();
            throw new IllegalStateException("Handshake with " + targetAddress + " failed", e);
        }
        connection.startReader();
        connection.startWriter(); // the handshake is done; from here on, sends are queued and written by the writer
        connection.startDelivery();
        LOGGER.debug("Channel open {} <-> {} (client side)", clientAddress.getAddress(),
                targetAddress.getAddress());
        return new SocketChannelSide(connection);
    }

    /**
     * Close the server socket and every connection. Idempotent: subsequent calls do nothing and
     * {@link #openChannel} starts failing immediately.
     */
    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
        }
        try {
            serverSocket.close();
        } catch (IOException e) {
            LOGGER.debug("Error closing server socket: {}", e.toString());
        }
        for (Connection connection : connections) {
            connection.closeQuietly();
        }
    }

    // Acceptor

    private void acceptLoop() {
        while (!closed) {
            final Socket socket;
            try {
                socket = serverSocket.accept();
            } catch (IOException e) {
                if (closed) {
                    break;
                }
                LOGGER.debug("Accept failed: {}", e.toString());
                continue;
            }
            final Thread handler = new Thread(() -> handleIncoming(socket),
                    "socket-mw-handler-" + THREAD_COUNTER.getAndIncrement());
            handler.setDaemon(true);
            handler.start();
        }
    }

    /**
     * Handoff sequence for one incoming connection: read the handshake; if no dispatcher is
     * installed, reject with a clean close (no ACK — the dialer's handshake read sees the EOF);
     * otherwise write the ACK and hand the channel to the {@link InboundDispatcher}
     * (target resolution + receiver install, non-blocking). Then — when the channel survived —
     * this thread becomes the connection's reader loop.
     */
    private void handleIncoming(Socket socket) {
        try {
            socket.setTcpNoDelay(true);
        } catch (IOException e) {
            LOGGER.debug("Could not set TCP_NODELAY: {}", e.toString());
        }
        if (socket instanceof SSLSocket ssl) {
            try {
                socket.setSoTimeout(HANDSHAKE_TIMEOUT_MS);
                ssl.startHandshake(); // TLS first; a plaintext peer fails here and is dropped
            } catch (IOException e) {
                LOGGER.debug("TLS handshake failed: {}", e.toString());
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // best effort
                }
                return;
            }
        }
        Connection connection = null;
        try {
            final Object first = readFirstFrame(socket);
            final Handshake handshake;
            try {
                handshake = (Handshake) first;
            } catch (ClassCastException e) {
                throw new IllegalStateException("Expected Handshake frame, got " + first, e);
            }
            if (!passwordMatches(handshake.getPassword())) {
                LOGGER.warn("Handshake from {} rejected: password mismatch (no ACK)",
                        handshake.getClient().getAddress());
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // best effort
                }
                return;
            }
            final InboundDispatcher dispatcher = this.inboundDispatcher;
            if (dispatcher == null) {
                LOGGER.debug("Handshake from {} to {} but no dispatcher is installed — closing connection",
                        handshake.getClient().getAddress(), handshake.getTarget().getAddress());
                socket.close();
                return;
            }
            // ownAddress = the handshake's target (the sealing key for interrupt/restore); the
            // peer's address is what ChannelSide.getAddress() reports to the dialer.
            connection = new Connection(socket, handshake.getTarget(), handshake.getClient());
            connections.add(connection);
            final SocketChannelSide side = new SocketChannelSide(connection);
            LOGGER.debug("Accepted connection: client {} -> node {}",
                    handshake.getClient().getAddress(), handshake.getTarget().getAddress());
            // N1: write the ACK FIRST, so the dialing peer's openChannel unblocks the moment the
            // handshake round-trips — without waiting on this node's executor. The dialer may send
            // its Introduction before our receiver is installed; Connection.deliver buffers such
            // frames and flushes them in order when acceptConnection installs the receiver, so
            // per-channel delivery order (N1) still holds. (Joining acceptConnection before the ACK
            // is what wedged both nodes' executors when two nodes dialed each other simultaneously.)
            connection.sendLocked(new Acknowledgement());
            // Dispatch non-blockingly: a failed dispatch (unknown target or a rejected accept)
            // would strand a channel nobody reads (its reader loop would buffer forever), so
            // close it — the peer sees the link die.
            dispatcher.dispatch(handshake.getTarget(), side).whenComplete((ignored, error) -> {
                if (error != null) {
                    LOGGER.debug("Inbound dispatch failed for client {} -> node {}; closing channel",
                            handshake.getClient().getAddress(), handshake.getTarget().getAddress(), error);
                    side.close();
                }
            });
        } catch (EOFException e) {
            LOGGER.debug("Client closed the connection during the handshake");
        } catch (Exception e) {
            LOGGER.debug("Handshake handling failed", e);
        }
        if (connection != null) {
            try {
                socket.setSoTimeout(0); // the handshake timeout must not kill an idle channel
            } catch (SocketException e) {
                LOGGER.debug("Could not clear handshake timeout: {}", e.toString());
            }
            // The handshake (ACK) is written; from here on, sends are queued and written by
            // the dedicated writer thread — the same bounded discipline as the client side.
            connection.startWriter();
            connection.startDelivery();
            // This handler thread is now the connection's reader.
            connection.runReaderLoop();
        } else {
            try {
                socket.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    private boolean passwordMatches(String presented) {
        final String expected = security.password();
        if (expected == null) {
            return true;
        }
        if (presented == null) {
            return false;
        }
        return MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8),
                presented.getBytes(StandardCharsets.UTF_8));
    }

    // Reads the first (handshake) frame directly off the socket, before a Connection exists.
    private static Object readFirstFrame(Socket socket) throws IOException {
        final DataInputStream in = new DataInputStream(socket.getInputStream());
        final int length = in.readInt();
        if (length < 0 || length > 64 * 1024 * 1024) {
            throw new EOFException("Implausible frame length " + length);
        }
        final byte[] payload = new byte[length];
        in.readFully(payload);
        return deserialize(payload);
    }

    // Connection + side

    /** One outbound frame plus the instant (monotonic) it may leave for the peer. */
    private static final class QueuedFrame {
        final byte[] bytes;
        final long dueNanos;

        QueuedFrame(byte[] bytes, long dueNanos) {
            this.bytes = bytes;
            this.dueNanos = dueNanos;
        }
    }

    /** One inbound frame plus the instant (monotonic) it may be delivered to the receiver. */
    private static final class PendingDelivery {
        final Object message;
        final long dueNanos;

        PendingDelivery(Object message, long dueNanos) {
            this.message = message;
            this.dueNanos = dueNanos;
        }
    }

    /**
     * One socket endpoint: the streams, the (single) reader, the (single) writer, and the
     * receiver-buffering state shared with the {@link SocketChannelSide} this middleware
     * exposes for it.
     *
     * <p>Threading: exactly one reader (this thread or the handler thread) and one writer
     * (a dedicated daemon, started once the handshake is done — the handshake itself writes
     * synchronously on the caller thread, before the writer exists); receiver state under
     * {@link #receiverLock}. The writer is the ONLY thread that writes frames after the
     * handshake, so per-channel order is the queue's order: strictly FIFO — stronger than
     * PassThru's reordered hops, and order-tolerant above (Raft's term/index guards already
     * handle late arrivals). {@link #sendLock} remains as the writer's write section, so no
     * frame bytes can interleave even if another write path ever reappears.
     */
    private final class Connection {
        private final Socket socket;
        private final DataInputStream in;
        private final DataOutputStream out;
        private final Object sendLock = new Object();
        /** Bounded outbound queue: {@code send()} offers here, the writer thread drains. */
        private final BlockingQueue<QueuedFrame> outbound = new LinkedBlockingQueue<>(MAX_PENDING_FRAMES);
        /** Inbound frames held for a latency floor: the reader enqueues, the delivery thread drains. */
        private final BlockingQueue<PendingDelivery> pendingDeliveries = new LinkedBlockingQueue<>();
        /** The logical node whose side this is (sealing key — matches PassThru's per-node isolation). */
        private final NodeAddress ownAddress;
        /** The peer's address — what {@link ChannelSide#getAddress()} reports (the must-not-change contract). */
        private final NodeAddress remoteAddress;

        private final Object receiverLock = new Object();
        private Consumer<Object> receiver;
        private final List<Object> buffered = new ArrayList<>();
        private volatile boolean dead = false;

        private Connection(Socket socket, NodeAddress ownAddress, NodeAddress remoteAddress) {
            this.socket = socket;
            this.ownAddress = ownAddress;
            this.remoteAddress = remoteAddress;
            try {
                this.in = new DataInputStream(socket.getInputStream());
                this.out = new DataOutputStream(socket.getOutputStream());
            } catch (IOException e) {
                // A live socket must expose its streams; failure means the socket is unusable.
                throw new IllegalStateException("Socket to " + remoteAddress + " is unusable", e);
            }
        }

        private boolean isDown() {
            return !closed && isInterrupted(ownAddress);
        }

        /**
         * Route a just-read frame: with a latency floor set, hold it for its read-time
         * deadline on the delivery thread (the reader keeps reading, so the hop keeps its
         * cadence); otherwise deliver now.
         */
        private void deliver(Object message) {
            final long latency = latencyFor(ownAddress);
            if (latency > 0) {
                pendingDeliveries.add(new PendingDelivery(message,
                        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(latency)));
                return;
            }
            deliverNow(message);
        }

        /**
         * Deliver to the receiver, buffered until {@code setReceiver} (belt-and-braces: the
         * handshake order already makes an uninstalled receiver impossible, the buffer keeps
         * the side self-containedly safe). Sealed nodes drop the message — the frame has
         * already been consumed, so the stream stays framed (N3).
         */
        private void deliverNow(Object message) {
            if (isDown()) {
                LOGGER.debug("Dropping inbound {} from {} (node {} is sealed)",
                        message.getClass().getSimpleName(), remoteAddress, ownAddress);
                return;
            }
            final Consumer<Object> sink;
            synchronized (receiverLock) {
                if (receiver == null) {
                    buffered.add(message);
                    return;
                }
                sink = receiver;
            }
            sink.accept(message); // outside the lock: the receiver dispatches onto the node executor
        }

        private void setReceiver(Consumer<Object> newReceiver) {
            Objects.requireNonNull(newReceiver, "newReceiver must not be null");
            final List<Object> backlog;
            synchronized (receiverLock) {
                this.receiver = newReceiver;
                if (buffered.isEmpty()) {
                    return;
                }
                backlog = new ArrayList<>(buffered);
                buffered.clear();
            }
            for (Object message : backlog) {
                // Already read (and already latency-held, if slowed): deliver now.
                deliverNow(message);
            }
        }

        private void send(Object message) {
            if (dead || isDown()) {
                if (!dead) {
                    LOGGER.debug("Dropping send {} to {} (node {} is sealed)",
                            message.getClass().getSimpleName(), remoteAddress, ownAddress);
                }
                return;
            }
            final byte[] frame;
            try {
                frame = serialize(message);
            } catch (IOException e) {
                // A message the codec cannot encode cannot ride this wire — fail the channel,
                // exactly as a failed write did before the writer thread took the write path.
                LOGGER.debug("Encode of {} to {} failed — channel is dead",
                        message.getClass().getSimpleName(), remoteAddress, e);
                closeQuietly();
                return;
            }
            // The deadline is stamped at send time (the latency snapshot PassThru takes when
            // scheduling a hop): the writer holds the frame until it, so a slowed node keeps
            // its frame cadence instead of throttling to one frame per latency interval.
            final long dueNanos = System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(latencyFor(ownAddress));
            try {
                final boolean accepted = outbound.offer(new QueuedFrame(frame, dueNanos),
                        SEND_OFFER_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (!accepted) {
                    // The writer is parked behind a peer that cannot drain (or the channel is
                    // dying). Drop NEWEST — the oldest queued frames are the ones an ack-gated
                    // protocol is still waiting on, and they leave in order the moment the
                    // peer drains again.
                    LOGGER.warn("Outbound queue to {} full ({} frames) — dropping {} (peer is not draining)",
                            remoteAddress, MAX_PENDING_FRAMES, message.getClass().getSimpleName());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOGGER.debug("Interrupted while offering a {} frame to {} — dropping it",
                        message.getClass().getSimpleName(), remoteAddress);
            }
        }

        /** Handshake-phase write; no sendLock/Dead check because no concurrent readers exist yet. */
        private void sendLocked(Object message) throws IOException {
            writeFrame(out, message);
        }

        private Object readFrame() throws IOException {
            final int length = in.readInt();
            if (length < 0 || length > 64 * 1024 * 1024) {
                throw new EOFException("Implausible frame length " + length);
            }
            final byte[] payload = new byte[length];
            in.readFully(payload);
            return deserialize(payload);
        }

        private void startDelivery() {
            final Thread delivery = new Thread(this::runDeliveryLoop,
                    "socket-mw-delivery-" + THREAD_COUNTER.getAndIncrement());
            delivery.setDaemon(true);
            delivery.start();
        }

        // The inbound half of the latency floor: releases pending frames in read order,
        // each only at its deadline. Parking here throttles nothing else — the reader
        // keeps consuming frames and the node executor is untouched.
        private void runDeliveryLoop() {
            try {
                while (!dead) {
                    final PendingDelivery pending = pendingDeliveries.poll(WRITER_POLL_TIMEOUT_MS,
                            TimeUnit.MILLISECONDS);
                    if (pending == null) {
                        continue;
                    }
                    awaitDue(pending.dueNanos);
                    if (dead) {
                        return;
                    }
                    try {
                        deliverNow(pending.message);
                    } catch (Throwable t) {
                        // Same fail-closed posture as the reader loop: a delivery that
                        // cannot run leaves the channel unusable.
                        LOGGER.debug("Delivery on channel to {} stopped", remoteAddress, t);
                        closeQuietly();
                        return;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void startReader() {
            final Thread reader = new Thread(this::runReaderLoop,
                    "socket-mw-reader-" + THREAD_COUNTER.getAndIncrement());
            reader.setDaemon(true);
            reader.start();
        }

        private void runReaderLoop() {
            try {
                while (true) {
                    final Object message = readFrame();
                    deliver(message);
                }
            } catch (EOFException normal) {
                LOGGER.debug("Connection to {} closed by the peer", remoteAddress);
            } catch (SocketException expected) {
                // close() interrupted the read in progress — shutdown, not a failure.
                LOGGER.debug("Reader on channel to {} stopped (socket closed)", remoteAddress);
            } catch (Throwable t) {
                // A delivery that cannot run (e.g. the peer node's executor is shutting down)
                // leaves the channel unusable; dead-mark and drop the socket.
                LOGGER.debug("Reader on channel to {} stopped", remoteAddress, t);
            } finally {
                closeQuietly();
            }
        }

        private void startWriter() {
            final Thread writer = new Thread(this::runWriterLoop,
                    "socket-mw-writer-" + THREAD_COUNTER.getAndIncrement());
            writer.setDaemon(true);
            writer.start();
        }

        /**
         * The writer loop: the single (blocking) write path for this connection after the
         * handshake. A peer that cannot drain parks THIS thread on the first unsendable
         * frame — never the raft executor that called {@code send()}. Frames leave in
         * strictly queue order; the socket's close (from {@link #closeQuietly()}, the peer's
         * EOF, or a write failure) unblocks a parked write with an IOException and the loop
         * exits. Poll-bounded so {@code close()} always terminates it (it is a daemon anyway).
         */
        private void runWriterLoop() {
            try {
                while (!dead) {
                    final QueuedFrame queued = outbound.poll(WRITER_POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                    if (queued == null) {
                        continue;
                    }
                    awaitDue(queued.dueNanos);
                    if (dead) {
                        return;
                    }
                    final byte[] frame = queued.bytes;
                    try {
                        synchronized (sendLock) {
                            out.writeInt(frame.length);
                            out.write(frame);
                            out.flush();
                        }
                    } catch (IOException e) {
                        LOGGER.debug("Write of a {}-byte frame to {} failed — channel is dead",
                                frame.length, remoteAddress, e);
                        dead = true;
                        return;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // Holds only this connection's writer until the frame's deadline — the residual
        // wait between consecutive deadlines is the send interval, not the full floor.
        private void awaitDue(long dueNanos) throws InterruptedException {
            long remaining;
            while ((remaining = dueNanos - System.nanoTime()) > 0) {
                Thread.sleep(remaining / 1_000_000L, (int) (remaining % 1_000_000L));
                if (dead) {
                    return;
                }
            }
        }

        private void closeQuietly() {
            dead = true;
            try {
                socket.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    private final class SocketChannelSide implements ChannelSide {
        private final Connection connection;

        private SocketChannelSide(Connection connection) {
            this.connection = connection;
        }

        @Override
        public NodeAddress getAddress() {
            return connection.remoteAddress;
        }

        @Override
        public void send(Object message) {
            connection.send(message);
        }

        @Override
        public void setReceiver(Consumer<Object> receiver) {
            connection.setReceiver(receiver);
        }

        /**
         * True once the peer closed the connection (reader EOF -> {@code closeQuietly()}),
         * a writer failure marked the connection down, or {@link #close()} ran. After that,
         * {@link #send(Object)} calls are dropped silently by {@code Connection.send} -- so
         * this is the exact condition the raft layer needs to stop spending its send budget
         * on this channel and route or re-dial through a live one instead.
         */
        @Override
        public boolean isDead() {
            return connection.dead;
        }

        /**
         * Closes the underlying socket (dropping it from this middleware's registry). Closing
         * the socket also ends the peer side's reader (EOF / SocketException), so the link dies
         * both ways; see {@link Connection#closeQuietly()}. Idempotent.
         */
        @Override
        public void close() {
            connections.remove(connection);
            connection.closeQuietly();
        }
    }

    // Frame codec — 4-byte BE length + one WireMessage envelope per frame (NETWORKING.md 2.1).
    // The byte mapping (POJO <-> Protocol Buffers) lives in lib.raft.messages.WireCodec;
    // this layer only frames the envelope bytes (length prefix, caps, order). Task 1, Step B.

    private static byte[] serialize(Object payload) throws IOException {
        return WireCodec.serialize(payload);
    }

    private static Object deserialize(byte[] payload) throws IOException {
        try {
            return WireCodec.deserialize(payload);
        } catch (InvalidProtocolBufferException e) {
            throw new IOException("Wire frame is not a well-formed WireMessage: " + e.getMessage(), e);
        }
    }

    private static void writeFrame(DataOutputStream out, Object payload) throws IOException {
        final byte[] bytes = serialize(payload);
        out.writeInt(bytes.length);
        out.write(bytes);
        out.flush();
    }
}
