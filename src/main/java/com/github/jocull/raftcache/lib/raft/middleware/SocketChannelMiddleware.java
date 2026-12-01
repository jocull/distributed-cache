package com.github.jocull.raftcache.lib.raft.middleware;

import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.raft.messages.WireCodec;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.google.protobuf.InvalidProtocolBufferException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * A real-socket {@link ChannelMiddleware} (phase 3, see {@code NETWORKING.md} 2.2): messages
 * cross a {@link ServerSocket}/{@link Socket} on {@code 127.0.0.1} using length-prefixed frames
 * of JDK-serialized payloads, satisfying the exact same {@link ChannelSide} contract as
 * {@link PassThruMiddleware} so anything running over PassThru runs unchanged over sockets
 * (invariant N1).
 *
 * <p>One middleware hosts one logical node (the registry is the same {@code addNode} contract
 * as {@link PassThruMiddleware}), so the IT harness builds one middleware per cluster node.
 * The bound {@code host:port} (ephemeral) is the node's wire address, exposed via
 * {@link #getAddress()}; a remote node dials this address through {@link #openChannel}.
 *
 * <p>Handshake (N1): {@code openChannel} dials, writes a {@link Handshake} frame
 * (client + target node addresses), and blocks until it reads back an {@link Acknowledgement}.
 * The server handler reads the handshake, resolves the target node from its registry, writes
 * the ACK <em>first</em>, and only then runs {@code target.acceptConnection(side)} — which
 * installs the peer's receiver — non-blockingly. A frame the dialer sends before that install
 * lands is buffered by the channel and flushed in order when the receiver is set, so
 * per-channel delivery order still holds; and {@code openChannel} no longer waits on the
 * peer's executor (the old join-before-ACK wedged two simultaneously dialing nodes).
 *
 * <p>Fault injection (N3, PassThru parity): {@link #interrupt(NodeAddress)} seals a logical
 * node: its outbound sides drop {@code send()} at the door, and its inbound sides keep consuming
 * frames from the socket but discard the deserialized payload — the byte stream never
 * desynchronizes (reader discipline N3). {@link #restore(NodeAddress)} ends the sealing and
 * traffic resumes in order. Neither knob touches the wire framing itself.
 *
 * <p>Lifecycle: a dead socket marks the channel dead (later sends are dropped and logged, reads
 * end); re-establishment is the node's own {@code connectWithTopology}/{@code connectTo} paths
 * (auto-reconnect policy is a recorded follow-up, {@code NETWORKING.md} 6.1).
 * {@link #close()} is idempotent and tears down the server socket plus every channel; all
 * threads are daemons so a JVM can always exit.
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

    private final ServerSocket serverSocket;
    /** The bound host:port — this middleware's (its node's) wire address. */
    private final NodeAddress ownAddress;
    private final Thread acceptorThread;
    /** Registry keyed by node address, same contract as {@link PassThruMiddleware#addNode}. */
    private final Map<NodeAddress, RaftNode> addressRaftNodeMap = new HashMap<>();
    /** Every connection this middleware participates in, on either side. */
    private final Set<Connection> connections = ConcurrentHashMap.newKeySet();
    /** Logical nodes currently sealed (partitioned). Checked on every send/deliver of every side. */
    private final Set<NodeAddress> interruptedNodes = ConcurrentHashMap.newKeySet();
    private volatile boolean closed = false;

    /**
     * Pay the codec's one-time protocol-buffers class-initialization cost HERE, on the setup
     * thread, before the first wire frame can be encoded (incident 2026-11-29): class
     * loading + descriptor-pool bootstrap takes a few hundred ms, and if the first
     * KeyData-bearing encode paid it on the node executor thread mid-send-pass, replication
     * stalls long enough for a healthy peer to elect a new leader — failing the in-flight
     * client write. Static init precedes every {@code serialize}, so no hot path ever
     * inherits the cost. See {@link com.github.jocull.raftcache.lib.raft.messages.WireCodec#warmUp()}.
     */
    static {
        com.github.jocull.raftcache.lib.raft.messages.WireCodec.warmUp();
    }

    /**
     * Bind an ephemeral port on {@code 127.0.0.1}. The bound address is the wire address this
     * middleware's node is reachable at; other nodes dial it with {@link #openChannel}.
     */
    public SocketChannelMiddleware() {
        this("127.0.0.1");
    }

    /**
     * Bind an ephemeral port on {@code host}.
     *
     * @throws IllegalStateException if the socket cannot be bound
     */
    public SocketChannelMiddleware(String host) {
        Objects.requireNonNull(host, "host");
        final ServerSocket bound;
        try {
            bound = new ServerSocket();
            bound.setReuseAddress(true);
            bound.bind(new InetSocketAddress(host, 0));
        } catch (IOException e) {
            throw new IllegalStateException("Could not bind server socket on " + host, e);
        }
        this.serverSocket = bound;
        this.ownAddress = new NodeAddress(host + ":" + bound.getLocalPort());

        final Thread acceptor = new Thread(this::acceptLoop,
                "socket-mw-acceptor-" + THREAD_COUNTER.getAndIncrement());
        acceptor.setDaemon(true);
        acceptor.start();
        this.acceptorThread = acceptor;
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
        Objects.requireNonNull(host, "host");
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("port must be in 1..65535, got " + port);
        }
        final ServerSocket bound;
        try {
            bound = new ServerSocket();
            bound.setReuseAddress(true);
            bound.bind(new InetSocketAddress(host, port));
        } catch (IOException e) {
            throw new IllegalStateException("Could not bind server socket on " + host + ":" + port, e);
        }
        this.serverSocket = bound;
        this.ownAddress = new NodeAddress(host + ":" + port);

        final Thread acceptor = new Thread(this::acceptLoop,
                "socket-mw-acceptor-" + THREAD_COUNTER.getAndIncrement());
        acceptor.setDaemon(true);
        acceptor.start();
        this.acceptorThread = acceptor;
    }

    /**
     * @return this middleware's bound wire address (the address remote nodes should dial).
     */
    public NodeAddress getAddress() {
        return ownAddress;
    }

    public SocketChannelMiddleware addNode(RaftNode raftNode) {
        Objects.requireNonNull(raftNode, "raftNode must not be null");
        synchronized (addressRaftNodeMap) {
            addressRaftNodeMap.compute(raftNode.getNodeAddress(), (k, v) -> {
                if (v != null) {
                    throw new IllegalArgumentException("Node " + v.getId() + " already registered!");
                }
                return raftNode;
            });
        }
        return this;
    }

    public boolean removeNode(RaftNode raftNode) {
        synchronized (addressRaftNodeMap) {
            return addressRaftNodeMap.remove(raftNode.getNodeAddress()) != null;
        }
    }

    public Map<NodeAddress, RaftNode> getRegisteredNodes() {
        synchronized (addressRaftNodeMap) {
            return Map.copyOf(addressRaftNodeMap);
        }
    }

    // ---------------------------------------------------------------------------
    // Fault injection — PassThru parity over sockets (NETWORKING.md 2.2/3, invariant N3)
    // ---------------------------------------------------------------------------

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

    // ---------------------------------------------------------------------------
    // ChannelMiddleware
    // ---------------------------------------------------------------------------

    @Override
    public ChannelSide openChannel(RaftNode source, NodeAddress targetAddress) {
        Objects.requireNonNull(source, "source must not be null");
        final NodeAddress clientAddress = Objects.requireNonNull(source.getNodeAddress(),
                "source.getNodeAddress() must not be null");
        return openChannel(clientAddress, targetAddress);
    }

    /**
     * Open a client-side channel to {@code targetAddress} presenting {@code clientAddress} as
     * the client identity — for callers that are not a registered {@link RaftNode} (e.g. the
     * remote cache client). Identical dial sequence to {@link #openChannel(RaftNode,
     * NodeAddress)}: handshake, ACK, reader started. When this returns the peer has
     * acknowledged the handshake and will install its receiver; frames sent in the gap are
     * buffered and delivered in order.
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

        final Socket socket;
        try {
            socket = new Socket(host, port);
            socket.setTcpNoDelay(true);
        } catch (IOException e) {
            throw new IllegalStateException("Could not connect to " + targetAddress, e);
        }

        final Connection connection = new Connection(socket, clientAddress, targetAddress);
        connections.add(connection);
        try {
            connection.sendLocked(new Handshake(clientAddress, targetAddress));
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
        connection.startReader();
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

    // ---------------------------------------------------------------------------
    // Acceptor
    // ---------------------------------------------------------------------------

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
     * Handoff sequence for one incoming connection: read the handshake, resolve the target
     * node from the registry, write the ACK, then run {@code acceptConnection} (receiver
     * install) non-blockingly — and then this thread becomes the connection's reader loop.
     */
    private void handleIncoming(Socket socket) {
        try {
            socket.setTcpNoDelay(true);
        } catch (IOException e) {
            LOGGER.debug("Could not set TCP_NODELAY: {}", e.toString());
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
            final RaftNode target;
            synchronized (addressRaftNodeMap) {
                target = addressRaftNodeMap.get(handshake.getTarget());
            }
            if (target == null) {
                LOGGER.debug("Handshake from {} addressed to unknown node {} — closing connection",
                        handshake.getClient().getAddress(), handshake.getTarget().getAddress());
                socket.close();
                return;
            }
            connection = new Connection(socket, target.getNodeAddress(), handshake.getClient());
            connections.add(connection);
            final SocketChannelSide side = new SocketChannelSide(connection);
            LOGGER.debug("Accepted connection: client {} -> node {}",
                    handshake.getClient().getAddress(), target.getId());
            // N1: write the ACK FIRST, so the dialing peer's openChannel unblocks the moment the
            // handshake round-trips — without waiting on this node's executor. The dialer may send
            // its Introduction before our receiver is installed; Connection.deliver buffers such
            // frames and flushes them in order when acceptConnection installs the receiver, so
            // per-channel delivery order (N1) still holds. (Joining acceptConnection before the ACK
            // is what wedged both nodes' executors when two nodes dialed each other simultaneously.)
            connection.sendLocked(new Acknowledgement());
            // Accept non-blockingly: a failed accept would strand a channel nobody reads (its
            // reader loop would buffer forever), so close it — the peer sees the link die.
            target.acceptConnection(side).whenComplete((ignored, error) -> {
                if (error != null) {
                    LOGGER.debug("acceptConnection failed for client {} -> node {}; closing channel",
                            handshake.getClient().getAddress(), target.getId(), error);
                    side.close();
                }
            });
        } catch (EOFException e) {
            LOGGER.debug("Client closed the connection during the handshake");
        } catch (Exception e) {
            LOGGER.debug("Handshake handling failed", e);
        }
        if (connection != null) {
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

    // ---------------------------------------------------------------------------
    // Connection + side
    // ---------------------------------------------------------------------------

    /**
     * One socket endpoint: the streams, the (single) reader, the send lock, and the
     * receiver-buffering state shared with the {@link SocketChannelSide} this middleware
     * exposes for it.
     *
     * <p>Threading: exactly one reader (this thread or the handler thread); sends serialized
     * under {@link #sendLock}; receiver state under {@link #receiverLock}. Delivery is strictly
     * FIFO per channel — stronger than PassThru's reordered hops, and order-tolerant above
     * (Raft's term/index guards already handle late arrivals).
     */
    private final class Connection {
        private final Socket socket;
        private final DataInputStream in;
        private final DataOutputStream out;
        private final Object sendLock = new Object();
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
         * Deliver to the receiver, buffered until {@code setReceiver} (belt-and-braces: the
         * handshake order already makes an uninstalled receiver impossible, the buffer keeps
         * the side self-containedly safe). Sealed nodes drop the message — the frame has
         * already been consumed, so the stream stays framed (N3).
         */
        private void deliver(Object message) {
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
                deliver(message);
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
            synchronized (sendLock) {
                if (dead) {
                    return;
                }
                try {
                    writeFrame(out, message);
                } catch (IOException e) {
                    LOGGER.debug("Send to {} failed — channel is dead", remoteAddress, e);
                    dead = true;
                }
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

    // ---------------------------------------------------------------------------
    // Frame codec — 4-byte BE length + one WireMessage envelope per frame (NETWORKING.md 2.1).
    // The byte mapping (POJO <-> Protocol Buffers) lives in lib.raft.messages.WireCodec;
    // this layer only frames the envelope bytes (length prefix, caps, order). Task 1, Step B.
    // ---------------------------------------------------------------------------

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
