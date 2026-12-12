package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheStatus;
import com.github.jocull.raftcache.lib.raft.messages.CacheWriteResponse;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.TermIndex;
import com.github.jocull.raftcache.lib.raft.messages.WireCodec;
import com.github.jocull.raftcache.lib.raft.middleware.Acknowledgement;
import com.github.jocull.raftcache.lib.raft.middleware.Handshake;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.google.protobuf.InvalidProtocolBufferException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

/**
 * A raw-socket fake cluster node for client-side regression tests: it speaks the production
 * wire framing (4-byte big-endian length + one {@code WireMessage} envelope per frame, the
 * same codec the real transport uses — {@link WireCodec}) but carries no RaftNode, no state
 * machine and no cluster. It answers the client's diagnostic and cache verbs from a
 * leader-shaped view and an in-memory key store.
 *
 * <p>Why raw sockets instead of a real {@code SocketChannelMiddleware}: the scenarios under
 * test are the node's TRANSPORT lifecycle — the node dies (every connection is severed, the
 * port goes dark) and restarts at the SAME address (the docker-compose repro: same container
 * name, same published port, new process). A raw acceptor can stop and re-bind the same
 * fixed address freely; a real node would need a whole RaftNode and re-election to answer
 * the same verbs, which is the cluster tests' job, not the client's.
 *
 * <p>Protocol (mirrors the production handshake/verb order exactly): the dialer connects,
 * sends one {@link Handshake} frame, and blocks on the {@link Acknowledgement} reply; the
 * fake node then serves frames one at a time — {@link StateRequest} → {@link StateResponse}
 * (LEADER, this address), {@link CacheReadRequest} → {@link CacheReadResponse} (the in-memory
 * store), {@link CachePutRequest} → store + {@link CacheWriteResponse} ({@code OK}).
 */
class FakeNodeServer implements AutoCloseable {
    private static final int TERM = 1;
    private static final long INDEX = 1L;
    private static final String NODE_ID = "fake-node";
    /** Generous frame cap: the client's cache payloads are small; this only guards the reader. */
    private static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;
    private static final Logger LOGGER = LoggerFactory.getLogger(FakeNodeServer.class);

    private final NodeAddress address;
    private final String host;
    private final int port;
    /** The fake node's in-memory cache — retained across a death/restart (a restarted node is
     *  the cluster's resynced member, not an amnesiac one). */
    private final Map<String, KeyDataInput> store = new ConcurrentHashMap<>();
    private final Set<Socket> connections = new CopyOnWriteArraySet<>();
    private volatile ServerSocket serverSocket;
    private volatile boolean closed = false;

    FakeNodeServer(NodeAddress address) {
        final String raw = address.getAddress();
        final int sep = raw.lastIndexOf(':');
        if (sep <= 0 || sep == raw.length() - 1) {
            throw new IllegalArgumentException("Expected host:port, got " + raw);
        }
        try {
            this.port = Integer.parseInt(raw.substring(sep + 1));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected host:port, got " + raw, e);
        }
        this.address = address;
        this.host = raw.substring(0, sep);
    }

    /**
     * A free port on {@code 127.0.0.1} for a test that will bind it immediately after
     * (the standard probe-then-bind pattern; the window is loopback-local and tiny).
     */
    static NodeAddress availableLocalhostAddress() {
        try (ServerSocket probe = new ServerSocket()) {
            probe.setReuseAddress(true);
            probe.bind(new InetSocketAddress("127.0.0.1", 0));
            return new NodeAddress("127.0.0.1:" + probe.getLocalPort());
        } catch (IOException e) {
            throw new IllegalStateException("Could not allocate a test port", e);
        }
    }

    /** Start serving at the fixed address. */
    void start() {
        checkNotClosed();
        bindAndAccept();
    }

    /**
     * The node dies: every live connection is severed (the peer's channel reader sees EOF
     * and dead-marks its side) and the port stops accepting — a process kill, not a partition.
     *
     * <p>The sever is a hard reset, not a graceful close: each connection is armed with
     * {@code SO_LINGER(0)} before close, so close() sends an RST and BOTH halves drop
     * straight to CLOSED. A graceful close would leave our half in FIN_WAIT_2 until the
     * peer's userland closes its side — and the client under test may keep its dead side
     * cached indefinitely — pinning the local port in a live (non-TIME_WAIT) state that
     * even {@code SO_REUSEADDR} does not bind over. The very next {@link #restart()} then
     * fails with {@code EADDRINUSE} (the 2026-12-10 t13 flake). A SIGKILL'd process resets
     * exactly this way, so the reset is the faithful emulation of the docker kill this
     * class stands in for.
     */
    void kill() {
        LOGGER.debug("Fake node: killing (severing {} connection(s))", connections.size());
        final ServerSocket bound = serverSocket;
        serverSocket = null;
        if (bound != null) {
            try {
                bound.close();
            } catch (IOException e) {
                LOGGER.debug("Fake node: closing the server socket failed ({}); the kill stands", e.toString());
            }
        }
        for (final Socket connection : connections) {
            try {
                connection.setSoLinger(true, 0); // RST on close — both halves CLOSED, the port freed at once
            } catch (IOException e) {
                LOGGER.debug("Fake node: arming the hard reset on {} failed ({}); falling back to a soft close",
                        connection.getRemoteSocketAddress(), e.toString());
            }
            try {
                connection.close();
            } catch (IOException e) {
                LOGGER.debug("Fake node: closing connection {} failed ({}); the kill stands",
                        connection.getRemoteSocketAddress(), e.toString());
            }
            connections.remove(connection);
        }
    }

    /**
     * The node restarts at the SAME address (docker restart semantics): accepts again.
     * The key store is retained — the restarted node is the cluster's resynced member.
     */
    void restart() {
        checkNotClosed();
        bindAndAccept();
        LOGGER.debug("Fake node: restarted on {}", address);
    }

    @Override
    public void close() {
        closed = true;
        kill();
    }

    private void checkNotClosed() {
        if (closed) {
            throw new IllegalStateException("This fake node is closed");
        }
    }

    // ---------------------------------------------------------------------------
    // Acceptor + responders
    // ---------------------------------------------------------------------------

    private void bindAndAccept() {
        final ServerSocket bound;
        try {
            bound = new ServerSocket();
            bound.setReuseAddress(true); // a restarted node re-binds a port whose connections are in TIME_WAIT
            bound.bind(new InetSocketAddress(host, port));
        } catch (IOException e) {
            throw new IllegalStateException("Fake node could not bind " + address, e);
        }
        serverSocket = bound;
        final Thread acceptor = new Thread(this::acceptLoop, "fake-node-acceptor");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    private void acceptLoop() {
        final ServerSocket bound = serverSocket;
        while (true) {
            final Socket socket;
            try {
                socket = bound.accept();
            } catch (SocketException e) {
                return; // kill() closed the server socket — the acceptor dies with the node
            } catch (IOException e) {
                throw new UncheckedIOException("Fake node accept failed", e);
            }
            try {
                socket.setTcpNoDelay(true);
            } catch (IOException e) {
                throw new UncheckedIOException("Fake node could not configure " + socket.getRemoteSocketAddress(), e);
            }
            connections.add(socket);
            LOGGER.debug("Fake node: accepted {}", socket.getRemoteSocketAddress());
            final Thread responder = new Thread(() -> serve(socket), "fake-node-responder");
            responder.setDaemon(true);
            responder.start();
        }
    }

    /**
     * One connection: handshake (expect one {@link Handshake}, reply with one
     * {@link Acknowledgement}), then the verb loop until the peer hangs up or the node dies.
     */
    private void serve(Socket socket) {
        try (socket;
             DataInputStream in = new DataInputStream(socket.getInputStream());
             DataOutputStream out = new DataOutputStream(socket.getOutputStream())) {
            final Object first = readFrame(in);
            if (!(first instanceof Handshake)) {
                throw new IOException("First frame from " + socket.getRemoteSocketAddress()
                        + " must be a Handshake, got " + first);
            }
            LOGGER.debug("Fake node: handshake from {} -> ACK sent", socket.getRemoteSocketAddress());
            writeFrame(out, new Acknowledgement());
            while (true) {
                final Object request = readFrame(in);
                LOGGER.debug("Fake node: verb {} from {}", request.getClass().getSimpleName(),
                        socket.getRemoteSocketAddress());
                if (request instanceof StateRequest state) {
                    writeFrame(out, new StateResponse(state, NODE_ID, address, NodeStates.LEADER, TERM,
                            new TermIndex(TERM, INDEX), new TermIndex(TERM, INDEX), List.of(address)));
                } else if (request instanceof CacheReadRequest read) {
                    final KeyDataInput stored = store.get(read.getKey());
                    if (stored == null) {
                        writeFrame(out, new CacheReadResponse(read, false, null));
                    } else {
                        writeFrame(out, new CacheReadResponse(read, true,
                                new KeyDataOutput(stored.getKey(), stored.getData(), 1L)));
                    }
                } else if (request instanceof CachePutRequest put) {
                    store.put(put.getPayload().getKey(), put.getPayload());
                    writeFrame(out, new CacheWriteResponse(put, CacheStatus.OK, null));
                } else {
                    throw new IOException("Fake node cannot answer "
                            + (request == null ? "null" : request.getClass().getSimpleName()));
                }
            }
        } catch (EOFException | SocketException e) {
            // Normal exits: the peer hung up, or the node died mid-frame (kill()).
        } catch (IOException e) {
            throw new UncheckedIOException("Fake node serving failed on " + socket.getRemoteSocketAddress(), e);
        }
    }

    // ---------------------------------------------------------------------------
    // Frame IO — identical shape to the production transport (NETWORKING.md 2.1):
    // 4-byte BE length + one WireMessage envelope, codec from lib.raft.messages.WireCodec
    // ---------------------------------------------------------------------------

    private static Object readFrame(DataInputStream in) throws IOException {
        final int length = in.readInt();
        if (length < 0 || length > MAX_FRAME_BYTES) {
            throw new IOException("Wire frame length out of bounds: " + length);
        }
        final byte[] bytes = new byte[length];
        in.readFully(bytes);
        try {
            return WireCodec.deserialize(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IOException("Wire frame is not a well-formed WireMessage: " + e.getMessage(), e);
        }
    }

    private static void writeFrame(DataOutputStream out, Object message) throws IOException {
        final byte[] bytes = WireCodec.serialize(message);
        out.writeInt(bytes.length);
        out.write(bytes);
        out.flush();
    }
}
