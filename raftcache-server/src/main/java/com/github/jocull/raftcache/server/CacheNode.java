package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.cache.Applied;
import com.github.jocull.raftcache.cache.CacheMutation;
import com.github.jocull.raftcache.cache.CacheCodec;
import com.github.jocull.raftcache.cache.CacheCommand;
import com.github.jocull.raftcache.cache.CacheResult;
import com.github.jocull.raftcache.cache.CacheStateMachine;
import com.github.jocull.raftcache.cache.CacheValue;
import com.github.jocull.raftcache.cache.LeaderClock;
import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.core.NotLeaderException;
import com.github.jocull.raftcache.core.Proposal;
import com.github.jocull.raftcache.core.ProposalDroppedException;
import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.core.RaftNode;
import com.github.jocull.raftcache.core.ReadState;
import com.github.jocull.raftcache.core.Ready;
import com.github.jocull.raftcache.core.Role;
import com.github.jocull.raftcache.transport.CacheBackend;
import com.github.jocull.raftcache.transport.CacheGrpcService;
import com.github.jocull.raftcache.transport.CacheUnavailableException;
import com.github.jocull.raftcache.transport.CacheUnavailableException.Code;
import com.github.jocull.raftcache.transport.GrpcPeerTransport;
import com.github.jocull.raftcache.transport.TlsConfig;
import io.grpc.Server;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * One cache node: a {@link RaftNode} and its {@link CacheStateMachine}, driven on a single
 * thread, reachable by peers through a {@link GrpcPeerTransport} and by clients through the
 * gRPC client API.
 *
 * <p>Everything that touches Raft or the cache runs on the node's own thread, the way the
 * simulator drives it: peer messages, client requests and the clock are all handed to that
 * thread, so the core stays single-threaded and deterministic in its inputs. The rules are the
 * simulator's too: leaders stamp commands with {@link LeaderClock}, propose an idle tick so TTLs
 * expire, and compact the log no further than {@link RaftNode#compactionFloor()} allows.
 *
 * <p>If the Raft core throws, the node stops (fail-stop): its assertions catch bugs, and a
 * node that has broken one must not keep voting or serving.
 */
public final class CacheNode implements CacheBackend, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(CacheNode.class);
    /** Seeds each node's election-timeout randomness; nodes must not share a sequence. */
    private static final SecureRandom SEEDS = new SecureRandom();

    /**
     * @param voters         the founding voters; every founding member must be given the same set
     * @param tickMs         one Raft tick; RaftConfig counts election and heartbeat timeouts in ticks
     * @param clockTickMs    how often an idle leader advances replicated time (TTL precision)
     * @param compactEvery   compact the log after this many applied entries
     * @param retainLimit    compact past the floor anyway once this many entries would be kept
     * @param peerTls        mutual TLS between peers; null for plaintext (tests only)
     * @param clientTls      TLS for clients; null for plaintext (tests only)
     * @param peerPort       0 picks a free port
     * @param clientPort     0 picks a free port
     * @param maxRequestMs   longest a client request may wait, whatever its deadline
     * @param cacheMutations deliberate cache bugs, for testing the tests only (like RaftConfig's
     *                       mutations); empty in real use
     */
    public record Config(String nodeId, String clusterId, List<String> voters, RaftConfig raft, long tickMs,
                         long clockTickMs, long compactEvery, long retainLimit, TlsConfig peerTls,
                         TlsConfig clientTls, String bindHost, int peerPort, int clientPort, long maxRequestMs,
                         Set<CacheMutation> cacheMutations) {
        public Config(String nodeId, String clusterId, List<String> voters, RaftConfig raft, long tickMs,
                      long clockTickMs, long compactEvery, long retainLimit, TlsConfig peerTls,
                      TlsConfig clientTls, String bindHost, int peerPort, int clientPort, long maxRequestMs) {
            this(nodeId, clusterId, voters, raft, tickMs, clockTickMs, compactEvery, retainLimit, peerTls, clientTls,
                    bindHost, peerPort, clientPort, maxRequestMs, EnumSet.noneOf(CacheMutation.class));
        }

        public Config {
            cacheMutations = cacheMutations.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(CacheMutation.class))
                    : Collections.unmodifiableSet(EnumSet.copyOf(cacheMutations));
            Objects.requireNonNull(nodeId);
            Objects.requireNonNull(clusterId);
            voters = List.copyOf(voters);
            Objects.requireNonNull(raft);
            Objects.requireNonNull(bindHost);
            if (tickMs < 1 || compactEvery < 1 || retainLimit < 0 || maxRequestMs < 1) {
                throw new IllegalArgumentException("bad node timing or compaction settings");
            }
        }

        /** A local node with production Raft settings, 10 ms ticks and ephemeral ports. */
        public static Config local(String nodeId, String clusterId, List<String> voters, TlsConfig peerTls,
                                   TlsConfig clientTls) {
            return new Config(nodeId, clusterId, voters, RaftConfig.defaults(), 10, 1_000, 10_000, 50_000,
                    peerTls, clientTls, "127.0.0.1", 0, 0, 10_000);
        }

        public Config withRaft(RaftConfig newRaft) {
            return new Config(nodeId, clusterId, voters, newRaft, tickMs, clockTickMs, compactEvery, retainLimit,
                    peerTls, clientTls, bindHost, peerPort, clientPort, maxRequestMs, cacheMutations);
        }

        public Config withCompaction(long newCompactEvery, long newRetainLimit) {
            return new Config(nodeId, clusterId, voters, raft, tickMs, clockTickMs, newCompactEvery, newRetainLimit,
                    peerTls, clientTls, bindHost, peerPort, clientPort, maxRequestMs, cacheMutations);
        }

        public Config withPorts(int newPeerPort, int newClientPort) {
            return new Config(nodeId, clusterId, voters, raft, tickMs, clockTickMs, compactEvery, retainLimit,
                    peerTls, clientTls, bindHost, newPeerPort, newClientPort, maxRequestMs, cacheMutations);
        }

        public Config withCacheMutations(Set<CacheMutation> newMutations) {
            return new Config(nodeId, clusterId, voters, raft, tickMs, clockTickMs, compactEvery, retainLimit,
                    peerTls, clientTls, bindHost, peerPort, clientPort, maxRequestMs, newMutations);
        }

        /** Peers' frames carry at most raft.maxPayloadBytes() of payload, plus framing. */
        public int maxFrameBytes() {
            return raft.maxPayloadBytes() + RaftConfig.MESSAGE_OVERHEAD_BYTES;
        }
    }

    /** What the node looks like right now; safe to read from any thread. */
    public record Status(String nodeId, Role role, long term, String leaderId, long commitIndex, long appliedIndex,
                         long lastIndex, long snapshotIndex, String membership, boolean stopped) {
    }

    private final Config config;
    private final ScheduledExecutorService loop;
    private final Map<String, String> clientAddresses = new ConcurrentHashMap<>();
    private final GrpcPeerTransport transport;
    private final Server clientServer;

    // Owned by the loop thread
    private final RaftNode raft;
    private final CacheStateMachine sm;
    private final LeaderClock leaderClock;
    private final TreeMap<Long, PendingWrite> pendingWrites = new TreeMap<>();
    private final HashMap<Long, PendingRead> pendingReads = new HashMap<>();
    private long nextReadId;
    private Role lastRole = Role.FOLLOWER;
    private boolean stopped;

    private volatile Status status;

    private record PendingWrite(long term, CompletableFuture<CacheResult> future) {
    }

    private record PendingRead(String key, CompletableFuture<Optional<CacheValue>> future) {
    }

    private CacheNode(Config config) throws IOException {
        this.config = config;
        this.sm = new CacheStateMachine(config.cacheMutations());
        this.leaderClock = new LeaderClock(config.cacheMutations());
        this.loop = Executors.newSingleThreadScheduledExecutor(r -> {
            final Thread t = new Thread(r, "raftcache-node-" + config.nodeId());
            t.setDaemon(true);
            return t;
        });
        this.raft = RaftNode.bootstrap(config.nodeId(), config.voters(), config.raft(),
                new Random(SEEDS.nextLong()));
        updateStatus();
        this.transport = new GrpcPeerTransport(new GrpcPeerTransport.Config(config.nodeId(), config.clusterId(),
                config.bindHost(), config.peerPort(), config.peerTls(), config.maxFrameBytes(), 50, 2_000, 10_000),
                this::onPeerMessage);
        try {
            this.clientServer = CacheGrpcService.start(this, config.bindHost(), config.clientPort(), config.clientTls(),
                    false, config.maxFrameBytes(), config.maxRequestMs());
        } catch (IOException e) {
            transport.close();
            throw e;
        }
    }

    /** Starts a founding member of a cluster. Tell it where its peers are with {@link #setMember}. */
    public static CacheNode start(Config config) throws IOException {
        final CacheNode node = new CacheNode(config);
        node.loop.scheduleAtFixedRate(node::onTick, config.tickMs(), config.tickMs(), TimeUnit.MILLISECONDS);
        log.info("{} started: peers on {}, clients on {}", config.nodeId(), node.peerPort(), node.clientPort());
        return node;
    }

    public String id() {
        return config.nodeId();
    }

    public int peerPort() {
        return transport.port();
    }

    public int clientPort() {
        return clientServer.getPort();
    }

    public Status status() {
        return status;
    }

    public GrpcPeerTransport.Stats transportStats() {
        return transport.stats();
    }

    /** Where to reach member {@code nodeId}: its peer address, and its client address for redirects. */
    public void setMember(String nodeId, String peerAddress, String clientAddress) {
        transport.setPeerAddress(nodeId, peerAddress);
        clientAddresses.put(nodeId, clientAddress);
    }

    /** Asks this node, if it leads, to hand leadership to {@code target}. */
    public void transferLeadership(String target) {
        execute(() -> {
            if (raft.role() == Role.LEADER) {
                raft.transferLeadership(target);
                drain();
            }
        });
    }

    // region CacheBackend

    @Override
    public CompletableFuture<Optional<CacheValue>> read(String key) {
        final CompletableFuture<Optional<CacheValue>> future = new CompletableFuture<>();
        execute(future, () -> {
            if (raft.role() != Role.LEADER) {
                future.completeExceptionally(notLeader());
                return;
            }
            final long id = ++nextReadId;
            try {
                raft.requestRead(id);
            } catch (ProposalDroppedException e) {
                future.completeExceptionally(new CacheUnavailableException(Code.OVERLOADED, e.getMessage()));
                return;
            } catch (NotLeaderException e) {
                future.completeExceptionally(notLeader());
                return;
            }
            pendingReads.put(id, new PendingRead(key, future));
            drain();
        });
        return future;
    }

    @Override
    public CompletableFuture<CacheResult> write(CacheCommand command) {
        final CompletableFuture<CacheResult> future = new CompletableFuture<>();
        execute(future, () -> {
            if (raft.role() != Role.LEADER) {
                future.completeExceptionally(notLeader());
                return;
            }
            final Proposal p;
            try {
                p = propose(command);
            } catch (NotLeaderException e) {
                future.completeExceptionally(notLeader());
                return;
            } catch (ProposalDroppedException e) {
                future.completeExceptionally(new CacheUnavailableException(Code.OVERLOADED, e.getMessage()));
                return;
            } catch (IllegalArgumentException e) {
                future.completeExceptionally(new CacheUnavailableException(Code.INVALID_REQUEST, e.getMessage()));
                return;
            }
            pendingWrites.put(p.index(), new PendingWrite(p.term(), future));
            drain();
        });
        return future;
    }

    private Proposal propose(CacheCommand command) {
        final long stamp = leaderClock.stamp(raft.term(), monotonicMs(), System.currentTimeMillis(), sm.clockMs());
        return raft.propose(CacheCodec.encode(stamp, command));
    }

    private CacheUnavailableException notLeader() {
        final String leader = raft.leaderId();
        if (leader == null || leader.equals(config.nodeId())) {
            return new CacheUnavailableException(Code.NO_LEADER, config.nodeId() + " knows no leader right now");
        }
        return new CacheUnavailableException(Code.NOT_LEADER, config.nodeId() + " is not the leader", leader,
                clientAddresses.get(leader));
    }

    // endregion

    // region The node's thread

    private void onPeerMessage(Message m) {
        execute(() -> {
            raft.step(m);
            drain();
        });
    }

    private void onTick() {
        if (stopped) {
            return;
        }
        guarded(() -> {
            raft.tick();
            if (raft.role() == Role.LEADER
                    && leaderClock.shouldTick(monotonicMs(), config.clockTickMs(), raft.commitIndex() >= raft.lastIndex())) {
                try {
                    propose(new CacheCommand.Tick());
                } catch (NotLeaderException | ProposalDroppedException ignored) {
                    // try again next tick
                }
            }
            drain();
        });
    }

    /** Handles everything Raft produced, in the order {@link Ready} prescribes. */
    private void drain() {
        while (raft.hasReady()) {
            final Ready r = raft.ready();
            if (r.snapshotToRestore() != null) {
                sm.restore(r.snapshotToRestore().data());
                final long covered = r.snapshotToRestore().index();
                // Writes this node proposed that the snapshot covers: whether they applied can't be told here.
                final var lost = pendingWrites.headMap(covered, true);
                lost.values().forEach(pw -> pw.future().completeExceptionally(new CacheUnavailableException(
                        Code.OUTCOME_UNKNOWN, "a snapshot replaced this node's log before the write's outcome was seen")));
                lost.clear();
                log.info("{} installed a snapshot through index {} ({} bytes)", config.nodeId(), covered,
                        r.snapshotToRestore().size());
            }
            for (Entry e : r.committedEntries()) {
                apply(e);
            }
            for (ReadState rs : r.readStates()) {
                final PendingRead pr = pendingReads.remove(rs.requestId());
                if (pr != null) {
                    pr.future().complete(sm.get(pr.key()));
                }
            }
            for (Message m : r.messages()) {
                transport.send(m);
            }
            if (r.softState() != null && r.softState().role() != lastRole) {
                log.info("{} is now {} in term {}", config.nodeId(), r.softState().role(), raft.term());
                if (lastRole == Role.LEADER) {
                    // Raft dropped its unconfirmed reads when it stepped down; so do we.
                    final CacheUnavailableException e = notLeader();
                    pendingReads.values().forEach(pr -> pr.future().completeExceptionally(e));
                    pendingReads.clear();
                }
                lastRole = r.softState().role();
            }
        }
        maybeCompact();
        updateStatus();
    }

    private void apply(Entry e) {
        Applied applied = null;
        if (e.payload() instanceof Entry.Command c) {
            applied = sm.apply(e.index(), c.data());
        }
        final PendingWrite pw = pendingWrites.remove(e.index());
        if (pw != null) {
            if (pw.term() == e.term() && applied != null) {
                pw.future().complete(applied.result());
            } else {
                // Another entry won this index: ours was discarded and can never apply.
                pw.future().completeExceptionally(new CacheUnavailableException(Code.NO_LEADER,
                        "leadership changed before the write committed; it did not apply"));
            }
        }
    }

    private void maybeCompact() {
        final long applied = raft.commitIndex();
        final long floor = raft.compactionFloor();
        if (applied - raft.snapshotIndex() >= config.compactEvery()
                && (applied <= floor || applied - floor > config.retainLimit())) {
            raft.compact(applied, sm.snapshot());
        }
    }

    private void updateStatus() {
        status = new Status(config.nodeId(), raft.role(), raft.term(), raft.leaderId(), raft.commitIndex(),
                raft.commitIndex(), raft.lastIndex(), raft.snapshotIndex(), raft.membership().toString(), stopped);
    }

    private void execute(Runnable task) {
        try {
            loop.execute(() -> {
                if (!stopped) {
                    guarded(task);
                }
            });
        } catch (RejectedExecutionException ignored) {
            // shut down
        }
    }

    private void execute(CompletableFuture<?> future, Runnable task) {
        try {
            loop.execute(() -> {
                if (stopped) {
                    future.completeExceptionally(shuttingDown());
                } else {
                    guarded(task);
                }
            });
        } catch (RejectedExecutionException e) {
            future.completeExceptionally(shuttingDown());
        }
    }

    /** Runs {@code task}; if the core throws, the node stops (fail-stop). */
    private void guarded(Runnable task) {
        try {
            task.run();
        } catch (RuntimeException e) {
            log.error("{} stopping: the Raft core or state machine failed", config.nodeId(), e);
            stopOnLoop();
            new Thread(this::close, "raftcache-stop-" + config.nodeId()).start();
        }
    }

    private static CacheUnavailableException shuttingDown() {
        return new CacheUnavailableException(Code.SHUTTING_DOWN, "the node is stopping");
    }

    private void stopOnLoop() {
        if (stopped) {
            return;
        }
        stopped = true;
        final CacheUnavailableException e = shuttingDown();
        pendingWrites.values().forEach(pw -> pw.future().completeExceptionally(e));
        pendingWrites.clear();
        pendingReads.values().forEach(pr -> pr.future().completeExceptionally(e));
        pendingReads.clear();
        updateStatus();
    }

    private static long monotonicMs() {
        return System.nanoTime() / 1_000_000;
    }

    // endregion

    /** Stops serving: fails pending requests, closes the client server, the transport and the thread. */
    @Override
    public void close() {
        try {
            loop.submit(this::stopOnLoop).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException
                 | RejectedExecutionException ignored) {
            // already stopping
        }
        clientServer.shutdownNow();
        transport.close();
        loop.shutdownNow();
        try {
            clientServer.awaitTermination(5, TimeUnit.SECONDS);
            loop.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("{} stopped", config.nodeId());
    }

    /**
     * The state machine's snapshot bytes, taken on the node's thread. Replicas that applied the
     * same log produce identical bytes, so comparing them checks for divergence.
     */
    public byte[] stateSnapshot() throws Exception {
        return loop.submit(sm::snapshot).get(5, TimeUnit.SECONDS);
    }

    /** For tests: the pending request counts, taken on the node's thread. */
    List<Integer> pendingCounts() throws Exception {
        return loop.submit(() -> new ArrayList<>(List.of(pendingWrites.size(), pendingReads.size())))
                .get(5, TimeUnit.SECONDS);
    }
}
