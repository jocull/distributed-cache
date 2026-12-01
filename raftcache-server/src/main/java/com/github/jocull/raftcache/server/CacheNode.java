package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.cache.Applied;
import com.github.jocull.raftcache.cache.CacheCodec;
import com.github.jocull.raftcache.cache.CacheCommand;
import com.github.jocull.raftcache.cache.CacheLimits;
import com.github.jocull.raftcache.cache.CacheMutation;
import com.github.jocull.raftcache.cache.CacheResult;
import com.github.jocull.raftcache.cache.CacheStateMachine;
import com.github.jocull.raftcache.cache.CacheValue;
import com.github.jocull.raftcache.cache.LeaderClock;
import com.github.jocull.raftcache.core.ConfChange;
import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.MemberInfo;
import com.github.jocull.raftcache.core.Membership;
import com.github.jocull.raftcache.core.MembershipPolicy;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.core.NotLeaderException;
import com.github.jocull.raftcache.core.Proposal;
import com.github.jocull.raftcache.core.ProposalDroppedException;
import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.core.RaftNode;
import com.github.jocull.raftcache.core.ReadState;
import com.github.jocull.raftcache.core.Ready;
import com.github.jocull.raftcache.core.Role;
import com.github.jocull.raftcache.proto.admin.v1.JoinResponse;
import com.github.jocull.raftcache.proto.admin.v1.MemberStatus;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.proto.admin.v1.RemoveRequest;
import com.github.jocull.raftcache.proto.admin.v1.RemoveResponse;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsRequest;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsResponse;
import com.github.jocull.raftcache.proto.admin.v1.SnapshotResponse;
import com.github.jocull.raftcache.proto.admin.v1.StatusResponse;
import com.github.jocull.raftcache.proto.admin.v1.TransferLeadershipResponse;
import com.github.jocull.raftcache.proto.client.v1.ClusterMember;
import com.github.jocull.raftcache.proto.client.v1.TopologyResponse;
import com.github.jocull.raftcache.transport.AdminBackend;
import com.github.jocull.raftcache.transport.AdminClient;
import com.github.jocull.raftcache.transport.CacheBackend;
import com.github.jocull.raftcache.transport.CacheGrpcService;
import com.github.jocull.raftcache.transport.CacheUnavailableException;
import com.github.jocull.raftcache.transport.CacheUnavailableException.Code;
import com.github.jocull.raftcache.transport.ConnectionCounter;
import com.github.jocull.raftcache.transport.GrpcPeerTransport;
import com.github.jocull.raftcache.transport.TlsConfig;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * One cache node: a {@link RaftNode} and its {@link CacheStateMachine}, driven on a single
 * thread, reachable by peers through a {@link GrpcPeerTransport} and by clients and admins
 * through the gRPC client port.
 *
 * <p>Everything that touches Raft or the cache runs on the node's own thread, the way the
 * simulator drives it: peer messages, client requests and the clock are all handed to that
 * thread, so the core stays single-threaded and deterministic in its inputs. The rules are the
 * simulator's too: leaders stamp commands with {@link LeaderClock}, propose an idle tick so TTLs
 * expire, compact the log no further than {@link RaftNode#compactionFloor()} allows, and make
 * the membership changes {@link MembershipPolicy} asks for (promote caught-up learners, replace
 * older incarnations).
 *
 * <p>A node starts in one of two ways. Given founding voters that include itself, it starts as
 * a member right away (tests, and the bootstrap node, whose only founding voter is itself).
 * Given none, it starts unformed: it serves its client port but belongs to no cluster until
 * {@link #bootstrap()} or a successful {@link Joiner#join join}.
 *
 * <p>Peer addresses come from the replicated address book: every configuration entry carries
 * each member's advertised addresses, and the node keeps its transport in step with it.
 *
 * <p>If the Raft core throws, the node stops (fail-stop): its assertions catch bugs, and a
 * node that has broken one must not keep voting or serving.
 */
public final class CacheNode implements CacheBackend, AdminBackend, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(CacheNode.class);
    /** Seeds each node's election-timeout randomness; nodes must not share a sequence. */
    private static final SecureRandom SEEDS = new SecureRandom();

    /**
     * @param nodeId          this incarnation's id, {@code name#incarnation} (see {@link NodeIds})
     * @param voters          the founding voters, including this node; empty for a node that will
     *                        bootstrap or join later
     * @param tickMs          one Raft tick; RaftConfig counts election and heartbeat timeouts in ticks
     * @param clockTickMs     how often an idle leader advances replicated time (TTL precision)
     * @param compactEvery    compact the log after this many applied entries
     * @param retainLimit     compact past the floor anyway once this many entries would be kept
     * @param peerTls         mutual TLS between peers; null for plaintext (tests only). Also the
     *                        certificate this node presents when it calls other nodes' admin API.
     * @param clientTls       TLS for the client port; null for plaintext (tests only). Its trusted
     *                        certificates must be the cluster CA: admin calls are authorized by it.
     * @param peerPort        0 picks a free port
     * @param clientPort      0 picks a free port
     * @param maxRequestMs    longest a client request may wait, whatever its deadline
     * @param cacheMutations  deliberate cache bugs, for testing the tests only (like RaftConfig's
     *                        mutations); empty in real use
     * @param advertisedPeer  host:port other nodes use to reach the peer port; null for bindHost:port
     * @param advertisedClient host:port clients and admins use; null for bindHost:port
     * @param initialLimits   cache limits a bootstrapping node writes to the log; null for the defaults
     * @param leaveTimeoutMs  how long a leave may take before the node stops anyway
     */
    public record Config(String nodeId, String clusterId, List<String> voters, RaftConfig raft, long tickMs,
                         long clockTickMs, long compactEvery, long retainLimit, TlsConfig peerTls,
                         TlsConfig clientTls, String bindHost, int peerPort, int clientPort, long maxRequestMs,
                         Set<CacheMutation> cacheMutations, String advertisedPeer, String advertisedClient,
                         CacheLimits initialLimits, long leaveTimeoutMs) {
        public Config(String nodeId, String clusterId, List<String> voters, RaftConfig raft, long tickMs,
                      long clockTickMs, long compactEvery, long retainLimit, TlsConfig peerTls,
                      TlsConfig clientTls, String bindHost, int peerPort, int clientPort, long maxRequestMs) {
            this(nodeId, clusterId, voters, raft, tickMs, clockTickMs, compactEvery, retainLimit, peerTls, clientTls,
                    bindHost, peerPort, clientPort, maxRequestMs, EnumSet.noneOf(CacheMutation.class), null, null, null,
                    30_000);
        }

        public Config {
            cacheMutations = cacheMutations.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(CacheMutation.class))
                    : Collections.unmodifiableSet(EnumSet.copyOf(cacheMutations));
            Objects.requireNonNull(nodeId);
            Objects.requireNonNull(clusterId);
            voters = List.copyOf(voters);
            if (!voters.isEmpty() && !voters.contains(nodeId)) {
                throw new IllegalArgumentException(nodeId + " must be one of its founding voters " + voters);
            }
            Objects.requireNonNull(raft);
            Objects.requireNonNull(bindHost);
            if (tickMs < 1 || compactEvery < 1 || retainLimit < 0 || maxRequestMs < 1 || leaveTimeoutMs < 1) {
                throw new IllegalArgumentException("bad node timing or compaction settings");
            }
        }

        /** A local node with production Raft settings, 10 ms ticks and ephemeral ports. */
        public static Config local(String nodeId, String clusterId, List<String> voters, TlsConfig peerTls,
                                   TlsConfig clientTls) {
            return new Config(nodeId, clusterId, voters, RaftConfig.defaults(), 10, 1_000, 10_000, 50_000,
                    peerTls, clientTls, "127.0.0.1", 0, 0, 10_000);
        }

        private Config with(List<String> newVoters, RaftConfig newRaft, long newCompactEvery, long newRetainLimit,
                            int newPeerPort, int newClientPort, Set<CacheMutation> newMutations, String newAdvPeer,
                            String newAdvClient, CacheLimits newLimits, long newLeaveTimeoutMs) {
            return new Config(nodeId, clusterId, newVoters, newRaft, tickMs, clockTickMs, newCompactEvery,
                    newRetainLimit, peerTls, clientTls, bindHost, newPeerPort, newClientPort, maxRequestMs,
                    newMutations, newAdvPeer, newAdvClient, newLimits, newLeaveTimeoutMs);
        }

        public Config withVoters(List<String> newVoters) {
            return with(newVoters, raft, compactEvery, retainLimit, peerPort, clientPort, cacheMutations,
                    advertisedPeer, advertisedClient, initialLimits, leaveTimeoutMs);
        }

        public Config withRaft(RaftConfig newRaft) {
            return with(voters, newRaft, compactEvery, retainLimit, peerPort, clientPort, cacheMutations,
                    advertisedPeer, advertisedClient, initialLimits, leaveTimeoutMs);
        }

        public Config withCompaction(long newCompactEvery, long newRetainLimit) {
            return with(voters, raft, newCompactEvery, newRetainLimit, peerPort, clientPort, cacheMutations,
                    advertisedPeer, advertisedClient, initialLimits, leaveTimeoutMs);
        }

        public Config withPorts(int newPeerPort, int newClientPort) {
            return with(voters, raft, compactEvery, retainLimit, newPeerPort, newClientPort, cacheMutations,
                    advertisedPeer, advertisedClient, initialLimits, leaveTimeoutMs);
        }

        public Config withCacheMutations(Set<CacheMutation> newMutations) {
            return with(voters, raft, compactEvery, retainLimit, peerPort, clientPort, newMutations,
                    advertisedPeer, advertisedClient, initialLimits, leaveTimeoutMs);
        }

        public Config withAdvertised(String newAdvPeer, String newAdvClient) {
            return with(voters, raft, compactEvery, retainLimit, peerPort, clientPort, cacheMutations,
                    newAdvPeer, newAdvClient, initialLimits, leaveTimeoutMs);
        }

        public Config withInitialLimits(CacheLimits limits) {
            return with(voters, raft, compactEvery, retainLimit, peerPort, clientPort, cacheMutations,
                    advertisedPeer, advertisedClient, limits, leaveTimeoutMs);
        }

        public Config withLeaveTimeoutMs(long ms) {
            return with(voters, raft, compactEvery, retainLimit, peerPort, clientPort, cacheMutations,
                    advertisedPeer, advertisedClient, initialLimits, ms);
        }

        /** Peers' frames carry at most raft.maxPayloadBytes() of payload, plus framing. */
        public int maxFrameBytes() {
            return raft.maxPayloadBytes() + RaftConfig.MESSAGE_OVERHEAD_BYTES;
        }
    }

    /** Where a node is in its life. */
    public enum State {
        /** Not yet a voter: unformed, or a learner catching up. */
        JOINING,
        MEMBER,
        LEAVING,
        STOPPED,
    }

    /** What the node looks like right now; safe to read from any thread. */
    public record Status(String nodeId, Role role, long term, String leaderId, long commitIndex, long appliedIndex,
                         long lastIndex, long snapshotIndex, String membership, boolean stopped, State state,
                         int voters, int learners, long cacheBytes, int cacheKeys, long snapshotsInstalled,
                         int cacheSessions) {
    }

    private final Config config;
    private final MeterRegistry metrics;
    private final Tracer tracer;
    private final Counter electionsStarted;
    private final Counter leadershipsWon;
    private final Counter evicted;
    private final Counter expired;
    private final Counter compactions;
    /** Serializes compaction snapshots off the node's thread (frozen there, written here). */
    private final ExecutorService snapshotWriter;
    private boolean compacting; // node thread only
    /** Leader only: how far each member's log is behind the commit index. */
    private final Map<String, Long> followerLag = new ConcurrentHashMap<>();
    private final Map<String, Gauge> lagGauges = new ConcurrentHashMap<>();
    private volatile Throwable failure;
    private final ScheduledExecutorService loop;
    private final Map<String, String> clientAddresses = new ConcurrentHashMap<>();
    private final GrpcPeerTransport transport;
    private final Server clientServer;
    private final ConnectionCounter clientConnections = new ConnectionCounter();
    private final String advertisedPeer;
    private final String advertisedClient;
    private final CompletableFuture<Void> stoppedFuture = new CompletableFuture<>();

    // Owned by the loop thread
    private RaftNode raft;
    private final CacheStateMachine sm;
    private final LeaderClock leaderClock;
    private final TreeMap<Long, PendingWrite> pendingWrites = new TreeMap<>();
    private final HashMap<Long, PendingRead> pendingReads = new HashMap<>();
    private final List<MemberWaiter> memberWaiters = new ArrayList<>();
    private Membership knownMembership = Membership.EMPTY;
    private CacheLimits pendingInitialLimits;
    private long nextReadId;
    private Role lastRole = Role.FOLLOWER;
    private boolean stopped;
    private long snapshotsInstalled;

    private volatile boolean leaving;
    private volatile CompletableFuture<Void> leaveFuture;
    private volatile Status status;
    private volatile Membership currentMembership = Membership.EMPTY;

    private record PendingWrite(long term, CompletableFuture<CacheResult> future) {
    }

    private record PendingRead(String key, CompletableFuture<Optional<CacheValue>> future) {
    }

    /** Completes {@code future} once the committed configuration satisfies {@code done}. */
    private record MemberWaiter(Predicate<Membership> done, Runnable complete, CompletableFuture<?> future) {
    }

    private CacheNode(Config config, MeterRegistry metrics, Tracer tracer) throws IOException {
        this.config = config;
        this.metrics = metrics;
        this.tracer = tracer;
        this.electionsStarted = Counter.builder("raftcache.raft.elections.started")
                .description("Times this node became a candidate").register(metrics);
        this.leadershipsWon = Counter.builder("raftcache.raft.leaderships.won")
                .description("Times this node became leader").register(metrics);
        this.evicted = Counter.builder("raftcache.cache.evictions").description("Entries evicted for memory")
                .register(metrics);
        this.expired = Counter.builder("raftcache.cache.expirations").description("Entries expired by TTL")
                .register(metrics);
        this.compactions = Counter.builder("raftcache.raft.compactions").description("Log compactions into a snapshot")
                .register(metrics);
        this.sm = new CacheStateMachine(config.cacheMutations());
        this.leaderClock = new LeaderClock(config.cacheMutations());
        this.loop = Executors.newSingleThreadScheduledExecutor(r -> {
            final Thread t = new Thread(r, "raftcache-node-" + config.nodeId());
            t.setDaemon(true);
            return t;
        });
        this.snapshotWriter = Executors.newSingleThreadExecutor(r -> {
            final Thread t = new Thread(r, "raftcache-snapshot-" + config.nodeId());
            t.setDaemon(true);
            return t;
        });
        this.transport = new GrpcPeerTransport(new GrpcPeerTransport.Config(config.nodeId(), config.clusterId(),
                config.bindHost(), config.peerPort(), config.peerTls(), config.maxFrameBytes(), 50, 2_000, 10_000),
                this::onPeerMessage);
        try {
            this.clientServer = CacheGrpcService.start(this, this, config.bindHost(), config.clientPort(),
                    config.clientTls(), false, config.maxFrameBytes(), config.maxRequestMs(),
                    Math.max(config.maxRequestMs(), 60_000), clientConnections);
        } catch (IOException e) {
            transport.close();
            throw e;
        }
        this.advertisedPeer = config.advertisedPeer() != null ? config.advertisedPeer()
                : config.bindHost() + ":" + transport.port();
        this.advertisedClient = config.advertisedClient() != null ? config.advertisedClient()
                : config.bindHost() + ":" + clientServer.getPort();
        if (config.voters().isEmpty()) {
            this.raft = RaftNode.join(config.nodeId(), config.raft(), nodeRandom());
        } else if (config.voters().equals(List.of(config.nodeId()))) {
            this.raft = RaftNode.bootstrap(config.nodeId(), selfOnly(), config.raft(), nodeRandom());
            this.pendingInitialLimits = config.initialLimits();
        } else {
            this.raft = RaftNode.bootstrap(config.nodeId(), config.voters(), config.raft(), nodeRandom());
        }
        updateStatus();
    }

    /** Election-timeout randomness for one Raft node; nodes must not share a sequence. */
    private static Random nodeRandom() {
        return new Random(SEEDS.nextLong());
    }

    private Membership selfOnly() {
        final TreeMap<String, MemberInfo> book = new TreeMap<>();
        book.put(config.nodeId(), new MemberInfo(advertisedPeer, advertisedClient, 0));
        return new Membership(new java.util.TreeSet<>(List.of(config.nodeId())), new java.util.TreeSet<>(), book);
    }

    /**
     * Starts a node. With founding voters it is a member at once (tell it where its peers are
     * with {@link #setMember}); without, it waits for {@link #bootstrap()} or a join.
     */
    public static CacheNode start(Config config) throws IOException {
        return start(config, new SimpleMeterRegistry(), OpenTelemetry.noop());
    }

    /** Starts a node that reports to {@code metrics} and traces requests with {@code telemetry}. */
    public static CacheNode start(Config config, MeterRegistry metrics, OpenTelemetry telemetry) throws IOException {
        final CacheNode node = new CacheNode(config, metrics, telemetry.getTracer("raftcache"));
        node.registerGauges();
        node.loop.scheduleAtFixedRate(node::onTick, config.tickMs(), config.tickMs(), TimeUnit.MILLISECONDS);
        log.info("{} started: peers on {} ({}), clients on {} ({}){}", config.nodeId(), node.peerPort(),
                node.advertisedPeer, node.clientPort(), node.advertisedClient,
                config.voters().isEmpty() ? ", not yet in a cluster" : "");
        return node;
    }

    public String id() {
        return config.nodeId();
    }

    /** True if the node stopped on its own because the Raft core or state machine threw. */
    public boolean failed() {
        return failure != null;
    }

    private void registerGauges() {
        Gauge.builder("raftcache.raft.term", this, n -> n.status.term()).register(metrics);
        Gauge.builder("raftcache.raft.role", this, n -> n.status.role().ordinal())
                .description("0 follower, 1 pre-candidate, 2 candidate, 3 leader (Role order)").register(metrics);
        Gauge.builder("raftcache.raft.leader", this, n -> n.status.role() == Role.LEADER ? 1 : 0).register(metrics);
        Gauge.builder("raftcache.raft.commit.index", this, n -> n.status.commitIndex()).register(metrics);
        Gauge.builder("raftcache.raft.applied.index", this, n -> n.status.appliedIndex()).register(metrics);
        Gauge.builder("raftcache.raft.last.index", this, n -> n.status.lastIndex()).register(metrics);
        Gauge.builder("raftcache.raft.snapshot.index", this, n -> n.status.snapshotIndex()).register(metrics);
        Gauge.builder("raftcache.raft.voters", this, n -> n.status.voters()).register(metrics);
        Gauge.builder("raftcache.raft.learners", this, n -> n.status.learners()).register(metrics);
        Gauge.builder("raftcache.raft.snapshots.installed", this, n -> n.status.snapshotsInstalled())
                .description("Snapshots received from a leader and installed").register(metrics);
        Gauge.builder("raftcache.node.state", this, n -> n.status.state().ordinal())
                .description("0 joining, 1 member, 2 leaving, 3 stopped").register(metrics);
        Gauge.builder("raftcache.cache.bytes", this, n -> n.status.cacheBytes()).register(metrics);
        Gauge.builder("raftcache.cache.keys", this, n -> n.status.cacheKeys()).register(metrics);
        Gauge.builder("raftcache.cache.sessions", this, n -> n.status.cacheSessions())
                .description("Client write sessions held by the state machine").register(metrics);
        Gauge.builder("raftcache.raft.log.entries", this, n -> n.status.lastIndex() - n.status.snapshotIndex())
                .description("Entries in the log since the last snapshot").register(metrics);
        Gauge.builder("raftcache.client.connections", clientConnections, ConnectionCounter::open)
                .description("Open connections on the client port").register(metrics);
        io.micrometer.core.instrument.FunctionCounter.builder("raftcache.transport.sent", transport,
                t -> t.stats().sent()).register(metrics);
        io.micrometer.core.instrument.FunctionCounter.builder("raftcache.transport.dropped", transport,
                t -> t.stats().dropped()).description("Messages dropped on backpressure or with no route").register(metrics);
        io.micrometer.core.instrument.FunctionCounter.builder("raftcache.transport.received", transport,
                t -> t.stats().received()).register(metrics);
        io.micrometer.core.instrument.FunctionCounter.builder("raftcache.transport.rejected", transport,
                t -> t.stats().rejected()).description("Invalid messages dropped").register(metrics);
        io.micrometer.core.instrument.FunctionCounter.builder("raftcache.transport.handshakes.rejected", transport,
                t -> t.stats().handshakesRejected()).register(metrics);
        io.micrometer.core.instrument.FunctionCounter.builder("raftcache.transport.streams.opened", transport,
                t -> t.stats().streamsOpened()).register(metrics);
    }

    /**
     * Times a client request, counts its outcome, and traces it from receipt through propose
     * (or leadership confirmation, for reads) to apply.
     */
    private <T> CompletableFuture<T> observed(String op, CompletableFuture<T> future, Span span) {
        final long start = System.nanoTime();
        return future.whenComplete((v, e) -> {
            final String outcome = e == null ? "ok" : outcomeOf(e);
            Timer.builder("raftcache.requests").tag("op", op).tag("outcome", outcome)
                    .description("Client requests, by operation and outcome").register(metrics)
                    .record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            span.setAttribute("raftcache.outcome", outcome);
            if (e != null) {
                span.setStatus(StatusCode.ERROR, outcome);
            }
            span.end();
        });
    }

    private static String outcomeOf(Throwable e) {
        final Throwable cause = e instanceof java.util.concurrent.CompletionException && e.getCause() != null
                ? e.getCause() : e;
        if (cause instanceof CacheUnavailableException u) {
            return u.code().name().toLowerCase(java.util.Locale.ROOT);
        }
        return cause instanceof java.util.concurrent.TimeoutException ? "timeout" : "error";
    }

    private Span startSpan(String name) {
        return tracer.spanBuilder(name).setSpanKind(SpanKind.SERVER)
                .setAttribute("raftcache.node", config.nodeId()).startSpan();
    }

    public Config config() {
        return config;
    }

    public int peerPort() {
        return transport.port();
    }

    public int clientPort() {
        return clientServer.getPort();
    }

    public String advertisedPeer() {
        return advertisedPeer;
    }

    public String advertisedClient() {
        return advertisedClient;
    }

    public Status status() {
        return status;
    }

    /** The client addresses of the other members in this node's latest configuration. */
    public List<String> otherMemberAddresses() {
        final Membership m = currentMembership;
        final List<String> out = new ArrayList<>();
        for (String id : m.members()) {
            if (!id.equals(config.nodeId())) {
                final String a = clientAddressOf(id, m);
                if (!a.isEmpty()) {
                    out.add(a);
                }
            }
        }
        return out;
    }

    public GrpcPeerTransport.Stats transportStats() {
        return transport.stats();
    }

    /** Completes when the node has stopped, for whatever reason. */
    public CompletableFuture<Void> stopped() {
        return stoppedFuture.copy();
    }

    /** Where to reach member {@code nodeId}: its peer address, and its client address for redirects. */
    public void setMember(String nodeId, String peerAddress, String clientAddress) {
        if (nodeId.equals(config.nodeId())) {
            return;
        }
        if (!peerAddress.isEmpty()) {
            transport.setPeerAddress(nodeId, peerAddress);
        }
        if (!clientAddress.isEmpty()) {
            clientAddresses.put(nodeId, clientAddress);
        }
    }

    /**
     * Starts a new cluster with this node as its only voter, writing the initial cache limits
     * to the log. Only an unformed node that has heard from no cluster can bootstrap; returns
     * false otherwise.
     */
    public CompletableFuture<Boolean> bootstrap() {
        final CompletableFuture<Boolean> result = new CompletableFuture<>();
        execute(result, () -> {
            if (!raft.membership().members().isEmpty() || raft.lastIndex() != 0 || raft.term() != 0) {
                result.complete(false);
                return;
            }
            raft = RaftNode.bootstrap(config.nodeId(), selfOnly(), config.raft(), nodeRandom());
            pendingInitialLimits = config.initialLimits();
            log.info("{} bootstrapped a new cluster {}", config.nodeId(), config.clusterId());
            drain();
            result.complete(true);
        });
        return result;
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
        final Span span = startSpan("raftcache.read");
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
            span.addEvent("leadership check sent", Attributes.of(AttributeKey.longKey("raftcache.read_id"), id));
            pendingReads.put(id, new PendingRead(key, future));
            drain();
        });
        return observed("read", future, span);
    }

    @Override
    public CompletableFuture<CacheResult> write(CacheCommand command) {
        final CompletableFuture<CacheResult> future = new CompletableFuture<>();
        final Span span = startSpan("raftcache.write");
        span.setAttribute("raftcache.command", command.getClass().getSimpleName());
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
            span.addEvent("proposed", Attributes.of(AttributeKey.longKey("raftcache.index"), p.index(),
                    AttributeKey.longKey("raftcache.term"), p.term()));
            pendingWrites.put(p.index(), new PendingWrite(p.term(), future));
            drain();
        });
        return observed("write", future, span);
    }

    @Override
    public CompletableFuture<TopologyResponse> topology() {
        return onLoop(() -> {
            final Membership m = raft.membership();
            final TopologyResponse.Builder b = TopologyResponse.newBuilder().setClusterId(config.clusterId())
                    .setTerm(raft.term());
            if (raft.leaderId() != null) {
                b.setLeaderId(raft.leaderId());
            }
            for (String id : m.members()) {
                b.addMembers(ClusterMember.newBuilder().setId(id).setVoter(m.isVoter(id))
                        .setClientAddress(clientAddressOf(id, m)));
            }
            return b.build();
        });
    }

    private String clientAddressOf(String id, Membership m) {
        if (id.equals(config.nodeId())) {
            return advertisedClient;
        }
        final MemberInfo info = m.infoOf(id);
        if (info != null && !info.clientAddress().isEmpty()) {
            return info.clientAddress();
        }
        return clientAddresses.getOrDefault(id, "");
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

    // region AdminBackend

    @Override
    public CompletableFuture<StatusResponse> nodeStatus(boolean stateDigest) {
        return onLoop(() -> {
            final Status s = status;
            final StatusResponse.Builder b = StatusResponse.newBuilder();
            if (stateDigest) {
                try {
                    b.setStateDigest(com.google.protobuf.ByteString.copyFrom(
                            java.security.MessageDigest.getInstance("SHA-256").digest(sm.snapshot())));
                } catch (java.security.NoSuchAlgorithmException e) {
                    throw new IllegalStateException(e);
                }
            }
            return b.setNodeId(s.nodeId()).setClusterId(config.clusterId())
                    .setRole(s.role().name()).setTerm(s.term()).setLeaderId(Objects.toString(s.leaderId(), ""))
                    .setCommitIndex(s.commitIndex()).setAppliedIndex(s.appliedIndex()).setLastIndex(s.lastIndex())
                    .setSnapshotIndex(s.snapshotIndex()).setState(s.state().name()).setCacheBytes(s.cacheBytes())
                    .setCacheKeys(s.cacheKeys()).build();
        });
    }

    @Override
    public CompletableFuture<MembersResponse> members() {
        return onLoop(() -> {
            final Membership m = raft.membership();
            final boolean leader = raft.role() == Role.LEADER;
            final MembersResponse.Builder b = MembersResponse.newBuilder()
                    .setLeaderId(Objects.toString(raft.leaderId(), "")).setTerm(raft.term())
                    .setCommitIndex(raft.commitIndex()).setCommitted(m.equals(raft.committedMembership()));
            for (String id : m.members()) {
                final MemberInfo info = m.infoOf(id);
                final MemberStatus.Builder ms = MemberStatus.newBuilder().setId(id).setVoter(m.isVoter(id))
                        .setPeerAddress(id.equals(config.nodeId()) ? advertisedPeer : info.peerAddress())
                        .setClientAddress(clientAddressOf(id, m)).setAddedAt(info.addedAt());
                if (leader) {
                    ms.setMatchIndex(id.equals(config.nodeId()) ? raft.lastIndex() : Math.max(0, raft.matchIndexOf(id)));
                }
                b.addMembers(ms);
            }
            return b.build();
        });
    }

    @Override
    public CompletableFuture<JoinResponse> join(String nodeId, String peerAddress, String clientAddress) {
        final CompletableFuture<JoinResponse> future = new CompletableFuture<>();
        execute(future, () -> {
            if (raft.role() != Role.LEADER) {
                future.completeExceptionally(notLeader());
                return;
            }
            if (!raft.membership().contains(nodeId)) {
                try {
                    raft.proposeConfChange(ConfChange.addLearner(nodeId, peerAddress, clientAddress));
                    log.info("{} adding {} as a learner (peer {}, client {})", config.nodeId(), nodeId, peerAddress,
                            clientAddress);
                } catch (ProposalDroppedException e) {
                    future.completeExceptionally(new CacheUnavailableException(Code.OVERLOADED,
                            "cannot add " + nodeId + " now: " + e.getMessage() + "; retry"));
                    return;
                } catch (NotLeaderException e) {
                    future.completeExceptionally(notLeader());
                    return;
                }
            }
            // Done once it is a voter in a committed configuration (the policy promotes it).
            awaitMembership(future, m -> m.isVoter(nodeId), () -> {
                final TopologyResponse t = topologyNow();
                future.complete(JoinResponse.newBuilder().setTopology(t).build());
            });
            drain();
        });
        return future;
    }

    @Override
    public CompletableFuture<RemoveResponse> remove(String nodeId) {
        final CompletableFuture<RemoveResponse> future = new CompletableFuture<>();
        execute(future, () -> {
            if (raft.role() != Role.LEADER) {
                future.completeExceptionally(notLeader());
                return;
            }
            final Membership m = raft.membership();
            if (!m.contains(nodeId)) {
                if (raft.committedMembership().contains(nodeId)) {
                    awaitMembership(future, c -> !c.contains(nodeId),
                            () -> future.complete(RemoveResponse.getDefaultInstance()));
                } else {
                    future.complete(RemoveResponse.getDefaultInstance());
                }
                return;
            }
            final List<String> warnings;
            try {
                warnings = MembershipPolicy.checkRemoval(m, nodeId);
            } catch (IllegalArgumentException e) {
                future.completeExceptionally(new CacheUnavailableException(Code.INVALID_REQUEST, e.getMessage()));
                return;
            }
            if (nodeId.equals(config.nodeId())) {
                // Hand over first, so the cluster isn't leaderless while this node goes.
                final String target = mostCaughtUpVoter();
                if (target != null) {
                    raft.transferLeadership(target);
                    drain();
                }
                future.completeExceptionally(new CacheUnavailableException(Code.NO_LEADER,
                        config.nodeId() + " is handing leadership to " + target + " before its removal; retry"));
                return;
            }
            try {
                raft.proposeConfChange(ConfChange.remove(nodeId));
                log.info("{} removing {}{}", config.nodeId(), nodeId, warnings.isEmpty() ? "" : " " + warnings);
            } catch (ProposalDroppedException e) {
                future.completeExceptionally(new CacheUnavailableException(Code.OVERLOADED,
                        "cannot remove " + nodeId + " now: " + e.getMessage() + "; retry"));
                return;
            } catch (NotLeaderException e) {
                future.completeExceptionally(notLeader());
                return;
            }
            awaitMembership(future, c -> !c.contains(nodeId),
                    () -> future.complete(RemoveResponse.newBuilder().addAllWarnings(warnings).build()));
            drain();
        });
        return future;
    }

    @Override
    public CompletableFuture<TransferLeadershipResponse> handOverLeadership(String target) {
        final CompletableFuture<TransferLeadershipResponse> future = new CompletableFuture<>();
        execute(future, () -> {
            if (raft.role() != Role.LEADER) {
                future.completeExceptionally(notLeader());
                return;
            }
            final String to = target.isEmpty() ? mostCaughtUpVoter() : target;
            try {
                if (to == null) {
                    throw new ProposalDroppedException("no other voter to hand leadership to");
                }
                raft.transferLeadership(to);
            } catch (ProposalDroppedException e) {
                future.completeExceptionally(new CacheUnavailableException(Code.INVALID_REQUEST, e.getMessage()));
                return;
            }
            drain();
            future.complete(TransferLeadershipResponse.newBuilder().setNewLeaderId(to).build());
        });
        return future;
    }

    @Override
    public CompletableFuture<SnapshotResponse> snapshot() {
        return onLoop(() -> {
            final long applied = raft.commitIndex();
            final byte[] data = sm.snapshot();
            if (applied > raft.snapshotIndex()) {
                raft.compact(applied, data);
            }
            return SnapshotResponse.newBuilder().setSnapshotIndex(raft.snapshotIndex())
                    .setSnapshotBytes(data.length).build();
        });
    }

    @Override
    public CompletableFuture<SetLimitsResponse> setLimits(SetLimitsRequest r) {
        return onLoop(() -> {
            final CacheLimits cur = sm.limits();
            return new CacheLimits(r.hasMaxBytes() ? r.getMaxBytes() : cur.maxBytes(),
                    r.hasSessionTimeoutMs() ? r.getSessionTimeoutMs() : cur.sessionTimeoutMs(),
                    r.hasMaxSessions() ? r.getMaxSessions() : cur.maxSessions(),
                    r.hasMaxClockStepMs() ? r.getMaxClockStepMs() : cur.maxClockStepMs());
        }).thenCompose(limits -> write(new CacheCommand.SetLimits(limits)).thenApply(result -> {
            if (!(result instanceof CacheResult.LimitsSet)) {
                throw new CacheUnavailableException(Code.INVALID_REQUEST, "limits refused: " + result);
            }
            return SetLimitsResponse.newBuilder().setMaxBytes(limits.maxBytes())
                    .setSessionTimeoutMs(limits.sessionTimeoutMs()).setMaxSessions(limits.maxSessions())
                    .setMaxClockStepMs(limits.maxClockStepMs()).build();
        }));
    }

    @Override
    public CompletableFuture<Void> leave() {
        synchronized (this) {
            if (leaveFuture == null) {
                leaving = true;
                leaveFuture = new CompletableFuture<>();
                final Thread t = new Thread(this::runLeave, "raftcache-leave-" + config.nodeId());
                t.setDaemon(true);
                t.start();
            }
            return leaveFuture.copy();
        }
    }

    /**
     * Leaving: hand over leadership if this node leads, ask the leader to remove it, wait for
     * the removal to commit, then stop. Gives up after the leave timeout and stops anyway.
     */
    private void runLeave() {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.leaveTimeoutMs());
        log.info("{} leaving the cluster", config.nodeId());
        boolean removed = false;
        try (AdminClient admin = new AdminClient(config.peerTls())) {
            while (System.nanoTime() < deadline && !removed) {
                final Status s = status;
                if (s.stopped()) {
                    break;
                }
                if (!currentMembership.contains(config.nodeId()) && s.state() != State.JOINING) {
                    removed = true;
                    break;
                }
                if (s.role() == Role.LEADER) {
                    final CompletableFuture<String> handover = onLoop(() -> {
                        final String target = mostCaughtUpVoter();
                        if (target != null && raft.role() == Role.LEADER) {
                            raft.transferLeadership(target);
                            drain();
                        }
                        return target;
                    });
                    if (handover.get(5, TimeUnit.SECONDS) == null) {
                        // The only voter: nobody to hand over to, nobody to remove it.
                        log.warn("{} is the last voter; stopping without leaving", config.nodeId());
                        break;
                    }
                    Thread.sleep(config.tickMs() * config.raft().electionTicks());
                    continue;
                }
                final String leaderAddress = s.leaderId() == null ? null : clientAddresses.get(s.leaderId());
                if (leaderAddress == null) {
                    Thread.sleep(100);
                    continue;
                }
                try {
                    admin.onLeader(leaderAddress, 10_000,
                            stub -> stub.remove(RemoveRequest.newBuilder().setNodeId(config.nodeId()).build()));
                    removed = true;
                } catch (StatusRuntimeException e) {
                    log.info("{} removal not done yet: {}", config.nodeId(), e.getStatus());
                    Thread.sleep(200);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("{} leave failed", config.nodeId(), e);
        }
        if (removed) {
            log.info("{} was removed from the cluster", config.nodeId());
        } else {
            log.warn("{} stopping without a confirmed removal", config.nodeId());
        }
        leaveFuture.complete(null);
        // Give the Leave call a moment to answer before the port closes.
        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        close();
    }

    private String mostCaughtUpVoter() {
        String best = null;
        for (String v : raft.membership().voters()) {
            if (!v.equals(config.nodeId()) && (best == null || raft.matchIndexOf(v) > raft.matchIndexOf(best))) {
                best = v;
            }
        }
        return best;
    }

    private TopologyResponse topologyNow() {
        final Membership m = raft.membership();
        final TopologyResponse.Builder b = TopologyResponse.newBuilder().setClusterId(config.clusterId())
                .setTerm(raft.term()).setLeaderId(Objects.toString(raft.leaderId(), ""));
        for (String id : m.members()) {
            b.addMembers(ClusterMember.newBuilder().setId(id).setVoter(m.isVoter(id))
                    .setClientAddress(clientAddressOf(id, m)));
        }
        return b.build();
    }

    private void awaitMembership(CompletableFuture<?> future, Predicate<Membership> done, Runnable complete) {
        if (done.test(raft.committedMembership())) {
            complete.run();
        } else {
            memberWaiters.add(new MemberWaiter(done, complete, future));
        }
    }

    private void checkMemberWaiters() {
        if (memberWaiters.isEmpty()) {
            return;
        }
        final Membership committed = raft.committedMembership();
        for (Iterator<MemberWaiter> it = memberWaiters.iterator(); it.hasNext(); ) {
            final MemberWaiter w = it.next();
            if (w.future().isDone()) {
                it.remove();
            } else if (raft.role() != Role.LEADER) {
                w.future().completeExceptionally(notLeader());
                it.remove();
            } else if (w.done().test(committed)) {
                w.complete().run();
                it.remove();
            }
        }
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
            if (raft.role() == Role.LEADER) {
                leaderDuties();
            }
            drain();
        });
    }

    /** What a leader does on its own each tick: initial limits, the membership policy, idle clock ticks. */
    private void leaderDuties() {
        if (pendingInitialLimits != null) {
            try {
                propose(new CacheCommand.SetLimits(pendingInitialLimits));
                log.info("{} set the initial cache limits {}", config.nodeId(), pendingInitialLimits);
                pendingInitialLimits = null;
            } catch (NotLeaderException | ProposalDroppedException ignored) {
                // next tick
            }
        }
        final ConfChange change = MembershipPolicy.nextChange(raft);
        if (change != null) {
            try {
                raft.proposeConfChange(change);
                log.info("{} membership policy: {} {}", config.nodeId(), change.type(), change.nodeId());
            } catch (NotLeaderException | ProposalDroppedException ignored) {
                // a change is pending or the leader is new; next tick
            }
        }
        if (leaderClock.shouldTick(monotonicMs(), config.clockTickMs(), raft.commitIndex() >= raft.lastIndex())) {
            try {
                propose(new CacheCommand.Tick());
            } catch (NotLeaderException | ProposalDroppedException ignored) {
                // try again next tick
            }
        }
    }

    /** Handles everything Raft produced, in the order {@link Ready} prescribes. */
    private void drain() {
        while (raft.hasReady()) {
            final Ready r = raft.ready();
            if (r.snapshotToRestore() != null) {
                sm.restore(r.snapshotToRestore().data());
                snapshotsInstalled++;
                final long covered = r.snapshotToRestore().index();
                // Writes this node proposed that the snapshot covers: whether they applied can't be told here.
                final var lost = pendingWrites.headMap(covered, true);
                lost.values().forEach(pw -> pw.future().completeExceptionally(new CacheUnavailableException(
                        Code.OUTCOME_UNKNOWN, "a snapshot replaced this node's log before the write's outcome was seen")));
                lost.clear();
                log.info("{} installed a snapshot through index {} ({} bytes)", config.nodeId(), covered,
                        r.snapshotToRestore().size());
            }
            syncAddressBook();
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
                if (lastRole == Role.CANDIDATE) {
                    electionsStarted.increment();
                } else if (lastRole == Role.LEADER) {
                    leadershipsWon.increment();
                }
            }
        }
        checkMemberWaiters();
        updateFollowerLag();
        maybeCompact();
        updateStatus();
    }

    /** Keeps the transport's peers and the redirect addresses in step with the address book. */
    private void syncAddressBook() {
        final Membership m = raft.membership();
        if (m.equals(knownMembership)) {
            return;
        }
        for (Map.Entry<String, MemberInfo> e : m.info().entrySet()) {
            final String id = e.getKey();
            final MemberInfo info = e.getValue();
            final MemberInfo before = knownMembership.infoOf(id);
            if (!id.equals(config.nodeId()) && !info.equals(before)) {
                setMember(id, info.peerAddress(), info.clientAddress());
            }
        }
        for (String gone : knownMembership.members()) {
            if (!m.contains(gone) && !gone.equals(config.nodeId())) {
                transport.removePeer(gone);
                clientAddresses.remove(gone);
                log.info("{} forgot {}: no longer a member", config.nodeId(), gone);
            }
        }
        knownMembership = m;
    }

    private void apply(Entry e) {
        Applied applied = null;
        if (e.payload() instanceof Entry.Command c) {
            applied = sm.apply(e.index(), c.data());
            for (Applied.Removal removal : applied.removals()) {
                (removal.reason() == Applied.Reason.EVICTED ? evicted : expired).increment();
            }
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

    /**
     * Compacts the log when it has grown enough. The state is frozen here (a reference copy per
     * key), serialized on the snapshot thread, and the log compacted back here once the bytes
     * exist; meanwhile the node keeps applying (H6: serializing on this thread stalled it).
     */
    private void maybeCompact() {
        if (compacting) {
            return;
        }
        final long applied = raft.commitIndex();
        final long floor = raft.compactionFloor();
        if (applied - raft.snapshotIndex() >= config.compactEvery()
                && (applied <= floor || applied - floor > config.retainLimit())) {
            final CacheStateMachine.Frozen frozen = sm.freeze();
            compacting = true;
            try {
                snapshotWriter.execute(() -> {
                    byte[] data = null;
                    try {
                        data = frozen.write();
                    } catch (RuntimeException e) {
                        log.error("{} could not write a snapshot", config.nodeId(), e);
                    }
                    final byte[] written = data;
                    onLoopQuietly(() -> finishCompaction(applied, written));
                });
            } catch (RejectedExecutionException e) {
                compacting = false; // stopping
            }
        }
    }

    private void finishCompaction(long index, byte[] data) {
        compacting = false;
        // A snapshot installed meanwhile may already cover the index.
        if (!stopped && data != null && index > raft.snapshotIndex()) {
            raft.compact(index, data);
            compactions.increment();
        }
    }

    private void onLoopQuietly(Runnable task) {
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

    /** Leader only: each member's lag behind the commit index, as gauges tagged by member. */
    private void updateFollowerLag() {
        final boolean leader = raft.role() == Role.LEADER;
        final Membership m = raft.membership();
        for (String id : m.members()) {
            if (id.equals(config.nodeId())) {
                continue;
            }
            if (leader) {
                followerLag.put(id, Math.max(0, raft.commitIndex() - raft.matchIndexOf(id)));
                lagGauges.computeIfAbsent(id, member -> Gauge.builder("raftcache.raft.follower.lag", followerLag,
                                lag -> lag.getOrDefault(member, 0L)).tag("member", member)
                        .description("Leader only: entries the member is behind the commit index").register(metrics));
            }
        }
        for (Iterator<Map.Entry<String, Gauge>> it = lagGauges.entrySet().iterator(); it.hasNext(); ) {
            final Map.Entry<String, Gauge> e = it.next();
            if (!leader || !m.contains(e.getKey())) {
                metrics.remove(e.getValue());
                followerLag.remove(e.getKey());
                it.remove();
            }
        }
    }

    private void updateStatus() {
        final Membership m = raft.membership();
        currentMembership = m;
        final State state = stopped ? State.STOPPED : leaving ? State.LEAVING
                : m.isVoter(config.nodeId()) ? State.MEMBER : State.JOINING;
        status = new Status(config.nodeId(), raft.role(), raft.term(), raft.leaderId(), raft.commitIndex(),
                raft.commitIndex(), raft.lastIndex(), raft.snapshotIndex(), m.toString(), stopped, state,
                m.voters().size(), m.learners().size(), sm.usedBytes(), sm.size(), snapshotsInstalled,
                sm.sessionCount());
    }

    private <T> CompletableFuture<T> onLoop(java.util.function.Supplier<T> task) {
        final CompletableFuture<T> future = new CompletableFuture<>();
        execute(future, () -> future.complete(task.get()));
        return future;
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
                    try {
                        guarded(task);
                    } finally {
                        if (stopped) {
                            future.completeExceptionally(shuttingDown());
                        }
                    }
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
            failure = e;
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
        // A proposed write may still commit through the next leader: its outcome is unknown,
        // and a client must retry it with the same session and sequence (docs/CLIENT.md).
        final CacheUnavailableException unknown = new CacheUnavailableException(Code.OUTCOME_UNKNOWN,
                "the node stopped before the write's outcome was seen");
        pendingWrites.values().forEach(pw -> pw.future().completeExceptionally(unknown));
        pendingWrites.clear();
        pendingReads.values().forEach(pr -> pr.future().completeExceptionally(e));
        pendingReads.clear();
        memberWaiters.forEach(w -> w.future().completeExceptionally(e));
        memberWaiters.clear();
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
        snapshotWriter.shutdownNow();
        loop.shutdownNow();
        try {
            clientServer.awaitTermination(5, TimeUnit.SECONDS);
            loop.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (stoppedFuture.complete(null)) {
            log.info("{} stopped", config.nodeId());
        }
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
