package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.DistributedCache;
import com.github.jocull.raftcache.lib.data.ColdStore;
import com.github.jocull.raftcache.lib.data.FileColdStore;
import com.github.jocull.raftcache.lib.data.HotTierDemoter;
import com.github.jocull.raftcache.lib.data.PartitionMap;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.RaftManager;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.raft.RaftNodeRegistry;
import com.github.jocull.raftcache.lib.raft.middleware.SocketChannelMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * One cluster node behind its own fixed port (REMOTE-CLIENT-D §2 D3): the exact object graph
 * {@code Main.buildCluster} ({@code Main.java:126-165}) proves, as a single-node instance:
 *
 * <ol>
 *   <li>Phase 1 — {@link SocketChannelMiddleware} bound on the configured host:port (D1),
 *       {@link InMemoryTopologyDiscovery}, {@link RaftManager}, and the node itself.</li>
 *   <li>Phase 2 — peers from the D2 flags added to discovery; the node registered on its
 *       own middleware (required for the server-side handshake to resolve it).</li>
 *   <li>Phase 3 — {@link PartitionMap} state machine + {@link DistributedCache} facade
 *       (same partition-map size constant as {@code Main}).</li>
 *   <li>Phase 4 — dial EVERY configured peer individually via {@code connectTo(peer)},
 *       tolerating a refused dial per peer, then {@code start()}, strictly sequential.
 *       A peer that starts LATER than us has not bound yet, so that one dial is refused:
 *       we have been listening since phase 1, and the later-starting node dials us in
 *       (no auto-reconnect — NETWORKING.md 6.1), so every pair ends up with a link.
 *       Deliberately NOT {@code connectWithTopology()}: it walks the peer set through a
 *       lazy stream ({@code RaftNodeImpl.newTopologyConnections}) and the FIRST refused
 *       dial aborts the whole walk, leaving the not-yet-up peers undialed — a star
 *       topology under sequential start that deadlocks failover quorum when the hub
 *       leaves. Each dial is additionally BOUNDED ({@code get(3, SECONDS)}): a dial
 *       accepted by a node that is dying (rebind race — its accept loop completed one
 *       last handshake before its executor terminated) never receives its handshake
 *       ACK, because B4 has no handshake timeout, and an unbounded {@code join()} would
 *       park the dialer forever. The bounded dial gives up (WARN), at most one stuck
 *       dial thread is abandoned per raced port, and the peer dials us in later.</li>
 * </ol>
 *
 * <p>After start, waits (15 s budget, 50 ms poll — the same shape and constants as
 * {@code Main.awaitLeader}) for this node's own state to settle to LEADER or FOLLOWER,
 * logs {@code node up: <id>@host:port (state=..., term N)} (+ {@code leader=<id>} when
 * LEADER), and — on the {@code main} path — blocks: every Raft/socket/acceptor thread is a
 * daemon, so the main thread alone keeps the JVM alive.
 *
 * <p>An honest boundary: a {@code NodeMain} process sees only its own node, so a
 * global-leader assertion is the CLIENT's job (a successful {@code put/get} via
 * {@code RemoteCacheClient} is the out-of-process leadership proof); the stage-2 test
 * asserts exactly that way.
 *
 * <p>Test-facing API (stage 2 drives 3 instances with it):
 * <pre>
 * NodeMain(NodeConfig) / parse(List&lt;String&gt;) / node() / isLeader() / start() / shutdown()
 * </pre>
 */
public final class NodeMain {
    private static final Logger LOGGER = LoggerFactory.getLogger(NodeMain.class);

    private static final int PARTITION_MAP_SIZE = 4;
    private static final long SETTLE_BUDGET_MS = 15_000L;
    private static final long PEERS_AWAIT_BUDGET_MS = 10_000L;
    private static final long POLL_MS = 50L;

    private final NodeConfig config;

    // Built in order by start(); the reverse-order teardown below tolerates the lag a
    // mid-start failure leaves behind (closes exactly what was bound).
    private SocketChannelMiddleware middleware;
    private InMemoryTopologyDiscovery discovery;
    private RaftManager manager;
    private RaftNode node;
    private PartitionMap map;
    private DistributedCache cache;
    private ColdStore coldStore;
    private HotTierDemoter demoter;
    private ScheduledExecutorService telemetryExecutor;

    private final Object stateLock = new Object();
    private boolean stopped = false;
    private final CountDownLatch stopLatch = new CountDownLatch(1);

    public NodeMain(NodeConfig config) {
        this.config = Objects.requireNonNull(config, "config");
    }

    /**
     * Parses the D2 flag surface (delegates to {@link NodeConfig#parse}).
     *
     * @throws ConfigException (message = the usage line) on any config error — the exit-2
     *                         surface; nothing is bound before this
     */
    public static NodeConfig parse(List<String> args) throws ConfigException {
        return NodeConfig.parse(args);
    }

    /** The Raft node this instance built — for state/leader assertions in tests. */
    public RaftNode node() {
        synchronized (stateLock) {
            final RaftNode current = node;
            if (current == null) {
                throw new IllegalStateException("node() before start() (or after shutdown())");
            }
            return current;
        }
    }

    /** Convenience over {@code node().getNodeState()}: true iff this node is LEADER now. */
    public boolean isLeader() {
        synchronized (stateLock) {
            if (node == null) {
                return false;
            }
            return NodeStates.LEADER.equals(node.getNodeState().join());
        }
    }

    /**
     * Builds phases 1–4 and waits for this node's state to settle to LEADER or FOLLOWER.
     * Idempotency is NOT the contract here: a second call is an error.
     *
     * @throws BindException     if the configured host:port cannot be bound (exit-2 surface);
     *                           nothing half-open is left behind (teardown runs first)
     * @throws IllegalStateException if already started
     * @throws RuntimeException  other mid-start failures (dials, start, settle); whatever
     *                           was bound is torn down before the exception propagates
     */
    public void start() {
        synchronized (stateLock) {
            if (node != null) {
                throw new IllegalStateException("NodeMain is already started");
            }
            try {
                buildAndStart();
            } catch (RuntimeException e) {
                teardown();
                throw e;
            }
        }
    }

    /**
     * Reverse-construction-order teardown (the {@code Main.shutdown} pattern,
     * {@code Main.java:245-257}): facade (stop observing the bus) before the node's
     * executor stops, then the sockets — each tolerated on exception, and tolerant of a
     * partially built cluster. Idempotent.
     */
    public void shutdown() {
        synchronized (stateLock) {
            if (stopped) {
                return;
            }
            stopped = true;
            teardown();
        }
        stopLatch.countDown();
        LOGGER.info("Node is down: {}", config.id());
    }

    // Build

    private void buildAndStart() {
        // Phase 1 (Main.java:130-138) — D1 makes the bound port known up front.
        try {
            middleware = new SocketChannelMiddleware(config.host(), config.port(),
                    config.transportSecurity());
        } catch (IllegalStateException e) {
            throw new BindException("could not bind " + config.host() + ":" + config.port()
                    + " (port already in use?)", e);
        }
        if (config.transportSecurity().tlsEnabled()
                || config.transportSecurity().password() != null) {
            LOGGER.info("transport security: tls={} password={} keystore={}",
                    config.transportSecurity().tlsEnabled(),
                    config.transportSecurity().password() == null ? "none" : "set",
                    config.transportSecurity().keystorePath() == null
                            ? "self-signed (generated)" : config.transportSecurity().keystorePath());
        }
        discovery = new InMemoryTopologyDiscovery();
        manager = new RaftManager(discovery, middleware);
        // The node's identity is the ADVERTISED address (config.address()), not the bound
        // one: it is what the node reports in handshakes, topology views and leader
        // hints, so it must be dialable by its peers and clients from their vantage
        // (e.g. the container name node1:9101 on the compose network).
        node = manager.newNode(config.id(), config.address());

        // Auto-reconnect (transport liveness) policy, design/AUTO-RECONNECT-SPEC.md §5.4 —
        // ON BY DEFAULT (A5): a not-live / stuck connection is evicted and its peer re-dialed
        // on the existing heartbeat / election-timeout ticks, so a healed split re-links
        // without operator action. Opt OUT per node JVM with -Dnode.autoReconnect=false (the
        // same -D convention as -Dnode.awaitPeersBeforeStart above) to restore the documented
        // "a dead channel stays dead" behavior (NETWORKING.md §6.1). Read here, before
        // start(), so the node executor never reads the field before it is written.
        final String autoReconnectProp = System.getProperty("node.autoReconnect");
        final boolean autoReconnect = autoReconnectProp == null ? true : Boolean.parseBoolean(autoReconnectProp);
        node.setAutoReconnect(autoReconnect);
        if (autoReconnect) {
            LOGGER.info("auto-reconnect policy ENABLED (default; opt out with -Dnode.autoReconnect=false): "
                            + "not-live / stuck connections are evicted and peers re-dialed on the "
                            + "existing heartbeat / election-timeout ticks (design/AUTO-RECONNECT-SPEC.md)");
        } else {
            LOGGER.warn("auto-reconnect policy DISABLED (-Dnode.autoReconnect=false): a dead or "
                            + "limbo channel stays dead (documented NETWORKING.md §6.1 behavior) — "
                            + "consequence: a healed partition will NOT re-link without a node "
                            + "restart, and a stale leader may outlive the heal (the defect-#8 "
                            + "split-permanence shape, design/AUTO-RECONNECT-SPEC.md)");
        }

        // READ-INDEX (design/READ-INDEX-SPEC.md §5.5) — ON BY DEFAULT (the A4 gate, spec §6,
        // passed): a read arriving at the leader runs a fresh quorum-confirmation round over
        // the existing heartbeats and, once a majority is proven live and verified at the
        // committed position, the leader serves its local committed state — no per-read log
        // entry, no clock assumption; a read that cannot confirm fails (NOT_LEADER, the
        // client rotates) instead of serving stale. Opt OUT per node JVM with
        // -Dnode.readIndex=false (the reads-via-Raft log-entry path, JEPSEN.md §6) — the same
        // -D convention as the two above. Read here, before start(), so the node executor
        // never reads the field before it is written.
        final String readIndexProp = System.getProperty("node.readIndex");
        final boolean readIndex = readIndexProp == null ? true : Boolean.parseBoolean(readIndexProp);
        node.setReadIndex(readIndex);
        if (!readIndex) {
            LOGGER.warn("read-index read path DISABLED (-Dnode.readIndex=false): remote reads are the "
                            + "reads-via-Raft log-entry path — a per-read entry in the commit log "
                            + "(design/READ-INDEX-SPEC.md, JEPSEN.md §6)");
        }

        // LEADER-CATCHUP (design/LEADER-CATCHUP-SPEC.md §8) — ON BY DEFAULT: the #7 gate
        // closed (design/LEADER-CATCHUP-COMPACTION-EDGE-2026-12-22.md). On takeover the
        // leader queries reachable peers for the highest committed point and, when one is
        // ahead, fetches the missing committed prefix from a holder that still has it
        // before serving — closing the defect-#7 reachable-holder shape without touching
        // the durability invariant. Opt OUT per node JVM with -Dnode.leaderCatchup=false
        // — the same -D convention as the two above. Read here, before start(), so the
        // node executor never reads the field before it is written.
        final String leaderCatchupProp = System.getProperty("node.leaderCatchup");
        final boolean leaderCatchup = leaderCatchupProp == null ? true : Boolean.parseBoolean(leaderCatchupProp);
        node.setLeaderCatchup(leaderCatchup);
        if (!leaderCatchup) {
            LOGGER.warn("leader catch-up on takeover DISABLED (-Dnode.leaderCatchup=false): a newly-elected leader "
                            + "serves from its own committed point — the reachable-holder stale-read shape (defect #7) "
                            + "is not caught up (design/LEADER-CATCHUP-SPEC.md)");
        }

        // Election-timeout band (default 600–900 ms); -Dnode.electionTimeoutMinMs/MaxMs, read before start().
        int electionTimeoutMinMs = 600;
        int electionTimeoutMaxMs = 900;
        try {
            final String minProp = System.getProperty("node.electionTimeoutMinMs");
            final String maxProp = System.getProperty("node.electionTimeoutMaxMs");
            if (minProp != null) {
                electionTimeoutMinMs = Integer.parseInt(minProp);
            }
            if (maxProp != null) {
                electionTimeoutMaxMs = Integer.parseInt(maxProp);
            }
            if (electionTimeoutMinMs < 1 || electionTimeoutMaxMs <= electionTimeoutMinMs) {
                LOGGER.warn("invalid election-timeout band [{}..{}] (-Dnode.electionTimeoutMinMs/MaxMs) "
                                + "— keeping the 600–900 ms default",
                        electionTimeoutMinMs, electionTimeoutMaxMs);
                electionTimeoutMinMs = 600;
                electionTimeoutMaxMs = 900;
            }
        } catch (NumberFormatException e) {
            LOGGER.warn("unparseable election-timeout flag (-Dnode.electionTimeoutMinMs/MaxMs) "
                    + "— keeping the 600–900 ms default");
        }
        node.setElectionTimeoutRange(electionTimeoutMinMs, electionTimeoutMaxMs);
        if (electionTimeoutMinMs != 600 || electionTimeoutMaxMs != 900) {
            LOGGER.info("election-timeout band set to [{}..{}] ms via -Dnode.electionTimeoutMinMs/MaxMs "
                            + "(default 600–900 ms)",
                    electionTimeoutMinMs, electionTimeoutMaxMs);
        }

        // Phase 2 (Main.java:140-149) — peers from the D2 flags; self is already excluded
        // at parse time (skipped with a WARN), and the node is registered on its own
        // middleware so the server-side handshake resolves it.
        for (NodeAddress peer : config.peers()) {
            discovery.addKnownNode(peer);
        }
        // Main.java:140-149 — the node's registry is the middleware's inbound dispatcher, so
        // the server-side handshake resolves the dialed address to this node through it.
        final RaftNodeRegistry registry = new RaftNodeRegistry().add(node);
        middleware.setInboundDispatcher(registry.asDispatcher());

        // Phase 3 (Main.java:151-156) — same partition-map size constant as Main; this
        // cache replays its own node's committed entries into its own map.
        // Hot/cold tiering (design/HOT-COLD-TIERING.md, P2) is OFF by default:
        // -Dnode.hotCold.enabled=true with -Dnode.hotCold.dataDir=<dir> builds
        // a FileColdStore for the map; without a data dir (or when disabled)
        // the map is the pre-P2 in-memory one. Read here, before start().
        map = buildPartitionMap(manager.getEventBus());
        cache = new DistributedCache(manager.getEventBus(), List.of(node), map);
        // Background snapshot capture (SNAPSHOT-CAPTURE-REDESIGN.md P3):
        // the leader polls sealed (Snapshot, spool) pairs instead of
        // capturing on the raft executor. -Dnode.snapshotCapture.intervalSeconds,
        // default 10; <= 0 disables.
        try {
            final long intervalSeconds = Long.parseLong(
                    System.getProperty("node.snapshotCapture.intervalSeconds", "10").trim());
            if (intervalSeconds > 0) {
                cache.enableBackgroundSnapshotCapture(Duration.ofSeconds(intervalSeconds));
                LOGGER.info("Background snapshot capture ENABLED: sealed pairs every {} s",
                        intervalSeconds);
            }
        } catch (NumberFormatException e) {
            LOGGER.warn("Invalid -Dnode.snapshotCapture.intervalSeconds; background capture disabled", e);
        }

        // Phase 4 (Main.java:158-161) — strictly sequential: connect, then start (the two
        // ends must never dial from their executors simultaneously). Each peer is dialed
        // individually so one refused dial cannot abort the walk (see the class javadoc):
        // a not-yet-started peer refuses exactly our dial to it, and it dials us in when
        // it starts — we have been listening since phase 1, so every pair gets a link.
        // The get() is BOUNDED (3 s): a dial accepted by a dying listener (rebind race)
        // never gets its ACK and would park an unbounded join() forever — see javadoc.
        for (NodeAddress peer : config.peers()) {
            try {
                node.connectTo(peer).get(3L, TimeUnit.SECONDS);
            } catch (TimeoutException | ExecutionException | InterruptedException e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                LOGGER.warn("Peer dial to {} during bootstrap did not complete in time ({}); the peer dials us in when it starts, and we accept that connection",
                        peer, e.toString());
            }
        }
        // Test-harness opt-in (-Dnode.awaitPeersBeforeStart, default OFF): defer start()
        // until the topology covers every configured peer, so the first election never
        // sees a 1-of-1 self-majority. Production command lines are unaffected.
        awaitPeersInTopology();
        node.start().join();

        // Await our own state (15 s budget / 50 ms poll, Main.awaitLeader shape): LEADER or
        // FOLLOWER both mean a quorum has resolved on this node's view (CANDIDATE is the
        // unsettled state). The LEADER observation and the term read below are consistent
        // per RaftNode's state/term contract.
        final NodeStates settled = awaitSettledState();
        final long term = node.getCurrentTermIndex().join().getTerm();
        if (NodeStates.LEADER.equals(settled)) {
            LOGGER.info("node up: {}@{} (state=LEADER, term {}) leader={}",
                    config.id(), wireAddress(), term, config.id());
        } else {
            LOGGER.info("node up: {}@{} (state=FOLLOWER, term {})",
                    config.id(), wireAddress(), term);
        }
    }

    private PartitionMap buildPartitionMap(com.github.jocull.raftcache.lib.event.EventBus eventBus) {
        final String dataDir = System.getProperty("node.hotCold.dataDir");
        if (!Boolean.getBoolean("node.hotCold.enabled") || dataDir == null || dataDir.isBlank()) {
            if (Boolean.getBoolean("node.hotCold.enabled") && (dataDir == null || dataDir.isBlank())) {
                LOGGER.warn("hot/cold tiering requested (-Dnode.hotCold.enabled=true) but "
                        + "-Dnode.hotCold.dataDir is unset — keeping the in-memory map");
            }
            return new PartitionMap(eventBus, PARTITION_MAP_SIZE);
        }
        final FileColdStore fileColdStore = new FileColdStore(java.nio.file.Paths.get(dataDir.trim()));
        coldStore = fileColdStore;
        final PartitionMap tiered = new PartitionMap(eventBus, PARTITION_MAP_SIZE,
                java.time.Clock.systemUTC(), coldStore);
        final HotTierDemoter.Config config = demoterConfig();
        demoter = new HotTierDemoter(tiered, config);
        demoter.start(java.time.Duration.ofSeconds(positiveLongProperty("node.hotCold.demoteIntervalSeconds", 10L)));
        startTieringTelemetry(tiered, fileColdStore);
        LOGGER.info("hot/cold tiering ENABLED: cold store under {}, demoter budget={} bytes, "
                        + "high/low watermarks={}/{}",
                dataDir.trim(), config.budgetBytes(), config.highWatermark(), config.lowWatermark());
        return tiered;
    }

    // Periodic demotion/rotation/capture telemetry (-Dnode.hotCold.telemetrySeconds,
    // default 300; <= 0 disables). Long tiering runs are otherwise blind to
    // hot/cold pressure except through GC logs and stalls.
    private void startTieringTelemetry(PartitionMap tiered, FileColdStore fileColdStore) {
        final long intervalSeconds;
        try {
            intervalSeconds = Long.parseLong(System.getProperty("node.hotCold.telemetrySeconds", "300").trim());
        } catch (NumberFormatException e) {
            return;
        }
        if (intervalSeconds <= 0L) {
            return;
        }
        final ThreadFactory daemon = r -> {
            final Thread thread = new Thread(r, "raftcache-telemetry");
            thread.setDaemon(true);
            return thread;
        };
        telemetryExecutor = Executors.newSingleThreadScheduledExecutor(daemon);
        telemetryExecutor.scheduleAtFixedRate(() -> {
            try {
                LOGGER.info("hot/cold telemetry: hot={} entries ({} bytes), cold={} entries, "
                                + "demotions={}, passes={}, maxPass={} ms, maxQueue={}, flushFailures={}, "
                                + "rotations={}, maxRotation={} ms, maxRotationLock={} ms, "
                                + "maxCapture={} ms, maxColdCapture={} ms, "
                                + "coldCacheHits={}, coldCacheMisses={}, coldCacheEvictions={}, "
                                + "coldCacheBytes={}, coldCacheMax={}, "
                                + "watermarkAttempts={}, watermarkHits={}, watermarkFallbacks={}, "
                                + "maxInstall={} ms, maxInstallCommit={} ms",
                        tiered.hotEntryCount(), tiered.hotBytes(), tiered.coldEntryCount(),
                        demoter.demotions(), demoter.passes(), demoter.maxPassDurationMillis(),
                        demoter.maxQueueDepth(), demoter.flushFailures(),
                        fileColdStore.rotations(), fileColdStore.maxRotationMillis(),
                        fileColdStore.maxRotationLockMillis(),
                        tiered.maxCaptureMillis(), tiered.maxColdCaptureMillis(),
                        fileColdStore.decodedCacheHits(), fileColdStore.decodedCacheMisses(),
                        fileColdStore.decodedCacheEvictions(),
                        fileColdStore.decodedCacheBytes(), fileColdStore.decodedCacheMaxBytes(),
                        tiered.watermarkCaptureAttempts(), tiered.watermarkCaptureHits(),
                        tiered.watermarkCaptureFallbacks(),
                        tiered.maxInstallMillis(), tiered.maxInstallCommitMillis());
            } catch (RuntimeException failure) {
                LOGGER.warn("hot/cold telemetry failed", failure);
            }
        }, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
    }

    private static HotTierDemoter.Config demoterConfig() {
        final long explicit = positiveLongProperty("node.hotCold.budgetBytes", -1L);
        final long budget = explicit > 0L ? explicit
                : (long) (Runtime.getRuntime().maxMemory() * 0.55);
        // Batch fraction 0.5: a pass only snapshots references and enqueues
        // flushes (the disk work is off the pass thread), so a small cap
        // throttles demotion far below any write burst for 128 KB–1 MB
        // values. 0.1 of a 40 MB budget demoted ~0.8 MB/s.
        return new HotTierDemoter.Config(budget, 0.8, 0.6,
                positiveLongProperty("node.hotCold.idleSeconds", 60L) * 1000L, 0.5);
    }

    private static long positiveLongProperty(String name, long fallback) {
        try {
            final long value = Long.parseLong(System.getProperty(name, "").trim());
            if (value > 0L) {
                return value;
            }
        } catch (NumberFormatException ignore) {
            // fall through to the default
        }
        return fallback;
    }

    /**
     * Optional bootstrap wait (test-harness opt-in): defer {@code start()} until this
     * node's cluster topology already names every configured peer. Why: {@code start()}
     * schedules the first election 600–900 ms out, and a node whose topology is still
     * 1-of-1 (itself) passes BOTH self-majority shortcuts (the pre-vote check and the
     * candidate's own vote each count 1 ≥ majority(1)) and self-elects — a lone leader
     * coexisting with the quorum its peers form (the documented split-brain startup
     * window). Waiting here means the first election sees the full member set; the
     * election timer never runs while we wait.
     *
     * <p>Disabled by default — production behavior is unchanged. The OOP test harness
     * ({@code ProcessCluster}) opts in per node JVM via
     * {@code -Dnode.awaitPeersBeforeStart=true} (the same {@code -D} convention as
     * {@code Main}'s {@code dumpstacks} property).
     *
     * <p>The probe is {@code getKnownNodes()} — the topology view — NOT the dial
     * futures: {@code connectTo()} completes when the Introduction is <em>sent</em>, but
     * the peer enters our topology only when its reply handshake is processed
     * (the onIntroduction / onAnnounceClusterTopology registration). The peers dial us
     * in (we have been listening since phase 1), so the wait resolves without
     * re-dialing.
     *
     * <p>Bounded ({@link #PEERS_AWAIT_BUDGET_MS}): a genuinely absent peer degrades to
     * today's behavior (WARN, then start) instead of wedging the node.
     */
    private void awaitPeersInTopology() {
        if (!Boolean.getBoolean("node.awaitPeersBeforeStart") || config.peers().isEmpty()) {
            return;
        }
        final long deadline = System.currentTimeMillis() + PEERS_AWAIT_BUDGET_MS;
        for (;;) {
            try {
                final Set<NodeAddress> knownAddresses = node.getKnownNodes().get(2L, TimeUnit.SECONDS)
                        .stream()
                        .map(NodeIdentifier::getNodeAddress)
                        .collect(Collectors.toSet());
                if (knownAddresses.containsAll(config.peers())) {
                    LOGGER.info("bootstrap await: topology covers all {} peer(s); starting",
                            config.peers().size());
                    return;
                }
            } catch (TimeoutException | ExecutionException e) {
                // getKnownNodes() should never fail — treat a hiccup as "not yet covered"
                // and re-poll until the deadline.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (System.currentTimeMillis() >= deadline) {
                LOGGER.warn("bootstrap await: topology still missing some peers after {} ms — "
                        + "starting anyway (same as without -Dnode.awaitPeersBeforeStart)",
                        PEERS_AWAIT_BUDGET_MS);
                return;
            }
            sleepMillis(POLL_MS);
        }
    }

    private NodeStates awaitSettledState() {
        final long deadline = System.currentTimeMillis() + SETTLE_BUDGET_MS;
        NodeStates state = node.getNodeState().join();
        while (state == NodeStates.CANDIDATE && System.currentTimeMillis() < deadline) {
            sleepMillis(POLL_MS);
            state = node.getNodeState().join();
        }
        if (state == NodeStates.CANDIDATE) {
            throw new IllegalStateException(config.id() + " did not settle to LEADER or FOLLOWER within "
                    + SETTLE_BUDGET_MS + " ms (state=" + state + ")");
        }
        return state;
    }

    private String wireAddress() {
        return middleware.getAddress().getAddress();
    }

    private static void sleepMillis(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for the node to settle", e);
        }
    }

    // Teardown

    private void teardown() {
        if (telemetryExecutor != null) {
            telemetryExecutor.shutdownNow();
            telemetryExecutor = null;
        }
        closeQuietly(cache, "cache");
        closeQuietly(demoter, "hot-tier demoter");
        demoter = null;
        closeQuietly(coldStore, "cold store");
        coldStore = null;
        closeQuietly(manager, "raft manager"); // stops the node's executor
        closeQuietly(middleware, "middleware"); // server socket + channels; frees the port
        cache = null;
        manager = null;
        middleware = null;
        node = null;
        map = null;
        discovery = null;
    }

    private static void closeQuietly(AutoCloseable closeable, String what) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            LOGGER.warn("Tearing down {} did not close cleanly", what, e);
        }
    }

    // main

    /**
     * parse → start → block (the daemon-threaded cluster keeps the JVM alive via this
     * thread) → JVM shutdown hook tears down (reverse order, tolerated).
     *
     * <p>Exit codes: 2 on a config error (usage on stderr) or a bind failure; 1 on any
     * other start failure.
     */
    public static void main(String... args) {
        final NodeMain nodeMain;
        try {
            nodeMain = new NodeMain(parse(List.of(args)));
        } catch (ConfigException e) {
            System.err.println(e.getMessage());
            System.exit(2);
            return; // unreachable; silences "missing return" for early-exit readers
        }
        try {
            nodeMain.start();
        } catch (BindException e) {
            System.err.println(e.getMessage());
            nodeMain.shutdown();
            System.exit(2);
            return;
        } catch (RuntimeException e) {
            System.err.println("node start failed: " + e);
            nodeMain.shutdown();
            System.exit(1);
            return;
        }
        // Catches SIGINT / kill -15 (the normal `kill` on Ctrl-C): the hook tears down in
        // reverse order and releases the block below.
        Runtime.getRuntime().addShutdownHook(new Thread(nodeMain::shutdown, "node-shutdown"));
        try {
            nodeMain.blockUntilStopped();
        } finally {
            nodeMain.shutdown();
        }
    }

    private void blockUntilStopped() {
        try {
            stopLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while the node was running", e);
        }
    }

    /**
     * A failure to bind the configured host:port (D3: "a bind failure during phase 1 is
     * exit 2 with no half-open sockets") — distinct from other mid-start failures so
     * {@code main} can map it to the exit-2 surface.
     */
    public static class BindException extends RuntimeException {
        public BindException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
