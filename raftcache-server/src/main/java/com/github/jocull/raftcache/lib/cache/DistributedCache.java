package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.AsyncUtilities;
import com.github.jocull.raftcache.lib.communication.KeyDataDeleteInput;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.data.KeyScanPage;
import com.github.jocull.raftcache.lib.data.KeyScanQuery;
import com.github.jocull.raftcache.lib.data.PartitionMap;
import com.github.jocull.raftcache.lib.data.StateMachineBridge;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.raft.BackgroundSnapshotCapture;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.RaftLog;
import com.github.jocull.raftcache.lib.raft.RaftNode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * The client API for the distributed cache (phase 4: a simple, single-shard cache).
 *
 * <p>Writes are routed to the current leader. {@link RaftNode#submit(Object)} only accepts
 * writes on a leader, and the leader acknowledges the client only after the entry has been
 * committed by a majority <em>and</em> applied to the state machine (commit → apply →
 * acknowledge), so by the time {@link #put} completes the value is durable (replicated to a
 * quorum) <em>and</em> visible in this cache's {@link PartitionMap} view -- reads of that key
 * immediately afterwards are guaranteed to see it. The ordering holds while this cache's
 * bridge is subscribed to the node's bus; a close/rebuild window that leaves the bus without
 * the bridge for in-flight commits is an operator wiring hazard, not a gap in this path
 * (the stress harness's {@code restart} ordering -- subscribe the replacement facade before
 * closing the old one -- exists to keep that window from opening).
 *
 * <p>{@link #get} serves from the local {@link PartitionMap} view. Because the local view is
 * fed from the local node's committed log, a read can only observe data that has been
 * committed by a majority; at most it may lag behind a very recent write made by (or applied
 * by) another node, since followers apply commits asynchronously.
 *
 * <p>The cache wires its own {@link StateMachineBridge} between {@code clusterEventBus} and
 * the local {@code partitionMap}: it subscribes to the bus on which the supplied Raft nodes
 * publish {@code LogsCommitted} (the {@code RaftManager}'s bus -- not necessarily the bus a
 * {@link PartitionMap} was constructed with) and replays committed entries into the map.
 * Callers only need to supply their view of the cluster, the local state machine, and that
 * bus; no further wiring is required.
 *
 * <p>Leader routing for writes is in-process -- the supplied {@link RaftNode} instances must
 * be directly accessible (as in the in-process test cluster) -- but the same commit path is
 * also exposed over the wire for remote clients (Client B §3.4): the constructor wires the
 * node it owns with this cache's state machine via {@link RaftNode#setCacheReader(java.util.function.Function)}
 * (the leader serves resolved remote reads from this state machine) and the leader behavior
 * serves remote write verbs by submitting them through {@link RaftNode#submit(Object)}, so
 * remote and local writes commit and apply identically.
 */
public class DistributedCache implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(DistributedCache.class);

    /** How often the sweeper drops physically-expired entries; expiry itself stays lazy. */
    private static final Duration DEFAULT_SWEEP_INTERVAL = Duration.ofSeconds(60);

    /** Cold-index expiry reap cadence: index hygiene only, so far slower than the hot sweep. */
    private static final Duration DEFAULT_COLD_SWEEP_INTERVAL = Duration.ofSeconds(600);

    private final EventBus clusterEventBus;
    private final List<RaftNode> nodes;
    private final PartitionMap partitionMap;
    private final StateMachineBridge stateMachineBridge;
    private final ScheduledExecutorService sweepExecutor;
    private BackgroundSnapshotCapture backgroundSnapshotCapture;

    public DistributedCache(EventBus clusterEventBus, List<RaftNode> nodes, PartitionMap partitionMap) {
        this(clusterEventBus, nodes, partitionMap, sweepIntervalFromProperty());
    }

    DistributedCache(EventBus clusterEventBus, List<RaftNode> nodes, PartitionMap partitionMap,
                     Duration sweepInterval) {
        Objects.requireNonNull(clusterEventBus, "clusterEventBus");
        Objects.requireNonNull(nodes, "nodes");
        Objects.requireNonNull(partitionMap, "partitionMap");
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("nodes must not be empty");
        }
        this.clusterEventBus = clusterEventBus;
        this.nodes = List.copyOf(nodes);
        this.partitionMap = partitionMap;
        this.stateMachineBridge = new StateMachineBridge(clusterEventBus, partitionMap);
        this.sweepExecutor = startSweeper(sweepInterval);
        // Wire the snapshot source (SNAPSHOTS.md stage 5) on the node this facade OWNS:
        // the node living on the event bus this cache's bridge subscribes to. A facade
        // supplies the state of exactly that node's state machine -- wiring every node in
        // the list let each later-constructed facade overwrite the suppliers of every
        // node (last-wins), so a leader would have sent another node's state bound to a
        // stale (or freshly-restarted, (0,0)) applied position. Nodes the facade does not
        // own keep whatever supplier their own facade installed.
        nodes.stream()
                .filter(node -> clusterEventBus.equals(node.getEventBus()))
                .forEach(node -> {
                    node.setSnapshotSupplier(stateMachineBridge::getSnapshot);
                    // Client B §3.4 (2026-11-25): the same owned-node filter supplies the
                    // read-serve view — remote CacheReadRequests reaching this node are
                    // answered from THIS facade's PartitionMap, exactly like
                    // {@link #get(String)} does in-process.
                    node.setCacheReader(key -> partitionMap.getData(key).orElse(null));
                    node.setCacheTtlReader(partitionMap::ttlMillis);
                    node.setCacheKeyScanner(partitionMap::scan);
                });
    }

    /**
     * Puts {@code data} under {@code key}, routed to the current leader.
     *
     * <p>The returned future completes only after the entry has been committed by a majority
     * of the cluster and applied to this cache's state machine (see apply-then-acknowledge).
     * If the cluster has no leader yet (e.g. an election is in progress) the future fails
     * with {@link IllegalStateException}; retries are the caller's responsibility.
     */
    public CompletableFuture<RaftLog<KeyDataInput>> put(String key, Map<String, byte[]> data) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (data == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        return findLeaderNode()
                .thenCompose(leader -> leader.submit(new KeyDataInput(key, data)));
    }

    /**
     * Deletes {@code key}, routed to the current leader.
     *
     * <p>The returned future completes only after the delete entry has been committed by a
     * majority of the cluster and applied to this cache's state machine (see
     * apply-then-acknowledge), so a {@link #get} immediately afterwards sees the key as absent.
     * Deleting a key that is already absent is a no-op in the state machine -- the future
     * still completes normally, so retries are safe.
     */
    public CompletableFuture<RaftLog<KeyDataDeleteInput>> delete(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return findLeaderNode()
                .thenCompose(leader -> leader.submit(new KeyDataDeleteInput(key)));
    }

    /**
     * Sets the expiration of {@code key} to "now + {@code ttl}", routed to the current leader.
     *
     * <p>The returned future completes only after the expire entry has been committed by a
     * majority of the cluster and applied to this cache's state machine (see
     * apply-then-acknowledge). "Now" is taken at apply time on each node, so expiration is
     * resolved independently per node against its local clock -- a recording of this choice,
     * acceptable for a cache.
     *
     * <p>An EXPIRE on a key that is absent (or already expired) is a no-op in the state
     * machine -- the future still completes normally, so retries are safe and the key is
     * never resurrected.
     */
    public CompletableFuture<RaftLog<KeyDataExpireInput>> expire(String key, Duration ttl) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (ttl == null) {
            throw new IllegalArgumentException("ttl must not be null");
        }
        return findLeaderNode()
                .thenCompose(leader -> leader.submit(new KeyDataExpireInput(key, ttl)));
    }

    /**
     * Removes the expiration of {@code key}, routed to the current leader, so the entry
     * no longer expires. The future completes only after the persist entry has been
     * committed by a majority and applied.
     *
     * <p>A PERSIST on a key that is absent, already expired, or already persistent is a
     * no-op in the state machine -- the future still completes normally, so retries are
     * safe and the key is never resurrected.
     */
    public CompletableFuture<RaftLog<KeyDataPersistInput>> persist(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return findLeaderNode()
                .thenCompose(leader -> leader.submit(new KeyDataPersistInput(key)));
    }

    /**
     * Returns the current value for {@code key} from the local state machine view, if present.
     */
    public Optional<KeyDataOutput> get(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return partitionMap.getData(key);
    }

    /**
     * The remaining time-to-live of {@code key} in this cache's local view, against
     * the state machine's clock: {@code -2} when absent or expired, {@code -1} when
     * the key has no expiration, else the remaining milliseconds.
     */
    public long ttlMillis(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return partitionMap.ttlMillis(key);
    }

    /** Every live key in this cache's local view matching {@code pattern} (glob), sorted. */
    public List<String> keys(String pattern) {
        if (pattern == null) {
            throw new IllegalArgumentException("pattern must not be null");
        }
        return partitionMap.keys(pattern);
    }

    /**
     * One SCAN page over the local view's sorted {@link #keys(String)} match set.
     * The cursor is opaque ({@code "0"} starts; {@code "0"} returned = complete).
     */
    public KeyScanPage scan(String cursor, String pattern, int count) {
        return partitionMap.scan(new KeyScanQuery(cursor, pattern, count));
    }

    /**
     * The applied-index of this cache's state machine (0 until the first apply).
     */
    public long getLastAppliedIndex() {
        return stateMachineBridge.getLastAppliedIndex();
    }

    private CompletableFuture<RaftNode> findLeaderNode() {
        final List<CompletableFuture<NodeStates>> stateFutures = nodes.stream()
                .map(RaftNode::getNodeState)
                .collect(Collectors.toList());
        return AsyncUtilities.sequence(stateFutures)
                .thenApply(states -> {
                    final List<RaftNode> leaders = new ArrayList<>(1);
                    for (int i = 0; i < nodes.size(); i++) {
                        if (NodeStates.LEADER.equals(states.get(i))) {
                            leaders.add(nodes.get(i));
                        }
                    }
                    if (leaders.isEmpty()) {
                        throw new IllegalStateException("No leader currently available in the cluster; it may be electing");
                    }
                    if (leaders.size() > 1) {
                        // Defensive: Raft terms make this nearly impossible; if it happens, we refuse
                        // to guess which leader is authoritative
                        throw new IllegalStateException("Multiple leaders reported: " + leaders.size() + " -- refusing to route a write");
                    }
                    return leaders.get(0);
                });
    }

    /**
     * Physically drops expired entries on a daemon thread, off every raft
     * executor (a sweep must never stall heartbeats). Expiry stays lazy --
     * reads serve expired entries as absent immediately; this only reclaims
     * memory, bounding accumulation to the TTL window plus one interval.
     * A throwing sweep is logged and rescheduled, never fatal to the cadence.
     *
     * @return the executor, or {@code null} when the interval disables sweeping
     */
    private ScheduledExecutorService startSweeper(Duration interval) {
        if (interval == null || interval.isZero() || interval.isNegative()) {
            return null;
        }
        final ThreadFactory daemon = r -> {
            final Thread thread = new Thread(r, "raftcache-sweep");
            thread.setDaemon(true);
            return thread;
        };
        final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(daemon);
        executor.scheduleAtFixedRate(() -> {
            try {
                final int removed = partitionMap.sweepExpired();
                if (removed > 0) {
                    LOGGER.debug("Sweep dropped {} expired entries", removed);
                }
            } catch (Throwable failure) {
                LOGGER.warn("Scheduled sweep failed ({}); next sweep still runs", failure.toString());
            }
        }, interval.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
        // Cold expiry reap on its own, much slower cadence: cold reads
        // already re-check expiry, so this only bounds the cold index.
        // Same daemon executor, so shutdownNow in close() stops both.
        final Duration coldInterval = coldSweepIntervalFromProperty();
        if (coldInterval != null && !coldInterval.isZero() && !coldInterval.isNegative()) {
            executor.scheduleAtFixedRate(() -> {
                try {
                    final int removed = partitionMap.reapExpiredCold();
                    if (removed > 0) {
                        LOGGER.debug("Cold sweep dropped {} expired index entries", removed);
                    }
                } catch (Throwable failure) {
                    LOGGER.warn("Scheduled cold sweep failed ({}); next cold sweep still runs", failure.toString());
                }
            }, coldInterval.toMillis(), coldInterval.toMillis(), TimeUnit.MILLISECONDS);
        }
        return executor;
    }

    private static Duration sweepIntervalFromProperty() {
        final String raw = System.getProperty("cache.sweepIntervalSeconds", "60");
        try {
            return Duration.ofSeconds(Long.parseLong(raw.trim()));
        } catch (NumberFormatException e) {
            LOGGER.warn("Ignoring unparseable cache.sweepIntervalSeconds='{}'; using {}s",
                    raw, DEFAULT_SWEEP_INTERVAL.toSeconds());
            return DEFAULT_SWEEP_INTERVAL;
        }
    }

    private static Duration coldSweepIntervalFromProperty() {
        final String raw = System.getProperty("cache.coldSweepIntervalSeconds", "600");
        try {
            return Duration.ofSeconds(Long.parseLong(raw.trim()));
        } catch (NumberFormatException e) {
            LOGGER.warn("Ignoring unparseable cache.coldSweepIntervalSeconds='{}'; using {}s",
                    raw, DEFAULT_COLD_SWEEP_INTERVAL.toSeconds());
            return DEFAULT_COLD_SWEEP_INTERVAL;
        }
    }

    /**
     * Starts background snapshot capture (SNAPSHOT-CAPTURE-REDESIGN.md P3)
     * on the nodes this facade owns: a daemon thread seals captures from
     * this cache's state machine as spooled pairs for the leader to poll.
     * No-op when already enabled.
     */
    public void enableBackgroundSnapshotCapture(Duration interval) {
        if (backgroundSnapshotCapture != null) {
            return;
        }
        backgroundSnapshotCapture = new BackgroundSnapshotCapture(stateMachineBridge::getSnapshot, interval);
        nodes.stream()
                .filter(node -> clusterEventBus.equals(node.getEventBus()))
                .forEach(node -> node.setBackgroundSnapshotCapture(backgroundSnapshotCapture));
    }

    @Override
    public void close() {
        if (backgroundSnapshotCapture != null) {
            backgroundSnapshotCapture.close();
        }
        stateMachineBridge.close();
        if (sweepExecutor != null) {
            sweepExecutor.shutdownNow();
        }
    }
}
