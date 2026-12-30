package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.AsyncUtilities;
import com.github.jocull.raftcache.lib.data.Snapshot;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.raft.events.LogsCommitted;
import com.github.jocull.raftcache.lib.raft.events.SnapshotInstalled;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.Introduction;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchRequest;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchResponse;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.topology.ClusterTopology;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import com.github.jocull.raftcache.lib.topology.TopologyDiscovery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

class RaftNodeImpl implements RaftNode {
    private static final Logger LOGGER = LoggerFactory.getLogger(RaftNodeImpl.class);

    private static final AtomicInteger RAFT_NODE_COUNTER = new AtomicInteger();

    // Node management
    final Random random = new Random();
    final ScheduledExecutorService nodeExecutor;
    final EventBus eventBus;

    // Node details
    final String id;
    final NodeAddress nodeAddress;
    private RaftNodeBehavior behavior = new RaftNodeBehaviorFollowerInitial(this);

    // Consistent-observation pinning, touched only on the node executor thread.
    // A behavior conversion (leader step-down, campaign, ...) replaces this single
    // immutable snapshot, so any individual read of it is valid -- but two SEPARATE
    // reads (a state task, then a term task on the executor) can bracket a conversion
    // and fabricate a (LEADER, higher-term) pair that was never true at one moment.
    // getNodeState() therefore samples (state, term, index) atomically and, when the
    // node is LEADER, publishes the TermIndex here; the next getCurrentTermIndex() read
    // returns exactly that sample (and consumes it), so a caller collecting state first
    // and term after always sees one consistent (state, term, index) observation.
    private TermIndex pendingLeaderTermIndex;

    // Topology and connections
    final TopologyDiscovery topologyDiscovery;
    final ChannelMiddleware channelMiddleware;
    final ClusterTopology clusterTopology;
    // MEMBERSHIP.md stage 2: the fold that applies committed membership entries to
    // clusterTopology. Node-lifetime: constructed once in the ctor (after self-register)
    // and closed exactly once in stopInternal.
    final MembershipTopologyFold membershipFold;
    final List<NodeConnectionOutbound> activeConnections = new ArrayList<>();

    // Log management
    final RaftLogs logs;

    // Snapshot source (SNAPSHOTS.md stage 5): the state-machine snapshot the leader
    // behavior would install on a laggard follower, captured through a loose Object so the
    // Raft layer never names a state-machine type. null = no snapshots (plain appends only).
    // volatile: wired from outside the node executor (the cache constructor reads on the
    // caller's thread); the node executor only reads it afterwards.
    private volatile Supplier<Object> snapshotSupplier = null;

    // Background snapshot capture (SNAPSHOT-CAPTURE-REDESIGN.md P3): seals
    // captures as spooled pairs off the raft executor for the leader to
    // poll. null = synchronous captures only (the pre-P3 behavior).
    private volatile BackgroundSnapshotCapture backgroundSnapshotCapture = null;

    // Snapshot store (SNAPSHOTS.md stage 6b): durable backing for snapshots. The leader
    // persists its own capture on compaction, the follower persists the exact wire bytes it
    // installs, and both reload the latest on startup to re-anchor before log replay.
    // null = no durable backing (the Raft layer takes no snapshot action at those seams).
    // volatile: wired from outside the node executor, read on it afterwards.
    private volatile SnapshotStore snapshotStore = null;

    // volatile: wired from outside the node executor (the cache facade supplies its state
    // machine) and read on the node executor during the leader's onCacheRead dispatch,
    // AFTER the read entry committed and applied (reads-via-Raft, JEPSEN.md §6).
    private volatile Function<String, Object> cacheReader = null;

    private volatile Function<String, Long> cacheTtlReader = null;

    private volatile Function<com.github.jocull.raftcache.lib.data.KeyScanQuery,
            com.github.jocull.raftcache.lib.data.KeyScanPage> cacheKeyScanner = null;

    // Auto-reconnect (transport liveness) policy, design/AUTO-RECONNECT-SPEC.md §5.4.
    // ON BY DEFAULT (A5): not-live links (dead, ack-stale beyond NOT_LIVE_PERIOD, or
    // stuck-handshake) are evicted so they can be replaced and re-dialed — a healed split
    // re-links without operator action. Set false to preserve "a dead channel stays dead"
    // exactly (only dead links evicted; a limbo channel — isDead() false but never
    // delivering — is never).
    // volatile: set from outside the node executor (the harness / facade), read on it.
    private volatile boolean autoReconnect = true;
    // READ-INDEX (design/READ-INDEX-SPEC.md §5.5): the flag-gated read path. Default true —
    // the A4 gate (spec §6) passed, so reads are served by the fresh quorum-confirmation
    // round + local committed state (no per-read log entry). Opt OUT per node JVM with
    // -Dnode.readIndex=false (the reads-via-Raft log-entry path, JEPSEN.md §6) — same -D
    // convention as autoReconnect.
    private volatile boolean readIndex = true;
    // LEADER-CATCHUP (design/LEADER-CATCHUP-SPEC.md §8): the once-per-takeover catch-up —
    // query reachable peers for the highest committed point, fetch the missing committed
    // prefix from a holder that still has it, then serve. Default true — the gate closed
    // (design/LEADER-CATCHUP-COMPACTION-EDGE-2026-12-22.md): endurance-storm 29→0 stale
    // reads, two-kill-storm no regression, full battery GREEN. Opt OUT per node JVM with
    // -Dnode.leaderCatchup=false — same -D convention as readIndex.
    private volatile boolean leaderCatchup = true;
    // Default 600–900 ms; overridable via -Dnode.electionTimeoutMinMs/MaxMs.
    private volatile int electionTimeoutMinMs = 600;
    private volatile int electionTimeoutMaxMs = 900;
    // The takeover gate's state-query peer deadline (LEADER-CATCHUP-SPEC.md §3/§4): how
    // long one peer may hold the gate — reads chained, writes NOT_LEADER — before it
    // counts as a non-responder for THIS takeover. Tighter than the 5 s request timeout on
    // purpose: a live peer answers a pure state read in milliseconds (the repo's own soft
    // SLO is a 250 ms p99 ack), while a dead peer would otherwise hold the gate for its
    // full request timeout — the exact stall getLeader's EAGER SETTLE removed (S1 canary,
    // 2026-12-09). A peer that misses the deadline is the documented §3/M==C residual
    // (proceed with the best point seen) — the gate still settles deterministically, so a
    // chained read cannot hang and the §8 "leader up <= 5 s" bar holds.
    private static final long CATCHUP_STATE_STAGE_DEADLINE_MS = 500L;
    // The log-fetch stage keeps the full request timeout (NodeRequests' 5 s cancellation),
    // NOT the state stage's deadline: the holder answers from its log, and under storm load
    // (snapshot transfers in flight) that response can arrive 500 ms–5 s late — dropping it
    // at the state stage's pace is exactly the endurance-storm RED of 2026-12-22 (a live
    // holder missed, the takeover proceeded with a lower point, 23 keys stale). The state
    // stage is a liveness probe (tight is right); the fetch stage carries real state (the
    // request-timeout bound, spec §4, is right).
    private static final long CATCHUP_FETCH_STAGE_TIMEOUT_MS = 5_000L;

    // A2 re-dial policy state (per-peer backoff slots), design/AUTO-RECONNECT-SPEC.md §5.3.
    // Touched ONLY on the node executor (reconnectPeers is called from the two existing
    // executor ticks), so the policy's own state needs no locking. In-memory, per-peer,
    // never persisted (spec §2: no persistent refusal state).
    private final ReconnectPolicy reconnectPolicy = new ReconnectPolicy();

    RaftNodeImpl(String id,
                 NodeAddress nodeAddress,
                 TopologyDiscovery topologyDiscovery,
                 ChannelMiddleware channelMiddleware,
                 EventBus eventBus) {
        this.id = id;
        this.nodeAddress = nodeAddress;
        this.topologyDiscovery = topologyDiscovery;
        this.channelMiddleware = channelMiddleware;
        this.eventBus = eventBus;
        this.logs = new RaftLogs(eventBus);

        // Each node maintains a scheduled executor to serialize operations and run timers
        {
            final int thisNodeCount = RAFT_NODE_COUNTER.getAndIncrement();
            final ScheduledThreadPoolExecutor scheduledExecutor = new ScheduledThreadPoolExecutor(
                    1,
                    r -> new Thread(r, "raft-node-" + thisNodeCount));
            scheduledExecutor.setRemoveOnCancelPolicy(true);
            scheduledExecutor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            scheduledExecutor.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
            this.nodeExecutor = scheduledExecutor;
        }

        // Each node has its own view of cluster topology and self registers with it
        this.clusterTopology = new ClusterTopology();
        this.clusterTopology.register(new NodeIdentifier(id, nodeAddress));
        // MEMBERSHIP.md stage 2 (OQ-3): subscribe the membership fold to the shared bus
        // AFTER self-register, so the map it folds into already holds this node. It is
        // folded by LogsCommitted only (committed entries) and replayed from the log at
        // startup (startInternal), before the follower behavior begins replicating.
        this.membershipFold = new MembershipTopologyFold(eventBus, clusterTopology);
    }

    private void startInternal() {
        // All nodes start in FOLLOWER state until they hear from a leader or start an election
        behavior.close();

        // SEED (SNAPSHOTS.md stage 6b): adopt the persisted snapshot before the follower
        // begins replaying the log — before the follower behavior is constructed, so no
        // replay has started yet (see seedFromSnapshotStore for the order and fallback).
        seedFromSnapshotStore();

        // MEMBERSHIP.md stage 2 (restart discriminator): reconstruct the membership map
        // from the committed log before any behavior starts replicating, so a restarted
        // node arrives with exactly the map a running node has.
        membershipFold.replay(this.logs, this.clusterTopology);

        behavior = new RaftNodeBehaviorFollower(this, 0);
    }

    /**
     * Re-adopt the latest persisted snapshot (if any) into the state machine and compact
     * the log to its boundary. A no-op when no store is installed, the store is empty, or
     * the saved bytes cannot be decoded (a corrupt snapshot must not prevent startup --
     * the node falls back to whatever log entries it still has, or an empty one).
     */
    private void seedFromSnapshotStore() {
        final SnapshotStore store = this.snapshotStore;
        if (store == null) {
            return;
        }
        final SnapshotStore.Stored snap;
        try {
            snap = store.loadLatest().orElse(null);
        } catch (Exception e) {
            LOGGER.warn("{} Failed to read the persisted snapshot store - starting without it", id, e);
            return;
        }
        if (snap == null) {
            LOGGER.debug("{} No persisted snapshot to seed from - starting on a fresh log", id);
            return;
        }
        final Object payload;
        try (java.io.ObjectInputStream ois =
                     new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(snap.payload()))) {
            payload = ois.readObject();
        } catch (Exception e) {
            LOGGER.warn("{} Failed to decode persisted snapshot {} ({} bytes) - starting without it",
                    id, snap.boundary(), snap.payload().length, e);
            return;
        }
        // S4 order, exactly as the follower install path: adopt the state first (event),
        // then compact the log to the boundary (only the saved bytes now carry it).
        eventBus.publish(new com.github.jocull.raftcache.lib.raft.events.SnapshotInstalled(
                snap.boundary().getTerm(), snap.boundary().getIndex(), payload));
        logs.compact(snap.boundary(), payload);
        LOGGER.info("{} Seeded from persisted snapshot at boundary {} ({} bytes)", id, snap.boundary(), snap.payload().length);
    }

    private void stopInternal() {
        // Stop background snapshot capture first, so no capture seals while
        // the node winds down.
        final BackgroundSnapshotCapture capture = backgroundSnapshotCapture;
        if (capture != null) {
            capture.close();
        }
        // Stopping the node stops any timers and resets the term back to a beginning state
        behavior.close();
        behavior = new RaftNodeBehaviorFollowerInitial(this);
        // MEMBERSHIP.md stage 2: unsubscribe the fold before the executor dies (ordering
        // vs. bus publishers on other nodes), without touching the shutdown block above.
        membershipFold.close();
        // Close the channels THIS node owns before its executor dies: a node-initiated close
        // lands the peer's reader in the "shutdown, not failure" path (EOF /
        // SocketException), so channel recycling does not depend on a dispatch into a dying
        // executor. Safe to run on the very task that shuts the pool: disconnectFromInternal
        // is idempotent and close() touches only the channel, not the executor.
        final List<NodeConnectionOutbound> connections;
        synchronized (activeConnections) {
            connections = List.copyOf(activeConnections);
        }
        for (NodeConnectionOutbound connection : connections) {
            disconnectFromInternal(connection);
        }
        // stop is TERMINAL: nodeExecutor is a one-shot pool, so any later start() re-submits
        // into a shut-down executor and fails — a node cannot be restarted once stopped.
        nodeExecutor.shutdownNow();
    }

    /* package-private-for-test */ List<NodeConnectionOutbound> getActiveConnections() {
        synchronized (activeConnections) {
            return List.copyOf(activeConnections);
        }
    }

    /* package-private-for-test */ NodeCommunicationReceiver currentReceiver() {
        return behavior;
    }

    private void rollback(int oldTerm, int newTerm) {
        final TermIndex previousIndex = logs.getCurrentTermIndex();
        final List<RaftLog<?>> rollback = logs.rollback();
        final TermIndex newIndex = logs.getCurrentTermIndex();
        LOGGER.info("{} Rolling back {} logs from term {} -> {}, index {} -> {}",
                id, rollback.size(), oldTerm, newTerm, previousIndex, newIndex);
    }


    private boolean hasNodeConnection(NodeAddress remoteAddress) {
        // A DEAD connection to that address does not count: its channel can never deliver
        // (the peer closed it or a writer failed it), so it must not block a re-dial --
        // counting it would keep newConnection throwing "Node ... already has a connection"
        // (S6: the leader could never re-dial 9301 after its boot dial went dead) and
        // newTopologyConnections would skip the node forever. Dead entries are evicted by
        // the leader's send pass (RaftNodeBehaviorLeader#appendEntries); this check just
        // makes the window until that eviction harmless.
        return activeConnections.stream().anyMatch(c -> !c.isDead()
                && c.getRemoteNodeAddress().equals(remoteAddress));
    }

    private List<NodeConnectionOutbound> newTopologyConnections() {
        final List<NodeAddress> nodeAddresses = topologyDiscovery.discoverNodes();
        return nodeAddresses.stream()
                .filter(remoteAddress -> {
                    // Skip self
                    if (remoteAddress.getAddress().equals(getNodeAddress().getAddress())) {
                        return false;
                    }
                    // Skip nodes already connected with
                    if (hasNodeConnection(remoteAddress)) {
                        LOGGER.debug("{} Already has connection to {} - skipping", id, remoteAddress.getAddress());
                        return false;
                    }
                    return true;
                })
                .map(this::newConnection)
                .collect(Collectors.toList());
    }

    private NodeConnectionOutbound newConnection(NodeAddress remoteAddress) {
        if (hasNodeConnection(remoteAddress)) {
            throw new IllegalStateException("Node " + remoteAddress.getAddress() + " already has a connection");
        }

        LOGGER.debug("{} Establishing connection to {}", id, remoteAddress.getAddress());
        final NodeConnectionOutbound connection = new NodeConnectionOutboundImpl(
                fnReceiver -> CompletableFuture.runAsync(() -> fnReceiver.accept(behavior), nodeExecutor),
                channelMiddleware.openChannel(nodeAddress, remoteAddress));
        activeConnections.add(connection);

        final TermIndex currentTermIndex = logs.getCurrentTermIndex();
        connection.sendIntroduction(new Introduction(
                id,
                nodeAddress,
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                        currentTermIndex.getTerm(),
                        currentTermIndex.getIndex())));

        return connection;
    }

    private NodeConnectionOutbound onNewConnection(ChannelMiddleware.ChannelSide incoming) {
        // Accept unconditionally, never reconcile at accept time: the presented socket
        // address is untrustworthy (clients can present an address that is not their own),
        // so keying a close on it would tear down a live client. Reconciliation runs at
        // BIND time, where the Introduction's sender is the trustworthy identity — see
        // {@link #reconcileIncomingBind} (design/AUTO-RECONNECT-SPEC.md §8.1).
        LOGGER.debug("{} Incoming connection from {}", id, incoming.getAddress());
        final NodeConnectionOutbound connection = new NodeConnectionOutboundImpl(
                fnReceiver -> CompletableFuture.runAsync(() -> fnReceiver.accept(behavior), nodeExecutor),
                incoming);
        activeConnections.add(connection);
        return connection;
    }

    /**
     * §8.1 double-dial reconciliation, run at BIND time where the identity is trustworthy:
     * {@code presented} is the member the sender's Introduction names, which a channel
     * cannot forge (unlike the socket address it presented at accept time). Invoked from
     * {@code RaftNodeBehavior#onIntroduction} BEFORE the bind, on the node executor,
     * against this node's existing links to that member:
     * <ul>
     *   <li>THE LIVE ONE WINS THE BIND: an existing working link ({@link #liveConnectionTo})
     *       is kept; the redundant incoming is torn down WITHOUT a reply or a bind — the
     *       dialer's side sees EOF, its own backoff re-dials, and the pair converges on the
     *       live channel;</li>
     *   <li>INCOMING SUPERSEDES A NOT-LIVE OUTBOUND: a limbo link to the member is torn down
     *       so the fresh link — which just proved a path — wins the bind
     *       ({@link #evictNotLiveConnectionsTo});</li>
     *   <li>AN IN-FLIGHT HANDSHAKE NEVER WINS AND IS NEVER EVICTED: a never-acked,
     *       still-handshaking outbound is neither "live" (the bound requirement) nor notLive
     *       (the never-acked guard) — it is left alone and the incoming is accepted
     *       alongside it (this is what breaks the re-dial ping-pong, pinned in
     *       AutoReconnectRedialTest).</li>
     * </ul>
     *
     * <p>Flag OFF: a no-op returning {@code true} — the "incoming is simply bound, nothing
     * is touched" behavior is preserved exactly (spec §5.4).
     *
     * @return {@code false} when the live one won the bind and the incoming was removed
     *         and closed (the caller must NOT bind or reply); {@code true} when the
     *         caller may proceed with the bind.
     */
    /* package-private-for-test */ boolean reconcileIncomingBind(NodeConnectionOutbound incoming, NodeAddress presented) {
        if (!autoReconnect) {
            return true;
        }
        final NodeConnectionOutbound live = liveConnectionTo(presented);
        if (live != null && live != incoming) {
            evictNotLiveConnectionsTo(presented);
            disconnectFromInternal(incoming);
            LOGGER.info("{} Re-dial from {} arrived while a live link to it is held - the live one wins the bind; the incoming is closed",
                    id, presented.getAddress());
            return false;
        }
        evictNotLiveConnectionsTo(presented);
        return true;
    }

    /**
     * A link to this address this node can currently USE: not dead and live (not
     * {@code notLive} — the A1 predicate; channel-less test stubs report live via the
     * interface default). An in-flight (never-acked) handshake still counts — it
     * suppresses a redundant re-dial of the same peer mid-handshake; one STALLED beyond
     * the not-live period no longer does, which is what lets the policy schedule the
     * pair's next re-dial instead of blocking on the zombie forever.
     */
    private boolean hasUsableConnectionTo(NodeAddress remote) {
        final Instant now = Instant.now();
        synchronized (activeConnections) {
            for (final NodeConnectionOutbound c : activeConnections) {
                if (c.getRemoteNodeAddress().equals(remote)
                        && !c.isDead()
                        && !c.notLive(now)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * A link to this address that counts as LIVE for the §8.1 bind decision: a completed
     * handshake (BOUND — {@code remoteNodeId != null}), not dead, and not notLive.
     *
     * <p>Bound is the ping-pong breaker: if an in-flight handshake counted as live, a pair
     * where both sides re-dial would each close the peer's fresh link ("the live one wins
     * the bind") — both links die, both sides re-dial, and the pair loops forever without
     * ever completing a handshake. A never-acked link is not a working link; the incoming,
     * which proves a path the peer just dialed, is accepted alongside it.
     * (Unlike {@link #hasUsableConnectionTo}, where an in-flight handshake still counts,
     * suppressing a redundant re-dial of the same peer mid-handshake.)
     */
    private NodeConnectionOutbound liveConnectionTo(NodeAddress remote) {
        final Instant now = Instant.now();
        synchronized (activeConnections) {
            for (final NodeConnectionOutbound c : activeConnections) {
                if (c.getRemoteNodeAddress().equals(remote)
                        && c.getRemoteNodeId() != null
                        && !c.isDead()
                        && !c.notLive(now)) {
                    return c;
                }
            }
        }
        return null;
    }

    /**
     * A2 §8.1: tears down this node's not-live (limbo) links to one remote. Same removal
     * discipline as {@link #evictUnusableConnections} (drop under the list monitor, close
     * outside it, instanceof guard for channel-less stubs); the removal log is the
     * per-transition one, shared with the eviction pass (spec §8.7 rate-limiting).
     */
    private void evictNotLiveConnectionsTo(NodeAddress remote) {
        final Instant now = Instant.now();
        final List<NodeConnectionOutbound> evicted = new ArrayList<>();
        synchronized (activeConnections) {
            activeConnections.removeIf(c -> {
                final boolean evict = c.getRemoteNodeAddress().equals(remote)
                        && !c.isDead()
                        && c.notLive(now);
                if (evict) {
                    evicted.add(c);
                }
                return evict;
            });
        }
        for (final NodeConnectionOutbound c : evicted) {
            final String address = c.getRemoteNodeAddress().getAddress();
            LOGGER.info("{} Evicting unusable connection to {} - ack-stale beyond the not-live period (limbo); the peer must re-dial",
                    id, address);
            if (c instanceof NodeConnectionOutboundImpl impl) {
                try {
                    impl.close();
                } catch (Throwable t) {
                    LOGGER.warn("{} Tearing down the evicted channel to {} failed", id, address, t);
                }
            }
        }
    }

    private void disconnectFromInternal(NodeConnectionOutbound connection) {
        final NodeAddress remote;
        synchronized (activeConnections) {
            remote = connection.getRemoteNodeAddress();
            // Idempotent: re-disconnecting from an already-removed connection is a no-op remove.
            activeConnections.removeIf(c -> c == connection);
        }
        LOGGER.debug("{} Disconnecting from {}", id, remote.getAddress());
        // close() is off the NodeConnectionOutbound interface: test stubs injected into
        // activeConnections are not real channels and have nothing to close.
        if (connection instanceof NodeConnectionOutboundImpl impl) {
            try {
                impl.close();
            } catch (Throwable t) {
                LOGGER.warn("{} Tearing down the channel to {} failed", id, remote.getAddress(), t);
            }
        }
    }

    /**
     * Evicts the connections this node can no longer use, from {@link #activeConnections}:
     * <ul>
     *   <li>when {@code includeDead} is true, DEAD connections ({@code isDead()}) are always
     *       evicted — a dead channel can never deliver, and lingering it keeps
     *       {@link #hasNodeConnection} reporting "already connected" forever and its stale
     *       tail poisons a new snapshot transfer (S6);</li>
     *   <li>when the auto-reconnect policy is ON, NOT-LIVE links (ack-stale beyond
     *       {@code NodeConnectionOutboundImpl.NOT_LIVE_PERIOD} — the defect-#8 "limbo" shape)
     *       and stuck-handshake links (a dial whose Introduction never completed) are
     *       evicted too, so the {@link #newConnection} "already has a connection" guard is
     *       unblocked and the channel can be replaced. The B4 wire client is the one
     *       exception: it never sends an Introduction, so it never matches (spec §8.5).</li>
     * </ul>
     *
     * <p>Policy OFF and {@code includeDead} false: a NO-OP, the flag-OFF zero-behavior-change
     * guarantee (spec §5.4). Removal mirrors {@link #disconnectFromInternal}: drop under the
     * list monitor, close OUTSIDE it, instanceof guard for channel-less stubs. Returns the
     * evicted connections (already removed and closed).
     */
    /* package-private-for-test */ List<NodeConnectionOutbound> evictUnusableConnections(boolean includeDead) {
        final boolean policyOn = autoReconnect;
        final Instant now = Instant.now();
        final List<NodeConnectionOutbound> evicted = new ArrayList<>();
        synchronized (activeConnections) {
            activeConnections.removeIf(c -> {
                final boolean dead = includeDead && c.isDead();
                // The limbo case: bound (a replica, not an unbound B4 wire client) and
                // ack-stale, OR the stuck-handshake case (A4): a dialer's re-dial that landed
                // while the peer was half-open — unbound, so the bound gate above would never
                // reach it, and evicting it is what unblocks hasNodeConnection for the pair's
                // next re-dial. The B4 wire client stays out of both (it never sends an
                // Introduction, so isStuckHandshake is false — spec §8.5). Gated entirely on
                // the policy flag, so a flag-OFF node never evicts a live-but-silent channel
                // (the documented default is preserved).
                final boolean notLive = policyOn
                        && ((c.getRemoteNodeId() != null && c.notLive(now))
                         || c.isStuckHandshake(now));
                if (dead || notLive) {
                    evicted.add(c);
                }
                return dead || notLive;
            });
        }
        for (final NodeConnectionOutbound c : evicted) {
            final String address = c.getRemoteNodeAddress().getAddress();
            final String reason = c.isDead() ? "it could never deliver"
                    : c.getRemoteNodeId() == null ? "its handshake stalled (the introduction never completed)"
                    : "ack-stale beyond the not-live period (limbo)";
            LOGGER.info("{} Evicting unusable connection to {} - {}; the peer must re-dial", id, address, reason);
            if (c instanceof NodeConnectionOutboundImpl impl) {
                try {
                    impl.close();
                } catch (Throwable t) {
                    LOGGER.warn("{} Tearing down the evicted channel to {} failed", id, address, t);
                }
            }
        }
        return evicted;
    }

    /**
     * A2 (design/AUTO-RECONNECT-SPEC.md §5.3): one tick of the re-dial policy, called right
     * after {@link #evictUnusableConnections} from the SAME two existing ticks (the
     * leader's send pass, the follower's election timeout) — no new timer, no new thread,
     * and the eviction that unblocks the re-dial runs in the same task, so the "already has
     * a connection" guard is already clear when we dial.
     *
     * <p>Flag OFF: a NO-OP — no policy, no dials (the flag-OFF zero-behavior-change
     * guarantee, spec §5.4). Flag ON: for every registered peer this node has no USABLE link
     * to (an in-flight handshake counts, so a handshake in progress never gets a redundant
     * dial), the policy's per-peer backoff decides whether a re-dial is DUE now (100 ms base
     * → 2 s cap, jitter). A usable link to a peer RESETS its backoff slot: a healed pair is
     * never re-dialed while its link holds, and a LATER loss of it starts the ramp at the
     * base again, not the cap.
     *
     * <p>A dial to a peer that is genuinely down fails and costs EXACTLY one dial per
     * backoff step — no "is the peer down?" oracle (spec §5.3: a killed peer and a split
     * peer are indistinguishable from the ack signal).
     *
     * <p>Two bounds keep the executor from freezing (spec A4, pinned in
     * AutoReconnectSteadyStateGuardTest): the connect budget (100 ms) is well under the
     * follower election timeout, so even a failed dial cannot delay a heartbeat past an
     * election (the 3 s handshake budget applies only to a peer that accepts and stalls);
     * and the fan-out cap ({@code ReconnectPolicy.MAX_DIALS_PER_TICK}) dials at most ONE
     * peer per tick, so a tick never stacks several of those blocks back to back.
     *
     * @return the connections established by this tick (empty when the flag is OFF or no
     *         re-dial is due)
     */
    /* package-private-for-test */ List<NodeConnectionOutbound> reconnectPeers() {
        if (!autoReconnect) {
            return List.of();
        }
        final List<NodeAddress> peers = clusterTopology.getTopology().stream()
                .map(NodeIdentifier::getNodeAddress)
                .filter(addr -> !addr.equals(nodeAddress))
                .distinct()
                .collect(Collectors.toList());
        final List<NodeConnectionOutbound> dialed = new ArrayList<>();
        for (final NodeAddress remote : reconnectPolicy.tick(peers, this::hasUsableConnectionTo)) {
            try {
                dialed.add(newConnection(remote));
                LOGGER.info("{} Re-dialed {} (auto-reconnect policy)", id, remote.getAddress());
            } catch (final IllegalStateException e) {
                // A non-dead connection to this peer appeared between the tick and the dial
                // (a raced accept): the live one wins the bind (spec §8.1) and the slot the
                // tick already scheduled is exactly the next attempt.
                LOGGER.debug("{} Re-dial of {} skipped - the existing link wins the bind: {}",
                        id, remote.getAddress(), e.getMessage());
            } catch (final Throwable t) {
                // Expected cost of a down peer (one dial per backoff step, spec §5.3). It
                // must NOT propagate: this tick runs inside the leader's heartbeat / the
                // follower's election-timeout task, and an escape would kill the
                // rescheduling loop.
                LOGGER.warn("{} Re-dial of {} failed (the peer is down or unreachable; the backoff schedules the next attempt): {}",
                        id, remote.getAddress(), t.toString());
            }
        }
        return dialed;
    }



    <TOut> TOut convertToFollower(int newTerm, Function<RaftNodeBehaviorFollower, TOut> fnActionWithLock) {
        behavior.close();
        final int oldTerm = behavior.term;
        rollback(oldTerm, newTerm);

        behavior = new RaftNodeBehaviorFollower(this, newTerm);
        return fnActionWithLock.apply((RaftNodeBehaviorFollower) behavior); // Do this action while the lock is held!
    }

    /**
     * Convert to a follower to vote on an incoming VoteRequest: the term advances but the log
     * is deliberately NOT rolled back. A VoteRequest carries no log contents, and per Raft
     * §5.4.1 the up-to-date rule must be evaluated against the voter's CURRENT (unmutated)
     * log: a rollback here would discard the voter's uncommitted tail (e.g. entries
     * replicated but not yet committed at partition time), turning a strictly-later log into
     * a tie and letting a stale candidate's vote be granted. This matches convertToCandidate,
     * which already omits the rollback for the same reason.
     */
    <TOut> TOut convertToFollowerForVote(int newTerm, Function<RaftNodeBehaviorFollower, TOut> fnActionWithLock) {
        behavior.close();
        behavior = new RaftNodeBehaviorFollower(this, newTerm);
        return fnActionWithLock.apply((RaftNodeBehaviorFollower) behavior); // Do this action while the lock is held!
    }

    /**
     * Convert to a follower of a new leader: close the old behavior, roll back the
     * uncommitted tail (entries the new leader may not have), start a fresh follower at
     * the leader's term and record that leader as the one we now follow. The
     * {@link AppendEntries} form is sugar over the decoupled one: it only exists so the
     * term is read off the arriving message exactly as before.
     */
    RaftNodeBehaviorFollower convertToFollowerForNewLeader(String remoteNodeId, AppendEntries appendEntries) {
        return convertToFollowerForNewLeader(remoteNodeId, appendEntries.getTerm());
    }

    /**
     * The decoupled form (SNAPSHOTS.md stage 4): the same conversion driven by an
     * {@code InstallSnapshot}, whose term is taken directly rather than read off an append
     * message. Rollback here is safe and required: a higher-term leader's snapshot
     * supersedes whatever uncommitted entries the old leader replicated to us, so they are
     * discarded (Raft §5.3 / the snapshot replaces the state).
     */
    RaftNodeBehaviorFollower convertToFollowerForNewLeader(String remoteNodeId, int newTerm) {
        behavior.close();
        final int oldTerm = behavior.term;
        rollback(oldTerm, newTerm);

        behavior = new RaftNodeBehaviorFollower(this, newTerm);
        ((RaftNodeBehaviorFollower) behavior).setLeaderId(remoteNodeId);
        LOGGER.info("{} Changed leader to {}", id, remoteNodeId);

        return (RaftNodeBehaviorFollower) behavior;
    }

    RaftNodeBehaviorCandidate convertToCandidate(int newTerm) {
        behavior.close();
        // Intentionally no rollback here — see convertToFollowerForVote.

        behavior = new RaftNodeBehaviorCandidate(this, newTerm);
        return (RaftNodeBehaviorCandidate) behavior;
    }

    RaftNodeBehaviorLeader convertToLeader() {
        behavior.close();

        final int term = behavior.term;
        final CompletableFuture<Void> catchUp = new CompletableFuture<>();
        behavior = new RaftNodeBehaviorLeader(this, term, catchUp);
        // Start the catch-up ONLY after the behavior assignment: the executor's
        // happens-before edge (task submitted after the write) is what lets the task see
        // the leader behavior. Submitting before the assignment lets the task read the
        // stale previous behavior — the applyFetched role check then degrades a valid
        // catch-up (and a step-down check against the wrong behavior is unsound).
        if (!leaderCatchup) {
            // Opted OUT (-Dnode.leaderCatchup=false): no fan-out, no fetch — the takeover
            // is bit-identical to the pre-feature one.
            catchUp.complete(null);
        } else {
            final CompletableFuture<Void> fanOut = startLeaderCatchup();
            fanOut.whenComplete((ignored, error) -> {
                // The degrade point (spec §3/§11.4/§11.5): logged, the gate is still
                // settled, the leader stays leader — a read chained behind it cannot hang.
                if (error != null) {
                    LOGGER.warn("{} Leader catch-up degraded ({}: {}) — proceeding with the leader's own committed point",
                            id, error.getClass().getSimpleName(), error.getMessage());
                }
                catchUp.complete(null);
            });
        }
        return (RaftNodeBehaviorLeader) behavior;
    }

    // The takeover's degrade wrapper (spec §3/§11.4/§11.5): a synchronous throw out of the
    // fan-out setup becomes a failed future — the leader stays leader, a chained read
    // cannot hang — instead of escaping convertToLeader() and sinking the takeover.
    private CompletableFuture<Void> startLeaderCatchup() {
        try {
            return runLeaderCatchup();
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    // LEADER-CATCHUP (2026-12-21, LEADER-CATCHUP-SPEC.md §3–§4): the once-per-takeover
    // catch-up. Query every peer for its committed point (StateRequest — a pure read on
    // the responder side, so the §8.6 standing rule holds by construction), take M = the
    // highest committed point seen, and when it is ahead of ours fetch [C+1..M] from the
    // first holder that covers the range. Every failure shape (no responders, no
    // coverage, a mid-flight step-down) degrades to proceeding with our own C — the
    // documented residual — and never steps down; the future always settles, so a read
    // chained behind it cannot hang.
    private CompletableFuture<Void> runLeaderCatchup() {
        // C — our committed point. A fresh log (nothing committed) has nothing to catch
        // up to on the index axis.
        final TermIndex committed = logs.getCommittedTermIndex();
        if (committed == null) {
            return CompletableFuture.completedFuture(null);
        }
        // (2) The committed-point query fan-out. Each future is bounded by the state-stage
        // peer deadline (CATCHUP_STATE_STAGE_DEADLINE_MS) — NOT the 5 s request timeout: a
        // dead peer must not hold the gate hostage for its full timeout (the getLeader
        // EAGER SETTLE shape). A non-responding peer is simply absent from the answers (the
        // getLeader shape) and must not sink the whole query — the wedged-laggard shape.
        final List<NodeConnectionOutbound> peers;
        synchronized (activeConnections) {
            peers = List.copyOf(activeConnections);
        }
        if (peers.isEmpty()) {
            LOGGER.info("{} Leader catch-up: no peer connections — proceeding with committed {}", id, committed);
            return CompletableFuture.completedFuture(null);
        }
        final List<CompletableFuture<StateResponse>> stateFutures = peers.stream()
                .map(peer -> {
                    // A peer that throws synchronously (a closing channel, a stub) is a
                    // non-responder — the same degrade as a timed-out peer — not an
                    // exception that escapes convertToLeader() and sinks the takeover.
                    try {
                        return peer.sendStateRequest(new StateRequest());
                    } catch (RuntimeException e) {
                        final CompletableFuture<StateResponse> failed = new CompletableFuture<>();
                        failed.completeExceptionally(e);
                        return failed;
                    }
                })
                .map(future -> future.orTimeout(CATCHUP_STATE_STAGE_DEADLINE_MS, TimeUnit.MILLISECONDS)
                        .handle((response, failure) -> response))
                .collect(Collectors.toList());
        return AsyncUtilities.sequence(stateFutures)
                .thenComposeAsync(stateResponses -> {
                    // M = the highest committed point among the responders; self is the
                    // floor. The term axis of the wire point is informational, the index
                    // axis is the wire.
                    TermIndex best = committed;
                    for (final StateResponse response : stateResponses) {
                        if (response == null || response.getCommittedTermIndex() == null) {
                            continue;
                        }
                        final TermIndex candidate = new TermIndex(
                                response.getCommittedTermIndex().getTerm(),
                                response.getCommittedTermIndex().getIndex());
                        if (candidate.compareTo(best) > 0) {
                            best = candidate;
                        }
                    }
                    if (best.compareTo(committed) <= 0) {
                        // The holders-down shape (spec §3): the committed data is on peers
                        // that are not reachable. Proceed — liveness preserved, the
                        // documented #7/H2 residual accepted.
                        LOGGER.info("{} Leader catch-up: no reachable peer committed beyond {} — proceeding",
                                id, committed);
                        return CompletableFuture.completedFuture(null);
                    }
                    LOGGER.info("{} Leader catch-up: reachable peers committed to {} (leader at {}) — fetching [{}..{}]",
                            id, best, committed, committed.getIndex() + 1, best.getIndex());
                    return fetchAndApply(committed, best, peers, stateResponses);
                }, nodeExecutor);
    }

    private CompletableFuture<Void> fetchAndApply(TermIndex committed, TermIndex best,
                                                  List<NodeConnectionOutbound> peers,
                                                  List<StateResponse> stateResponses) {
        // Candidates: the responders at or above M. The coverage decision belongs to the
        // holder — a compacted holder answers covered=false honestly (§11.4), an
        // un-upgraded peer just times out (§11.5), and neither should hold the answer
        // hostage to the others: fan out and take the first covered=true (the getLeader
        // eager-settle shape).
        final List<NodeConnectionOutbound> candidates = new ArrayList<>();
        for (int i = 0; i < peers.size(); i++) {
            final StateResponse response = stateResponses.get(i);
            if (response != null && response.getCommittedTermIndex() != null
                    && response.getCommittedTermIndex().getIndex() >= best.getIndex()) {
                candidates.add(peers.get(i));
            }
        }
        if (candidates.isEmpty()) {
            throw new IllegalStateException("no reachable holder is at the committed point "
                    + best.getIndex());
        }
        // The from-point's term is meaningless (the holder serves by index axis); 0 says
        // so. to carries M's real term.
        final LogFetchRequest fetch = new LogFetchRequest(
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(0, committed.getIndex() + 1),
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(best.getTerm(), best.getIndex()));
        // The fetch stage keeps the full request timeout (CATCHUP_FETCH_STAGE_TIMEOUT_MS,
        // matching NodeRequests' 5 s cancellation) — NOT the state stage's 500 ms: the
        // holder answers from its log, and under storm load that response can arrive
        // 500 ms–5 s late. Bounding it at the state stage's pace is the 2026-12-22
        // endurance-storm RED (a live holder missed at the 500 ms mark, the takeover
        // proceeded with a lower point, 23 keys stale). A candidate that dies between its
        // state answer and its fetch answer degrades to a non-responding candidate (the
        // covered/all-settle logic handles the exceptional future).
        final List<CompletableFuture<LogFetchResponse>> fetchFutures = candidates.stream()
                .map(peer -> peer.sendLogFetchRequest(fetch)
                        .orTimeout(CATCHUP_FETCH_STAGE_TIMEOUT_MS, TimeUnit.MILLISECONDS))
                .collect(Collectors.toList());
        final CompletableFuture<LogFetchResponse> covered = new CompletableFuture<>();
        for (final CompletableFuture<LogFetchResponse> future : fetchFutures) {
            future.whenComplete((response, failure) -> {
                if (failure == null && response != null && isUsableFetch(response, committed, best)
                        && covered.complete(response)) {
                    return;
                }
                if (covered.isDone()) {
                    return;
                }
                if (fetchFutures.stream().allMatch(CompletableFuture::isDone)) {
                    covered.completeExceptionally(new IllegalStateException(
                            "no reachable holder covered the committed range ["
                                    + (committed.getIndex() + 1) + ".." + best.getIndex() + "]"));
                }
            });
        }
        final CompletableFuture<Void> applied =
                covered.thenComposeAsync(response -> applyFetched(committed, best, response), nodeExecutor);
        // LEADER-CATCHUP §4 (compaction-edge fallback, 2026-12-22): the entries path
        // failed — no holder could serve [C+1..M] as log entries (its log is compacted
        // past `C+1`). But a compacted holder still HOLDS that committed state in memory
        // (it applied it): the first responder whose applied position reached M offers it,
        // and the leader adopts it — the follower install path minus the disk write.
        return applied.handle((ignored, error) -> {
            if (error == null) {
                return CompletableFuture.<Void>completedFuture(null);
            }
            final LogFetchResponse holder = fetchFutures.stream()
                    .filter(f -> f.isDone() && !f.isCompletedExceptionally())
                    .map(CompletableFuture::join)
                    .filter(r -> r != null && r.getSnapshotPayload() != null
                            && r.getSnapshotAppliedIndex() >= best.getIndex())
                    .findFirst()
                    .orElse(null);
            if (holder == null) {
                return CompletableFuture.<Void>failedFuture(error);
            }
            final CompletableFuture<Void> adopted = new CompletableFuture<>();
            CompletableFuture.runAsync(() -> {
                try {
                    adoptFromSnapshot(committed, best, holder);
                    adopted.complete(null);
                } catch (RuntimeException e) {
                    adopted.completeExceptionally(e);
                }
            }, nodeExecutor);
            return adopted;
        })
        .thenCompose(future -> future);
    }

    /**
     * The compaction-edge fallback (spec §4, endurance-storm #7): adopt the reachable
     * holder's in-memory state, re-anchoring log, state machine, and committed point to
     * its boundary — the exact S4 sequence the follower uses to install a leader's
     * snapshot (adopt state first, compact the log second), driven by the catching-up
     * leader. No {@code FileSnapshotStore} save: the state lives and stays in memory
     * (disk-write-free by constraint; a leader crash before its next compaction reverts
     * to its own durable boundary — the documented trade).
     */
    private void adoptFromSnapshot(TermIndex committed, TermIndex best, LogFetchResponse response) {
        // A mid-catch-up step-down discards the in-progress adopt (spec §9): the same
        // race-free check as applyFetched — a role change is a node-executor task.
        if (behavior.state != NodeStates.LEADER) {
            LOGGER.info("{} Leader catch-up: stepped down mid-fetch — discarding the snapshot state", id);
            return;
        }
        final Object payload;
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(response.getSnapshotPayload()))) {
            payload = ois.readObject();
        } catch (Exception e) {
            throw new IllegalStateException("the holder's snapshot state is not deserializable", e);
        }
        if (!(payload instanceof Snapshot snapshot)) {
            throw new IllegalStateException("the holder's snapshot state of type "
                    + (payload == null ? "null" : payload.getClass().getName()) + " is not adoptable");
        }
        if (snapshot.index() < best.getIndex()) {
            throw new IllegalStateException("the holder's snapshot is at " + snapshot.index()
                    + ", below the committed point " + best.getIndex());
        }
        // Truncate-first (spec §11.2), as applyFetched: discard our uncommitted tail
        // (never client-acked here — an entry acked anywhere was committed by a quorum,
        // hence inside [C+1..M] and already reflected in the adopted state).
        logs.rollback();
        // S4 order: adopt the state machine FIRST, then compact the log to the boundary.
        final int boundaryTerm = (int) snapshot.term();
        final long boundaryIndex = snapshot.index();
        eventBus.publish(new SnapshotInstalled(boundaryTerm, boundaryIndex, payload));
        logs.compact(new TermIndex(boundaryTerm, boundaryIndex), payload);
        // compact does not advance committed (it refuses past it, which holds: C < boundary);
        // the boundary is now the tail, so committing to it is exactly the catch-up.
        logs.commit(new TermIndex(boundaryTerm, boundaryIndex));
        LOGGER.info("{} Leader catch-up: adopted the holder's snapshot state ({} entries, committed {} -> {})",
                id, snapshot.size(), committed, new TermIndex(boundaryTerm, boundaryIndex));
    }

    private CompletableFuture<Void> applyFetched(TermIndex committed, TermIndex best, LogFetchResponse response) {
        // A mid-catch-up step-down discards the in-progress fetch (spec §9): a role
        // change is itself a node-executor task, so this check immediately before the
        // first mutation is race-free.
        if (behavior.state != NodeStates.LEADER) {
            LOGGER.info("{} Leader catch-up: stepped down mid-fetch — discarding the fetched range", id);
            return CompletableFuture.completedFuture(null);
        }
        if (!response.isCovered()) {
            // Combined fetch: snapshot at applied A < M plus trailing (A+1..M].
            return applySnapshotPlusTrailing(committed, best, response);
        }
        // Honest coverage — do not trust covered alone (§11.4): the served count must
        // be exactly [C+1..M], contiguous from C+1.
        final int expected = (int) (best.getIndex() - committed.getIndex());
        if (response.getEntries().size() != expected) {
            throw new IllegalStateException("holder served " + response.getEntries().size()
                    + " entries for [" + (committed.getIndex() + 1) + ".." + best.getIndex() + "]");
        }
        requireContiguous(response.getEntries(), committed.getIndex() + 1, best.getIndex());
        // Truncate-first (spec §11.2): discard our own uncommitted tail (never
        // client-acked; the committed prefix wins), then append the fetched range. The
        // append-path guard holds by commit monotonicity and ISEs loudly if that
        // invariant is ever broken — it must fail loudly, not silently.
        logs.rollback();
        for (final AppendEntries.RaftLog entry : response.getEntries()) {
            logs.appendLog(new TermIndex(entry.getTermIndex().getTerm(), entry.getTermIndex().getIndex()),
                    entry.getEntry());
        }
        // The full commit sequence — apply-then-acknowledge, exactly as the quorum path.
        final List<RaftLog<?>> newlyCommitted = logs.commit(best);
        eventBus.publish(new LogsCommitted(newlyCommitted));
        logs.notifyCommitted(newlyCommitted);
        LOGGER.info("{} Leader catch-up: committed advanced {} -> {} ({} entries adopted)",
                id, committed, best, newlyCommitted.size());
        return CompletableFuture.completedFuture(null);
    }

    /** A usable fetch: full entry coverage, or a snapshot at A < M plus a contiguous (A+1..M] tail. */
    private static boolean isUsableFetch(LogFetchResponse response, TermIndex committed, TermIndex best) {
        if (response.isCovered()) {
            return true;
        }
        if (response.getSnapshotPayload() == null) {
            return false;
        }
        final long applied = response.getSnapshotAppliedIndex();
        if (applied < committed.getIndex() || applied >= best.getIndex()) {
            return false;
        }
        try {
            requireContiguous(response.getEntries(), applied + 1, best.getIndex());
            return true;
        } catch (IllegalStateException e) {
            return false;
        }
    }

    private static void requireContiguous(List<AppendEntries.RaftLog> entries, long firstIndex, long lastIndex) {
        if (entries.size() != lastIndex - firstIndex + 1) {
            throw new IllegalStateException("holder served " + entries.size()
                    + " entries for [" + firstIndex + ".." + lastIndex + "]");
        }
        for (int i = 0; i < entries.size(); i++) {
            if (entries.get(i).getTermIndex().getIndex() != firstIndex + i) {
                throw new IllegalStateException("holder served a non-contiguous range at position "
                        + i + " for [" + firstIndex + ".." + lastIndex + "]");
            }
        }
    }

    private CompletableFuture<Void> applySnapshotPlusTrailing(TermIndex committed, TermIndex best,
                                                              LogFetchResponse response) {
        if (behavior.state != NodeStates.LEADER) {
            LOGGER.info("{} Leader catch-up: stepped down mid-fetch — discarding the combined snapshot", id);
            return CompletableFuture.completedFuture(null);
        }
        final long applied = response.getSnapshotAppliedIndex();
        requireContiguous(response.getEntries(), applied + 1, best.getIndex());
        final Object payload;
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(response.getSnapshotPayload()))) {
            payload = ois.readObject();
        } catch (Exception e) {
            throw new IllegalStateException("the holder's combined snapshot state is not deserializable", e);
        }
        if (!(payload instanceof Snapshot snapshot)) {
            throw new IllegalStateException("the holder's combined snapshot state of type "
                    + (payload == null ? "null" : payload.getClass().getName()) + " is not adoptable");
        }
        if (snapshot.index() != applied || applied < committed.getIndex() || applied >= best.getIndex()) {
            throw new IllegalStateException("the holder's combined snapshot is at " + snapshot.index()
                    + " (reported applied " + applied + "), outside [" + committed.getIndex() + ".." + best.getIndex() + ")");
        }
        // Truncate-first (spec §11.2), as applyFetched/adoptFromSnapshot: discard our
        // uncommitted tail (never client-acked here), then S4 order — adopt the state
        // first, compact to its boundary, append the trailing entries, commit to M.
        logs.rollback();
        final TermIndex boundary = new TermIndex((int) snapshot.term(), snapshot.index());
        eventBus.publish(new SnapshotInstalled(boundary.getTerm(), boundary.getIndex(), payload));
        logs.compact(boundary, payload);
        for (final AppendEntries.RaftLog entry : response.getEntries()) {
            logs.appendLog(new TermIndex(entry.getTermIndex().getTerm(), entry.getTermIndex().getIndex()),
                    entry.getEntry());
        }
        final List<RaftLog<?>> newlyCommitted = logs.commit(best);
        eventBus.publish(new LogsCommitted(newlyCommitted));
        logs.notifyCommitted(newlyCommitted);
        LOGGER.info("{} Leader catch-up: adopted holder snapshot at {} plus {} trailing entries, committed {} -> {}",
                id, boundary, response.getEntries().size(), committed, best);
        return CompletableFuture.completedFuture(null);
    }



    @Override
    public String getId() {
        return id;
    }

    @Override
    public NodeAddress getNodeAddress() {
        return nodeAddress;
    }

    @Override
    public CompletableFuture<TermIndex> getCurrentTermIndex() {
        return CompletableFuture.supplyAsync(() -> {
            // Return the sample pinned by the most recent getNodeState() read if this
            // node was observed as LEADER at that instant: it is the term/index that
            // BELONGS to that observation, not whatever the live behavior holds by the
            // time this task runs (a conversion may have landed between the two tasks).
            // Consume it so a later standalone read -- which is asked for the LIVE
            // position, e.g. a catch-up or log-length check -- is not served stale data.
            final TermIndex pinned = pendingLeaderTermIndex;
            if (pinned != null) {
                pendingLeaderTermIndex = null;
                return pinned;
            }
            return new TermIndex(behavior.term, logs.getCurrentTermIndex().getIndex());
        }, nodeExecutor);
    }

    @Override
    public CompletableFuture<TermIndex> getCommittedTermIndex() {
        return CompletableFuture.supplyAsync(logs::getCommittedTermIndex, nodeExecutor);
    }

    @Override
    public CompletableFuture<Void> start() {
        return CompletableFuture.runAsync(this::startInternal, nodeExecutor);
    }

    @Override
    public CompletableFuture<Void> stop() {
        return CompletableFuture.runAsync(this::stopInternal, nodeExecutor);
    }

    @Override
    public CompletableFuture<NodeStates> getNodeState() {
        return CompletableFuture.supplyAsync(() -> {
            final NodeStates state = behavior.state;
            // Sample the TermIndex in the SAME executor task as the state, so the pair
            // a reader collects from state + the immediate term read describes one
            // observation. Only a LEADER sample is pinned: for non-leaders the live
            // term read is the correct (and expected) answer for catch-up/bookkeeping,
            // and no assertion derives a term from a non-leader's state.
            pendingLeaderTermIndex = state == NodeStates.LEADER
                    ? new TermIndex(behavior.term, logs.getCurrentTermIndex().getIndex())
                    : null;
            return state;
        }, nodeExecutor);
    }

    @Override
    public CompletableFuture<List<NodeIdentifier>> getKnownNodes() {
        return CompletableFuture.supplyAsync(clusterTopology::getTopology, nodeExecutor);
    }


    @Override
    public CompletableFuture<List<NodeConnectionOutbound>> connectWithTopology() {
        return CompletableFuture.supplyAsync(this::newTopologyConnections, nodeExecutor);
    }

    @Override
    public CompletableFuture<NodeConnectionOutbound> connectTo(NodeAddress nodeAddress) {
        return CompletableFuture.supplyAsync(() -> newConnection(nodeAddress), nodeExecutor);
    }

    @Override
    public CompletableFuture<NodeConnectionOutbound> acceptConnection(ChannelMiddleware.ChannelSide incoming) {
        return CompletableFuture.supplyAsync(() -> onNewConnection(incoming), nodeExecutor);
    }

    @Override
    public CompletableFuture<Void> disconnectFrom(NodeConnectionOutbound connection) {
        return CompletableFuture.runAsync(() -> disconnectFromInternal(connection), nodeExecutor);
    }

    @Override
    public CompletableFuture<Optional<StateResponse>> getLeader() {
        // PEER-TOLERANT (JEPSEN.md §6 hardening, 2026-12-09): the leader query is the same
        // StateRequest fan-out as getClusterNodeStates(); a non-responding connection — a
        // killed peer still sitting in activeConnections, or a client side that never
        // answers a StateRequest — is simply absent from the answers, and the leader is
        // resolved from the responders (plus our own state).
        //
        // EAGER SETTLE (S1 canary fix): the moment any responder reports LEADER we settle —
        // holding the answer hostage to the slowest fanned-out future is what stalled the
        // canary read behind a killed peer's 5 s request timeout. A leader answer is unique
        // per term; the highest-term one seen wins (a stale self-proclaimed leader is at
        // worst a wasted redirect: it cannot commit without quorum, and the client rotates
        // on the typed failure). Only when NO responder is a leader do we wait for every
        // future to settle (each bounded by the 5 s request timeout) and resolve empty.
        return CompletableFuture.completedFuture(null)
                .thenComposeAsync(_void -> {
                    final StateResponse self = behavior.getStateResponse(new StateRequest());
                    if (self.getState().equals(NodeStates.LEADER)) {
                        // Self IS the leader — the unique answer; no fan-out needed.
                        return CompletableFuture.completedFuture(Optional.of(self));
                    }
                    final List<CompletableFuture<StateResponse>> futures = activeConnections.stream()
                            .map(c -> c.sendStateRequest(new StateRequest()))
                            .collect(Collectors.toList());
                    final CompletableFuture<Optional<StateResponse>> result = new CompletableFuture<>();
                    if (futures.isEmpty()) {
                        result.complete(Optional.empty());
                        return result;
                    }
                    final AtomicReference<StateResponse> bestLeader = new AtomicReference<>();
                    for (final CompletableFuture<StateResponse> future : futures) {
                        future.whenComplete((response, failure) -> {
                            if (failure == null && response != null
                                    && response.getState().equals(NodeStates.LEADER)) {
                                bestLeader.updateAndGet(current -> current == null
                                        || response.getTerm() > current.getTerm()
                                        ? response : current);
                            }
                            if (result.isDone()) {
                                return;
                            }
                            final StateResponse leader = bestLeader.get();
                            if (leader != null) {
                                // A leader has answered — settle now, without the stragglers.
                                result.complete(Optional.of(leader));
                            } else if (futures.stream().allMatch(CompletableFuture::isDone)) {
                                // No responder is a leader, and none is left to answer:
                                // resolve empty (self is not a leader by the check above).
                                result.complete(Optional.empty());
                            }
                        });
                    }
                    return result;
                }, nodeExecutor);
    }

    @Override
    public CompletableFuture<List<StateResponse>> getClusterNodeStates() {
        return CompletableFuture.completedFuture(null)
                .thenComposeAsync(_void -> {
                    final List<CompletableFuture<StateResponse>> futures = activeConnections.stream()
                            .map(c -> c.sendStateRequest(new StateRequest()))
                            .collect(Collectors.toList());

                    return AsyncUtilities.sequence(futures)
                            .thenApplyAsync(stateResponses -> {
                                // Add self into the response list
                                stateResponses.add(behavior.getStateResponse(new StateRequest()));
                                return stateResponses;
                            }, nodeExecutor);
                }, nodeExecutor);
    }

    @Override
    public void setSnapshotSupplier(Supplier<Object> snapshotSupplier) {
        this.snapshotSupplier = snapshotSupplier;
    }

    @Override
    public void setBackgroundSnapshotCapture(BackgroundSnapshotCapture capture) {
        this.backgroundSnapshotCapture = capture;
    }

    @Override
    public BackgroundSnapshotCapture backgroundSnapshotCapture() {
        return backgroundSnapshotCapture;
    }

    @Override
    public void setSnapshotStore(SnapshotStore snapshotStore) {
        this.snapshotStore = snapshotStore;
    }

    @Override
    public SnapshotStore snapshotStore() {
        return snapshotStore;
    }

    @Override
    public void setAutoReconnect(boolean enabled) {
        this.autoReconnect = enabled;
    }

    @Override
    public boolean autoReconnect() {
        return autoReconnect;
    }

    @Override
    public void setReadIndex(boolean enabled) {
        this.readIndex = enabled;
    }

    @Override
    public boolean readIndex() {
        return readIndex;
    }

    @Override
    public void setLeaderCatchup(boolean enabled) {
        this.leaderCatchup = enabled;
    }

    @Override
    public boolean leaderCatchup() {
        return leaderCatchup;
    }

    @Override
    public void setElectionTimeoutRange(int minMs, int maxMs) {
        if (minMs < 1 || maxMs <= minMs) {
            return; // invalid range: keep the current band
        }
        electionTimeoutMinMs = minMs;
        electionTimeoutMaxMs = maxMs;
    }

    @Override
    public int electionTimeoutMinMs() {
        return electionTimeoutMinMs;
    }

    @Override
    public int electionTimeoutMaxMs() {
        return electionTimeoutMaxMs;
    }

    int nextElectionTimeoutMs() {
        final int min = electionTimeoutMinMs;
        final int max = electionTimeoutMaxMs;
        if (min < 1 || max <= min) {
            return 600 + random.nextInt(301);
        }
        return min + random.nextInt(max - min + 1);
    }

    @Override
    public EventBus getEventBus() {
        return eventBus;
    }

    @Override
    public Supplier<Object> snapshotSupplier() {
        return snapshotSupplier;
    }

    @Override
    public void setCacheReader(Function<String, Object> cacheReader) {
        this.cacheReader = cacheReader;
    }

    @Override
    public Function<String, Object> cacheReader() {
        return cacheReader;
    }

    @Override
    public void setCacheTtlReader(Function<String, Long> cacheTtlReader) {
        this.cacheTtlReader = cacheTtlReader;
    }

    @Override
    public Function<String, Long> cacheTtlReader() {
        return cacheTtlReader;
    }

    @Override
    public void setCacheKeyScanner(Function<com.github.jocull.raftcache.lib.data.KeyScanQuery,
            com.github.jocull.raftcache.lib.data.KeyScanPage> cacheKeyScanner) {
        this.cacheKeyScanner = cacheKeyScanner;
    }

    @Override
    public Function<com.github.jocull.raftcache.lib.data.KeyScanQuery,
            com.github.jocull.raftcache.lib.data.KeyScanPage> cacheKeyScanner() {
        return cacheKeyScanner;
    }

    @Override
    public <T> CompletableFuture<RaftLog<T>> submit(T entry) {
        return CompletableFuture.completedFuture(null)
                .thenComposeAsync(x -> {
                    if (behavior.state != NodeStates.LEADER) {
                        throw new IllegalStateException("Not currently a leader! Instead " + behavior.state);
                    }

                    return logs.appendFutureLog(behavior.term, entry);
                }, nodeExecutor);
    }

}
