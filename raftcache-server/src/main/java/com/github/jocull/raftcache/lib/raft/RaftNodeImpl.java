package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.AsyncUtilities;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.Introduction;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.topology.ClusterTopology;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import com.github.jocull.raftcache.lib.topology.TopologyDiscovery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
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

    // Auto-reconnect (transport liveness) policy, design/AUTO-RECONNECT-SPEC.md §5.4.
    // ON BY DEFAULT (A5): bound connections that are not-live (dead, or ack-stale beyond
    // NOT_LIVE_PERIOD, or stuck in an incomplete handshake) are evicted by the node so they
    // can be replaced and re-dialed (A1 eviction; A2 re-dial) — a healed split re-links
    // without operator action. When explicitly set to false the documented "a dead channel
    // stays dead" behavior is preserved exactly (the leader evicts only dead connections; a
    // limbo channel — isDead() false but never delivering — is never evicted, the
    // NETWORKING.md §6.1 gap).
    // volatile: set from outside the node executor (the harness / facade), read on it.
    private volatile boolean autoReconnect = true;
    // READ-INDEX (design/READ-INDEX-SPEC.md §5.5): the flag-gated read path. Default true —
    // the A4 gate (spec §6) passed, so reads are served by the fresh quorum-confirmation
    // round + local committed state (no per-read log entry). Opt OUT per node JVM with
    // -Dnode.readIndex=false (the reads-via-Raft log-entry path, JEPSEN.md §6) — same -D
    // convention as autoReconnect.
    private volatile boolean readIndex = true;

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

        // SEED (SNAPSHOTS.md stage 6b): before the follower begins replaying the log,
        // re-adopt any snapshot we persisted into the state machine (via the same
        // SnapshotInstalled event the follower install path publishes, so the
        // state-machine bridge is the single adopter) and compact the log to that
        // boundary. The order mirrors an install (S4): adopt first, then compact -- and,
        // as on the install path, a failed reload leaves the log untouched so no entries
        // are lost. Runs on the node executor (start() schedules us there), before the
        // follower behavior is constructed, so no replay has started yet.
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
        // Stopping the node stops any timers and resets the term back to a beginning state
        behavior.close();
        behavior = new RaftNodeBehaviorFollowerInitial(this);
        // MEMBERSHIP.md stage 2: unsubscribe the fold before the executor dies (ordering
        // vs. bus publishers on other nodes), without touching the shutdown block above.
        membershipFold.close();
        // Close the channels THIS node owns before its executor dies. A node-initiated close
        // lands the peer's reader in the loop's "shutdown, not failure" path
        // (SocketChannelMiddleware: EOF / SocketException), so channel recycling no longer
        // depends on a dispatch into a dying executor throwing RejectedExecutionException at
        // the delivering reader thread (the former "MEGA WEIRD" teardown path). This runs on
        // the very task about to shut the pool down, but disconnectFromInternal is idempotent,
        // swallows close failures, and close() touches only the channel -- not the executor --
        // so it is safe here while the executor is still alive.
        final List<NodeConnectionOutbound> connections;
        synchronized (activeConnections) {
            connections = List.copyOf(activeConnections);
        }
        for (NodeConnectionOutbound connection : connections) {
            disconnectFromInternal(connection);
        }
        // stop is TERMINAL: nodeExecutor is created once in the constructor as a one-shot pool,
        // so after this any later start() re-submits into a shut-down executor and fails. A node
        // cannot be restarted once stopped -- that is an accepted, deliberate constraint, now
        // stated here instead of flagged as "MEGA WEIRD".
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

    @Deprecated // TODO: this should be consolidated somewhere else
    private void rollback(int oldTerm, int newTerm) {
        final TermIndex previousIndex = logs.getCurrentTermIndex();
        final List<RaftLog<?>> rollback = logs.rollback();
        final TermIndex newIndex = logs.getCurrentTermIndex();
        LOGGER.info("{} Rolling back {} logs from term {} -> {}, index {} -> {}",
                id, rollback.size(), oldTerm, newTerm, previousIndex, newIndex);
    }

    // region Connection handling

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
        // TODO: Optimize.
        //  New connections could be made in the background and then joined with the main executor thread safely.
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
        // TODO: Optimize.
        //  New connections could be made in the background and then joined with the main executor thread safely.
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
        // A5 policy fix (design/AUTO-RECONNECT-SPEC.md §8.1, the reach-out liveness
        // defect): the double-dial reconciliation used to run HERE, at accept time, keyed
        // on the presented socket address — and a presented address is untrustworthy. The
        // wire test client presents a NON-target member's address as its own
        // (ClientBWireServiceTest.openClient), and the B4 production client presents its
        // OWN bound address: when this node happened to hold a live link to the presented
        // address, the accept-time close tore down a live CLIENT (its PUT died, 7/7 RED),
        // and it could equally strand a racing member re-dial. Every incoming is therefore
        // ACCEPTED now, unconditionally — flag ON or OFF (the flag-OFF shape is the pure
        // accept, so zero behavior change, spec §5.4).
        //
        // The §8.1 reconciliation itself moved to BIND time, where the only trustworthy
        // identity on the channel is available: the Introduction's sender. See
        // {@link #reconcileIncomingBind} (invoked from RaftNodeBehavior#onIntroduction):
        // only a connection that introduces a MEMBER can trigger it, so clients (no
        // Introduction, unbound) are never closed, never evicted.
        LOGGER.debug("{} Incoming connection from {}", id, incoming.getAddress());
        final NodeConnectionOutbound connection = new NodeConnectionOutboundImpl(
                fnReceiver -> CompletableFuture.runAsync(() -> fnReceiver.accept(behavior), nodeExecutor),
                incoming);
        activeConnections.add(connection);
        return connection;
    }

    /**
     * A5 policy fix (design/AUTO-RECONNECT-SPEC.md §8.1, the bind-time reconciliation) —
     * the double-dial race, resolved where the identity is trustworthy: the
     * {@code presented} address is the member the sender's Introduction names (the
     * sender of the Introduction is the one fact a channel cannot forge, unlike the
     * socket address it presented at accept time). Invoked from
     * {@code RaftNodeBehavior#onIntroduction} BEFORE the bind, on the node executor,
     * against this node's existing links to that member:
     * <ul>
     *   <li>THE LIVE ONE WINS THE BIND: an existing WORKING link (bound, not dead, not
     *       not-live — {@link #liveConnectionTo}) is kept; the redundant incoming is
     *       torn down WITHOUT a reply or a bind (the dialer's side then sees EOF, its
     *       own backoff re-dials, and the pair converges on the live channel — the
     *       pre-A5 accept-time close, same effect, right key).</li>
     *   <li>INCOMING SUPERSEDES A NOT-LIVE OUTBOUND: a limbo link to the member (acked
     *       then silent beyond the not-live period) is torn down so the fresh link —
     *       which just proved a path — wins the bind ({@link #evictNotLiveConnectionsTo}).</li>
     *   <li>AN IN-FLIGHT HANDSHAKE NEVER WINS AND IS NEVER EVICTED (the 2026-12-17
     *       staging ping-pong breaker, pinned in AutoReconnectRedialTest): a
     *       never-acked, still-handshaking outbound is neither "live" (the bound
     *       requirement) nor notLive (the never-acked guard) — it is left alone and the
     *       incoming is accepted alongside it; the pair converges the same bounded way.</li>
     * </ul>
     *
     * <p>Flag OFF: a no-op returning {@code true} — the pre-existing "incoming is
     * simply bound, nothing is touched" behavior is preserved exactly (spec §5.4).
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
     * interface default). A never-acked, in-flight handshake link counts (its
     * {@code lastEntriesAcknowledged} is the epoch and the stuck-handshake branch of
     * {@code notLive} has not yet elapsed), so a handshake in progress already suppresses
     * a redundant re-dial of the same peer — but only while it is in flight: a handshake
     * STALLED beyond the not-live period (the A4 half-open re-dial shape) is not usable,
     * which is what lets the policy schedule the pair's next re-dial instead of blocking on
     * the zombie forever.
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
     * <p>The bound requirement is the double-dial ping-pong breaker (observed 2026-12-17,
     * A3 staging): when BOTH sides of a pair re-dial, each side holds its own
     * never-acknowledged, still-handshaking outbound while the peer's fresh dial arrives as
     * the incoming. If an in-flight handshake counted as "live", each side closed the
     * peer's fresh link ("the live one wins the bind") — both links died, both sides
     * re-dialed, and the pair looped forever without ever completing a handshake. A
     * never-acked link is not a working link; the incoming — which proves a path the peer
     * just dialed — is at least as good and is therefore accepted. The in-flight outbound
     * is left alone (the A1 predicate still protects it from limbo eviction) and either
     * binds or dies on its own; any duplicate a racing handshake leaves behind is cleaned
     * by the existing dead/limbo discipline, so the pair converges within one not-live
     * period + one dial step (bounded, spec §8.1). Note {@link #hasUsableConnectionTo} is
     * UNCHANGED: an in-flight handshake still counts as usable THERE, suppressing a
     * redundant re-dial of the same peer mid-handshake.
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
        // close() is an implementation-level teardown kept deliberately off the four-line
        // NodeConnectionOutbound interface (NodeConnectionOutboundImpl), so connections that
        // are not real channels -- the test stubs injected into activeConnections to drive
        // the send path -- have nothing to close and are skipped, not cast to a class they
        // never were (that cast threw a ClassCastException, WARN-logged, for every stub
        // when stopInternal walked the list).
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
     *   <li>When {@code includeDead} is true, DEAD connections ({@code isDead()}) are always
     *       evicted — the leader's pre-existing behavior (a dead channel can never deliver, and
     *       lingering it keeps {@link #hasNodeConnection} reporting "already connected" forever
     *       and its stale tail poisons a new snapshot transfer — S6).</li>
     *   <li>When the auto-reconnect policy is ON, bound connections that are NOT-LIVE
     *       (dead, or that have acknowledged and then gone silent beyond
     *       {@code NodeConnectionOutboundImpl.NOT_LIVE_PERIOD} — the defect-#8 "limbo" shape)
     *       are evicted too, so the {@link #newConnection} "already has a connection" guard is
     *       unblocked and the channel can be replaced. Unbound (B4 wire client) connections
     *       ({@code remoteNodeId == null}) are always excluded — they are not raft peers and
     *       their liveness is the client's own business (spec §8.5).</li>
     * </ul>
     *
     * <p>When the policy is OFF and {@code includeDead} is false, this is a NO-OP (nothing is
     * evicted), so a default-OFF node's behavior is unchanged on every call site — the
     * flag-OFF zero-behavior-change guarantee (spec §5.4). Removal mirrors
     * {@link #disconnectFromInternal}: drop under the list monitor, close OUTSIDE it, with the
     * same instanceof guard so channel-less test stubs tear down cleanly. Returns the evicted
     * connections (already removed and closed).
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
     * leader's send pass, the follower's election timeout) — no new timer, no new thread
     * (spec A4), and the eviction that unblocks the re-dial (A1) runs in the same task, so
     * the "already has a connection" guard is already clear when we dial.
     *
     * <p>Flag OFF (the default): a NO-OP — no policy, no dials; the documented "a dead
     * channel stays dead" behavior and every existing assertion are unchanged (spec §5.4).
     *
     * <p>Flag ON: for every registered peer this node has no USABLE link to (no
     * non-dead, live connection — an in-flight handshake counts, so a handshake in
     * progress never gets a redundant dial), the policy's per-peer backoff decides
     * whether a re-dial is DUE now (100 ms base → 2 s cap, jitter). A dial to a peer that
     * is genuinely down fails (connection refused, or the 3 s handshake budget) and costs
     * EXACTLY one dial per backoff step — bounded, and with no "is the peer down?" oracle
     * (spec §5.3: a killed peer and a split peer are indistinguishable from the ack
     * signal). A usable link to a peer RESETS its backoff slot: a healed pair is never
     * re-dialed while its link holds (the stop condition), and a LATER loss of it starts
     * the ramp at the base again, not the cap.
     *
     * <p>Runs on the node executor (both call sites do), so {@link #newConnection} is
     * safe here exactly as in {@code connectWithTopology}. Each dial blocks this task for
     * at most the CONNECT budget ({@code SocketChannelMiddleware.CONNECT_TIMEOUT_MS},
     * 100 ms) plus, only for a peer that accepts but stalls, the 3 s handshake budget —
     * the same established bootstrap discipline as {@code NodeMain}'s explicit
     * {@code connectTo}, and the spec's accepted cost ("one handshake per not-live peer
     * per backoff step, ≤ 3 s budget"). Two bounds keep the executor from freezing (the
     * OOP S4 8.5 s leader freeze, and the 2026-12-17 A3 staging, where an UNBOUNDED
     * connect to a DROP-partitioned peer kernel-retried for minutes and starved
     * heartbeats, handshakes, and pre-vote replies on a healthy node — spec A4's
     * "zero steady-state cost" pin in its blocking form): the connect budget is ≪ the
     * follower election timeout (150–300 ms), so even a failed dial cannot delay a
     * heartbeat past an election; and the policy's fan-out cap
     * ({@code ReconnectPolicy.MAX_DIALS_PER_TICK}) dials at most ONE peer per tick, so a
     * tick never stacks several of those blocks back to back (a tick with several
     * due-but-down peers dials exactly one, and the rest stay due for the next ticks).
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
                // A dial to a genuinely DOWN peer fails (connection refused, or the 3 s
                // handshake budget elapses). That is exactly the cost the policy budgets —
                // "one dial per backoff step" (spec §5.3): no oracle, no retry storm. The
                // slot the tick already scheduled gates the next attempt. It must NOT
                // propagate: this tick runs inside the leader's heartbeat / the follower's
                // election-timeout task, and an escape would kill the rescheduling loop.
                LOGGER.warn("{} Re-dial of {} failed (the peer is down or unreachable; the backoff schedules the next attempt): {}",
                        id, remote.getAddress(), t.toString());
            }
        }
        return dialed;
    }

    // endregion

    // region Node type conversions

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
        // TODO: Does a rollback need to happen at this state?
        // final int oldTerm = behavior.getTerm();
        // rollback(oldTerm, newTerm);

        behavior = new RaftNodeBehaviorCandidate(this, newTerm);
        return (RaftNodeBehaviorCandidate) behavior;
    }

    RaftNodeBehaviorLeader convertToLeader() {
        behavior.close();

        final int term = behavior.term;
        behavior = new RaftNodeBehaviorLeader(this, term);
        return (RaftNodeBehaviorLeader) behavior;
    }

    // endregion

    // region RaftNode interface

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
        // JEPSEN.md §6 hardening (2026-12-09): the leader query is PEER-TOLERANT. It fans
        // out the same StateRequest poll as getClusterNodeStates(), and a single
        // non-responding connection — a killed peer still sitting in activeConnections, or
        // a client side that never answers a StateRequest at all — is simply absent from
        // the answers; the leader is resolved from the responders (plus our own state,
        // exactly as before).
        //
        // EAGER SETTLE (S1 canary fix, 2026-12-09): the query completes the MOMENT any
        // responder reports LEADER, instead of the old allOf() gate that held the answer
        // hostage to the SLOWEST fanned-out future. That gate is exactly what stalled the
        // S1 canary: the follower's NOT_LEADER reply (with its leader hint) only left the
        // node after the killed peer's 5 s request timeout fired, outliving the client's
        // 5 s read budget. A leader answer IS the answer — it is unique per term; the
        // highest-term one seen settles (a stale self-proclaimed leader is at worst a
        // wasted redirect: its read cannot commit without quorum, and the client rotates
        // on the typed failure, exactly as before). Only when NO responder is a leader do
        // we wait for every future to settle (each bounded by the 5 s request timeout)
        // and resolve empty.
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
    public <T> CompletableFuture<RaftLog<T>> submit(T entry) {
        return CompletableFuture.completedFuture(null)
                .thenComposeAsync(x -> {
                    if (behavior.state != NodeStates.LEADER) {
                        throw new IllegalStateException("Not currently a leader! Instead " + behavior.state);
                    }

                    return logs.appendFutureLog(behavior.term, entry);
                }, nodeExecutor);
    }

    // endregion
}
