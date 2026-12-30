package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;

public interface RaftNode {
    String getId();

    NodeAddress getNodeAddress();

    CompletableFuture<Void> start();

    CompletableFuture<Void> stop();

    /**
     * Current Raft state of this node.
     * <p>
     * Observing a LEADER state and then immediately calling {@link #getCurrentTermIndex()}
     * on the same node yields the term/index that the node held IN THAT observation --
     * a consistent (state, term, index) triple -- even if the node converts behavior
     * (e.g. steps down) between the two calls.
     */
    CompletableFuture<NodeStates> getNodeState();

    /**
     * Current (term, log-index) position of this node.
     * <p>
     * If preceded by a {@link #getNodeState()} read of the same node that observed the
     * node as LEADER (and no term read since), returns the term/index sampled at that
     * observation so the state/term pair is consistent; otherwise returns the live
     * current position.
     */
    CompletableFuture<TermIndex> getCurrentTermIndex();

    CompletableFuture<TermIndex> getCommittedTermIndex();

    CompletableFuture<List<NodeIdentifier>> getKnownNodes();

    CompletableFuture<List<NodeConnectionOutbound>> connectWithTopology();

    CompletableFuture<NodeConnectionOutbound> connectTo(NodeAddress nodeAddress);

    /**
     * Completes the server half of the handshake on an incoming channel: installs this node's
     * receiver sink on {@code incoming}, or completes exceptionally to reject the connection
     * (the transport then closes the channel). The dialing peer is already unblocked — the
     * socket middleware writes its handshake ACK before invoking this — so the future may
     * complete whenever this node's executor gets to it, without wedging the peer.
     *
     * @param incoming the accepted channel side, addressed to this node
     * @return a future completing when the receiver is installed (or exceptionally, to
     *         reject the link)
     */
    CompletableFuture<NodeConnectionOutbound> acceptConnection(ChannelMiddleware.ChannelSide incoming);

    /**
     * Tears down a live outbound connection: it is removed from this node's active
     * connections, and the underlying channel is closed — on sockets this ends the peer side
     * of the wire link too, so the peer stops receiving from us as well. Local cleanup
     * semantics only: the node keeps operating with the remaining quorum. With the
     * auto-reconnect policy (default ON, {@code design/AUTO-RECONNECT-SPEC.md} §5.4) the
     * dead/limbo channel is evicted and re-dialed by policy; with it opted out,
     * re-establishment is an explicit {@link #connectWithTopology()} or
     * {@link #connectTo(NodeAddress)}. Idempotent: disconnecting a connection that is
     * already gone succeeds as a no-op.
     *
     * @param connection the outbound connection to close (as returned by
     *                   {@link #connectWithTopology()}/{@link #connectTo(NodeAddress)}, or a live
     *                   one such as an accepted inbound link)
     */
    CompletableFuture<Void> disconnectFrom(NodeConnectionOutbound connection);

    CompletableFuture<Optional<StateResponse>> getLeader();

    CompletableFuture<List<StateResponse>> getClusterNodeStates();

    /**
     * Appends {@code entry} to the log as a commit-awaiting client record and returns a
     * future that completes with the written {@link RaftLog} once the entry is committed.
     *
     * <p>Typed, RETRYABLE failure surfaces — the caller may simply retry, re-resolving the
     * leader each time (the same contract the wire verbs surface as {@code NOT_LEADER}):
     * <ul>
     *   <li>{@link IllegalStateException} when this node is not the leader at submit time;</li>
     *   <li>{@link java.util.concurrent.CancellationException} when the entry is rolled
     *       back before committing (a higher term takes the seat and discards it);</li>
     *   <li>{@link IllegalStateException} when the node steps down from leader (e.g. a
     *       higher-term vote request) before the entry commits — the client never hangs
     *       on a commit the node will no longer make.</li>
     * </ul>
     */
    <T> CompletableFuture<RaftLog<T>> submit(T entry);

    /**
     * Supplies the portable state this node's leader behavior would install on a laggard
     * follower (SNAPSHOTS.md stage 5, Raft §7): a state-machine snapshot object the
     * receiver's state machine understands, crossing the wire as a loose {@link Object}.
     *
     * <p>Default is a no-op: {@link RaftNode} implementations that carry no state machine
     * to snapshot (test doubles, middleware fakes) simply never have their
     * {@link #snapshotSupplier() supplier} consulted. A leader whose supplier is absent
     * (or yields {@code null}) continues to recover laggards with plain {@link AppendEntries}
     * only.
     */
    default void setSnapshotSupplier(Supplier<Object> snapshotSupplier) {
        // Intentionally empty: see above.
    }

    /**
     * The snapshot supplier installed via {@link #setSnapshotSupplier(Supplier)}, or
     * {@code null} when this node carries no snapshot source. Readers treat {@code null}
     * as "no snapshots" and fall back to log appends.
     */
    default Supplier<Object> snapshotSupplier() {
        return null;
    }

    /**
     * Installs the background capture thread (SNAPSHOT-CAPTURE-REDESIGN.md
     * P3) that seals captures as spooled pairs for the leader to poll, or
     * {@code null} to disable it. When installed, the leader's compaction
     * gate consumes a sealed pair instead of capturing synchronously, and
     * the laggard pin prefers one; the synchronous {@link #snapshotSupplier()
     * supplier} remains the fallback.
     *
     * <p>Default is a no-op.
     */
    default void setBackgroundSnapshotCapture(BackgroundSnapshotCapture capture) {
        // Intentionally empty: see above.
    }

    /** The background capture installed via {@link #setBackgroundSnapshotCapture}, or {@code null}. */
    default BackgroundSnapshotCapture backgroundSnapshotCapture() {
        return null;
    }

    /**
     * Installs the durable store this node persists snapshots to (SNAPSHOTS.md stage 6b):
     * a leader saves its capture on compaction, a follower saves the exact wire bytes it
     * installs, and both reload any saved snapshot on startup to re-anchor state machine
     * and log before replaying the log.
     *
     * <p>Default is a no-op: {@link RaftNode} implementations that carry no durable backing
     * (test doubles, middleware fakes) simply never persist snapshots.
     */
    default void setSnapshotStore(SnapshotStore snapshotStore) {
        // Intentionally empty: see above.
    }

    /**
     * The snapshot store installed via {@link #setSnapshotStore(SnapshotStore)}, or
     * {@code null} when this node has no durable snapshot backing. Readers must treat
     * {@code null} as "no store" and take no snapshot action on compaction or install.
     */
    default SnapshotStore snapshotStore() {
        return null;
    }

    /**
     * Enables the transport LIVENESS (auto-reconnect) policy for this node
     * ({@code design/AUTO-RECONNECT-SPEC.md}): a peer connection that is dead, or that was
     * healthy and then went silent beyond a bounded not-live period (the "limbo" shape — a
     * healed or persistent network split), is evicted so it can be replaced and re-dialed,
     * instead of staying a dead channel forever (the {@code NETWORKING.md} §6.1 gap and the
     * defect-#8 root cause).
     *
     * <p>Default ON (A5); set {@code false} to opt out and preserve the
     * "a dead channel stays dead" behavior (the {@code flagOff_*} tests).
     *
     * <p>The policy only ever SUPPLIES connectivity (eviction + re-dial); it adds no vote
     * gate, no new wire message, and no persistent refusal state (spec §2).
     *
     * <p>Default is a no-op: {@link RaftNode} implementations that carry no transport policy
     * (test doubles) simply never act on the flag.
     */
    default void setAutoReconnect(boolean enabled) {
        // Intentionally empty: see above.
    }

    /**
     * Whether the auto-reconnect (transport liveness) policy is enabled on this node. Default
     * {@code true} (A5): not-live / stuck connections are evicted and their peer re-dialed on
     * the existing heartbeat / election-timeout ticks. Set to {@code false} to opt out and
     * preserve the documented {@code NETWORKING.md} §6.1 "a dead or limbo channel stays dead"
     * behavior (the {@code flagOff_*} tests and any operator wanting the legacy posture).
     */
    default boolean autoReconnect() {
        return true;
    }

    /**
     * The event bus this node publishes its events on (the same instance the
     * {@code RaftManager} that created it exposes via {@code getEventBus()}).
     *
     * <p>State-machine facades use this to pick out the node they own when wiring their
     * {@link #setSnapshotSupplier(Supplier) snapshot supplier}: a facade supplies the
     * state of exactly one node (its local state machine), never one it does not own.
     * Implementations that carry no event bus (test doubles) may keep the default,
     * which supplies no snapshots at all.
     */
    default com.github.jocull.raftcache.lib.event.EventBus getEventBus() {
        return null;
    }

    /**
     * Supplies this node's state-machine view for remote cache reads (reads-via-Raft,
     * JEPSEN.md §6, 2026-12-09): a function of key to the entry currently visible on this
     * node, or {@code null} when the key is not there. The value crosses as a loose
     * {@code Object} the same way {@link #setSnapshotSupplier(Supplier) snapshot payloads}
     * do — the raft layer stays state-machine-agnostic.
     *
     * <p>Only the LEADER's read handler consults it, and only AFTER the read's log entry
     * has committed and applied — the commit-then-ack ordering guarantees the view is the
     * log state at the read's index, so what it serves is a total-order position, not a
     * local view. A leader whose reader is {@code null} (or whose view it cannot name)
     * replies "not found"; a non-leader replying to a read at all answers NOT_LEADER
     * instead (see {@code RaftNodeBehavior#onCacheRead} and
     * {@code RaftNodeBehaviorLeader#onCacheRead}).
     *
     * <p>Default is a no-op: {@link RaftNode} implementations that carry no state machine
     * to read (test doubles, middleware fakes) simply never have their {@link #cacheReader()
     * reader} consulted.
     */
    default void setCacheReader(Function<String, Object> cacheReader) {
        // Intentionally empty: see above.
    }

    /**
     * The cache reader installed via {@link #setCacheReader(Function)}, or {@code null}
     * when this node has no state-machine view to read from. The leader's read handler
     * must treat {@code null} as "no view to resolve" and reply not-found rather than
     * failing the request (a {@code null} ENTRY from the reader itself means "key absent
     * at the resolved position").
     */
    default Function<String, Object> cacheReader() {
        return null;
    }

    /**
     * Supplies this node's remaining-TTL view for remote TTL/PTTL reads: a function of
     * key to {@code -2} (absent/expired), {@code -1} (no expiration), or the remaining
     * milliseconds. The facade wires it to the state machine's clock, so the answer is
     * computed by the serving leader against its own clock at serve time.
     *
     * <p>Only the leader's TTL handler consults it, after the read-index confirmation
     * round, mirroring {@link #cacheReader()}. A leader whose reader is {@code null}
     * replies NOT_LEADER (retryable), never a fabricated TTL.
     */
    default void setCacheTtlReader(Function<String, Long> cacheTtlReader) {
        // Intentionally empty: see above.
    }

    /** The TTL reader installed via {@link #setCacheTtlReader(Function)}, or {@code null}. */
    default Function<String, Long> cacheTtlReader() {
        return null;
    }

    /**
     * Supplies this node's key-enumeration view for remote KEYS/SCAN: a function
     * of {@link com.github.jocull.raftcache.lib.data.KeyScanQuery} to the
     * matching page. Only the leader's KEYS/SCAN handlers consult it, after the
     * read-index confirmation round. A leader whose scanner is {@code null}
     * replies NOT_LEADER (retryable), never a fabricated key list.
     */
    default void setCacheKeyScanner(Function<com.github.jocull.raftcache.lib.data.KeyScanQuery,
            com.github.jocull.raftcache.lib.data.KeyScanPage> cacheKeyScanner) {
        // Intentionally empty: see above.
    }

    /** The key scanner installed via {@link #setCacheKeyScanner(Function)}, or {@code null}. */
    default Function<com.github.jocull.raftcache.lib.data.KeyScanQuery,
            com.github.jocull.raftcache.lib.data.KeyScanPage> cacheKeyScanner() {
        return null;
    }

    /**
     * READ-INDEX (design/READ-INDEX-SPEC.md §5.5): whether the leader serves remote reads by a
     * fresh quorum-confirmation round + a local-state serve ({@link #cacheReader()}) instead of
     * the reads-via-Raft log-entry path (JEPSEN.md §6). The round proves, after the read
     * arrived, that a majority of the cluster is live and verified at the leader's committed
     * position; the served value is then committed state and the read never touches the log.
     *
     * <p>Default {@code true}: the A4 gate (spec §6) passed, so the read-index path is the
     * default. The flag is per-node (mixed-version and mixed-flag fleets interop: the round
     * rides the existing heartbeats, which every follower version already acks). Opt out with
     * {@code -Dnode.readIndex=false} (the reads-via-Raft log-entry path, JEPSEN.md §6).
     *
     * <p>Default is a no-op: {@link RaftNode} implementations that carry no transport policy
     * (test doubles) simply never act on the flag.
     */
    default void setReadIndex(boolean enabled) {
        // Intentionally empty: see above.
    }

    /**
     * Whether the read-index read path is enabled on this node. Default {@code true} — the
     * A4 gate (design/READ-INDEX-SPEC.md §6) passed, so the read-index path is the default
     * (JEPSEN.md §6). See {@link #setReadIndex(boolean)}.
     */
    default boolean readIndex() {
        return true;
    }

    /**
     * LEADER-CATCHUP (design/LEADER-CATCHUP-SPEC.md §8): whether a newly-elected leader
     * catches up on takeover — querying reachable peers for the highest committed point and,
     * when one is ahead, fetching the missing committed prefix from a holder that still has
     * it before serving. The takeover window is write-gated (writes refused retryable) and
     * read-gated (reads chain behind the catch-up); every failure shape degrades to
     * proceeding with the leader's own committed point.
     *
     * <p>Default is a no-op: {@link RaftNode} implementations that carry no catch-up
     * (test doubles) simply never act on the flag.
     */
    default void setLeaderCatchup(boolean enabled) {
        // Intentionally empty: see above.
    }

    /**
     * Whether leader catch-up on takeover is enabled on this node. Default {@code true}
     * (spec §8 rollout: the #7 battery gate closed — design/LEADER-CATCHUP-COMPACTION-EDGE-2026-12-22.md;
     * opt out per JVM with {@code -Dnode.leaderCatchup=false}).
     */
    default boolean leaderCatchup() {
        return true;
    }

    /** Election-timeout band; set before {@code start()}. Invalid ranges ignored. */
    default void setElectionTimeoutRange(int minMs, int maxMs) {
        // Intentionally empty: see above.
    }

    /** Minimum of the election-timeout band, in milliseconds. Default {@code 600}. */
    default int electionTimeoutMinMs() {
        return 600;
    }

    /** Maximum of the election-timeout band, in milliseconds. Default {@code 900}. */
    default int electionTimeoutMaxMs() {
        return 900;
    }
}
