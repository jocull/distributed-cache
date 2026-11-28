package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.event.EventSubscriber;
import com.github.jocull.raftcache.lib.raft.events.LogsCommitted;
import com.github.jocull.raftcache.lib.topology.ClusterTopology;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import com.github.jocull.raftcache.proto.raft.communication.ClusterJoinRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Membership topology fold (MEMBERSHIP.md stage 2, OQ-3): applies committed membership
 * log entries ({@link ClusterJoinRequest}, RaftLog entry variant 6, OQ-2 = (a)) to this
 * node's {@link ClusterTopology} map.
 *
 * <p>Subscribes to the node's event bus and folds the {@link LogsCommitted} events the
 * leader and follower behaviors publish. That gate -- {@code LogsCommitted}, never the
 * {@code AppendLog} the log publishes on every append -- is what makes it safe on the
 * write path: an entry reaches a member map only after it has committed in the log
 * (quorum counted under the pre-change single-config map, as the stage-0 decisions
 * resolve OQ-3). Mutations are idempotent (map put/remove, set add), so a node seeing
 * the same committed entry more than once on the shared bus is harmless.
 *
 * <p>{@link EventBus#publish(Object)} is synchronous, so entries are folded on the
 * publisher's own thread -- the single-threaded-per-node model is preserved and no
 * additional executors are introduced (the same rationale as StateMachineBridge).
 *
 * <p>{@link #replay(RaftLogs, ClusterTopology)} reconstructs the fold from the committed
 * log in log order -- the stage-2 restart discriminator: a new node that self-registers
 * and then replays the committed membership entries arrives with exactly the map the
 * running node has. It never touches {@link #departed}, which is node-local runtime
 * state, not log state.
 */
class MembershipTopologyFold extends EventSubscriber implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(MembershipTopologyFold.class);

    private final EventBus eventBus;
    private final ClusterTopology topology;

    // Node-local runtime state only (never log state, never shared over the bus): the
    // member ids that committed LEAVE entries removed from this node. This is what the
    // departed-announce guard in RaftNodeBehavior.onAnnounceClusterTopology consults
    // (the OQ-5 realization of learning one is gone).
    private final Set<String> departed = new HashSet<>();

    MembershipTopologyFold(EventBus eventBus, ClusterTopology topology) {
        this.eventBus = Objects.requireNonNull(eventBus, "eventBus");
        this.topology = Objects.requireNonNull(topology, "topology");
        eventBus.subscribe(this);
    }

    @Override
    public void onEvent(Object event) {
        if (event == null) {
            throw new IllegalArgumentException("event must not be null");
        }
        if (event instanceof LogsCommitted) {
            final LogsCommitted logsCommitted = (LogsCommitted) event;
            // Validate the whole batch before applying anything (the 6(t)
            // notifyCommitted precedent): a forged log anywhere in the list -- a shape
            // the RaftLog constructor would never produce but a deserialized or
            // reflection-bypassed carrier can carry -- refuses the entire batch with
            // zero state change, so a mixed [good, forged] list is never half-applied.
            for (RaftLog<?> raftLog : logsCommitted.getLogs()) {
                if (raftLog == null) {
                    throw new IllegalArgumentException("log must not be null");
                }
                if (raftLog.getTermIndex() == null) {
                    throw new IllegalArgumentException("term index must not be null");
                }
                if (raftLog.getEntry() == null) {
                    throw new IllegalArgumentException("entry must not be null");
                }
            }
            for (RaftLog<?> raftLog : logsCommitted.getLogs()) {
                applyMembership(raftLog.getEntry());
            }
            return;
        }
        // Unknown event types (AppendLog, SnapshotInstalled, and everything the other
        // subscribers of this shared bus care about): ignore.
    }

    /**
     * Folds one committed entry into the member map and the departed record.
     * Non-membership entries (plain test strings, cache verbs) pass through untouched:
     * their state-machine semantics belong to the state-machine bridge, not here.
     */
    private void applyMembership(Object entry) {
        if (!(entry instanceof ClusterJoinRequest req)) {
            return;
        }
        if (req.nodeId() == null || req.operation() == null) {
            LOGGER.warn("Committed membership entry missing its member or operation ({}) - ignoring", req);
            return;
        }
        switch (req.operation()) {
            case JOIN -> {
                if (req.nodeAddress() == null) {
                    // The null-address shape the 6(k) announce guard refuses at intake:
                    // a map key it cannot serve. It should never be committed; skip it.
                    LOGGER.warn("Committed JOIN for {} carries no address - cannot register the member, ignoring", req.nodeId());
                    return;
                }
                // A committed JOIN makes the id a member again: clear any departed
                // record a prior LEAVE left behind (join/leave/join is legal under
                // OQ-1's one-change-at-a-time rule), so the departed-announce guard
                // does not keep refusing its announces.
                departed.remove(req.nodeId());
                topology.register(new NodeIdentifier(req.nodeId(), req.nodeAddress()));
                LOGGER.info("Membership JOIN applied: {} @ {}", req.nodeId(), req.nodeAddress());
            }
            case LEAVE -> {
                if (topology.unregister(req.nodeId()) != null) {
                    LOGGER.info("Membership LEAVE applied: {}", req.nodeId());
                }
                // Record the id even for a member we never held: a later announce
                // naming it is still stale from the log's point of view.
                departed.add(req.nodeId());
            }
            default -> LOGGER.warn("Committed membership entry for {} carries operation {} - not executable, ignoring",
                    req.nodeId(), req.operation());
        }
    }

    /**
     * @return true when a committed LEAVE removed the given member id from this node's
     * fold, i.e. an announce naming it is stale and must be refused.
     */
    boolean isDeparted(String nodeId) {
        return nodeId != null && departed.contains(nodeId);
    }

    /**
     * @return true when the uncommitted tail of the log (the records after the
     * committed position, exactly what {@code getLogRange(committed, MAX)} serves)
     * carries a pending membership decision for {@code nodeId} that ends in a
     * JOIN: the last entry addressing that id in log order wins, so [JOIN, LEAVE]
     * cancels out and a later LEAVE for an already-committed member un-pends it.
     *
     * <p>This is the load-bearing scope rule for the gate-(a) refusals in
     * {@link RaftNodeBehavior}: a sender the map does not yet hold is refused only
     * when a join is actually pending for it -- never for every unknown id (a stage-2
     * rogue announcing itself must still be admitted exactly as before). Malformed
     * shapes (null id/operation, non-membership entries) are skipped, the same
     * shape checks {@link #applyMembership(Object)} applies.
     */
    boolean isJoinPending(RaftLogs logs, String nodeId) {
        if (nodeId == null) {
            return false;
        }
        boolean pending = false;
        for (RaftLog<?> raftLog : logs.getLogRange(logs.getCommittedTermIndex(), Integer.MAX_VALUE)) {
            if (raftLog == null || raftLog.getEntry() == null || raftLog.getTermIndex() == null) {
                continue;
            }
            if (!(raftLog.getEntry() instanceof ClusterJoinRequest req)
                    || req.nodeId() == null || req.operation() == null) {
                continue;
            }
            if (!req.nodeId().equals(nodeId)) {
                continue;
            }
            switch (req.operation()) {
                case JOIN -> pending = true;
                case LEAVE -> pending = false;
                default -> { /* UNSPECIFIED: not a membership decision; leave the scan as-is. */ }
            }
        }
        return pending;
    }

    Set<String> getDeparted() {
        return Set.copyOf(departed);
    }

    /**
     * Reconstruct the fold from the committed log, in log order: every committed
     * membership entry from the log's start record up to the committed position is
     * applied to {@code topology} exactly as the subscriber path would apply it -- minus
     * the departed record, which {@link #replay} deliberately never touches (node-local
     * state only). Non-membership entries are skipped, the start record is excluded by
     * {@code RaftLogs.getLogRange} itself, and anything beyond the committed position is
     * capped out (uncommitted is not folded).
     */
    static void replay(RaftLogs logs, ClusterTopology topology) {
        Objects.requireNonNull(logs, "logs");
        Objects.requireNonNull(topology, "topology");
        final TermIndex committed = logs.getCommittedTermIndex();
        for (RaftLog<?> raftLog : logs.getLogRange(logs.getStartTermIndex(), Integer.MAX_VALUE)) {
            if (raftLog == null
                    || raftLog.getEntry() == null
                    || raftLog.getTermIndex() == null
                    || raftLog.getTermIndex().getIndex() > committed.getIndex()) {
                continue;
            }
            replayEntry(raftLog.getEntry(), topology);
        }
        LOGGER.debug("Replayed membership fold at committed {}: topology now holds {} member(s)",
                committed, topology.getClusterCount());
    }

    /**
     * The map mutation only (the part {@link #replay(RaftLogs, ClusterTopology)} shares
     * with the subscriber path; the departed recording layered around
     * {@link #applyMembership(Object)} in the subscriber path has deliberately no
     * counterpart here).
     */
    private static void replayEntry(Object entry, ClusterTopology topology) {
        if (!(entry instanceof ClusterJoinRequest req)
                || req.nodeId() == null || req.operation() == null) {
            return;
        }
        switch (req.operation()) {
            case JOIN -> {
                if (req.nodeAddress() != null) {
                    topology.register(new NodeIdentifier(req.nodeId(), req.nodeAddress()));
                }
            }
            case LEAVE -> topology.unregister(req.nodeId());
            default -> { /* UNSPECIFIED: nothing to apply; the subscriber path warns. */ }
        }
    }

    @Override
    public void close() {
        // Unsubscribing (an idempotent list remove) must precede the node executor
        // shutdown in stopInternal: after that point there is no guaranteed ordering
        // between this node and bus publishers on other nodes.
        eventBus.unsubscribe(this);
    }
}
