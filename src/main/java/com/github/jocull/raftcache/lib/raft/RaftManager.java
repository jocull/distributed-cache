package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.event.EventSubscriber;
import com.github.jocull.raftcache.lib.raft.events.LogsCommitted;
import com.github.jocull.raftcache.lib.raft.messages.ClusterOperation;
import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.TopologyDiscovery;
import com.github.jocull.raftcache.proto.raft.communication.ClusterJoinRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Owns one {@link EventBus} and the {@link TopologyDiscovery}/{@link ChannelMiddleware}
 * shared by every {@link RaftNode} it creates.
 *
 * <p>Membership link bridge (MEMBERSHIP.md stage 3): when a committed JOIN entry
 * (RaftLog entry variant 6, OQ-2 = (a)) passes over the shared bus, every node
 * the manager knows about must learn the newcomer's address and open its own
 * outbound link to it. That is exactly what the nodes cannot do themselves
 * before commit: the fold (stage 2, OQ-3) refuses any join entry until it has
 * committed, so the newcomer is invisible to the topology of every existing member.
 *
 * <p>Stage 5 (OQ-7, deliver-then-sever) adds the mirror image for a committed LEAVE:
 * the fold already removes the leaver from each node's member map at the commit event;
 * the bridge adds the two things no single node can do -- dropping the leaver's address
 * from the shared discovery (so a departed member can never be re-admitted by
 * reconnect), and severing the live links between the remaining members and the leaver
 * (so a still-running ex-member with a stale member map no longer reaches any peer to
 * campaign on). The fence is that severing plus the discovery cut -- deliberately NOT a
 * voter-side membership check (none exists in the protocol layer) -- which is why both
 * run at the commit event, before any further traffic. Both halves are idempotent: a
 * duplicate LEAVE (or a link/seal that is already gone) is a no-op.
 *
 * <p>The bridge therefore subscribes to the bus in the constructor -- BEFORE any
 * node is created via {@link #newNode(String, NodeAddress)} (each node subscribes
 * its own fold from its constructor) -- and is the FIRST subscriber to see every
 * synchronous {@link LogsCommitted} on this bus (insertion order).
 *
 * <p>It is deliberately the lightest-touch subscriber on this bus: {@link EventBus#publish(Object)}
 * is a plain {@code subscribers.forEach} with no isolation, so a subscriber that throws
 * propagates to the publisher -- the leader about to finish its own commit. The fold
 * intentionally fails fast on forged log shapes; the bridge instead warn-and-skips,
 * because an admission failure must never break the commit release on the leader
 * (or on the followers that see the same event).
 */
public class RaftManager implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(RaftManager.class);

    private final EventBus eventBus = new EventBus();
    private final TopologyDiscovery topologyDiscovery;
    private final ChannelMiddleware channelMiddleware;
    private final List<RaftNode> managedNodes = new CopyOnWriteArrayList<>();

    // The membership link bridge, registered FIRST (see class javadoc): the stage-3
    // admission half plus the stage-5 leave-severing half. EventSubscriber is an
    // abstract class, so wrap the handler in an anonymous subclass.
    private final EventSubscriber membershipLinkBridge = new EventSubscriber() {
        @Override
        public void onEvent(Object event) {
            RaftManager.this.onLogsCommitted(event);
        }
    };

    public RaftManager(TopologyDiscovery topologyDiscovery,
                       ChannelMiddleware channelMiddleware) {
        this.topologyDiscovery = topologyDiscovery;
        this.channelMiddleware = channelMiddleware;
        eventBus.subscribe(membershipLinkBridge);
    }

    @Override
    public void close() {
        // Unsubscribe first so no commit event can fire the bridge mid-drain,
        // then tear the nodes down (mirror of the per-node fold close in
        // RaftNodeImpl, same precedence: bus first, then the node's own state).
        eventBus.unsubscribe(membershipLinkBridge);
        managedNodes.forEach(RaftNode::stop);
        managedNodes.clear();
    }

    public RaftNode newNode(String id, NodeAddress nodeAddress) {
        final RaftNode raftNode = new RaftNodeImpl(id, nodeAddress, topologyDiscovery, channelMiddleware, eventBus);
        managedNodes.add(raftNode);
        return raftNode;
    }

    public EventBus getEventBus() {
        return eventBus;
    }

    // region membership link bridge (stages 3 + 5)

    // Runs on the publisher's own thread (EventBus.publish is synchronous), i.e. the
    // leader's SPTL at the moment it releases a commit -- or the followers' SPTLs when
    // they apply the same batch. Every step here is warn-and-skip (never throw);
    // see the class javadoc for why. The two halves are siblings: a failure in one
    // must never block the other -- a broken admission must not leave a committed
    // LEAVE unsevered, and a broken severing must not undo a committed JOIN.
    private void onLogsCommitted(final Object event) {
        if (!(event instanceof LogsCommitted logsCommitted)) {
            return;
        }
        try {
            admitJoinedMembers(logsCommitted);
        } catch (final Throwable t) {
            // A bridge failure must not reach EventBus.publish's subscriber.forEach
            // (it would propagate to the leader's commit release, or to the followers'
            // commit-apply). The fold will still do its own job; a missing link on
            // this node is the only casualty.
            LOGGER.warn("The membership link bridge failed to process a LogsCommitted event; skipping admission", t);
        }
        try {
            severDepartedMembers(logsCommitted);
        } catch (final Throwable t) {
            LOGGER.warn("The membership link bridge failed to process a LogsCommitted event; skipping severing of departed members", t);
        }
    }

    private void admitJoinedMembers(final LogsCommitted logsCommitted) {
        // 1) Collect the COMMITTED join targets from the batch. The payload is the
        // authoritative source (folded maps are per-node and may lag on the follower
        // that is about to see this batch); derive strictly from RaftLog.getEntry().
        // OQ-1 = (b): one member per frame, so one JOIN addresses one member, but
        // a batch may carry several -- dedupe by address.
        final Set<NodeAddress> joinedAddresses = new LinkedHashSet<>();
        for (final RaftLog<?> raftLog : logsCommitted.getLogs()) {
            if (raftLog == null) {
                continue; // a defensive guard; LogsCommitted's immutable copy already rejects nulls
            }
            if (!(raftLog.getEntry() instanceof ClusterJoinRequest request)) {
                continue; // not a membership entry -- the common case for a commit batch
            }
            if (request.operation() != ClusterOperation.JOIN
                    || request.nodeAddress() == null
                    || request.nodeId() == null) {
                // LEAVE (stage 5, OQ-7) or a malformed shape: nothing to admit here.
                continue;
            }
            joinedAddresses.add(request.nodeAddress());
        }
        if (joinedAddresses.isEmpty()) {
            return;
        }

        // 2) Make the new member discoverable BEFORE anyone tries to link to it.
        //    RaftNodeImpl.newTopologyConnections() iterates topologyDiscovery.discoverNodes()
        //    (NOT the per-node ClusterTopology map), so the shared discovery must learn
        //    the address first. A discovery that is not InMemory is outside this bridge's
        //    contract -- warn, skip, never CCE.
        final InMemoryTopologyDiscovery inMemoryDiscovery;
        if (topologyDiscovery instanceof InMemoryTopologyDiscovery) {
            inMemoryDiscovery = (InMemoryTopologyDiscovery) topologyDiscovery;
        } else {
            LOGGER.warn("Committed JOIN for {} but topology discovery is {} -- the link bridge needs InMemoryTopologyDiscovery; "
                            + "skipping admission (existing members keep their current links)",
                    joinedAddresses, topologyDiscovery.getClass().getName());
            return;
        }
        for (final NodeAddress joinedAddress : joinedAddresses) {
            inMemoryDiscovery.addKnownNode(joinedAddress);
        }

        // 3) Let every node this manager owns open its outbound link to the newcomer.
        //    connectWithTopology() enqueues on the node's own executor (it is idempotent
        //    -- already-registered links are skipped, and the self-address is filtered
        //    out in newTopologyConnections). Enqueue-only, never await: this method runs
        //    on the publisher's SPTL; awaiting the nodes' executors from here would risk
        //    deadlock the moment a node's task queue is busy with the same commit batch.
        for (final RaftNode node : managedNodes) {
            try {
                node.connectWithTopology();
            } catch (final Throwable t) {
                // e.g. supplyAsync throwing on an already-shutdown executor. The other
                // nodes still have to get their links, so isolate the failure to this one.
                LOGGER.warn("Node {} failed to enqueue a topology connection for the joined member(s) {}",
                        node.getId(), joinedAddresses, t);
            }
        }
    }

    /**
     * Stage 5 (OQ-7, deliver-then-sever): once a LEAVE has COMMITTED under the
     * pre-change configuration, cut the leaver out of the network from every node
     * this manager owns: drop it from the shared discovery (so no surviving member
     * can ever re-admit it) and sever the live links to it (so a still-running
     * ex-member with a stale member map has no route to campaign onto).
     *
     * <p>The fence is deliberately this pair-severing plus discovery cut -- NOT a
     * voter-side membership check (the protocol layer has none): a leaver that sees
     * the commit late, or misses it on a partition, is fenced the moment it tries
     * to talk, because its channels are sealed and no node will reconnect to it.
     * Ordering of the two halves is immaterial: they act on independent state and
     * a mixed [JOIN, LEAVE] batch admits the newcomer and severs the leaver either
     * way. Both halves are idempotent -- a duplicate LEAVE or an already-gone link
     * is a logged no-op, never an error.
     */
    private void severDepartedMembers(final LogsCommitted logsCommitted) {
        // 1) Collect the COMMITTED leave departures from the batch, strictly from
        //    the payload (the same rule as the admission half: folded maps are
        //    per-node and may lag on the follower that sees this batch). A batch
        //    may carry several LEAVEs -- dedupe by address.
        final Set<NodeAddress> departedAddresses = new LinkedHashSet<>();
        for (final RaftLog<?> raftLog : logsCommitted.getLogs()) {
            if (raftLog == null) {
                continue; // a defensive guard; LogsCommitted's immutable copy already rejects nulls
            }
            if (!(raftLog.getEntry() instanceof ClusterJoinRequest request)) {
                continue;
            }
            if (request.operation() != ClusterOperation.LEAVE
                    || request.nodeAddress() == null
                    || request.nodeId() == null) {
                continue; // not a well-formed LEAVE
            }
            departedAddresses.add(request.nodeAddress());
        }
        if (departedAddresses.isEmpty()) {
            return; // the common case for a commit batch
        }

        // 2) Discovery cut: drop the leaver from the shared discovery so a departed
        //    member can never be re-admitted -- re-admission would otherwise go
        //    straight through RaftNodeImpl.newTopologyConnections() ->
        //    topologyDiscovery.discoverNodes() on the next reconnect. A discovery
        //    that is not InMemory is outside this bridge's contract: warn, skip
        //    this HALF -- the link severing below is independent state and must
        //    still run, because a live link is the fence.
        InMemoryTopologyDiscovery inMemoryDiscovery = null;
        if (topologyDiscovery instanceof InMemoryTopologyDiscovery discovery) {
            inMemoryDiscovery = discovery;
        } else {
            LOGGER.warn("Committed LEAVE for {} but topology discovery is {} -- the link bridge needs InMemoryTopologyDiscovery "
                            + "to drop the member from discovery; the link severing still proceeds "
                            + "(a still-running leaver must not keep live routes either way)",
                    departedAddresses, topologyDiscovery.getClass().getName());
        }
        if (inMemoryDiscovery != null) {
            for (final NodeAddress departedAddress : departedAddresses) {
                if (!inMemoryDiscovery.removeKnownNode(departedAddress)) {
                    // Duplicate LEAVE or a joiner that never reached committed: no-op by design.
                    LOGGER.info("Discovery already lacks departed member {} -- nothing to cut", departedAddress);
                }
            }
        }

        // 3) Link severing: cut every live link whose peer is a departed member.
        //    node.disconnectFrom (public interface) is queue-only (runAsync onto
        //    the node's executor) and idempotent -- RaftNodeImpl.disconnectFromInternal
        //    removes-and-closes, so a re-sever of an already-sealed pair is a
        //    no-op. Closing the channel seals the WHOLE pair (both ends), so the
        //    leaver's own outbound link into the surviving cluster dies with it;
        //    its stale activeConnections list keeps dead objects whose sends hit
        //    the sealed channel -- no route, no crash. Enqueue-only, never await:
        //    this runs on the publisher's SPTL, the same safety rule as step 3 of
        //    the admission half.
        for (final RaftNode node : managedNodes) {
            if (!(node instanceof RaftNodeImpl raftNodeImpl)) {
                // A node outside this package (or a test double): the live-link
                // accessor is package-private, so it cannot be enumerated here.
                // Warn and skip just this node; the other nodes still sever.
                LOGGER.warn("Node {} is not a RaftNodeImpl -- cannot sever its links to the departed member(s) {}",
                        node.getId(), departedAddresses);
                continue;
            }
            for (final NodeConnectionOutbound connection : raftNodeImpl.getActiveConnections()) {
                if (!departedAddresses.contains(connection.getRemoteNodeAddress())) {
                    continue;
                }
                try {
                    node.disconnectFrom(connection);
                } catch (final Throwable t) {
                    // e.g. an already-shutdown executor: isolate the failure to
                    // this node/link, the other nodes still sever.
                    LOGGER.warn("Node {} failed to sever its link to the departed member at {}",
                            node.getId(), connection.getRemoteNodeAddress(), t);
                }
            }
        }
    }

    // endregion
}
