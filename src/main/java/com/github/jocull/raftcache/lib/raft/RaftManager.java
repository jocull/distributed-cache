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

    // Stage-3 bridge, registered FIRST (see class javadoc): EventSubscriber is an
    // abstract class, so wrap the handler in an anonymous subclass.
    private final EventSubscriber joinLinkBridge = new EventSubscriber() {
        @Override
        public void onEvent(Object event) {
            RaftManager.this.onLogsCommitted(event);
        }
    };

    public RaftManager(TopologyDiscovery topologyDiscovery,
                       ChannelMiddleware channelMiddleware) {
        this.topologyDiscovery = topologyDiscovery;
        this.channelMiddleware = channelMiddleware;
        eventBus.subscribe(joinLinkBridge);
    }

    @Override
    public void close() {
        // Unsubscribe first so no commit event can fire the bridge mid-drain,
        // then tear the nodes down (mirror of the per-node fold close in
        // RaftNodeImpl, same precedence: bus first, then the node's own state).
        eventBus.unsubscribe(joinLinkBridge);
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

    // region stage-3 membership link bridge

    // Runs on the publisher's own thread (EventBus.publish is synchronous), i.e. the
    // leader's SPTL at the moment it releases a commit -- or the followers' SPTLs when
    // they apply the same batch. Every step here is warn-and-skip (never throw);
    // see the class javadoc for why.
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

    // endregion
}
