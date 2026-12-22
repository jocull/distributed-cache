package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.topology.ClusterTopology;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import com.github.jocull.raftcache.lib.raft.messages.AcknowledgeEntries;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.CacheDeleteRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheExpireRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheFlushRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheWriteResponse;
import com.github.jocull.raftcache.lib.raft.messages.AnnounceClusterTopology;
import com.github.jocull.raftcache.lib.raft.messages.ClusterOperation;
import com.github.jocull.raftcache.lib.raft.messages.FailoverRequest;
import com.github.jocull.raftcache.lib.raft.messages.FailoverResponse;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshot;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshotResponse;
import com.github.jocull.raftcache.lib.raft.messages.Introduction;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchRequest;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchResponse;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteResponse;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.VoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.VoteResponse;
import com.github.jocull.raftcache.lib.raft.messages.ClusterJoinRequest;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * MEMBERSHIP.md stage 2 pins: the fold applies committed membership entries to each
 * node's topology (OQ-3), a fresh node that self-registers and replays the committed
 * log arrives with exactly the map a running node holds (the restart discriminator
 * against a volatile-map re-seed), and an announce naming a member a committed LEAVE
 * removed is refused whole before registering or binding (the OQ-5 realization).
 */
public class MembershipStage2Test {

    @Test
    void replayOfCommittedLog_reconstructsTheMapARunningNodeHolds() throws Throwable {
        // The discovery instance MUST be the one handed to the manager (RaftManager
        // passes it to every node it creates); a separate instance would be invisible
        // to connectWithTopology() and no cluster would form.
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            final RaftNode nodeB = raftManager.newNode("nodeB", new NodeAddress("addressB"));
            final RaftNode nodeC = raftManager.newNode("nodeC", new NodeAddress("addressC"));
            discovery.addKnownNode(nodeA.getNodeAddress())
                    .addKnownNode(nodeB.getNodeAddress())
                    .addKnownNode(nodeC.getNodeAddress());
            middleware.addNode(nodeA).addNode(nodeB).addNode(nodeC);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            assertElectedOneLeaderTwoFollowers(middleware);
            final RaftNode leader = findLeader(middleware);

            // Make the committed log the authoritative membership source: idempotent
            // JOINs for the three existing members (no-ops on their live maps), then
            // the newcomer's JOIN last, each admitted under the pre-change quorum.
            final ClusterJoinRequest joinA = join("nodeA", nodeA.getNodeAddress());
            final ClusterJoinRequest joinB = join("nodeB", nodeB.getNodeAddress());
            final ClusterJoinRequest joinC = join("nodeC", nodeC.getNodeAddress());
            final ClusterJoinRequest joinNew = new ClusterJoinRequest()
                    .setNodeId("newNode").setNodeAddress(new NodeAddress("newAddress")).setOperation(ClusterOperation.JOIN);
            leader.submit(joinA).get(5, TimeUnit.SECONDS);
            leader.submit(joinB).get(5, TimeUnit.SECONDS);
            leader.submit(joinC).get(5, TimeUnit.SECONDS);
            leader.submit(joinNew).get(5, TimeUnit.SECONDS);

            final Set<String> expected = Set.of("nodeA", "nodeB", "nodeC", "newNode");
            for (final RaftNode node : new RaftNode[]{nodeA, nodeB, nodeC}) {
                assertWithinTimeout(node.getId() + "'s membership map did not settle with the folded entries",
                        10, TimeUnit.SECONDS, () -> expected.equals(knownNodeIds(node)));
                assertEquals(3, ((RaftNodeImpl) node).clusterTopology.getMajorityCount(),
                        node.getId() + ": the majority grew with the map -- 3 members -> 2, 4 members -> 3");
                assertTrue(((RaftNodeImpl) node).membershipFold.getDeparted().isEmpty());
            }

            // Restart discriminator: a fresh view of the leader -- a brand-new topology
            // holding only the self register, then the committed log replayed on top --
            // must arrive with exactly the map every running node holds. A map rebuilt
            // from volatile peer state could not, because only the log carries newNode.
            final RaftNodeImpl leaderImpl = (RaftNodeImpl) leader;
            final ClusterTopology rebuilt = new ClusterTopology();
            rebuilt.register(new NodeIdentifier(leader.getId(), leader.getNodeAddress()));
            MembershipTopologyFold.replay(leaderImpl.logs, rebuilt);

            assertEquals(expected, rebuilt.getTopology().stream()
                    .map(NodeIdentifier::getId)
                    .collect(Collectors.toSet()),
                    "self-register + replay of the committed log reconstructs the running map");
            for (final RaftNode node : new RaftNode[]{nodeA, nodeB, nodeC}) {
                assertEquals(expected, knownNodeIds(node),
                        node.getId() + " holds exactly the map the replay reconstructs");
            }
        }
    }

    @Test
    void anAnnounceNamingADepartedMemberIsRefusedWithoutRegisteringOrReplying() throws Throwable {
        // Same rule as the (a) test: the discovery instance must be the manager's.
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            final RaftNode nodeB = raftManager.newNode("nodeB", new NodeAddress("addressB"));
            final RaftNode nodeC = raftManager.newNode("nodeC", new NodeAddress("addressC"));
            discovery.addKnownNode(nodeA.getNodeAddress())
                    .addKnownNode(nodeB.getNodeAddress())
                    .addKnownNode(nodeC.getNodeAddress());
            middleware.addNode(nodeA).addNode(nodeB).addNode(nodeC);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            assertElectedOneLeaderTwoFollowers(middleware);
            final RaftNode leader = findLeader(middleware);

            // Commit the removal of nodeB; every member folds it, nodeB included
            // (retain-and-deliver: the entry reaches the leaver before any severing).
            final ClusterJoinRequest leaveB = new ClusterJoinRequest()
                    .setNodeId("nodeB").setNodeAddress(nodeB.getNodeAddress()).setOperation(ClusterOperation.LEAVE);
            leader.submit(leaveB).get(5, TimeUnit.SECONDS);

            final Set<String> survivors = Set.of("nodeA", "nodeC");
            for (final RaftNode node : new RaftNode[]{nodeA, nodeB, nodeC}) {
                assertWithinTimeout(node.getId() + "'s topology did not drop nodeB after the committed LEAVE",
                        10, TimeUnit.SECONDS, () -> survivors.equals(knownNodeIds(node)));
                assertEquals(2, ((RaftNodeImpl) node).clusterTopology.getMajorityCount(),
                        node.getId() + ": the majority re-computed over the shrunken map -- 3 members -> 2, 2 members -> 2");
                assertTrue(((RaftNodeImpl) node).membershipFold.isDeparted("nodeB"),
                        node.getId() + " records the departure of nodeB");
            }

            // The refused case: the departed member (still holding an active connection
            // -- severing is stage 5) announces itself together with an unknown member.
            // The departed id names the stale list, so the WHOLE announce must be
            // refused before anything is registered or the sender bound.
            final RecordingSender departed = new RecordingSender("nodeB");
            ((RaftNodeImpl) nodeA).currentReceiver().onAnnounceClusterTopology(departed, new AnnounceClusterTopology(List.of(
                    new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier("nodeB", new NodeAddress("addressB")),
                    new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier("rogue", new NodeAddress("rogueAddress")))));

            assertEquals(survivors, knownNodeIds(nodeA),
                    "a departed member's announce is refused wholesale -- not even its valid entries re-enter");
            assertEquals(2, ((RaftNodeImpl) nodeA).clusterTopology.getMajorityCount(),
                    "the refusal changes no quorum");
            assertTrue(departed.announcedTopologies().isEmpty(), "a refused announce gets no reply out");
            assertTrue(departed.remoteNodeIdBindings().isEmpty(), "a refused announce binds the connection not at all");

            // The contrast: an equivalent announce from a NON-departed member passes
            // the guard -- its unknown member is admitted and the quorum grows. The
            // refusal above is a targeted rejection, not a blanket one.
            final RecordingSender survivor = new RecordingSender("nodeC");
            ((RaftNodeImpl) nodeA).currentReceiver().onAnnounceClusterTopology(survivor, new AnnounceClusterTopology(List.of(
                    new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier("nodeC", new NodeAddress("addressC")),
                    new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier("rogue", new NodeAddress("rogueAddress")))));

            assertEquals(Set.of("nodeA", "nodeC", "rogue"), knownNodeIds(nodeA),
                    "an announce from a non-departed member is still admitted");
            assertEquals(2, ((RaftNodeImpl) nodeA).clusterTopology.getMajorityCount(),
                    "the admitted map (3 members) still requires 2 -- admission moved the map, not the quorum number");
        }
    }

    private static ClusterJoinRequest join(String nodeId, NodeAddress nodeAddress) {
        return new ClusterJoinRequest()
                .setNodeId(nodeId)
                .setNodeAddress(nodeAddress)
                .setOperation(ClusterOperation.JOIN);
    }

    private static Set<String> knownNodeIds(RaftNode node) {
        return node.getKnownNodes().join().stream()
                .map(NodeIdentifier::getId)
                .collect(Collectors.toSet());
    }

    private static RaftNode findLeader(PassThruMiddleware middleware) {
        return middleware.getAddressRaftNodeMap().values().stream()
                .filter(node -> NodeStates.LEADER.equals(node.getNodeState().join()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no leader present"));
    }

    private static void assertElectedOneLeaderTwoFollowers(PassThruMiddleware middleware) {
        assertWithinTimeout("cluster did not settle with one leader and two followers",
                10, TimeUnit.SECONDS, () -> {
                    final List<RaftNode> nodes = new ArrayList<>(middleware.getAddressRaftNodeMap().values());
                    final long leaders = nodes.stream().filter(n -> NodeStates.LEADER.equals(n.getNodeState().join())).count();
                    final long followers = nodes.stream().filter(n -> NodeStates.FOLLOWER.equals(n.getNodeState().join())).count();
                    return leaders == 1 && followers == 2;
                });
    }

    private static void assertWithinTimeout(String message, long wait, TimeUnit unit, Supplier<Boolean> condition) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        while (System.currentTimeMillis() < deadline) {
            if (Boolean.TRUE.equals(condition.get())) {
                return;
            }
            try {
                //noinspection BusyWait
                Thread.sleep(25);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(ex);
            }
        }
        fail(message);
    }

    /**
     * The same recording stub shape RaftNodeBehaviorFollowerInstallSnapshotTest drives:
     * identifies itself as the sender and records every binding and reply it is asked
     * to perform, so a refusal (nothing recorded) and an admission (registration,
     * binding) are distinguishable from the stub's own log.
     */
    private static final class RecordingSender implements NodeConnectionOutbound {
        private final String remoteNodeId;
        private final List<String> remoteNodeIdBindings = new ArrayList<>();
        private final List<AnnounceClusterTopology> announcedTopologies = new ArrayList<>();

        RecordingSender(String remoteNodeId) {
            this.remoteNodeId = remoteNodeId;
        }

        @Override
        public String getRemoteNodeId() {
            return remoteNodeId;
        }

        @Override
        public void setRemoteNodeId(String remoteNodeId) {
            remoteNodeIdBindings.add(remoteNodeId);
        }

        @Override
        public NodeAddress getRemoteNodeAddress() {
            return new NodeAddress("stub-" + (remoteNodeId == null ? "unbound" : remoteNodeId));
        }

        @Override
        public TermIndex getTermIndex() {
            return new TermIndex(0, 0L);
        }

        @Override
        public void setTermIndex(TermIndex termIndex) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public Instant getLastEntriesSent() {
            return Instant.EPOCH;
        }

        @Override
        public void setLastEntriesSent(Instant lastEntriesSent) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public Instant getLastEntriesAcknowledged() {
            return Instant.EPOCH;
        }

        @Override
        public void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendIntroduction(Introduction introduction) {
        }

        @Override
        public void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology) {
            announcedTopologies.add(announceClusterTopology);
        }

        @Override
        public CompletableFuture<StateResponse> sendStateRequest(StateRequest stateRequest) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendStateResponse(StateResponse stateResponse) {
        }

        @Override
        public void sendVoteRequest(VoteRequest voteRequest) {
        }

        @Override
        public void sendVoteResponse(VoteResponse voteResponse) {
        }

        @Override
        public void sendPreVoteRequest(PreVoteRequest preVoteRequest) {
        }

        @Override
        public void sendPreVoteResponse(PreVoteResponse preVoteResponse) {
        }

        @Override
        public void sendAppendEntries(AppendEntries appendEntries) {
        }

        @Override
        public void sendAcknowledgeEntries(AcknowledgeEntries acknowledgeEntries) {
        }

        @Override
        public void sendInstallSnapshot(InstallSnapshot installSnapshot) {
        }

        @Override
        public void sendInstallSnapshotResponse(InstallSnapshotResponse installSnapshotResponse) {
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCachePut(CachePutRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheDelete(CacheDeleteRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheExpire(CacheExpireRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheFlush(CacheFlushRequest request) {
            throw new UnsupportedOperationException("test stub");
        }


        @Override
        public CompletableFuture<CacheReadResponse> sendCacheRead(CacheReadRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendCacheWriteResponse(CacheWriteResponse response) {
        }

        @Override
        public void sendCacheReadResponse(CacheReadResponse response) {
        }

        @Override
        public CompletableFuture<FailoverResponse> sendFailoverRequest(FailoverRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendFailoverResponse(FailoverResponse response) {
        }

        @Override
        public CompletableFuture<LogFetchResponse> sendLogFetchRequest(LogFetchRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendLogFetchResponse(LogFetchResponse response) {
        }

        List<String> remoteNodeIdBindings() {
            return List.copyOf(remoteNodeIdBindings);
        }

        List<AnnounceClusterTopology> announcedTopologies() {
            return List.copyOf(announcedTopologies);
        }
    }
}
