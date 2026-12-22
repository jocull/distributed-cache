package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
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
 * MEMBERSHIP.md stage 3 pins: the 2 -&gt; 3 loopback cluster reads the post-join majority
 * as two-of-three -- leader plus EITHER peer commits, leader alone does not -- and, the
 * safety discriminator, a join that is appended but not yet committed cannot be pushed
 * to commit by a witness set the pre-change config could not count: the in-flight
 * newcomer's adopted tail is excluded from the quorum by the topology gate, so the
 * commit stays at the epoch and the fold never runs.
 */
public class MembershipStage3Test {

    @Test
    void aJoinedThirdNodeRaisesTheQuorumToTwoOfThree() throws Exception {
        // Same rule as the stage-2 pins: the discovery instance MUST be the one handed
        // to the manager (RaftManager passes it to every node it creates and to the
        // join-link bridge); a separate instance would be invisible to
        // connectWithTopology() and no cluster would form.
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeL = raftManager.newNode("nodeL", new NodeAddress("addressL"));
            final RaftNode nodeP = raftManager.newNode("nodeP", new NodeAddress("addressP"));
            final RaftNode nodeD = raftManager.newNode("nodeD", new NodeAddress("addressD"));
            discovery.addKnownNode(nodeL.getNodeAddress())
                    .addKnownNode(nodeP.getNodeAddress())
                    .addKnownNode(nodeD.getNodeAddress());
            middleware.addNode(nodeL).addNode(nodeP).addNode(nodeD);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            assertElectedOneLeaderTwoFollowers(middleware);
            final RaftNode leader = findLeader(middleware);

            // The join commits under the PRE-change config (OQ-3: the new member only
            // counts toward the quorum once committed and folded); afterwards all three
            // nodes hold the committed map and read a majority of 2 out of 3.
            leader.submit(join("nodeD", nodeD.getNodeAddress())).get(5, TimeUnit.SECONDS);

            final Set<String> members = Set.of("nodeL", "nodeP", "nodeD");
            for (final RaftNode node : new RaftNode[]{nodeL, nodeP, nodeD}) {
                assertWithinTimeout(node.getId() + "'s membership map did not settle with the committed join",
                        10, TimeUnit.SECONDS, () -> members.equals(knownNodeIds(node)));
                assertEquals(2, ((RaftNodeImpl) node).clusterTopology.getMajorityCount(),
                        node.getId() + ": the post-join majority reads two-of-three");
            }

            // The two non-leader peers, whoever won the election.
            final List<RaftNode> peers = new ArrayList<>(middleware.getAddressRaftNodeMap().values());
            peers.remove(leader);

            // (a) leader + one live peer = two-of-three: the entry commits even with
            //     one peer sealed.
            middleware.interrupt(peers.get(0).getNodeAddress());
            try {
                leader.submit("probe: leader plus one peer commits").get(3, TimeUnit.SECONDS);
            } finally {
                middleware.restore(peers.get(0).getNodeAddress());
            }

            // (b) leader alone = one-of-three: the appended entry must NOT commit
            //     while both peers are sealed.
            middleware.interrupt(peers.get(0).getNodeAddress());
            middleware.interrupt(peers.get(1).getNodeAddress());
            final CompletableFuture<RaftLog<String>> leaderAlone;
            try {
                leaderAlone = leader.submit("probe: leader alone does not commit");
                Thread.sleep(1000);
                assertFalse(leaderAlone.isDone(),
                        "leader alone is one-of-three: the entry must not commit with both peers sealed");
            } finally {
                middleware.restore(peers.get(0).getNodeAddress());
                middleware.restore(peers.get(1).getNodeAddress());
            }
            // The restored cluster is healthy again: leader + either peer carries the
            // stuck entry to commit.
            assertWithinTimeout("the stuck entry did not commit after both peers were restored",
                    5, TimeUnit.SECONDS, () -> leaderAlone.isDone());
        }
    }

    @Test
    void anInFlightJoinDoesNotCommitOnThePreChangeConfigMinusOne() throws Exception {
        // 2-node cluster: the pre-change config is {leader, follower}, quorum 2-of-2.
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeL = raftManager.newNode("nodeL", new NodeAddress("addressL"));
            final RaftNode nodeP = raftManager.newNode("nodeP", new NodeAddress("addressP"));
            discovery.addKnownNode(nodeL.getNodeAddress())
                    .addKnownNode(nodeP.getNodeAddress());
            middleware.addNode(nodeL).addNode(nodeP);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            final RaftNode leader = assertElectedOneLeaderOneFollower(middleware);
            final RaftNodeImpl leaderImpl = (RaftNodeImpl) leader;
            final RaftNode follower = middleware.getAddressRaftNodeMap().values().stream()
                    .filter(node -> !node.equals(leader))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("the 2-node cluster has no follower"));

            // Seal the sole replica BEFORE the join is appended: its stored tail is
            // pinned at the epoch, the maximum witness the pre-change config can still
            // supply. The newcomer (nodeD) is not a real node at all -- the leader's
            // adoption-style connection record for it (below) stands in for the
            // in-flight join.
            middleware.interrupt(follower.getNodeAddress());

            final long commitBefore = leaderImpl.logs.getCommittedTermIndex().getIndex();
            final CompletableFuture<RaftLog<ClusterJoinRequest>> inFlightJoin =
                    leader.submit(join("nodeD", new NodeAddress("addressD")));
            assertWithinTimeout("the join entry was not appended on the leader",
                    5, TimeUnit.SECONDS,
                    () -> leaderImpl.logs.getCurrentTermIndex().getIndex() > commitBefore);

            // The leader's book-keeping for nodeD, injected under the same monitor
            // getActiveConnections() takes so the heartbeat loop never walks a half
            // updated list.
            final StoringSender nodeDConnection = new StoringSender("nodeD");
            synchronized (leaderImpl.activeConnections) {
                leaderImpl.activeConnections.add(nodeDConnection);
            }

            // Drive the very ack an in-flight joiner would send: success, tail exactly
            // the appended join index. The handler adopts the tail BEFORE running the
            // commit math; the gate (b) exclusion must then keep nodeD out of the
            // quorum, and the sealed follower's epoch tail equals -- but never outruns
            // -- the commit position, so 2-of-2 is not met.
            final TermIndex joinTail = leaderImpl.logs.getCurrentTermIndex();
            leaderImpl.currentReceiver().onAcknowledgeEntries(nodeDConnection,
                    new AcknowledgeEntries(joinTail.getTerm(), true,
                            new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                                    joinTail.getTerm(), joinTail.getIndex())));

            Thread.sleep(1000);

            // The handler DID act -- the adopted tail is in the connection
            // book-keeping -- so the only reason for non-commit is the topology
            // exclusion the gate performs, not a missing acknowledgement.
            assertEquals(joinTail, nodeDConnection.getTermIndex(),
                    "the in-flight joiner's ack was adopted on the leader's connection book-keeping");
            assertFalse(inFlightJoin.isDone(),
                    "an in-flight join must not commit: the pre-change config minus one member cannot carry it");
            assertEquals(commitBefore, leaderImpl.logs.getCommittedTermIndex().getIndex(),
                    "the commit position is still the epoch");
            assertEquals(NodeStates.LEADER, leader.getNodeState().join(),
                    "an equal-term ack did not step the leader down -- the non-commit is the gate, not a re-election");
            assertFalse(knownNodeIds(leader).contains("nodeD"),
                    "the fold never ran: nodeD is not a member of the leader's map");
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

    private static RaftNode assertElectedOneLeaderOneFollower(PassThruMiddleware middleware) {
        assertWithinTimeout("cluster did not settle with one leader and one follower",
                10, TimeUnit.SECONDS, () -> {
                    final List<RaftNode> nodes = new ArrayList<>(middleware.getAddressRaftNodeMap().values());
                    final long leaders = nodes.stream().filter(n -> NodeStates.LEADER.equals(n.getNodeState().join())).count();
                    final long followers = nodes.stream().filter(n -> NodeStates.FOLLOWER.equals(n.getNodeState().join())).count();
                    return leaders == 1 && followers == 1;
                });
        return findLeader(middleware);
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
     * The in-flight joiner as it sits in the leader's outbound connection list:
     * identifies itself as "nodeD", drops every send (it is an object in the list, not
     * a real node) -- and, unlike the stage-2 recording stub, ADOPTS the tail the
     * leader writes via setTermIndex() and hands it back from getTermIndex(). The ack
     * handler stores before the commit math, so a stub that reported (0,0) could not
     * show the adoption; only this one isolates the topology exclusion as the sole
     * reason the commit does not advance.
     */
    private static final class StoringSender implements NodeConnectionOutbound {
        private final String remoteNodeId;
        private volatile TermIndex termIndex = new TermIndex(0, 0L);

        StoringSender(String remoteNodeId) {
            this.remoteNodeId = remoteNodeId;
        }

        @Override
        public String getRemoteNodeId() {
            return remoteNodeId;
        }

        @Override
        public void setRemoteNodeId(String remoteNodeId) {
        }

        @Override
        public NodeAddress getRemoteNodeAddress() {
            return new NodeAddress("stub-" + (remoteNodeId == null ? "unbound" : remoteNodeId));
        }

        @Override
        public TermIndex getTermIndex() {
            return termIndex;
        }

        @Override
        public void setTermIndex(TermIndex termIndex) {
            this.termIndex = termIndex;
        }

        @Override
        public Instant getLastEntriesSent() {
            return Instant.EPOCH;
        }

        @Override
        public void setLastEntriesSent(Instant lastEntriesSent) {
        }

        @Override
        public Instant getLastEntriesAcknowledged() {
            return Instant.EPOCH;
        }

        @Override
        public void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged) {
        }

        @Override
        public void sendIntroduction(Introduction introduction) {
        }

        @Override
        public void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology) {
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
    }
}
