package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.messages.AcknowledgeEntries;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.AnnounceClusterTopology;
import com.github.jocull.raftcache.lib.raft.messages.CacheDeleteRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheExpireRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheFlushRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheWriteResponse;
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
import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mutation proof for {@code getLeader()}'s eager-settle contract (S1 canary fix, 2026-12-09).
 *
 * <p>The S1 canary read died of exactly this: a follower whose NOT_LEADER reply must carry a
 * leader hint calls {@code getLeader()}, whose old {@code allOf()} gate held the answer
 * hostage to the SLOWEST fanned-out future. One killed peer — still sitting in
 * {@code activeConnections}, never answering — parked the reply on the node's 5 s request
 * timeout, outliving the client's 5 s read budget. The fix settles the query the moment
 * ANY responder reports LEADER; this test plants a connection that NEVER answers and
 * asserts the query still resolves on the live leader's answer, within a budget far below
 * the 5 s request timeout a regression to the allOf gate would need.
 */
public class RaftNodeGetLeaderToleranceTest {
    /**
     * The discriminating budget: the production backstop for a non-responding peer is the
     * 5 s request timeout (NodeRequests); a regression to the allOf gate would need the
     * full 5 s (or hang on a truly-dead future), so any budget below that discriminates.
     */
    private static final long QUERY_BUDGET_MS = 2_000;

    @Test
    void getLeader_settlesOnLiveLeaderAnswer_despiteNeverAnsweringPeer() throws InterruptedException, ExecutionException, TimeoutException {
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            final RaftNode nodeB = raftManager.newNode("nodeB", new NodeAddress("addressB"));
            discovery.addKnownNode(nodeA.getNodeAddress()).addKnownNode(nodeB.getNodeAddress());
            middleware.addNode(nodeA).addNode(nodeB);
            middleware.getAddressRaftNodeMap().values().forEach(n -> n.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(n -> n.start().join());

            final RaftNode leader = assertResultWithinTimeout("no leader elected", 5, TimeUnit.SECONDS, () ->
                    NodeStates.LEADER.equals(nodeA.getNodeState().join()) ? nodeA
                            : NodeStates.LEADER.equals(nodeB.getNodeState().join()) ? nodeB
                            : null);
            final RaftNode follower = leader == nodeA ? nodeB : nodeA;

            // Plant the dead peer: a connection in activeConnections that NEVER answers —
            // exactly what a hard-stopped node leaves behind (the socket dies; the entry
            // lingers until eviction).
            final RaftNodeImpl followerImpl = (RaftNodeImpl) follower;
            followerImpl.activeConnections.add(new DeadPeerConnection());

            final long startNanos = System.nanoTime();
            final StateResponse got = follower.getLeader().get(QUERY_BUDGET_MS, TimeUnit.MILLISECONDS).orElseThrow();
            final long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;

            assertEquals(leader.getId(), got.getIdentifier().getId(),
                    "getLeader must resolve the live leader's answer");
            assertTrue(elapsedMs < QUERY_BUDGET_MS,
                    "getLeader took " + elapsedMs + " ms — a non-responding peer must not hold it to its "
                            + "request timeout (allOf-gate regression?)");

            // A leader querying its own leader resolves itself — the unique answer, no fan-out.
            final StateResponse self = leader.getLeader().get(QUERY_BUDGET_MS, TimeUnit.MILLISECONDS).orElseThrow();
            assertEquals(leader.getId(), self.getIdentifier().getId(),
                    "a leader's getLeader must be itself");
        }
    }

    /**
     * The never-answering connection: every request future stays pending forever. The
     * production analogue is bounded (the 5 s request timeout cancels it); unbounded here
     * is the STRICTER mutation — a regression to the allOf gate hangs past any budget.
     */
    private static final class DeadPeerConnection implements NodeConnectionOutbound {
        private String remoteNodeId = "deadPeer";
        private TermIndex termIndex = new TermIndex(0, 0);
        private Instant lastEntriesSent = Instant.EPOCH;
        private Instant lastEntriesAcknowledged = Instant.EPOCH;

        @Override
        public CompletableFuture<StateResponse> sendStateRequest(StateRequest stateRequest) {
            return new CompletableFuture<>(); // never completes
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCachePut(CachePutRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheDelete(CacheDeleteRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheExpire(CacheExpireRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheFlush(CacheFlushRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<CacheReadResponse> sendCacheRead(CacheReadRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<FailoverResponse> sendFailoverRequest(FailoverRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public String getRemoteNodeId() {
            return remoteNodeId;
        }

        @Override
        public void setRemoteNodeId(String remoteNodeId) {
            this.remoteNodeId = remoteNodeId;
        }

        @Override
        public NodeAddress getRemoteNodeAddress() {
            return new NodeAddress("deadPeer");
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
            return lastEntriesSent;
        }

        @Override
        public void setLastEntriesSent(Instant lastEntriesSent) {
            this.lastEntriesSent = lastEntriesSent;
        }

        @Override
        public Instant getLastEntriesAcknowledged() {
            return lastEntriesAcknowledged;
        }

        @Override
        public void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged) {
            this.lastEntriesAcknowledged = lastEntriesAcknowledged;
        }

        // Every other verb is unreachable on the query path — fail loudly if a regression routes one here.
        private UnsupportedOperationException no(String verb) {
            return new UnsupportedOperationException("DeadPeerConnection." + verb);
        }

        @Override
        public void sendIntroduction(Introduction introduction) {
            throw no("sendIntroduction");
        }

        @Override
        public void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology) {
            throw no("sendAnnounceClusterTopology");
        }

        @Override
        public void sendStateResponse(StateResponse stateResponse) {
            throw no("sendStateResponse");
        }

        @Override
        public void sendVoteRequest(VoteRequest voteRequest) {
            throw no("sendVoteRequest");
        }

        @Override
        public void sendVoteResponse(VoteResponse voteResponse) {
            throw no("sendVoteResponse");
        }

        @Override
        public void sendPreVoteRequest(PreVoteRequest preVoteRequest) {
            throw no("sendPreVoteRequest");
        }

        @Override
        public void sendPreVoteResponse(PreVoteResponse preVoteResponse) {
            throw no("sendPreVoteResponse");
        }

        @Override
        public void sendAppendEntries(AppendEntries appendEntries) {
            throw no("sendAppendEntries");
        }

        @Override
        public void sendAcknowledgeEntries(AcknowledgeEntries acknowledgeEntries) {
            throw no("sendAcknowledgeEntries");
        }

        @Override
        public void sendInstallSnapshot(InstallSnapshot installSnapshot) {
            throw no("sendInstallSnapshot");
        }

        @Override
        public void sendInstallSnapshotResponse(InstallSnapshotResponse installSnapshotResponse) {
            throw no("sendInstallSnapshotResponse");
        }

        @Override
        public void sendCacheWriteResponse(CacheWriteResponse response) {
            throw no("sendCacheWriteResponse");
        }

        @Override
        public void sendCacheReadResponse(CacheReadResponse response) {
            throw no("sendCacheReadResponse");
        }

        @Override
        public void sendFailoverResponse(FailoverResponse response) {
            throw no("sendFailoverResponse");
        }

        @Override
        public CompletableFuture<LogFetchResponse> sendLogFetchRequest(LogFetchRequest request) {
            return new CompletableFuture<>();
        }

        @Override
        public void sendLogFetchResponse(LogFetchResponse response) {
            throw no("sendLogFetchResponse");
        }
    }

    private static <T> T assertResultWithinTimeout(String message, long wait, TimeUnit unit, Supplier<T> fnAction) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        while (System.currentTimeMillis() < deadline) {
            final T result = fnAction.get();
            if (result != null) {
                return result;
            }
            try {
                //noinspection BusyWait
                Thread.sleep(50);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError(message, ex);
            }
        }
        throw new AssertionError(message);
    }
}
