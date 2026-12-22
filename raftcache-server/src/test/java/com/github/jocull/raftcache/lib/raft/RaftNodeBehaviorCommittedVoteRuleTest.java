package com.github.jocull.raftcache.lib.raft;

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
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * COMMITTED-INDEX VOTE RULE (ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14, defect #6,
 * "hollow-node stale read") regression.
 *
 * <p>The second {@code endurance-extreme} RED served 17 stale keys — a value OLDER than the
 * cluster's committed burst — because a "hollow" node won leadership and led from pre-commit
 * state: it held a HIGH log tail (a snapshot boundary) while its COMMITTED point sat far below
 * the cluster's. Raft §5.4.2's up-to-date rule compares LOG TAIL only, and a fresh/restarted
 * peer (empty log) rubber-stamps its vote to ANY non-empty candidate — so a hollow node can
 * assemble a quorum and win.
 *
 * <p>The fix moves the defense to the VOTE GATE (where the cluster decides who leads):
 *
 * <ul>
 *   <li><b>Candidate side</b> — the {@link VoteRequest} now also carries the candidate's OWN
 *       committed point (new optional wire field; absence = a legacy frame from an older build).</li>
 *   <li><b>Voter side</b> — a voter grants iff BOTH clauses pass: the §5.4.2 tail clause
 *       (unchanged baseline) AND the new committed clause, {@code candidate.committedIndex
 *       >= voter.committedIndex} (committed entries are immutable, so the index alone orders
 *       committed data). A legacy frame (committed point absent) is judged on the tail clause
 *       alone — the compatibility clause.</li>
 * </ul>
 *
 * <p>Strictly stricter grants are safe by construction (any quorum a candidate can assemble
 * under this rule is a subset of one it could under the tail-only rule); at most a liveness
 * cost. The former two-gate remedy (a post-majority step-down gate plus a leader read-refusal
 * gate, both keyed on an observed-committed watermark) livelocked the cluster and has been
 * removed — these tests pin the vote-gate rule that replaces it.
 */
class RaftNodeBehaviorCommittedVoteRuleTest {
    private static final int TERM = 1;
    private static final long VOTER_TAIL_INDEX = 5L;
    private static final long VOTER_COMMITTED_INDEX = 5L;

    /** Convenience for the messages-package TermIndex (clashes with the package-level one). */
    private static com.github.jocull.raftcache.lib.raft.messages.TermIndex ti(int term, long index) {
        return new com.github.jocull.raftcache.lib.raft.messages.TermIndex(term, index);
    }

    private static void appendLog(RaftNodeImpl node, long count) {
        for (long i = 1; i <= count; i++) {
            node.logs.appendLog(TERM, "entry-" + i);
        }
    }

    private static void commitTo(RaftNodeImpl node, long index) {
        node.logs.commit(new TermIndex(TERM, index));
    }

    private static void registerPeer(RaftNodeImpl node, String peerId) {
        node.clusterTopology.register(new NodeIdentifier(peerId, new NodeAddress(peerId + "-addr")));
    }

    private static int termOf(RaftNodeImpl node) {
        return ((RaftNodeBehavior) node.currentReceiver()).term;
    }

    private static NodeStates stateOf(RaftNodeImpl node) {
        return ((RaftNodeBehavior) node.currentReceiver()).state;
    }

    private static void closeCurrent(RaftNodeImpl node) {
        ((RaftNodeBehavior) node.currentReceiver()).close();
    }

    /** A deterministic started FOLLOWER of term 0 holding committed data up to (TERM, 5). */
    private static RaftNodeImpl newCommittedVoter(PassThruMiddleware middleware, RaftManager raftManager) {
        final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("voter", new NodeAddress("voter-addr"));
        middleware.addNode(node);
        appendLog(node, VOTER_TAIL_INDEX);
        commitTo(node, VOTER_COMMITTED_INDEX); // committed point = (TERM, 5)
        assertEquals(new TermIndex(TERM, VOTER_TAIL_INDEX), node.logs.getCurrentTermIndex(),
                "precondition: voter tail is (TERM, 5)");
        assertEquals(new TermIndex(TERM, VOTER_COMMITTED_INDEX), node.logs.getCommittedTermIndex(),
                "precondition: voter committed point is (TERM, 5)");
        node.start().join();
        assertEquals(NodeStates.FOLLOWER, stateOf(node), "precondition: started follower");
        return node;
    }

    // ---- Voter side: the committed-index clause ----

    /**
     * THE DISCRIMINATOR (the exact defect #6 shape): a "hollow" candidate whose LOG TAIL is
     * ahead of the voter's (the §5.4.2 clause PASSES) but whose COMMITTED point is behind
     * the voter's committed data must be DENIED. Under the pre-fix tail-only rule this very
     * candidate was granted — which is how a hollow node assembled its quorum and led from
     * pre-commit state. And the denial must not burn the vote: a legitimate candidate in the
     * same term is still granted afterwards.
     */
    @Test
    void voter_deniesHollowCandidate_aheadOnTail_behindOnCommitted_denialDoesNotBurnVote() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl voter = newCommittedVoter(middleware, raftManager);

            // Hollow: tail (1, 100) — AHEAD of the voter's (1, 5) → the tail clause passes;
            // committed (1, 3) — BEHIND the voter's (1, 5) → the committed clause must deny.
            final RecordingSender hollow = new RecordingSender("hollowCandidate");
            voter.currentReceiver().onVoteRequest(hollow,
                    new VoteRequest(TERM, "hollowCandidate", ti(TERM, 100L), ti(TERM, 3L)));

            assertEquals(1, hollow.voteResponses().size(), "a denial must be an explicit response, not silence");
            assertFalse(hollow.voteResponses().get(0).isVoteGranted(),
                    "a candidate behind the voter's committed point must be denied even when its log tail is ahead");
            assertEquals(TERM, hollow.voteResponses().get(0).getTerm(), "the denial must echo the accepted term");

            // THE DISCRIMINATOR: the denial must NOT have burned the vote — a legitimate
            // up-to-date candidate (tail (1,6) ahead, committed (1,5) at par) in the SAME
            // term must still be granted.
            final RecordingSender legitimate = new RecordingSender("legitimateCandidate");
            voter.currentReceiver().onVoteRequest(legitimate,
                    new VoteRequest(TERM, "legitimateCandidate", ti(TERM, 6L), ti(TERM, VOTER_COMMITTED_INDEX)));

            assertEquals(1, legitimate.voteResponses().size(),
                    "a denial must not burn the vote: the legitimate same-term candidate must still receive a response");
            assertTrue(legitimate.voteResponses().get(0).isVoteGranted(),
                    "a candidate at par on committed data and ahead on tail must be granted");

            assertEquals(NodeStates.FOLLOWER, stateOf(voter), "the vote path must not change the role");
            closeCurrent(voter);
        }
    }

    /**
     * Fail-safe, not fail-open: a candidate AT PAR with the voter on committed data (and ahead
     * on tail) must still be granted — holding the same committed set {@code {1..5}} means
     * the candidate is NOT behind. (If the clause over-refused at par, a cluster whose nodes
     * all sit on the same committed point could stop electing.)
     */
    @Test
    void voter_grantsCandidate_atParOnCommitted_andAheadOnTail() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl voter = newCommittedVoter(middleware, raftManager);

            final RecordingSender atPar = new RecordingSender("atParCandidate");
            voter.currentReceiver().onVoteRequest(atPar,
                    new VoteRequest(TERM, "atParCandidate", ti(TERM, 6L), ti(TERM, VOTER_COMMITTED_INDEX)));

            assertEquals(1, atPar.voteResponses().size(), "the at-par candidate must receive a response");
            assertTrue(atPar.voteResponses().get(0).isVoteGranted(),
                    "a candidate holding the SAME committed set must not be refused");
            assertEquals(NodeStates.FOLLOWER, stateOf(voter));
            closeCurrent(voter);
        }
    }

    /**
     * Compatibility clause: a LEGACY frame — a candidate from an older build that reports no
     * committed point at all (null, not (0,0)) — is judged on the §5.4.2 tail clause alone,
     * exactly as before. Rolling upgrade must not let new voters strand old candidates.
     */
    @Test
    void voter_grantsLegacyCandidate_committedPointAbsent_tailClauseAlone() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl voter = newCommittedVoter(middleware, raftManager);

            // Three-argument construction = a legacy frame (committed point not reported).
            final RecordingSender legacy = new RecordingSender("legacyCandidate");
            voter.currentReceiver().onVoteRequest(legacy,
                    new VoteRequest(TERM, "legacyCandidate", ti(TERM, VOTER_TAIL_INDEX)));

            assertEquals(1, legacy.voteResponses().size(), "a legacy candidate must receive a response");
            assertTrue(legacy.voteResponses().get(0).isVoteGranted(),
                    "a legacy (committed-absent) frame is judged on the tail clause alone: the voter's own tail (1,5) is at par");
            assertEquals(NodeStates.FOLLOWER, stateOf(voter));
            closeCurrent(voter);
        }
    }

    /**
     * Liveness pin (the behavior the defect exploited, deliberately KEPT): a FRESH voter
     * (empty log: tail (0,0), committed (0,0)) still rubber-stamps a non-empty candidate —
     * this is how a restarted node re-joins and how any election can start. The committed
     // clause must not over-refuse for a voter that holds no committed data.
     */
    @Test
    void freshVoter_grantsCandidate_withCommittedData() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl fresh = (RaftNodeImpl) raftManager.newNode("fresh", new NodeAddress("fresh-addr"));
            middleware.addNode(fresh);
            fresh.start().join();
            assertEquals(new TermIndex(0, 0L), fresh.logs.getCurrentTermIndex(),
                    "precondition: the fresh voter holds no log at all");
            assertEquals(new TermIndex(0, 0L), fresh.logs.getCommittedTermIndex(),
                    "precondition: the fresh voter has committed nothing");

            final RecordingSender candidate = new RecordingSender("candidate");
            fresh.currentReceiver().onVoteRequest(candidate,
                    new VoteRequest(TERM, "candidate", ti(TERM, VOTER_TAIL_INDEX), ti(TERM, VOTER_COMMITTED_INDEX)));

            assertEquals(1, candidate.voteResponses().size(), "the fresh voter must respond");
            assertTrue(candidate.voteResponses().get(0).isVoteGranted(),
                    "a fresh voter holds no committed data, so the committed clause cannot deny — elections must stay possible");
            closeCurrent(fresh);
        }
    }

    /**
     * The committed clause is ADDITIVE, not a replacement: the §5.4.2 tail clause must still
     // be able to deny on its own. A candidate AHEAD on committed data but BEHIND on log tail
     // is denied — the two clauses are ANDed.
     */
    @Test
    void tailClause_stillDenies_candidateAheadOnCommitted_behindOnTail() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl voter = newCommittedVoter(middleware, raftManager);

            // Committed (1, 5) = at par (passes the committed clause), tail (1, 3) BEHIND
            // the voter's (1, 5) (fails the tail clause) -> deny.
            final RecordingSender staleTail = new RecordingSender("staleTailCandidate");
            voter.currentReceiver().onVoteRequest(staleTail,
                    new VoteRequest(TERM, "staleTailCandidate", ti(TERM, 3L), ti(TERM, VOTER_COMMITTED_INDEX)));

            assertEquals(1, staleTail.voteResponses().size(), "the stale-tail candidate must receive a response");
            assertFalse(staleTail.voteResponses().get(0).isVoteGranted(),
                    "the §5.4.2 tail clause must still deny a behind-tail candidate even when committed is at par");
            assertEquals(NodeStates.FOLLOWER, stateOf(voter));
            closeCurrent(voter);
        }
    }

    // ---- Candidate side: the request reports the candidate's own committed point ----

    /**
     * The other half of the rule: a candidate must REPORT its own committed point in the
     * {@link VoteRequest} it sends — that is the datum the voters' committed clause compares
     * against. (Two peers => majority 2, so the candidate's own vote (1) is not a majority
     // and the fan-out to its active connection actually runs.)
     */
    @Test
    void candidate_reportsOwnCommittedPoint_inVoteRequest() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
            middleware.addNode(node);
            appendLog(node, VOTER_TAIL_INDEX);
            commitTo(node, VOTER_COMMITTED_INDEX); // committed point = (TERM, 5)
            registerPeer(node, "peerA"); // 2 nodes -> majority 2: no self-election, fan-out runs
            node.start().join();

            final RecordingSender peer = new RecordingSender("peerA");
            node.activeConnections.add(peer);

            node.convertToCandidate(TERM);
            assertEquals(NodeStates.CANDIDATE, stateOf(node), "precondition: a deterministic candidate of term 1");

            assertEquals(1, peer.voteRequests().size(), "the candidate must send exactly one vote request");
            final VoteRequest request = peer.voteRequests().get(0);
            assertEquals(TERM, request.getTerm(), "the request must carry the campaign term");
            assertEquals(node.getId(), request.getCandidateId(), "the request must name the candidate");
            assertEquals(TERM, request.getLastLogTermIndex().getTerm(), "the request must report the log tail's term");
            assertEquals(VOTER_TAIL_INDEX, request.getLastLogTermIndex().getIndex(), "the request must report the log tail's index");
            assertNotNull(request.getCommittedTermIndex(),
                    "the request must report the candidate's committed point (the committed clause's datum)");
            assertEquals(TERM, request.getCommittedTermIndex().getTerm(), "the reported committed term must be the node's own");
            assertEquals(VOTER_COMMITTED_INDEX, request.getCommittedTermIndex().getIndex(),
                    "the reported committed index must be the node's own (TERM, 5)");

            closeCurrent(node);
        }
    }

    /**
     * A minimal {@link NodeConnectionOutbound} that identifies itself as a given peer and
     * records the {@link VoteResponse}s and {@link VoteRequest}s it is asked to send.
     * Everything else is inert.
     */
    private static final class RecordingSender implements NodeConnectionOutbound {
        private final String remoteNodeId;
        private final List<VoteResponse> voteResponses = new ArrayList<>();
        private final List<VoteRequest> voteRequests = new ArrayList<>();

        RecordingSender(String remoteNodeId) {
            this.remoteNodeId = remoteNodeId;
        }

        @Override
        public String getRemoteNodeId() {
            return remoteNodeId;
        }

        @Override
        public void setRemoteNodeId(String remoteNodeId) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public NodeAddress getRemoteNodeAddress() {
            return new NodeAddress("stub-" + remoteNodeId);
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
            voteRequests.add(voteRequest);
        }

        @Override
        public void sendVoteResponse(VoteResponse voteResponse) {
            voteResponses.add(voteResponse);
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

        List<VoteResponse> voteResponses() {
            return List.copyOf(voteResponses);
        }

        List<VoteRequest> voteRequests() {
            return List.copyOf(voteRequests);
        }
    }
}
