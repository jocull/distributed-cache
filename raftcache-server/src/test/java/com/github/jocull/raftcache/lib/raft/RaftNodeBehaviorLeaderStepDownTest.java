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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Liveness pin: a LEADER that steps down for a higher-term vote must FAIL its in-flight client
 * futures instead of stranding them.
 *
 * <p>This is the deterministic single-node repro of the {@code RaftNodeDisconnectTest} flake: a
 * stall at cluster start lets a second node win a legitimate 2-of-3 vote while a client entry
 * (1,1) sits UNCOMMITTED on the original leader. The step-down
 * ({@link RaftNodeImpl#convertToFollowerForVote}) closes the leader WITHOUT rolling back the
 * log (deliberate, Raft §5.4.1 — the up-to-date rule must read the voter against the current,
 * unmutated log), so the entry's future has no commit path (quorum is now with the new leader,
 * which lacks this copy) and no cancel path (no rollback) — the client hangs to its timeout.
 *
 * <p>The fix is the close-time settle: {@code RaftNodeBehaviorLeader#closeInternal} calls
 * {@code RaftLogs.failUncommitted}, completing every future beyond the committed point with a
 * typed, retryable {@link IllegalStateException} — the same family
 * {@link RaftNode#submit} already refuses with when the node is not the leader, which is the
 * marker a client's retry loop keys on. This test drives that exact branch
 * ({@code RaftNodeBehaviorLeader#onVoteRequest} higher-term → {@code convertToFollowerForVote}
 * → close → settle) and pins, one at a time:
 *
 * <ul>
 *   <li>the legitimate step-down is UNBURNED — bound higher-term request still steps the leader
 *       down, advances the term, and grants (the §5.4.1 rule read against the intact, now-ahead
 *       voter tail);</li>
 *   <li>the log is UNMUTATED by the step-down (no rollback smuggled in with the fix);</li>
 *   <li>the in-flight client future completes EXCEPTIONALLY with an
 *       {@link IllegalStateException} — not cancelled, not hung — so the retry loop picks up
 *       whoever wins the seat.</li>
 * </ul>
 *
 * <p>Same deterministic harness as {@link RaftNodeBehaviorLeaderVoteTest} (the sibling surface
 * pin for the unbound-sender guard): a bare leader of term 1 with a bound recording sender at
 * the direct-handler surface. Idempotence is implicit in {@link CompletableFuture}: whichever
 * of commit/rollback/fail lands first completes the future; the rest are no-ops.
 */
class RaftNodeBehaviorLeaderStepDownTest {
    private static final int TERM = 1;
    private static final long OWN_LAST_INDEX = 5L;
    private static final long WAIT_SECONDS = 10L;

    /** Convenience for the messages-package TermIndex (clashes with the package-level one). */
    private static com.github.jocull.raftcache.lib.raft.messages.TermIndex ti(int term, long index) {
        return new com.github.jocull.raftcache.lib.raft.messages.TermIndex(term, index);
    }

    private static void appendLog(RaftNodeImpl node, long count) {
        for (long i = 1; i <= count; i++) {
            node.logs.appendLog(TERM, "entry-" + i);
        }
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
        // Cancel whatever the current behavior has scheduled (a follower's election timer after
        // the step-down) so it cannot interleave further mutations after we assert.
        ((RaftNodeBehavior) node.currentReceiver()).close();
    }

    /**
     * A deterministic LEADER of {@link #TERM}: two peers so the candidate phase cannot
     * self-elect, then a direct step-up to leader exactly as
     * {@link RaftNodeBehaviorLeaderVoteTest} builds its leader voters.
     */
    private static RaftNodeImpl newLeader(PassThruMiddleware middleware, RaftManager raftManager) {
        final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
        middleware.addNode(node);
        appendLog(node, OWN_LAST_INDEX);
        registerPeer(node, "peerA");
        registerPeer(node, "peerB");
        node.start().join();
        node.convertToCandidate(TERM);
        node.convertToLeader(); // deterministic LEADER of term 1
        assertEquals(NodeStates.LEADER, stateOf(node));
        assertEquals(TERM, termOf(node));
        return node;
    }

    /**
     * {@code RaftNodeImpl#submit} appends its record on the node executor; wait for the
     * submitted record to actually sit in the log before we hand the node to the vote, so the
     * failure we assert is deterministically the step-down's settle and not a race with the
     * submit's own state-check refusal.
     */
    private static void awaitTailIndex(RaftNodeImpl node, long index) {
        final long deadline = System.currentTimeMillis() + 10_000L;
        while (node.logs.getCurrentTermIndex().getIndex() < index) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("the submitted record never landed in the log (tail: "
                        + node.logs.getCurrentTermIndex() + ")");
            }
            try {
                Thread.sleep(5L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted waiting for the submit to land", e);
            }
        }
    }

    @Test
    void boundHigherTermVote_stepDown_failsTheInFlightClientFuture_insteadOfStrandingIt() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager);

            // The in-flight client write: submitted while LEADER, uncommitted. Nothing in this
            // harness can commit it (the peers have no live link, so quorum is unreachable) —
            // its only completion paths were commit() at quorum OR a rollback, and the step-down
            // below deliberately does neither (the §5.4.1 no-rollback rule). Without the fix
            // this future would hang forever: exactly the stranded (1,1) future that timed out
            // the RaftNodeDisconnectTest cluster stall.
            final CompletableFuture<RaftLog<String>> inFlight = node.submit("client-entry");

            awaitTailIndex(node, OWN_LAST_INDEX + 1);

            // THE STEP-DOWN: a legitimate higher-term vote request from a BOUND voter with a
            // tail AHEAD of ours (one past our uncommitted entry — the shape of a real rival
            // leader's log): RaftNodeBehaviorLeader#onVoteRequest's higher-term branch →
            // convertToFollowerForVote → close the leader WITHOUT rolling back, then re-dispatch
            // the vote into the fresh follower.
            final RecordingSender bound = new RecordingSender("boundCandidate");
            node.currentReceiver().onVoteRequest(bound,
                    new VoteRequest(TERM + 1, "boundCandidate", ti(TERM + 1, OWN_LAST_INDEX + 1)));

            // (1) The legitimate step-down is unburned: the seat goes, the term advances, and —
            //     read against the intact (unmutated) log — our tail is up-to-date, so the vote
            //     grants.
            assertEquals(NodeStates.FOLLOWER, stateOf(node), "a bound higher-term request must step the leader down to follower");
            assertEquals(TERM + 1, termOf(node), "a bound higher-term request must advance the term");
            assertEquals(1, bound.voteResponses().size(), "the legitimate voter must get exactly one reply");
            assertTrue(bound.voteResponses().get(0).isVoteGranted(),
                    "the up-to-date rule must grant against the intact log (the step-down must not roll it back)");

            // (2) Scope: the log is unmutated — the stranded entry still sits at the tail, exactly
            //     what a legitimate successor replays from a copy (Raft §5.3 continuity, §5.4.1).
            assertEquals(new TermIndex(TERM, OWN_LAST_INDEX + 1), node.logs.getCurrentTermIndex(),
                    "the step-down must not roll the log back; the in-flight entry stays at the tail");

            // (3) THE LIVE-NESS PIN: the in-flight client future completes exceptionally with a
            //     TYPED IllegalStateException (the retry family), not cancelled and not hung —
            //     its client can re-resolve the leader and retry against whoever won the seat.
            final ExecutionException stranded = assertThrows(ExecutionException.class,
                    () -> inFlight.get(WAIT_SECONDS, TimeUnit.SECONDS),
                    "an in-flight submit must fail fast when its leader steps down, never hang");
            assertTrue(stranded.getCause() instanceof IllegalStateException,
                    "a typed, retryable IllegalStateException expected, got: " + stranded.getCause());

            closeCurrent(node);
        }
    }

    /**
     * A minimal {@link NodeConnectionOutbound} that identifies itself as a given voter and
     * records the {@link VoteResponse}s it is asked to send. Everything else is inert; the
     * legitimate step-down replies exactly once. (Same shape as the vote-surface pin's stub.)
     */
    private static final class RecordingSender implements NodeConnectionOutbound {
        private final String remoteNodeId;
        private final List<VoteResponse> voteResponses = new ArrayList<>();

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

        // Client B first cut (B §3.3, 2026-11-25): the cache verb seams are not exercised by these behavior tests.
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
    }
}
