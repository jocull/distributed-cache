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
import com.github.jocull.raftcache.lib.raft.messages.FailoverStatus;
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
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the FAILOVER contract (design/FAILOVER.md, 2026-12-08) for every node role.
 *
 * <p>Failover is an operator-initiated leader handover: the receiving node triggers the
 * EXACT same pre-vote round the election timer would (no special election path), so the
 * Raft safety rules carry it end-to-end:
 *
 * <ul>
 *   <li><b>Follower (trigger)</b> — a {@code FailoverRequest} triggers a pre-vote round and
 *       replies {@code INITIATED}; the round is a normal round, so one grant from a majority
 *       (self + grant) converts the node to candidate for term + 1. Critically, that
 *       OPERATOR-initiated round must SURVIVE a same-term heartbeat from the live leader
 *       (the live-leader case: the leader is still running when FAILOVER fires). A natural
 *       timer round is invalidated by exactly that heartbeat, but the operator round is the
 *       deliberate handover and, with the natural timer perpetually re-armed by the live
 *       leader's heartbeats, the only round that can run, so it must keep running and its
 *       grant must still convert.</li>
 *   <li><b>Leader (no-op)</b> — asking the current leader to take its own place changes
 *       nothing: {@code ALREADY_LEADER}, zero state change. The explicit
 *       {@code FAILOVER --node <leader>} path therefore degrades to a safe no-op instead
 *       of tearing down a healthy cluster.</li>
 *   <li><b>Behind target (safe loss)</b> — the discriminant. A behind node's triggered
 *       round must LOSE against a fresher voter: the fresher node applies the up-to-date
 *       rule (Raft §5.4.2) to the behind node's actual pre-vote tail and denies. The
 *       behind node must stay a follower — no term advance, no candidate. This is the
 *       "no data loss, no double leader" guarantee of the auto-select default.</li>
 * </ul>
 *
 * <p>Mutation sensitivity (the behind-target test, by design): it CAPTURES the fresher
 * voter's real {@link PreVoteResponse} and feeds that exact reply into the behind node's
 * round. Forcing {@code RaftNodeBehavior.isUpToDate} to always grant flips the captured
 * reply to grant=true, the behind node then reaches the 2-node majority (self + 1) and
 * converts to candidate — both the denial assertion and the stays-follower assertion fail.
 */
class RaftNodeBehaviorFailoverTest {
    /** Convenience for the messages-package TermIndex (clashes with the package-level one). */
    private static com.github.jocull.raftcache.lib.raft.messages.TermIndex ti(int term, long index) {
        return new com.github.jocull.raftcache.lib.raft.messages.TermIndex(term, index);
    }

    private static void appendLog(RaftNodeImpl node, int term, long count) {
        for (long i = 1; i <= count; i++) {
            node.logs.appendLog(term, "entry-" + i);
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

    /** Polls until the node leads (election timer 150–300ms + async self-election), or fails. */
    private static void awaitLeader(RaftNodeImpl node, long timeoutMs) {
        final long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (stateOf(node) == NodeStates.LEADER) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted awaiting leader", e);
            }
        }
        throw new IllegalStateException("node did not become leader within " + timeoutMs + " ms (state=" + stateOf(node) + ", term=" + termOf(node) + ")");
    }

    // ---- Follower: the target of the handover ----

    @Test
    void follower_triggersPreVoteRound_repliesInitiated_majorityGrantConvertsToCandidate() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
            middleware.addNode(node);
            registerPeer(node, "peerA"); // 2 nodes -> majority 2: self + 1 grant
            appendLog(node, 1, 2); // deterministic last log the round reports: (1,2)
            node.start().join();
            assertEquals(NodeStates.FOLLOWER, stateOf(node));
            assertEquals(0, termOf(node));

            // Operator-initiated failover reaching this follower.
            final RecordingSender client = new RecordingSender("client");
            node.currentReceiver().onFailoverRequest(client, new FailoverRequest());

            // THE REPLY: the handover is acknowledged, and the node has NOT yet converted —
            // the round is in flight (2-node majority needs one grant that has not arrived).
            assertTrue(client.failoverResponses().size() == 1, "a FailoverRequest must get a FailoverResponse");
            assertEquals(FailoverStatus.INITIATED, client.failoverResponses().get(0).getStatus(),
                    "a follower must acknowledge the handover with INITIATED");
            assertEquals(NodeStates.FOLLOWER, stateOf(node), "INITIATED must not have converted the node yet (round in flight)");
            assertEquals(0, termOf(node), "a round below majority must not advance the term");

            // The round IS a real pre-vote round: one bound grant from the other member
            // reaches the 2-node majority (self + 1) and converts to candidate for term 1.
            final RecordingSender peerA = new RecordingSender("peerA");
            node.currentReceiver().onPreVoteResponse(peerA, new PreVoteResponse(1, true));
            assertEquals(NodeStates.CANDIDATE, stateOf(node), "a majority of pre-vote grants must convert the failover target to candidate");
            assertEquals(1, termOf(node), "the conversion must advance the term exactly once (0 -> 1)");
        }
    }

    // ---- Follower (trigger): the live-leader case — the operator round must SURVIVE ----

    @Test
    void follower_operatorRound_survivesSameTermHeartbeat_grantStillConverts() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
            middleware.addNode(node);
            registerPeer(node, "peerA"); // 2 nodes -> majority 2: self + 1 grant
            node.start().join();
            assertEquals(NodeStates.FOLLOWER, stateOf(node));
            assertEquals(0, termOf(node));

            // Operator-initiated failover reaching this follower: the in-flight round is OPERATOR-OWNED.
            final RecordingSender client = new RecordingSender("client");
            node.currentReceiver().onFailoverRequest(client, new FailoverRequest());
            assertTrue(client.failoverResponses().size() == 1, "a FailoverRequest must get a FailoverResponse");
            assertEquals(FailoverStatus.INITIATED, client.failoverResponses().get(0).getStatus(),
                    "the failover target must acknowledge the handover with INITIATED");
            assertEquals(NodeStates.FOLLOWER, stateOf(node), "INITIATED must not have converted the node yet (round in flight)");

            // THE LIVE-LEADER CASE: a live leader heartbeats at our term (50 ms cadence) while
            // our round is in flight. A NATURAL (timer-started) round is invalidated by exactly
            // that heartbeat — but the OPERATOR round is the deliberate handover, and with the
            // natural timer perpetually re-armed by those same heartbeats it is the ONLY round
            // that can run, so it must SURVIVE the heartbeat (design/FAILOVER.md, 2026-12-08).
            // The heartbeat itself changes no role and advances no term.
            final RecordingSender leader = new RecordingSender("leader");
            node.currentReceiver().onAppendEntries(leader,
                    new AppendEntries(0, ti(0, 0L), ti(0, 0L), Collections.emptyList()));
            assertEquals(NodeStates.FOLLOWER, stateOf(node),
                    "the operator round must survive a same-term heartbeat (still in flight, not converted)");
            assertEquals(0, termOf(node), "a same-term heartbeat must not advance the term");

            // THE DISCRIMINATOR: the in-flight operator round is STILL ALIVE, so one bound grant
            // from the other member reaches the 2-node majority (self + 1) and converts the node
            // to candidate for term 1. If the heartbeat had (wrongly) squashed the operator
            // round, the grant would be ignored as "no round active" and the node would stay a
            // follower — exactly the round-10 live-leader defect.
            final RecordingSender peerA = new RecordingSender("peerA");
            node.currentReceiver().onPreVoteResponse(peerA, new PreVoteResponse(1, true));
            assertEquals(NodeStates.CANDIDATE, stateOf(node),
                    "the surviving operator round must still convert on a majority grant");
            assertEquals(1, termOf(node), "the conversion must advance the term exactly once (0 -> 1)");
        }
    }

    // ---- Leader: the explicit target is already the leader ----

    @Test
    void leader_replyAlreadyLeader_zeroChange() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl solo = (RaftNodeImpl) raftManager.newNode("solo", new NodeAddress("solo-addr"));
            middleware.addNode(solo);
            solo.start().join();
            // One-node cluster: own pre-vote is a majority; the node self-elects to leader
            // (election timer 150–300ms, then the async self-election).
            awaitLeader(solo, 5_000);
            final int leaderTerm = termOf(solo);
            assertTrue(leaderTerm >= 1, "the solo node must have elected itself for a real term");

            // FAILOVER --node <this leader>: promote the current leader to itself.
            final RecordingSender client = new RecordingSender("client");
            solo.currentReceiver().onFailoverRequest(client, new FailoverRequest());

            assertTrue(client.failoverResponses().size() == 1, "a FailoverRequest must get a FailoverResponse");
            assertEquals(FailoverStatus.ALREADY_LEADER, client.failoverResponses().get(0).getStatus(),
                    "asking the leader to take its own place is a no-op, not an error");
            assertEquals(NodeStates.LEADER, stateOf(solo), "ALREADY_LEADER must not demote the leader");
            assertEquals(leaderTerm, termOf(solo), "ALREADY_LEADER must not advance the term");
        }
    }

    // ---- Behind target: the up-to-date rule must make the handover SAFE ----

    @Test
    void behindTarget_losesAgainstFresherVoter_staysFollower() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            // The behind target (tail (1,2)) and its fresher peer (tail (1,5)).
            final RaftNodeImpl behind = (RaftNodeImpl) raftManager.newNode("behind", new NodeAddress("behind-addr"));
            final RaftNodeImpl fresher = (RaftNodeImpl) raftManager.newNode("fresher", new NodeAddress("fresher-addr"));
            middleware.addNode(behind);
            middleware.addNode(fresher);
            registerPeer(behind, "fresher"); // 2 nodes -> majority 2: the denial below is the whole ballgame
            appendLog(behind, 1, 2); // behind tail: (1,2)
            appendLog(fresher, 1, 5); // fresher tail: (1,5) — strictly ahead, same term
            behind.start().join();
            fresher.start().join();

            // Operator picks the BEHIND node (auto-select would have skipped it; explicit
            // FAILOVER --node <behind> must still be safe).
            final RecordingSender client = new RecordingSender("client");
            behind.currentReceiver().onFailoverRequest(client, new FailoverRequest());
            assertTrue(client.failoverResponses().size() == 1, "a FailoverRequest must get a FailoverResponse");
            assertEquals(FailoverStatus.INITIATED, client.failoverResponses().get(0).getStatus(),
                    "the behind target must still acknowledge the handover (INITIATED) before losing it");
            assertEquals(NodeStates.FOLLOWER, stateOf(behind), "INITIATED must not have converted the behind node yet");

            // THE DISCRIMINANT: the behind node's round asks its peer for a hypothetical
            // vote for term 1 at tail (1,2). Capture the fresher voter's REAL reply —
            // the up-to-date rule (Raft §5.4.2) must deny a candidate BEHIND it.
            final RecordingSender behindAsCandidate = new RecordingSender("behind");
            fresher.currentReceiver().onPreVoteRequest(behindAsCandidate, new PreVoteRequest(1, "behind", ti(1, 2)));
            assertTrue(behindAsCandidate.preVoteResponses().size() == 1, "a pre-vote request must get a response");
            final PreVoteResponse captured = behindAsCandidate.preVoteResponses().get(0);
            assertFalse(captured.isPreVoteGranted(), "a fresher voter must DENY the behind candidate (Raft §5.4.2)");
            assertEquals(1, captured.getTerm(), "the denial must echo the request term");
            assertEquals(NodeStates.FOLLOWER, stateOf(fresher), "voting must leave the fresher node untouched");
            assertEquals(0, termOf(fresher), "voting must not advance the fresher node's term");

            // Feed the CAPTURED reply back into the behind node's in-flight round: the denial
            // is not counted, the 2-node majority (self + 1) is unreachable out of one denial,
            // and the node stays exactly where it was — no term burn, no role change.
            final RecordingSender fresherAsVoter = new RecordingSender("fresher");
            behind.currentReceiver().onPreVoteResponse(fresherAsVoter, captured);
            assertEquals(NodeStates.FOLLOWER, stateOf(behind), "a behind target must LOSE the handover and stay a follower");
            assertEquals(0, termOf(behind), "a lost handover must not advance the behind node's term");
        }
    }

    /**
     * A minimal {@link NodeConnectionOutbound} that identifies itself as a given peer and
     * records the {@link FailoverResponse}s and {@link PreVoteResponse}s it is asked to send.
     */
    private static final class RecordingSender implements NodeConnectionOutbound {
        private final String remoteNodeId;
        private final List<FailoverResponse> failoverResponses = new ArrayList<>();
        private final List<PreVoteResponse> preVoteResponses = new ArrayList<>();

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
        }

        @Override
        public void sendPreVoteRequest(PreVoteRequest preVoteRequest) {
        }

        @Override
        public void sendPreVoteResponse(PreVoteResponse preVoteResponse) {
            preVoteResponses.add(preVoteResponse);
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
            failoverResponses.add(response);
        }

        @Override
        public CompletableFuture<LogFetchResponse> sendLogFetchRequest(LogFetchRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendLogFetchResponse(LogFetchResponse response) {
        }

        List<FailoverResponse> failoverResponses() {
            return List.copyOf(failoverResponses);
        }

        List<PreVoteResponse> preVoteResponses() {
            return List.copyOf(preVoteResponses);
        }
    }
}
