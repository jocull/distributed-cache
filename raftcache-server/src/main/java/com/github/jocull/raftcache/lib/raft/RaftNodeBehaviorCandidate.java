package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.messages.AcknowledgeEntries;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteResponse;
import com.github.jocull.raftcache.lib.raft.messages.VoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.VoteResponse;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.*;
import java.util.function.Function;

class RaftNodeBehaviorCandidate extends RaftNodeBehavior {
    private CompletableFuture<?> electionTimeout;
    private final Set<String> votes = new HashSet<>();

    public RaftNodeBehaviorCandidate(RaftNodeImpl self, int term) {
        super(self, NodeStates.CANDIDATE, term);

        // After the election timeout the follower becomes a candidate and starts a new election term...
        // ...and sends out Request Vote messages to other nodes.
        //
        // Per Raft §5.4.1 the candidate reports the term and index of its LAST log entry;
        // §5.4.2 (up-to-date rule) then lets a voter decide against its OWN log tail.
        //
        // COMMITTED-INDEX VOTE RULE (ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14, defect #6):
        // the request ADDITIONALLY carries our own committed point. The tail rule alone
        // cannot see through a "hollow" candidate — a HIGH log tail (a snapshot boundary)
        // with a committed point far below the cluster's: a fresh/restarted peer (empty log)
        // rubber-stamps its vote to ANY non-empty candidate, so a hollow node assembles a
        // quorum and leads from pre-commit state. A voter that holds committed data now
        // refuses a candidate whose committed index is below its own (a strictly stricter
        // grant rule: safe by construction, at most a liveness cost). The tail rule stays
        // as the baseline clause (and is the whole rule for a legacy frame that reports no
        // committed point).
        final TermIndex lastLogTermIndex = self.logs.getCurrentTermIndex();
        final TermIndex committedTermIndex = self.logs.getCommittedTermIndex();
        final VoteRequest voteRequest = new VoteRequest(term, self.getId(),
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                        lastLogTermIndex.getTerm(),
                        lastLogTermIndex.getIndex()),
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                        committedTermIndex.getTerm(),
                        committedTermIndex.getIndex()));

        LOGGER.info("{} Candidate starting a new election at term {}", self.getId(), term);
        votes.add(self.getId()); // ...votes for itself...

        if (votes.size() >= self.clusterTopology.getMajorityCount()) {
            // A node's own vote can only constitute a majority in a one-node cluster
            // (1 >= 1, but 1 < 2 for any larger cluster). No peer will ever send a vote
            // response, so without this check the node would loop candidate -> candidate
            // forever and never serve. Defer the conversion to the mailbox so it runs
            // after this construction finishes (convertToCandidate is in a nested call
            // on the same thread when the timeout fires) instead of re-entering mid-construction.
            LOGGER.info("{} Own vote is a majority ({} of {}) - electing self", self.getId(), votes.size(), self.clusterTopology.getMajorityCount());
            CompletableFuture.runAsync(() -> {
                if (isTerminated()) {
                    return;
                }
                self.convertToLeader();
                // Log the SAME leadership-transition line as the majority-vote path in
                // onVoteResponse: "Became leader of term N with X/Y votes" is the one
                // line of truth for every leadership acquisition, and off-cluster tooling
                // (including the STRESS-CHAOS.md §9 out-of-process harness'
                // awaitLeader / at-most-one-leader-per-term mining) keys off exactly
                // this shape. A boot self-vote (a node whose peer dials failed still
                // sees a 1-of-1 topology and can legally elect itself) that skipped it
                // was invisible to that mining: S4 failed 2026-12-02 with a healthy
                // 9302-led cluster because its boot election took THIS path.
                LOGGER.info("{} Became leader of term {} with {}/{} votes", self.getId(), term, votes.size(), self.clusterTopology.getClusterCount());
            }, self.nodeExecutor);
            return;
        }

        synchronized (self.getActiveConnections()) {
            self.getActiveConnections().forEach(c -> c.sendVoteRequest(voteRequest));
        }

        // The election timeout is randomized to be between 150ms and 300ms.
        // For candidates, there will not be a repeat of this event. Instead, the
        // node will become a fresh candidate in the next term instead.
        //
        // The election timeout runs while we wait for responses back.
        final int timeoutMs = 150 + this.self.random.nextInt(151);
        final Executor executor = CompletableFuture.delayedExecutor(timeoutMs, TimeUnit.MILLISECONDS, this.self.nodeExecutor);
        electionTimeout = CompletableFuture.runAsync(this::onElectionTimeout, executor);
        LOGGER.trace("{} Scheduled next election timeout ({} ms)", this.self.getId(), timeoutMs);
    }

    @Override
    void closeInternal() {
        if (electionTimeout != null) {
            electionTimeout.cancel(false);
            electionTimeout = null;
        }
    }

    private void onElectionTimeout() {
        // By synchronizing the timeout threads on the same instance as the exterior behavior delegates we can avoid
        // timer threads racing with internal actions that would otherwise be serialized.
        // See election timeouts in follow behavior for a stronger example of the problems this can cause.
        synchronized (self) {
            if (isTerminated()) {
                return;
            }
            LOGGER.info("{} Election timeout passed with {}/{} votes - Starting a new election", self.getId(), votes.size(), self.clusterTopology.getClusterCount());
            self.convertToCandidate(term + 1);
        }
    }

    @Override
    public void onVoteRequest(NodeConnectionOutbound sender, VoteRequest voteRequest) {
        // Stage 6(l) (SNAPSHOTS.md stage 6(l)): unbound sender is malformed by construction
        // (the transport layer throws on the live path); guarding is defense-in-depth for the
        // direct-handler surface. Refuse BEFORE the higher-term branch so the null sender does
        // not even advance our term via convertToFollowerForVote. Identity-family shape: warn,
        // zero state change, no reply.
        if (sender.getRemoteNodeId() == null) {
            LOGGER.warn("{} VoteRequest from {} is unbound (null remoteNodeId) - refusing",
                    self.getId(), sender.getRemoteNodeAddress());
            return;
        }
        if (voteRequest.getTerm() > term) {
            LOGGER.info("{} Received a vote request from {} for term {} and granted vote as new follower", self.getId(), sender.getRemoteNodeId(), voteRequest.getTerm());
            // Voting advances the term but must NOT roll back the log: the up-to-date rule
            // (Raft §5.4.1) compares the candidate's last entry against our CURRENT log,
            // unmutated. See RaftNodeImpl.convertToFollowerForVote.
            self.convertToFollowerForVote(voteRequest.getTerm(), f -> {
                f.onVoteRequest(sender, voteRequest);
                return null;
            });
            return;
        }

        LOGGER.info("{} Received a vote request from {} for term {} but won't vote as candidate of term {}", self.getId(), sender.getRemoteNodeId(), voteRequest.getTerm(), term);
    }

    @Override
    public void onVoteResponse(NodeConnectionOutbound sender, VoteResponse voteResponse) {
        // Stage 6(l) (SNAPSHOTS.md stage 6(l)): unbound sender is malformed by construction
        // (the transport layer throws on the live path); guarding is defense-in-depth for the
        // direct-handler surface. Without this, votes.add(null) at the counting point below is
        // legal for a HashSet and would let a phoney unattributed grant push the candidate past
        // the majority into an illegitimate convertToLeader. Refuse before any term comparison
        // or conversion. Identity-family shape: warn, zero state change, no reply.
        if (sender.getRemoteNodeId() == null) {
            LOGGER.warn("{} VoteResponse from {} is unbound (null remoteNodeId) - refusing",
                    self.getId(), sender.getRemoteNodeAddress());
            return;
        }
        if (voteResponse.getTerm() > term) {
            LOGGER.info("{} Received vote response from {} for term {} will move from term {} as follower", self.getId(), sender.getRemoteNodeId(), voteResponse.getTerm(), term);
            self.convertToFollower(voteResponse.getTerm(), Function.identity());
            return;
        }
        if (voteResponse.getTerm() < term) {
            LOGGER.warn("{} Received vote response from {} for term {} and will ignore because term is {}", self.getId(), sender.getRemoteNodeId(), voteResponse.getTerm(), term);
            return;
        }

        if (!voteResponse.isVoteGranted()) {
            // The voter evaluated the up-to-date rule (Raft §5.4.2) against its own log and
            // refused the vote. Counting the response nonetheless would let a stale candidate
            // reach a majority out of denials and step up as leader.
            LOGGER.info("{} Received vote response from {} for term {} but the vote was not granted - not counting", self.getId(), sender.getRemoteNodeId(), voteResponse.getTerm());
            return;
        }

        final int newVoteSize;
        synchronized (votes) {
            votes.add(sender.getRemoteNodeId());
            newVoteSize = votes.size();
        }
        LOGGER.info("{} Received vote response from {} for term {} - new vote count {}", self.getId(), sender.getRemoteNodeId(), voteResponse.getTerm(), newVoteSize);
        if (newVoteSize >= self.clusterTopology.getMajorityCount()) {
            // The hollow-node case (ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14, defect #6)
            // is prevented at the VOTE GATE, not here: a voter that holds committed data
            // refuses a candidate whose committed point is behind its own (the
            // committed-index clause in the follower's onVoteRequest), so a hollow node
            // cannot assemble a quorum out of fresh peers' rubber-stamp votes whenever any
            // data-holder can see its request. A post-majority step-down (the former
            // BUG-4 gate) livelocked the cluster (observe-based refusal after winning) and
            // has been removed.
            self.convertToLeader();
            LOGGER.info("{} Became leader of term {} with {}/{} votes", self.getId(), voteResponse.getTerm(), newVoteSize, self.clusterTopology.getClusterCount());
        }
    }

    @Override
    public void onPreVoteRequest(NodeConnectionOutbound sender, PreVoteRequest preVoteRequest) {
        // A pre-vote request is a hypothetical vote: it must NOT make this candidate step
        // down, advance term, or mutate anything. Answer only whether we WOULD grant in a
        // real election for that term: the candidate's real vote path grants only on a
        // strictly higher term (same-term requests are refused), plus the up-to-date rule.
        final boolean grant = preVoteRequest.getTerm() > term && isUpToDate(preVoteRequest);
        LOGGER.info("{} Pre-vote request from {} for term {} vs own term {} - grant={}",
                self.getId(), sender.getRemoteNodeId(), preVoteRequest.getTerm(), term, grant);
        sender.sendPreVoteResponse(new PreVoteResponse(preVoteRequest.getTerm(), grant));
    }

    @Override
    public void onPreVoteResponse(NodeConnectionOutbound sender, PreVoteResponse preVoteResponse) {
        // Pre-vote responses are fire-and-forget: per pre-vote semantics they must never
        // advance our term or change our state, even if a higher term is mentioned.
        LOGGER.warn("{} Received pre-vote response from {} for term {} - ignoring (pre-vote responses do not advance term)",
                self.getId(), sender.getRemoteNodeId(), preVoteResponse.getTerm());
    }

    @Override
    public void onAppendEntries(NodeConnectionOutbound sender, AppendEntries appendEntries) {
        // Stage 6(m) (SNAPSHOTS.md stage 6(m)): unbound sender is malformed by construction
        // (the transport layer throws on the live path); guarding is defense-in-depth for the
        // direct-handler surface. Without this, a same- or higher-term append converts us to
        // follower with a null leader (the conversion itself — term advance and behavior
        // replacement — before the re-dispatch even reaches the guarded follower handler) and
        // the null-leader follower then appends and acks. Refuse before any comparison or
        // conversion. Identity-family shape: warn, zero state change, no reply.
        if (sender.getRemoteNodeId() == null) {
            LOGGER.warn("{} AppendEntries from {} is unbound (null remoteNodeId) - refusing",
                    self.getId(), sender.getRemoteNodeAddress());
            return;
        }
        // "If AppendEntries RPC received from new leader: convert to follower"
        if (appendEntries.getTerm() >= term) {
            LOGGER.info("{} Received append entries from {} for term {} will move from term {} as follower", self.getId(), sender.getRemoteNodeId(), appendEntries.getTerm(), term);
            self.convertToFollowerForNewLeader(sender.getRemoteNodeId(), appendEntries)
                    .onAppendEntries(sender, appendEntries);
            return;
        }

        LOGGER.info("{} Received append entries from {} for term {} but won't succeed as candidate of term {}", self.getId(), sender.getRemoteNodeId(), appendEntries.getTerm(), term);
        final TermIndex current = self.logs.getCurrentTermIndex();
        final AcknowledgeEntries response = new AcknowledgeEntries(term, false, new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                current.getTerm(),
                current.getIndex()));
        sender.sendAcknowledgeEntries(response);
    }

    @Override
    public void onAcknowledgeEntries(NodeConnectionOutbound sender, AcknowledgeEntries acknowledgeEntries) {
        if (acknowledgeEntries.getTerm() > term) {
            LOGGER.info("{} Received acknowledge entries from {} for term {} will move from term {} as follower", self.getId(), sender.getRemoteNodeId(), acknowledgeEntries.getTerm(), term);
            self.convertToFollower(acknowledgeEntries.getTerm(), Function.identity());
            return;
        }

        LOGGER.warn("{} Received acknowledge entries from {} for term {} but doesn't make sense as candidate of term {}", self.getId(), sender.getRemoteNodeId(), acknowledgeEntries.getTerm(), term);
    }
}
