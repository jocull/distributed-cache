package com.github.jocull.raftcache.core;

import com.github.jocull.raftcache.core.Message.AppendEntries;
import com.github.jocull.raftcache.core.Message.AppendEntriesResponse;
import com.github.jocull.raftcache.core.Message.Heartbeat;
import com.github.jocull.raftcache.core.Message.HeartbeatResponse;
import com.github.jocull.raftcache.core.Message.InstallSnapshot;
import com.github.jocull.raftcache.core.Message.InstallSnapshotResponse;
import com.github.jocull.raftcache.core.Message.RequestVote;
import com.github.jocull.raftcache.core.Message.RequestVoteResponse;
import com.github.jocull.raftcache.core.Message.TimeoutNow;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * One Raft participant as a pure state machine (Raft paper; Ongaro's thesis for pre-vote,
 * check-quorum, ReadIndex, leadership transfer and single-server membership changes).
 *
 * <p>Not thread-safe: the host must call everything from one thread. The node never reads a
 * clock, sleeps, or does I/O. Time advances only through {@link #tick()}, input arrives through
 * {@link #step(Message)} and the request methods, and all output is collected by
 * {@link #ready()}. Given the same seed and inputs it always behaves identically, which is what
 * makes deterministic simulation testing possible.
 */
public final class RaftNode {
    private final String id;
    private final RaftConfig config;
    private final Random random;
    private final LogStore log;

    // Durable state (see HardState)
    private long term;
    private String votedFor;

    // Volatile state
    private long commitIndex;
    private long appliedIndex;
    private Role role = Role.FOLLOWER;
    private String leaderId;
    private int electionElapsed;
    private int heartbeatElapsed;
    private int randomizedElectionTimeout;

    // Configuration history: the config in effect is the latest one in the log, even uncommitted.
    private long baseConfigIndex;
    private Membership baseConfig;
    private final ArrayList<ConfigRecord> configHistory = new ArrayList<>();

    // Candidate state: voter id -> granted
    private final TreeMap<String, Boolean> votes = new TreeMap<>();

    // Leader state
    private final TreeMap<String, Progress> progress = new TreeMap<>();
    private long leaderTicks;
    private long pendingConfIndex;
    private String leadTransferee;
    private long readSequence;
    private final ArrayDeque<PendingRead> pendingReads = new ArrayDeque<>();
    private boolean broadcastPending;

    // Latest snapshot, sent to followers that have fallen behind the compacted log
    private Snapshot snapshot;

    // Output collected for the next Ready
    private final ArrayList<Message> outbox = new ArrayList<>();
    private final ArrayList<Entry> unpersisted = new ArrayList<>();
    private final ArrayList<ReadState> readStates = new ArrayList<>();
    private Snapshot snapshotToRestore;
    private HardState reportedHardState;
    private SoftState reportedSoftState;

    private RaftNode(String id, Membership initialConfig, RaftConfig config, Random random, LogStore log) {
        this.id = Objects.requireNonNull(id);
        this.config = Objects.requireNonNull(config);
        this.random = Objects.requireNonNull(random);
        this.log = Objects.requireNonNull(log);
        if (log.lastIndex() != 0) {
            throw new IllegalArgumentException("restoring a non-empty log is not supported yet (docs/PLAN.md D1)");
        }
        this.baseConfig = initialConfig;
        this.reportedHardState = hardState();
        this.reportedSoftState = softState();
        resetRandomizedElectionTimeout();
    }

    /** A founding member of a new cluster. Every founding member must be given the same voters. */
    public static RaftNode bootstrap(String id, Iterable<String> voters, RaftConfig config, Random random) {
        final Membership membership = Membership.ofVoters(voters);
        if (!membership.isVoter(id)) {
            throw new IllegalArgumentException(id + " must be one of the founding voters");
        }
        return new RaftNode(id, membership, config, random, new InMemoryLogStore());
    }

    /**
     * A node joining an existing cluster with an empty log. It knows no configuration and never
     * campaigns until the leader adds it (as a learner first) and replicates the log to it.
     */
    public static RaftNode join(String id, RaftConfig config, Random random) {
        return new RaftNode(id, Membership.EMPTY, config, random, new InMemoryLogStore());
    }

    // region Introspection

    public String id() {
        return id;
    }

    public long term() {
        return term;
    }

    public Role role() {
        return role;
    }

    public String leaderId() {
        return leaderId;
    }

    public String votedFor() {
        return votedFor;
    }

    /** Reads this leader has accepted that still await confirmation from a majority. */
    public int pendingReadCount() {
        return pendingReads.size();
    }

    public long commitIndex() {
        return commitIndex;
    }

    public long lastIndex() {
        return log.lastIndex();
    }

    public long lastTerm() {
        return log.term(log.lastIndex());
    }

    public long snapshotIndex() {
        return log.snapshotIndex();
    }

    /** Term at {@code index}, for snapshotIndex <= index <= lastIndex. */
    public long termAt(long index) {
        return log.term(index);
    }

    /** The entry at {@code index}, for snapshotIndex < index <= lastIndex. */
    public Entry entryAt(long index) {
        return log.entry(index);
    }

    /** The configuration in effect: the latest one in the log, committed or not. */
    public Membership membership() {
        return configHistory.isEmpty() ? baseConfig : configHistory.get(configHistory.size() - 1).membership();
    }

    /** Leader only: the highest index known to be replicated on {@code peer}, or -1 if unknown. */
    public long matchIndexOf(String peer) {
        final Progress pr = progress.get(peer);
        return pr == null ? -1 : pr.match;
    }

    public HardState hardState() {
        return new HardState(term, votedFor, commitIndex);
    }

    public SoftState softState() {
        return new SoftState(role, leaderId);
    }

    // endregion

    // region Public operations

    /** Advances logical time by one tick. */
    public void tick() {
        if (role == Role.LEADER) {
            tickLeader();
        } else {
            tickElection();
        }
    }

    /**
     * Proposes an application command. Leader only. Throws {@link ProposalDroppedException}
     * (retry later, ideally elsewhere or with backoff) while too many entries are uncommitted,
     * and {@link IllegalArgumentException} for a command over {@link RaftConfig#maxProposalBytes()}.
     */
    public Proposal propose(byte[] command) {
        if (command.length > config.maxProposalBytes()) {
            throw new IllegalArgumentException("command of " + command.length + " bytes exceeds maxProposalBytes "
                    + config.maxProposalBytes());
        }
        requireLeaderAcceptingProposals();
        if (log.lastIndex() - commitIndex >= config.maxUncommittedEntries()) {
            throw new ProposalDroppedException("overloaded: " + (log.lastIndex() - commitIndex)
                    + " uncommitted entries (maxUncommittedEntries " + config.maxUncommittedEntries() + ")");
        }
        final Entry entry = appendAsLeader(new Entry.Command(command));
        return new Proposal(entry.index(), entry.term());
    }

    /**
     * Proposes a single-server membership change. Leader only; at most one change may be
     * uncommitted at a time, and only after the leader has committed an entry in its term.
     */
    public Proposal proposeConfChange(ConfChange change) {
        requireLeaderAcceptingProposals();
        if (pendingConfIndex > commitIndex) {
            throw new ProposalDroppedException("a configuration change is already pending at " + pendingConfIndex);
        }
        if (log.term(commitIndex) != term) {
            throw new ProposalDroppedException("leader has not yet committed an entry in term " + term);
        }
        final Membership next;
        try {
            next = membership().apply(change);
        } catch (IllegalArgumentException ex) {
            throw new ProposalDroppedException(ex.getMessage());
        }
        final Entry entry = appendAsLeader(new Entry.ConfigChange(next));
        pendingConfIndex = entry.index();
        return new Proposal(entry.index(), entry.term());
    }

    /**
     * Starts a linearizable read (ReadIndex). Leader only. A {@link ReadState} for
     * {@code requestId} appears in a later Ready once a majority has confirmed this node is
     * still the leader; if leadership is lost first, the read is silently dropped.
     */
    public void requestRead(long requestId) {
        if (role != Role.LEADER) {
            throw new NotLeaderException(leaderId);
        }
        if (log.term(commitIndex) != term) {
            throw new ProposalDroppedException("leader has not yet committed an entry in term " + term);
        }
        if (pendingReads.size() >= config.maxPendingReads()) {
            throw new ProposalDroppedException("overloaded: " + pendingReads.size()
                    + " reads awaiting confirmation (maxPendingReads " + config.maxPendingReads() + ")");
        }
        if (config.has(TestMutation.STALE_READS) || membership().voters().size() == 1) {
            readStates.add(new ReadState(requestId, commitIndex));
            return;
        }
        readSequence++;
        final PendingRead read = new PendingRead(requestId, commitIndex, readSequence);
        read.acks.add(id);
        pendingReads.add(read);
        broadcastHeartbeat();
    }

    /** Hands leadership to {@code target}, a voter. Proposals are refused until it completes or times out. */
    public void transferLeadership(String target) {
        if (role != Role.LEADER) {
            throw new NotLeaderException(leaderId);
        }
        if (target.equals(id) || !membership().isVoter(target)) {
            throw new ProposalDroppedException("cannot transfer leadership to " + target);
        }
        if (target.equals(leadTransferee)) {
            return;
        }
        leadTransferee = target;
        electionElapsed = 0;
        final Progress pr = progress.get(target);
        if (pr.match == log.lastIndex()) {
            send(new TimeoutNow(id, target, term));
        } else {
            sendAppend(target);
        }
    }

    /**
     * Records that the application has a snapshot of its state through {@code index} (which it
     * must already have applied) and discards the log up to there.
     */
    public void compact(long index, byte[] data) {
        if (index <= log.snapshotIndex()) {
            return;
        }
        if (index > appliedIndex) {
            throw new IllegalArgumentException("cannot compact to " + index + " beyond applied index " + appliedIndex);
        }
        snapshot = new Snapshot(index, log.term(index), membershipAt(index), data);
        log.compact(index);
        foldConfigHistory(index);
    }

    /** Feeds one message from another node. */
    public void step(Message m) {
        if (!id.equals(m.to())) {
            throw new IllegalArgumentException(id + " received a message addressed to " + m.to());
        }
        if (m.term() > term) {
            if (m instanceof RequestVote rv && !rv.leaderTransfer() && inLeaderLease()) {
                // Our leader is alive; ignore a disruptive candidate without adopting its term.
                return;
            }
            final boolean preVoteRequest = m instanceof RequestVote rv && rv.preVote();
            final boolean grantedPreVote = m instanceof RequestVoteResponse r && r.preVote() && r.granted();
            if (!preVoteRequest && !grantedPreVote) {
                final boolean fromLeader = m instanceof AppendEntries || m instanceof Heartbeat
                        || m instanceof InstallSnapshot;
                final int keptElapsed = electionElapsed;
                final int keptTimeout = randomizedElectionTimeout;
                becomeFollower(m.term(), fromLeader ? m.from() : null);
                if (m instanceof RequestVote) {
                    // Adopt the term but keep our election timer running (Raft Figure 2: only a
                    // leader's message or granting a vote resets it). Otherwise a candidate with
                    // a stale log and a fast clock keeps resetting the up-to-date nodes that could
                    // win, and no election ever succeeds.
                    electionElapsed = keptElapsed;
                    randomizedElectionTimeout = keptTimeout;
                }
            }
        } else if (m.term() < term) {
            if (m instanceof AppendEntries || m instanceof Heartbeat || m instanceof InstallSnapshot) {
                // A stale leader: tell it about the newer term so it steps down (Raft Figure 2).
                // Staying silent can deadlock: a node that sees the leader as a learner never sends
                // it vote requests, so this reply is the only way the leader learns the term.
                send(new AppendEntriesResponse(id, m.from(), term, false, 0, -1, 0, 0));
            } else if (m instanceof RequestVote rv) {
                // Reject with our term so a lagging candidate catches up (Raft Figure 2). Ignoring
                // it can livelock: a candidate we never send to (we see it as a learner) would
                // keep campaigning in terms we have already passed.
                send(new RequestVoteResponse(id, m.from(), term, false, rv.preVote()));
            }
            return;
        }

        if (m instanceof RequestVote rv) {
            handleVoteRequest(rv);
            return;
        }
        switch (role) {
            case FOLLOWER -> stepFollower(m);
            case PRE_CANDIDATE, CANDIDATE -> stepCandidate(m);
            case LEADER -> stepLeader(m);
        }
    }

    public boolean hasReady() {
        return !outbox.isEmpty() || !unpersisted.isEmpty() || snapshotToRestore != null
                || commitIndex > appliedIndex || !readStates.isEmpty()
                || (role == Role.LEADER && broadcastPending)
                || !hardState().equals(reportedHardState) || !softState().equals(reportedSoftState);
    }

    /**
     * Drains everything the host must now do. The host must handle all of it before the next
     * call; committed entries are considered applied once returned.
     */
    public Ready ready() {
        if (role == Role.LEADER && broadcastPending) {
            broadcastAppend();
        }
        broadcastPending = false;

        final List<Entry> committed = commitIndex > appliedIndex
                ? log.entries(appliedIndex + 1, commitIndex)
                : List.of();
        appliedIndex = commitIndex;

        final HardState hs = hardState();
        final SoftState ss = softState();
        final Ready ready = new Ready(outbox, unpersisted, snapshotToRestore, committed, readStates,
                hs.equals(reportedHardState) ? null : hs,
                ss.equals(reportedSoftState) ? null : ss);
        reportedHardState = hs;
        reportedSoftState = ss;
        outbox.clear();
        unpersisted.clear();
        readStates.clear();
        snapshotToRestore = null;
        return ready;
    }

    // endregion

    // region Ticking

    private void tickElection() {
        electionElapsed++;
        if (isPromotable() && electionElapsed >= randomizedElectionTimeout) {
            electionElapsed = 0;
            campaign(config.preVote(), false);
        }
    }

    private void tickLeader() {
        leaderTicks++;
        heartbeatElapsed++;
        electionElapsed++;
        if (electionElapsed >= config.electionTicks()) {
            electionElapsed = 0;
            if (config.checkQuorum() && !isQuorumActive()) {
                becomeFollower(term, null);
                return;
            }
            progress.values().forEach(pr -> pr.recentActive = false);
            leadTransferee = null; // a transfer that hasn't completed in an election timeout is abandoned
        }
        if (heartbeatElapsed >= config.heartbeatTicks()) {
            heartbeatElapsed = 0;
            broadcastHeartbeat();
        }
    }

    private boolean isQuorumActive() {
        final Membership m = membership();
        int active = 0;
        for (String voter : m.voters()) {
            if (voter.equals(id)) {
                active++;
            } else {
                final Progress pr = progress.get(voter);
                if (pr != null && pr.recentActive) {
                    active++;
                }
            }
        }
        return active >= m.majority();
    }

    private boolean inLeaderLease() {
        return config.checkQuorum() && leaderId != null && electionElapsed < config.electionTicks();
    }

    private boolean isPromotable() {
        return membership().isVoter(id);
    }

    // endregion

    // region Role transitions

    private void reset(long newTerm) {
        if (term != newTerm) {
            term = newTerm;
            votedFor = null;
        }
        leaderId = null;
        electionElapsed = 0;
        heartbeatElapsed = 0;
        resetRandomizedElectionTimeout();
        votes.clear();
        progress.clear();
        leadTransferee = null;
        pendingReads.clear();
        broadcastPending = false;
    }

    private void becomeFollower(long newTerm, String leader) {
        if (config.has(TestMutation.ROLLBACK_UNCOMMITTED_ON_STEP_DOWN) && log.lastIndex() > commitIndex) {
            truncateLogAfter(commitIndex);
        }
        reset(newTerm);
        role = Role.FOLLOWER;
        leaderId = leader;
    }

    private void becomePreCandidate() {
        // Pre-vote changes neither the term nor the vote, so a node that cannot win never
        // disturbs the rest of the cluster.
        votes.clear();
        leaderId = null;
        role = Role.PRE_CANDIDATE;
    }

    private void becomeCandidate() {
        reset(term + 1);
        votedFor = id;
        role = Role.CANDIDATE;
    }

    private void becomeLeader() {
        reset(term);
        role = Role.LEADER;
        leaderId = id;
        leaderTicks = 0;
        syncProgress();
        // Commit something in this term so earlier entries commit with it (Raft §5.4.2), and so
        // reads and configuration changes become possible.
        appendAsLeader(new Entry.Noop());
        pendingConfIndex = log.lastIndex();
    }

    private void campaign(boolean preVote, boolean leaderTransfer) {
        final long voteTerm;
        if (preVote) {
            becomePreCandidate();
            voteTerm = term + 1;
        } else {
            becomeCandidate();
            voteTerm = term;
        }
        if (recordVote(id, true) == VoteResult.WON) {
            if (preVote) {
                campaign(false, leaderTransfer);
            } else {
                becomeLeader();
            }
            return;
        }
        final long lastIndex = log.lastIndex();
        final long lastTerm = log.term(lastIndex);
        for (String voter : membership().voters()) {
            if (!voter.equals(id)) {
                send(new RequestVote(id, voter, voteTerm, lastIndex, lastTerm, preVote, leaderTransfer));
            }
        }
    }

    private enum VoteResult { PENDING, WON, LOST }

    private VoteResult recordVote(String voter, boolean granted) {
        final boolean counted = granted || config.has(TestMutation.COUNT_REJECTED_VOTES);
        votes.putIfAbsent(voter, counted);
        final Membership m = membership();
        int yes = 0;
        int no = 0;
        for (Map.Entry<String, Boolean> vote : votes.entrySet()) {
            if (m.isVoter(vote.getKey())) {
                if (vote.getValue()) {
                    yes++;
                } else {
                    no++;
                }
            }
        }
        if (yes >= m.majority()) {
            return VoteResult.WON;
        }
        if (no >= m.majority()) {
            return VoteResult.LOST;
        }
        return VoteResult.PENDING;
    }

    // endregion

    // region Message handling

    private void handleVoteRequest(RequestVote rv) {
        boolean canVote = rv.from().equals(votedFor)
                || (votedFor == null && leaderId == null)
                || (rv.preVote() && rv.term() > term);
        if (config.has(TestMutation.FORGET_VOTE) && !rv.preVote()) {
            canVote = true;
        }
        final boolean upToDate = config.has(TestMutation.SKIP_UP_TO_DATE_CHECK)
                || isUpToDate(rv.lastLogIndex(), rv.lastLogTerm());
        if (canVote && upToDate) {
            // A granted pre-vote answers in the candidate's proposed term so it counts there.
            send(new RequestVoteResponse(id, rv.from(), rv.preVote() ? rv.term() : term, true, rv.preVote()));
            if (!rv.preVote()) {
                electionElapsed = 0;
                votedFor = rv.from();
            }
        } else {
            send(new RequestVoteResponse(id, rv.from(), term, false, rv.preVote()));
        }
    }

    /** Raft §5.4.1: the candidate's log must be at least as up to date as ours. */
    private boolean isUpToDate(long lastIndex, long lastTerm) {
        final long ourLastIndex = log.lastIndex();
        final long ourLastTerm = log.term(ourLastIndex);
        return lastTerm > ourLastTerm || (lastTerm == ourLastTerm && lastIndex >= ourLastIndex);
    }

    private void stepFollower(Message m) {
        if (m instanceof AppendEntries ae) {
            electionElapsed = 0;
            leaderId = ae.from();
            handleAppendEntries(ae);
        } else if (m instanceof Heartbeat hb) {
            electionElapsed = 0;
            leaderId = hb.from();
            handleHeartbeat(hb);
        } else if (m instanceof InstallSnapshot is) {
            electionElapsed = 0;
            leaderId = is.from();
            handleInstallSnapshot(is);
        } else if (m instanceof TimeoutNow) {
            if (isPromotable()) {
                campaign(false, true);
            }
        }
        // Anything else at our term is stale or irrelevant to a follower.
    }

    private void stepCandidate(Message m) {
        if (m instanceof AppendEntries || m instanceof Heartbeat || m instanceof InstallSnapshot) {
            // Someone won this term (or, for a pre-candidate, a leader still exists).
            becomeFollower(m.term(), m.from());
            stepFollower(m);
        } else if (m instanceof RequestVoteResponse r) {
            final boolean preCandidate = role == Role.PRE_CANDIDATE;
            if (r.preVote() != preCandidate) {
                return;
            }
            if (preCandidate && r.granted() && r.term() != term + 1) {
                return;
            }
            switch (recordVote(r.from(), r.granted())) {
                case WON -> {
                    if (preCandidate) {
                        campaign(false, false);
                    } else {
                        becomeLeader();
                    }
                }
                case LOST -> becomeFollower(term, null);
                case PENDING -> {
                }
            }
        }
    }

    private void stepLeader(Message m) {
        final Progress pr = progress.get(m.from());
        if (pr == null) {
            return; // not (or no longer) a member
        }
        if (m instanceof AppendEntriesResponse r) {
            pr.recentActive = true;
            if (r.success()) {
                handleAppendSuccess(r.from(), pr, r.matchIndex());
            } else {
                handleAppendRejection(r.from(), pr, r);
            }
        } else if (m instanceof HeartbeatResponse r) {
            pr.recentActive = true;
            handleHeartbeatResponse(r.from(), pr, r);
        } else if (m instanceof InstallSnapshotResponse r) {
            pr.recentActive = true;
            if (pr.state == ProgressState.SNAPSHOT) {
                pr.match = Math.max(pr.match, r.lastIndex());
                pr.becomeProbe(pr.match + 1);
                sendAppend(r.from());
            }
        }
    }

    private void handleAppendEntries(AppendEntries ae) {
        if (ae.prevLogIndex() < commitIndex) {
            // Everything up to our commit index is already settled and identical on every node.
            send(new AppendEntriesResponse(id, ae.from(), term, true, commitIndex, 0, 0, 0));
            return;
        }
        final boolean prevMatches = matchesTerm(ae.prevLogIndex(), ae.prevLogTerm())
                || (config.has(TestMutation.SKIP_PREV_LOG_CHECK) && ae.prevLogIndex() <= log.lastIndex());
        if (!prevMatches) {
            sendAppendRejection(ae);
            return;
        }

        final List<Entry> entries = ae.entries();
        for (int i = 0; i < entries.size(); i++) {
            final Entry e = entries.get(i);
            if (e.index() > log.lastIndex() || log.term(e.index()) != e.term()) {
                if (e.index() <= commitIndex) {
                    throw new IllegalStateException(id + " asked to overwrite committed entry " + e.index());
                }
                appendToLog(entries.subList(i, entries.size()));
                break;
            }
        }
        final long lastVerified = ae.prevLogIndex() + entries.size();
        // Bound the commit by what this message verified, not by our last index: entries past
        // lastVerified may be a stale tail from an older term. (This leader's replication never
        // sends such a message today, but the rule is cheap and keeps the follower safe alone.)
        commitTo(Math.min(ae.leaderCommit(), lastVerified));
        send(new AppendEntriesResponse(id, ae.from(), term, true, lastVerified, 0, 0, 0));
    }

    private void sendAppendRejection(AppendEntries ae) {
        final long prev = ae.prevLogIndex();
        final long hintIndex;
        final long hintTerm;
        if (prev > log.lastIndex()) {
            hintIndex = log.lastIndex() + 1;
            hintTerm = 0;
        } else {
            hintTerm = log.term(prev);
            long first = prev;
            while (first - 1 > log.snapshotIndex() && log.term(first - 1) == hintTerm) {
                first--;
            }
            hintIndex = first;
        }
        send(new AppendEntriesResponse(id, ae.from(), term, false, 0, prev, hintIndex, hintTerm));
    }

    private void handleHeartbeat(Heartbeat hb) {
        if (hb.commit() > log.lastIndex()) {
            throw new IllegalStateException(id + " heartbeat commit " + hb.commit() + " beyond last index " + log.lastIndex());
        }
        commitTo(hb.commit());
        send(new HeartbeatResponse(id, hb.from(), term, hb.readContext()));
    }

    private void handleInstallSnapshot(InstallSnapshot is) {
        final Snapshot s = is.snapshot();
        if (s.index() <= commitIndex) {
            send(new InstallSnapshotResponse(id, is.from(), term, commitIndex));
            return;
        }
        if (matchesTerm(s.index(), s.term())) {
            // We already hold the snapshot's last entry, so our log matches through it.
            commitTo(s.index());
            send(new InstallSnapshotResponse(id, is.from(), term, s.index()));
            return;
        }
        log.reset(s.index(), s.term());
        unpersisted.clear();
        configHistory.clear();
        baseConfigIndex = s.index();
        baseConfig = s.membership();
        commitIndex = s.index();
        appliedIndex = s.index();
        snapshot = s;
        snapshotToRestore = s;
        send(new InstallSnapshotResponse(id, is.from(), term, s.index()));
    }

    private void handleAppendSuccess(String peer, Progress pr, long matchIndex) {
        if (matchIndex > pr.match) {
            pr.match = matchIndex;
            pr.lastProgressTick = leaderTicks;
        }
        pr.next = Math.max(pr.next, pr.match + 1);
        pr.freeInflightThrough(matchIndex);
        if (pr.state == ProgressState.PROBE) {
            pr.becomeReplicate(leaderTicks);
        }
        if (maybeCommit()) {
            broadcastPending = true;
        }
        if (role != Role.LEADER) {
            return; // committing our own removal stepped us down
        }
        if (peer.equals(leadTransferee) && pr.match == log.lastIndex()) {
            send(new TimeoutNow(id, peer, term));
        }
        sendAppend(peer);
    }

    private void handleAppendRejection(String peer, Progress pr, AppendEntriesResponse r) {
        final boolean stale = switch (pr.state) {
            case REPLICATE -> r.rejectedIndex() <= pr.match;
            case PROBE -> r.rejectedIndex() != pr.next - 1;
            case SNAPSHOT -> true;
        };
        if (stale) {
            return;
        }
        long next = r.hintIndex();
        if (r.hintTerm() > 0) {
            final long leaderLast = lastIndexOfTerm(r.hintTerm(), r.rejectedIndex());
            if (leaderLast > 0) {
                next = leaderLast + 1;
            }
        }
        next = Math.max(pr.match + 1, Math.min(next, r.rejectedIndex()));
        pr.becomeProbe(next);
        sendAppend(peer);
    }

    /** The last index at or before {@code atOrBefore} holding {@code t}, or 0 if none in the log. */
    private long lastIndexOfTerm(long t, long atOrBefore) {
        for (long i = Math.min(atOrBefore, log.lastIndex()); i > log.snapshotIndex(); i--) {
            final long ti = log.term(i);
            if (ti == t) {
                return i;
            }
            if (ti < t) {
                return 0;
            }
        }
        return 0;
    }

    private void handleHeartbeatResponse(String peer, Progress pr, HeartbeatResponse r) {
        if (r.readContext() > 0) {
            for (PendingRead read : pendingReads) {
                if (read.sequence <= r.readContext()) {
                    read.acks.add(peer);
                }
            }
            releaseConfirmedReads();
        }
        final long stallTicks = Math.max(2, config.electionTicks() / 2);
        switch (pr.state) {
            case PROBE -> pr.probeSent = false;
            case REPLICATE -> {
                if (pr.match < log.lastIndex() && leaderTicks - pr.lastProgressTick >= stallTicks) {
                    pr.becomeProbe(pr.match + 1); // appends were probably lost; re-probe
                }
            }
            case SNAPSHOT -> {
                if (leaderTicks - pr.snapshotSentTick >= config.electionTicks()) {
                    pr.becomeProbe(pr.match + 1); // snapshot was probably lost; start over
                }
            }
        }
        sendAppend(peer);
    }

    private void releaseConfirmedReads() {
        final Membership m = membership();
        while (!pendingReads.isEmpty()) {
            final PendingRead head = pendingReads.peekFirst();
            int count = 0;
            for (String voter : m.voters()) {
                if (head.acks.contains(voter)) {
                    count++;
                }
            }
            if (count < m.majority()) {
                return;
            }
            pendingReads.removeFirst();
            readStates.add(new ReadState(head.requestId, head.index));
        }
    }

    // endregion

    // region Leader replication

    private void requireLeaderAcceptingProposals() {
        if (role != Role.LEADER) {
            throw new NotLeaderException(leaderId);
        }
        if (leadTransferee != null) {
            throw new ProposalDroppedException("leadership transfer to " + leadTransferee + " in progress");
        }
    }

    private Entry appendAsLeader(Entry.Payload payload) {
        final Entry entry = new Entry(log.lastIndex() + 1, term, payload);
        appendToLog(List.of(entry));
        maybeCommit(); // a single-voter cluster commits immediately
        broadcastPending = true;
        return entry;
    }

    /** Commits the highest index replicated on a majority, if it is from the current term. */
    private boolean maybeCommit() {
        final Membership m = membership();
        final ArrayList<Long> matches = new ArrayList<>();
        for (String voter : m.voters()) {
            if (voter.equals(id)) {
                matches.add(log.lastIndex());
            } else {
                final Progress pr = progress.get(voter);
                matches.add(pr == null ? 0L : pr.match);
            }
        }
        if (matches.isEmpty()) {
            return false;
        }
        matches.sort(null);
        final long candidate = matches.get(matches.size() - m.majority());
        if (candidate <= commitIndex) {
            return false;
        }
        if (log.term(candidate) != term && !config.has(TestMutation.COMMIT_PRIOR_TERM_ENTRIES)) {
            return false; // Raft §5.4.2: never commit an earlier term's entry by counting replicas
        }
        commitTo(candidate);
        return true;
    }

    private void broadcastAppend() {
        for (String peer : progress.keySet()) {
            sendAppend(peer);
        }
    }

    private void broadcastHeartbeat() {
        for (Map.Entry<String, Progress> e : progress.entrySet()) {
            final long safeCommit = Math.min(e.getValue().match, commitIndex);
            send(new Heartbeat(id, e.getKey(), term, safeCommit, readSequence));
        }
    }

    /** Sends whatever {@code peer} needs next, if its flow-control state allows. */
    private void sendAppend(String peer) {
        final Progress pr = progress.get(peer);
        if (pr == null) {
            return;
        }
        switch (pr.state) {
            case SNAPSHOT -> {
                return;
            }
            case PROBE -> {
                if (pr.probeSent) {
                    return;
                }
            }
            case REPLICATE -> {
                if (pr.inflight.size() >= config.maxInflight()) {
                    return;
                }
            }
        }
        final long prev = pr.next - 1;
        if (prev < log.snapshotIndex()) {
            sendSnapshot(peer, pr);
            return;
        }
        final long last = Math.min(log.lastIndex(), prev + config.maxEntriesPerAppend());
        final List<Entry> entries = log.entries(prev + 1, last);
        if (entries.isEmpty() && pr.state == ProgressState.REPLICATE) {
            return; // nothing new; heartbeats carry the commit index
        }
        send(new AppendEntries(id, peer, term, prev, log.term(prev), entries, commitIndex));
        if (pr.state == ProgressState.REPLICATE) {
            pr.next = last + 1;
            pr.inflight.add(last);
        } else {
            pr.probeSent = true;
        }
    }

    private void sendSnapshot(String peer, Progress pr) {
        if (snapshot == null) {
            throw new IllegalStateException(id + " compacted its log without a snapshot");
        }
        send(new InstallSnapshot(id, peer, term, snapshot));
        pr.state = ProgressState.SNAPSHOT;
        pr.snapshotSentTick = leaderTicks;
    }

    /** Brings leader progress tracking in line with the current configuration. */
    private void syncProgress() {
        final Membership m = membership();
        progress.keySet().removeIf(peer -> !m.contains(peer));
        for (String member : m.members()) {
            if (!member.equals(id) && !progress.containsKey(member)) {
                final Progress pr = new Progress();
                pr.next = log.lastIndex() + 1;
                pr.lastProgressTick = leaderTicks;
                progress.put(member, pr);
            }
        }
    }

    // endregion

    // region Log and configuration bookkeeping

    private boolean matchesTerm(long index, long t) {
        if (index < log.snapshotIndex() || index > log.lastIndex()) {
            return false;
        }
        return log.term(index) == t;
    }

    private void commitTo(long index) {
        if (index <= commitIndex) {
            return;
        }
        if (index > log.lastIndex()) {
            throw new IllegalStateException(id + " cannot commit " + index + " beyond last index " + log.lastIndex());
        }
        commitIndex = index;
        if (role == Role.LEADER && !membership().isVoter(id) && commitIndex >= latestConfigIndex()) {
            // Our own removal is committed; hand over by stepping down (thesis §4.2.2).
            becomeFollower(term, null);
        }
    }

    private void appendToLog(List<Entry> entries) {
        final long first = entries.get(0).index();
        configHistory.removeIf(c -> c.index() >= first);
        log.append(entries);
        for (Entry e : entries) {
            if (e.payload() instanceof Entry.ConfigChange cc) {
                configHistory.add(new ConfigRecord(e.index(), cc.membership()));
            }
        }
        unpersisted.removeIf(e -> e.index() >= first);
        unpersisted.addAll(entries);
        if (role == Role.LEADER) {
            syncProgress();
        }
    }

    private void truncateLogAfter(long index) {
        log.truncateAfter(index);
        configHistory.removeIf(c -> c.index() > index);
        unpersisted.removeIf(e -> e.index() > index);
    }

    private long latestConfigIndex() {
        return configHistory.isEmpty() ? baseConfigIndex : configHistory.get(configHistory.size() - 1).index();
    }

    private Membership membershipAt(long index) {
        Membership result = baseConfig;
        for (ConfigRecord c : configHistory) {
            if (c.index() > index) {
                break;
            }
            result = c.membership();
        }
        return result;
    }

    private void foldConfigHistory(long index) {
        baseConfig = membershipAt(index);
        baseConfigIndex = Math.max(baseConfigIndex, lastConfigIndexAtOrBefore(index));
        configHistory.removeIf(c -> c.index() <= index);
    }

    private long lastConfigIndexAtOrBefore(long index) {
        long result = baseConfigIndex;
        for (ConfigRecord c : configHistory) {
            if (c.index() > index) {
                break;
            }
            result = c.index();
        }
        return result;
    }

    private void resetRandomizedElectionTimeout() {
        randomizedElectionTimeout = config.electionTicks() + random.nextInt(config.electionTicks());
    }

    private void send(Message m) {
        outbox.add(m);
    }

    // endregion

    // region Helper types

    private record ConfigRecord(long index, Membership membership) {
    }

    private enum ProgressState {
        /** Unsure where the follower's log matches; send one append at a time. */
        PROBE,
        /** Logs match; stream appends optimistically, up to maxInflight unacknowledged. */
        REPLICATE,
        /** The follower needs a snapshot; one is on its way. */
        SNAPSHOT,
    }

    /** What the leader knows about one follower's log. */
    private static final class Progress {
        long match;
        long next = 1;
        ProgressState state = ProgressState.PROBE;
        boolean probeSent;
        boolean recentActive;
        long lastProgressTick;
        long snapshotSentTick;
        final ArrayDeque<Long> inflight = new ArrayDeque<>();

        void becomeProbe(long newNext) {
            state = ProgressState.PROBE;
            next = newNext;
            probeSent = false;
            inflight.clear();
        }

        void becomeReplicate(long now) {
            state = ProgressState.REPLICATE;
            next = match + 1;
            probeSent = false;
            inflight.clear();
            lastProgressTick = now;
        }

        void freeInflightThrough(long index) {
            while (!inflight.isEmpty() && inflight.peekFirst() <= index) {
                inflight.removeFirst();
            }
        }
    }

    private static final class PendingRead {
        final long requestId;
        final long index;
        final long sequence;
        final TreeSet<String> acks = new TreeSet<>();

        PendingRead(long requestId, long index, long sequence) {
            this.requestId = requestId;
            this.index = index;
            this.sequence = sequence;
        }
    }

    // endregion

    @Override
    public String toString() {
        return "RaftNode{" + id + " " + role + " term=" + term + " leader=" + leaderId
                + " last=" + log.lastIndex() + " commit=" + commitIndex + " config=" + membership()
                + " votes=" + Arrays.toString(votes.keySet().toArray()) + "}";
    }
}
