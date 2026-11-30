package com.github.jocull.raftcache.core;

import com.github.jocull.raftcache.core.Message.AppendEntries;
import com.github.jocull.raftcache.core.Message.AppendEntriesResponse;
import com.github.jocull.raftcache.core.Message.RequestVote;
import com.github.jocull.raftcache.core.Message.RequestVoteResponse;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RaftNodeTest {
    private static final List<String> THREE = List.of("n1", "n2", "n3");
    private static final RaftConfig NO_PREVOTE = RaftConfig.defaults().withPreVoteAndCheckQuorum(false);

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Entry command(long index, long term, String s) {
        return new Entry(index, term, new Entry.Command(bytes(s)));
    }

    /** Ticks a lone node until it sends vote requests, returning them. */
    private static List<RequestVote> campaign(RaftNode node) {
        for (int i = 0; i < 100; i++) {
            node.tick();
            final List<RequestVote> votes = node.ready().messages().stream()
                    .filter(RequestVote.class::isInstance).map(RequestVote.class::cast)
                    .filter(rv -> !rv.preVote())
                    .collect(Collectors.toList());
            if (!votes.isEmpty()) {
                return votes;
            }
        }
        throw new AssertionError("never campaigned");
    }

    // region Elections

    @Test
    void singleNodeElectsItselfAndCommits() {
        final TestCluster c = TestCluster.of(1);
        final RaftNode leader = c.awaitLeader();
        assertEquals("n1", leader.id());
        c.propose("a");
        assertEquals(List.of("a"), c.applied.get("n1"));
    }

    @Test
    void threeNodesElectExactlyOneLeaderAndReplicate() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        c.tick(5);
        assertEquals(1, c.nodes.values().stream().filter(n -> n.role() == Role.LEADER).count());
        c.nodes.values().forEach(n -> assertEquals(leader.id(), n.leaderId()));
        c.propose("a");
        c.propose("b");
        c.tick(2);
        c.nodes.keySet().forEach(id -> assertEquals(List.of("a", "b"), c.applied.get(id), id));
    }

    @Test
    void rejectedVotesAreNotCounted() {
        final RaftNode n1 = RaftNode.bootstrap("n1", THREE, NO_PREVOTE, new Random(1));
        final List<RequestVote> requests = campaign(n1);
        final long t = requests.get(0).term();
        n1.step(new RequestVoteResponse("n2", "n1", t, false, false));
        n1.step(new RequestVoteResponse("n3", "n1", t, false, false));
        assertNotEquals(Role.LEADER, n1.role());
    }

    @Test
    void rejectedVotesAreCountedWithMutation() {
        final RaftNode n1 = RaftNode.bootstrap("n1", THREE,
                NO_PREVOTE.withMutations(EnumSet.of(TestMutation.COUNT_REJECTED_VOTES)), new Random(1));
        final long t = campaign(n1).get(0).term();
        n1.step(new RequestVoteResponse("n2", "n1", t, false, false));
        assertEquals(Role.LEADER, n1.role());
    }

    @Test
    void grantsAtMostOneVotePerTerm() {
        final RaftNode n3 = RaftNode.bootstrap("n3", THREE, NO_PREVOTE, new Random(1));
        n3.step(new RequestVote("n1", "n3", 5, 0, 0, false, false));
        n3.step(new RequestVote("n2", "n3", 5, 0, 0, false, false));
        final List<RequestVoteResponse> responses = n3.ready().messages().stream()
                .map(RequestVoteResponse.class::cast).collect(Collectors.toList());
        assertTrue(responses.get(0).granted());
        assertFalse(responses.get(1).granted());
        assertEquals("n1", n3.votedFor());
    }

    @Test
    void refusesVoteToCandidateWithOutdatedLog() {
        final RaftNode n3 = RaftNode.bootstrap("n3", THREE, NO_PREVOTE, new Random(1));
        n3.step(new AppendEntries("n1", "n3", 2, 0, 0, List.of(command(1, 2, "x")), 0));
        n3.ready();
        // Same last index but older last term: not up to date (Raft §5.4.1).
        n3.step(new RequestVote("n2", "n3", 3, 1, 1, false, false));
        final RequestVoteResponse r = (RequestVoteResponse) n3.ready().messages().get(0);
        assertFalse(r.granted());
        // Higher last term wins even with a shorter log.
        n3.step(new RequestVote("n2", "n3", 4, 1, 3, false, false));
        assertTrue(((RequestVoteResponse) n3.ready().messages().get(0)).granted());
    }

    @Test
    void preVoteKeepsAnIsolatedNodeFromInflatingTerms() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        final String follower = c.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
        final long termBefore = leader.term();
        c.isolated.add(follower);
        c.tick(200);
        assertEquals(termBefore, c.node(follower).term(), "pre-vote must not bump the term");
        c.isolated.clear();
        c.tick(20);
        assertEquals(leader.id(), c.leader().id(), "rejoining node must not depose the leader");
        assertEquals(termBefore, c.leader().term());
    }

    @Test
    void checkQuorumStepsDownAnIsolatedLeader() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode oldLeader = c.awaitLeader();
        c.isolated.add(oldLeader.id());
        c.tick(3 * c.config.electionTicks());
        assertNotEquals(Role.LEADER, oldLeader.role());
        c.isolated.clear();
        final RaftNode newLeader = c.awaitLeader();
        assertNotEquals(oldLeader.id(), newLeader.id());
    }

    @Test
    void staleLeaderLearnsNewTermAndStepsDown() {
        final RaftNode n1 = RaftNode.bootstrap("n1", THREE, RaftConfig.defaults(), new Random(1));
        n1.step(new AppendEntries("n2", "n1", 7, 0, 0, List.of(), 0));
        n1.ready();
        n1.step(new AppendEntries("n3", "n1", 3, 0, 0, List.of(), 0));
        final AppendEntriesResponse r = (AppendEntriesResponse) n1.ready().messages().get(0);
        assertEquals("n3", r.to());
        assertEquals(7, r.term(), "the stale leader must hear about term 7");
    }

    @Test
    void staleLeaderLearnsNewTermEvenWithoutCheckQuorum() {
        final RaftNode n1 = RaftNode.bootstrap("n1", THREE, NO_PREVOTE, new Random(1));
        n1.step(new AppendEntries("n2", "n1", 7, 0, 0, List.of(), 0));
        n1.ready();
        n1.step(new AppendEntries("n3", "n1", 3, 0, 0, List.of(), 0));
        final AppendEntriesResponse r = (AppendEntriesResponse) n1.ready().messages().get(0);
        assertEquals(7, r.term());
    }

    @Test
    void staleCandidateIsToldTheCurrentTerm() {
        final RaftNode n1 = RaftNode.bootstrap("n1", THREE, NO_PREVOTE, new Random(1));
        n1.step(new AppendEntries("n2", "n1", 7, 0, 0, List.of(), 0));
        n1.ready();
        n1.step(new RequestVote("n3", "n1", 4, 0, 0, false, false));
        final RequestVoteResponse r = (RequestVoteResponse) n1.ready().messages().get(0);
        assertFalse(r.granted());
        assertEquals(7, r.term(), "the candidate must learn it is behind");
    }

    @Test
    void rejectedHigherTermVoteRequestDoesNotResetTheElectionTimer() {
        // n1 has the longer log; n2 keeps campaigning in ever higher terms but cannot win.
        final RaftNode n1 = RaftNode.bootstrap("n1", THREE, NO_PREVOTE, new Random(1));
        n1.step(new AppendEntries("n3", "n1", 1, 0, 0, List.of(command(1, 1, "a"), command(2, 1, "b")), 0));
        n1.ready();
        long t = 1;
        for (int tick = 0; tick < 2 * NO_PREVOTE.electionTicks(); tick++) {
            n1.tick();
            if (n1.role() == Role.CANDIDATE) {
                return; // the stale candidate's requests did not hold n1 back
            }
            n1.step(new RequestVote("n2", "n1", ++t, 0, 0, false, false));
            n1.ready();
        }
        throw new AssertionError("n1 never campaigned; stale vote requests kept resetting its timer");
    }

    // endregion

    // region Log replication

    @Test
    void followerReplacesConflictingUncommittedSuffix() {
        final RaftNode n2 = RaftNode.bootstrap("n2", THREE, NO_PREVOTE, new Random(1));
        n2.step(new AppendEntries("n1", "n2", 1, 0, 0,
                List.of(command(1, 1, "a"), command(2, 1, "b"), command(3, 1, "c")), 1));
        n2.ready();
        n2.step(new AppendEntries("n3", "n2", 2, 1, 1, List.of(command(2, 2, "B")), 1));
        final AppendEntriesResponse r = (AppendEntriesResponse) n2.ready().messages().get(0);
        assertTrue(r.success());
        assertEquals(2, r.matchIndex());
        assertEquals(2, n2.lastIndex(), "entry 3 from the old term must be gone");
        assertEquals(2, n2.termAt(2));
    }

    @Test
    void followerCommitIsBoundedByWhatTheMessageVerified() {
        final RaftNode n2 = RaftNode.bootstrap("n2", THREE, NO_PREVOTE, new Random(1));
        // An old leader left entries 1..3 from term 1, uncommitted.
        n2.step(new AppendEntries("n1", "n2", 1, 0, 0,
                List.of(command(1, 1, "a"), command(2, 1, "b"), command(3, 1, "c")), 0));
        n2.ready();
        // The term 2 leader has committed 3, but this message only verifies through index 1.
        n2.step(new AppendEntries("n3", "n2", 2, 0, 0, List.of(command(1, 1, "a")), 3));
        n2.ready();
        assertEquals(1, n2.commitIndex(), "entries 2..3 may not be the leader's");
    }

    @Test
    void rejectionHintSkipsAWholeTerm() {
        final RaftNode n2 = RaftNode.bootstrap("n2", THREE, NO_PREVOTE, new Random(1));
        n2.step(new AppendEntries("n1", "n2", 1, 0, 0, List.of(command(1, 1, "a")), 1));
        n2.step(new AppendEntries("n1", "n2", 2, 1, 1,
                List.of(command(2, 2, "b"), command(3, 2, "c"), command(4, 2, "d")), 1));
        n2.ready();
        n2.step(new AppendEntries("n3", "n2", 3, 4, 3, List.of(command(5, 3, "e")), 1));
        final AppendEntriesResponse r = (AppendEntriesResponse) n2.ready().messages().get(0);
        assertFalse(r.success());
        assertEquals(4, r.rejectedIndex());
        assertEquals(2, r.hintTerm());
        assertEquals(2, r.hintIndex(), "first index of term 2 on the follower");
    }

    @Test
    void leaderNeverCommitsEarlierTermEntryByCountingReplicas() {
        assertEquals(1, figure8CommitIndex(RaftConfig.defaults()));
    }

    @Test
    void leaderCommitsEarlierTermEntryWithMutation() {
        assertEquals(2, figure8CommitIndex(RaftConfig.defaults().withMutations(EnumSet.of(TestMutation.COMMIT_PRIOR_TERM_ENTRIES))));
    }

    /**
     * Raft paper Figure 8: n1 holds entry 2 from term 1, becomes leader in a later term, and
     * learns that n2 also holds entry 2. That is a majority, but entry 2 is from an earlier
     * term, so counting replicas must not commit it.
     */
    private static long figure8CommitIndex(RaftConfig config) {
        final RaftNode n1 = RaftNode.bootstrap("n1", THREE, config.withPreVoteAndCheckQuorum(false), new Random(1));
        n1.step(new AppendEntries("n2", "n1", 1, 0, 0, List.of(command(1, 1, "a"), command(2, 1, "b")), 1));
        n1.ready();
        final long t = campaign(n1).get(0).term();
        n1.step(new RequestVoteResponse("n3", "n1", t, true, false));
        assertEquals(Role.LEADER, n1.role());
        assertEquals(3, n1.lastIndex(), "leader appended its no-op at index 3");
        n1.ready();
        n1.step(new AppendEntriesResponse("n2", "n1", t, true, 2, 0, 0, 0));
        n1.ready();
        return n1.commitIndex();
    }

    @Test
    void lostAppendsAreRecovered() {
        final TestCluster c = TestCluster.of(3);
        c.awaitLeader();
        final boolean[] dropping = {true};
        c.drop = m -> dropping[0] && m instanceof AppendEntries ae && !ae.entries().isEmpty();
        c.propose("a");
        c.propose("b");
        c.tick(1);
        dropping[0] = false;
        c.tick(30);
        c.nodes.keySet().forEach(id -> assertEquals(List.of("a", "b"), c.applied.get(id), id));
    }

    // endregion

    // region Reads

    @Test
    void readIndexNeedsConfirmationFromAMajority() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        c.tick(2);
        c.isolated.add(leader.id());
        leader.requestRead(42);
        c.tick(3);
        assertTrue(c.reads.get(leader.id()).isEmpty(), "an isolated leader must not confirm reads");

        final TestCluster c2 = TestCluster.of(3);
        final RaftNode leader2 = c2.awaitLeader();
        c2.tick(2);
        leader2.requestRead(42);
        c2.deliver();
        assertEquals(List.of(new ReadState(42, leader2.commitIndex())), c2.reads.get(leader2.id()));
    }

    @Test
    void readsRequireTheLeader() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        final RaftNode follower = c.nodes.values().stream().filter(n -> n != leader).findFirst().orElseThrow();
        final NotLeaderException ex = assertThrows(NotLeaderException.class, () -> follower.requestRead(1));
        assertEquals(leader.id(), ex.leaderHint());
    }

    // endregion

    // region Backpressure

    @Test
    void leaderRefusesProposalsOnceTooManyAreUncommitted() {
        final TestCluster c = TestCluster.of(3, RaftConfig.defaults().withBackpressure(4, 1024, 1024), 1);
        final RaftNode leader = c.awaitLeader();
        c.tick(2);
        c.isolated.add(leader.id()); // nothing can commit
        for (int i = 0; i < 4; i++) {
            leader.propose(bytes("v" + i));
        }
        final ProposalDroppedException ex = assertThrows(ProposalDroppedException.class, () -> leader.propose(bytes("x")));
        assertTrue(ex.getMessage().contains("overloaded"), ex.getMessage());
        assertEquals(4, leader.lastIndex() - leader.commitIndex());

        c.isolated.clear(); // the backlog commits and proposals are accepted again
        c.tick(5);
        assertEquals(leader.lastIndex(), leader.commitIndex());
        leader.propose(bytes("y"));
    }

    @Test
    void leaderRefusesReadsOnceTooManyAwaitConfirmation() {
        final TestCluster c = TestCluster.of(3, RaftConfig.defaults().withBackpressure(1024, 3, 1024), 1);
        final RaftNode leader = c.awaitLeader();
        c.tick(2);
        c.isolated.add(leader.id());
        for (int i = 0; i < 3; i++) {
            leader.requestRead(i);
        }
        assertEquals(3, leader.pendingReadCount());
        assertThrows(ProposalDroppedException.class, () -> leader.requestRead(99));
        c.isolated.clear();
        c.tick(3);
        assertEquals(0, leader.pendingReadCount());
        assertEquals(3, c.reads.get(leader.id()).size());
    }

    @Test
    void oversizedCommandsAreRejected() {
        final TestCluster c = TestCluster.of(1, RaftConfig.defaults().withBackpressure(1024, 1024, 8), 1);
        final RaftNode leader = c.awaitLeader();
        leader.propose(new byte[8]);
        assertThrows(IllegalArgumentException.class, () -> leader.propose(new byte[9]));
    }

    // endregion

    // region Membership, snapshots, transfer

    @Test
    void newNodeJoinsAsLearnerViaSnapshotThenIsPromoted() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        for (int i = 0; i < 10; i++) {
            c.propose("v" + i);
        }
        c.tick(2);
        c.nodes.values().forEach(n -> n.compact(n.commitIndex(), bytes("state-through-" + n.commitIndex())));

        final RaftNode n4 = c.join("n4");
        leader.proposeConfChange(ConfChange.addLearner("n4"));
        c.deliver();
        c.tick(5);
        assertTrue(n4.membership().learners().contains("n4"));
        assertTrue(c.applied.get("n4").get(0).startsWith("snapshot@"), "n4 must catch up from a snapshot");

        c.propose("after");
        c.tick(2);
        assertEquals("after", last(c.applied.get("n4")));

        leader.proposeConfChange(ConfChange.promote("n4"));
        c.deliver();
        c.tick(2);
        assertTrue(leader.membership().isVoter("n4"));
        assertEquals(4, n4.membership().voters().size());
    }

    /** A cluster whose every node compacted to the same commit index with a 50-byte snapshot. */
    private static TestCluster compactedCluster(RaftConfig config) {
        final TestCluster c = TestCluster.of(3, config, 1);
        c.awaitLeader();
        for (int i = 0; i < 10; i++) {
            c.propose("v" + i);
        }
        c.tick(2);
        c.nodes.values().forEach(n -> n.compact(n.commitIndex(), snapshotData(n.commitIndex())));
        return c;
    }

    private static byte[] snapshotData(long index) {
        return bytes(String.format("state-through-%04d/%s", index, "x".repeat(31)));
    }

    private static List<Message.InstallSnapshot> chunksTo(TestCluster c, String to) {
        return c.delivered.stream().filter(m -> m instanceof Message.InstallSnapshot && m.to().equals(to))
                .map(Message.InstallSnapshot.class::cast).collect(Collectors.toList());
    }

    @Test
    void snapshotsTravelInChunksAndArriveIntact() {
        final TestCluster c = compactedCluster(RaftConfig.defaults().withMessageLimits(1024, 4));
        final RaftNode leader = c.awaitLeader();
        c.join("n4");
        leader.proposeConfChange(ConfChange.addLearner("n4"));
        c.deliver();
        c.tick(5);

        final List<Message.InstallSnapshot> chunks = chunksTo(c, "n4");
        assertEquals(13, chunks.size(), "50 bytes in chunks of 4");
        assertTrue(chunks.stream().allMatch(ch -> ch.chunkSize() <= 4));
        assertEquals("snapshot@" + leader.snapshotIndex() + ":"
                + new String(snapshotData(leader.snapshotIndex()), StandardCharsets.UTF_8), c.applied.get("n4").get(0));
        c.propose("after");
        c.tick(2);
        assertEquals("after", last(c.applied.get("n4")));
    }

    @Test
    void aLostChunkIsResentWithoutStartingOver() {
        final TestCluster c = compactedCluster(RaftConfig.defaults().withMessageLimits(1024, 4));
        final RaftNode leader = c.awaitLeader();
        final boolean[] dropped = {false};
        c.drop = m -> {
            if (m instanceof Message.InstallSnapshot is && is.offset() == 20 && !dropped[0]) {
                dropped[0] = true;
                return true;
            }
            return false;
        };
        c.join("n4");
        leader.proposeConfChange(ConfChange.addLearner("n4"));
        c.deliver();
        c.tick(20);

        assertTrue(dropped[0]);
        assertTrue(c.applied.get("n4").get(0).startsWith("snapshot@"));
        final List<Long> offsets = chunksTo(c, "n4").stream().map(Message.InstallSnapshot::offset)
                .collect(Collectors.toList());
        assertEquals(1, offsets.stream().filter(o -> o == 0).count(), "resumed, not restarted: " + offsets);
        assertEquals(1, offsets.stream().filter(o -> o == 20).count(), "the lost chunk was resent: " + offsets);
    }

    @Test
    void aNewLeaderResumesTheTransferWhereTheOldOneStopped() {
        final TestCluster c = compactedCluster(RaftConfig.defaults().withMessageLimits(1024, 4));
        final RaftNode first = c.awaitLeader();
        c.drop = m -> m instanceof Message.InstallSnapshot is && is.offset() >= 20;
        c.join("n4");
        first.proposeConfChange(ConfChange.addLearner("n4"));
        c.deliver();
        c.tick(3);
        assertTrue(c.applied.get("n4").isEmpty(), "transfer is stuck at 20 bytes");

        c.isolated.add(first.id());
        c.drop = m -> false;
        c.delivered.clear();
        final RaftNode second = c.awaitLeader();
        assertNotEquals(first.id(), second.id());
        c.tick(10);

        assertTrue(c.applied.get("n4").get(0).startsWith("snapshot@"));
        final List<Long> offsets = chunksTo(c, "n4").stream().map(Message.InstallSnapshot::offset)
                .collect(Collectors.toList());
        assertTrue(offsets.stream().noneMatch(o -> o > 0 && o < 20), "already-held bytes were resent: " + offsets);
    }

    @Test
    void chunksArrivingAheadOfAGapAreHeldUntilItFills() {
        final RaftNode follower = RaftNode.join("n2", RaftConfig.defaults(), new Random(1));
        final Membership members = new Membership(new java.util.TreeSet<>(List.of("n1", "n3")),
                new java.util.TreeSet<>(List.of("n2")));
        final byte[] data = bytes("abcdefghijkl");
        final int crc = Snapshot.checksum(data);
        follower.step(new Message.InstallSnapshot("n1", "n2", 1, 5, 1, members, 12, crc, 8, bytes("ijkl")));
        follower.step(new Message.InstallSnapshot("n1", "n2", 1, 5, 1, members, 12, crc, 4, bytes("efgh")));
        assertEquals(null, follower.ready().snapshotToRestore(), "the gap at 0 is still open");
        follower.step(new Message.InstallSnapshot("n1", "n2", 1, 5, 1, members, 12, crc, 0, bytes("abcd")));
        final Ready r = follower.ready();
        assertEquals("abcdefghijkl", new String(r.snapshotToRestore().data(), StandardCharsets.UTF_8));
        final Message.InstallSnapshotResponse done = (Message.InstallSnapshotResponse) r.messages().get(0);
        assertEquals(5, done.lastIndex());
    }

    @Test
    void aSnapshotFailingItsChecksumIsDiscarded() {
        final RaftNode follower = RaftNode.join("n2", RaftConfig.defaults(), new Random(1));
        final Membership members = new Membership(new java.util.TreeSet<>(List.of("n1", "n3")),
                new java.util.TreeSet<>(List.of("n2")));
        final byte[] data = bytes("abcdefgh");
        final int wrong = Snapshot.checksum(data) + 1;
        follower.step(new Message.InstallSnapshot("n1", "n2", 1, 5, 1, members, 8, wrong, 0, bytes("abcd")));
        follower.step(new Message.InstallSnapshot("n1", "n2", 1, 5, 1, members, 8, wrong, 4, bytes("efgh")));
        final Ready r = follower.ready();
        assertEquals(null, r.snapshotToRestore());
        final Message.InstallSnapshotResponse last = (Message.InstallSnapshotResponse) r.messages().get(1);
        assertEquals(0, last.lastIndex());
        assertEquals(0, last.receivedBytes(), "the leader must start over");
        assertEquals(0, follower.commitIndex());
    }

    @Test
    void compactionFloorHoldsTheLogForFollowersCatchingUpFromASnapshot() {
        final TestCluster c = compactedCluster(RaftConfig.defaults().withMessageLimits(1024, 4));
        final RaftNode leader = c.awaitLeader();
        assertEquals(Long.MAX_VALUE, leader.compactionFloor(), "nobody is catching up");

        // A lagging follower that never needed a snapshot doesn't hold the log back.
        final String lagger = c.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
        c.drop = m -> m.to().equals(lagger) && m instanceof AppendEntries a && !a.entries().isEmpty();
        c.propose("x");
        c.tick(2);
        assertEquals(Long.MAX_VALUE, leader.compactionFloor());
        c.drop = m -> false;
        c.tick(5);

        // Mid-transfer: the snapshot's index.
        c.drop = m -> m instanceof Message.InstallSnapshot is && is.offset() >= 20;
        c.join("n4");
        leader.proposeConfChange(ConfChange.addLearner("n4"));
        c.deliver();
        c.tick(3);
        final long snapshotIndex = leader.snapshotIndex();
        assertEquals(snapshotIndex, leader.compactionFloor(), "a transfer in progress");

        // Installed, but the entries after the snapshot haven't arrived: its match index.
        c.drop = m -> m.to().equals("n4") && m instanceof AppendEntries a && !a.entries().isEmpty();
        c.tick(5);
        assertTrue(c.applied.get("n4").get(0).startsWith("snapshot@"));
        assertEquals(snapshotIndex, leader.compactionFloor(), "installed, still fetching what follows");

        // Caught up: released.
        c.drop = m -> false;
        c.tick(5);
        assertEquals(Long.MAX_VALUE, leader.compactionFloor());

        // A follower that goes silent mid-transfer stops holding the log back.
        c.drop = m -> m instanceof Message.InstallSnapshot is && is.offset() >= 20;
        c.join("n5");
        leader.proposeConfChange(ConfChange.addLearner("n5"));
        c.deliver();
        c.tick(3);
        assertTrue(leader.compactionFloor() < Long.MAX_VALUE);
        c.isolated.add("n5");
        c.tick(4 * RaftConfig.defaults().electionTicks());
        assertEquals(Long.MAX_VALUE, leader.compactionFloor());
        assertEquals(Long.MAX_VALUE, c.node(lagger).compactionFloor(), "only leaders hold the log back");
    }

    @Test
    void appendsAreBoundedByBytesButAlwaysCarryOneEntry() {
        final TestCluster c = TestCluster.of(3, RaftConfig.defaults().withMessageLimits(10, 1024), 1);
        final RaftNode leader = c.awaitLeader();
        final String lagger = c.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
        c.isolated.add(lagger);
        for (int i = 0; i < 4; i++) {
            c.propose("six-" + i);
        }
        c.propose("a command far bigger than ten bytes");
        c.isolated.remove(lagger);
        c.delivered.clear();
        c.tick(10);

        final List<AppendEntries> appends = c.delivered.stream()
                .filter(m -> m instanceof AppendEntries a && a.to().equals(lagger) && !a.entries().isEmpty())
                .map(AppendEntries.class::cast).collect(Collectors.toList());
        assertFalse(appends.isEmpty());
        for (AppendEntries a : appends) {
            final int bytes = a.entries().stream()
                    .mapToInt(e -> e.payload() instanceof Entry.Command cmd ? cmd.size() : 0).sum();
            assertTrue(bytes <= 10 || a.entries().size() == 1, "append of " + bytes + " bytes: " + a);
        }
        assertEquals(last(c.applied.get(leader.id())), last(c.applied.get(lagger)));
    }

    @Test
    void onlyOneConfigurationChangeAtATime() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        c.tick(2);
        c.isolated.addAll(List.of("n1", "n2", "n3"));
        c.isolated.remove(leader.id());
        leader.proposeConfChange(ConfChange.addLearner("n4"));
        assertThrows(ProposalDroppedException.class, () -> leader.proposeConfChange(ConfChange.addLearner("n5")));
    }

    @Test
    void leaderRemovingItselfStepsDownOnceCommitted() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        c.tick(2);
        leader.proposeConfChange(ConfChange.remove(leader.id()));
        c.deliver();
        c.tick(2);
        assertNotEquals(Role.LEADER, leader.role());
        c.isolated.add(leader.id());
        final RaftNode next = c.awaitLeader();
        assertNotEquals(leader.id(), next.id());
        assertFalse(next.membership().contains(leader.id()));
    }

    @Test
    void leadershipTransfer() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        c.tick(2);
        final String target = c.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
        leader.transferLeadership(target);
        c.deliver();
        assertEquals(target, c.leader().id());
        assertNotEquals(Role.LEADER, leader.role());
    }

    // endregion

    private static String last(List<String> list) {
        return list.get(list.size() - 1);
    }
}
