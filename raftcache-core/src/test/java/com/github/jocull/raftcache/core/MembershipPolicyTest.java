package com.github.jocull.raftcache.core;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MembershipPolicyTest {
    @Test
    void addressBookTravelsWithTheConfigurationAndRecordsWhereEachMemberWasAdded() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        c.join("n4");
        final Proposal p = leader.proposeConfChange(ConfChange.addLearner("n4", "h4:7000", "h4:8000"));
        c.deliver();
        c.tick(5);
        for (RaftNode n : c.nodes.values()) {
            assertEquals(new MemberInfo("h4:7000", "h4:8000", p.index()), n.membership().infoOf("n4"), n.id());
            assertEquals(MemberInfo.UNKNOWN, n.membership().infoOf("n1"));
        }
        assertEquals(leader.membership(), leader.committedMembership());

        leader.proposeConfChange(ConfChange.promote("n4"));
        c.deliver();
        c.tick(2);
        assertEquals(p.index(), leader.membership().infoOf("n4").addedAt(), "promotion keeps the entry");
        leader.proposeConfChange(ConfChange.remove("n4"));
        c.deliver();
        c.tick(2);
        assertNull(leader.membership().infoOf("n4"));
    }

    @Test
    void addressBookRejectsEntriesForNonMembers() {
        final TreeMap<String, MemberInfo> book = new TreeMap<>();
        book.put("n9", MemberInfo.UNKNOWN);
        assertThrows(IllegalArgumentException.class,
                () -> new Membership(new TreeSet<>(List.of("n1")), new TreeSet<>(), book));
    }

    @Test
    void namesAreTheIdBeforeTheIncarnation() {
        assertEquals("n1", MembershipPolicy.nameOf("n1"));
        assertEquals("n1", MembershipPolicy.nameOf("n1#4f2a"));
    }

    @Test
    void learnersArePromotedOnceCaughtUpAndThenReplaceOlderIncarnations() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        final String victim = leader.id().equals("n3") ? "n2" : "n3";
        assertNull(MembershipPolicy.nextChange(leader));

        // A restart of the victim: its new incarnation joins as a learner.
        final String reborn = victim + "#2";
        c.join(reborn);
        leader.proposeConfChange(ConfChange.addLearner(reborn, "p", "c"));
        c.deliver();
        c.tick(5);
        // Caught up: promote it before touching the old incarnation.
        assertEquals(ConfChange.promote(reborn), MembershipPolicy.nextChange(leader));
        leader.proposeConfChange(MembershipPolicy.nextChange(leader));
        c.deliver();
        c.tick(2);
        assertTrue(leader.membership().isVoter(reborn));
        // Now the older incarnation goes.
        assertEquals(ConfChange.remove(victim), MembershipPolicy.nextChange(leader));
        leader.proposeConfChange(MembershipPolicy.nextChange(leader));
        c.deliver();
        c.tick(2);
        assertEquals(3, leader.membership().voters().size());
        assertTrue(leader.membership().isVoter(reborn));
        assertNull(MembershipPolicy.nextChange(leader));
    }

    @Test
    void aLaggingLearnerIsNotPromotedAndAnOlderLearnerIsRemovedAtOnce() {
        final TestCluster c = TestCluster.of(3);
        final RaftNode leader = c.awaitLeader();
        // n4 is added but never started, so it never catches up.
        leader.proposeConfChange(ConfChange.addLearner("n4#1"));
        c.deliver();
        c.tick(2);
        for (int i = 0; i < 20; i++) {
            c.propose("v" + i);
        }
        assertNull(MembershipPolicy.nextChange(leader), "a learner far behind is not promoted");
        // A newer incarnation of n4 supersedes the dead learner right away, before it is promoted.
        c.join("n4#2");
        leader.proposeConfChange(ConfChange.addLearner("n4#2"));
        c.deliver();
        c.tick(5);
        assertEquals(ConfChange.remove("n4#1"), MembershipPolicy.nextChange(leader));
    }

    @Test
    void removalChecksRefuseTheLastVoterAndWarnAboutFragileConfigurations() {
        final Membership one = Membership.ofVoters(List.of("a"));
        assertThrows(IllegalArgumentException.class, () -> MembershipPolicy.checkRemoval(one, "a"));
        assertThrows(IllegalArgumentException.class, () -> MembershipPolicy.checkRemoval(one, "b"));
        assertEquals(2, MembershipPolicy.checkRemoval(Membership.ofVoters(List.of("a", "b", "c")), "a").size(),
                "3 -> 2 voters: even, and no spare");
        assertEquals(1, MembershipPolicy.checkRemoval(Membership.ofVoters(List.of("a", "b")), "a").size());
        assertEquals(List.of(), MembershipPolicy.checkRemoval(Membership.ofVoters(List.of("a", "b", "c", "d")), "a"));
    }
}
