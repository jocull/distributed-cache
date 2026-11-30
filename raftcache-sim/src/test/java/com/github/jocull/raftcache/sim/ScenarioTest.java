package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.cache.CacheLimits;
import com.github.jocull.raftcache.cache.CacheMutation;
import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.core.Role;
import com.github.jocull.raftcache.core.TestMutation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Hand-driven scenarios on the simulator: the cases from the original RaftNodeTest, plus the
 * Raft paper's Figure 8, whose interleaving is too narrow for random faults to find reliably.
 * Every scenario runs with the continuous safety checks on.
 */
class ScenarioTest {
    /**
     * A clean network (no loss, duplication or drift), and no clock ticks, which would add
     * entries of their own: scenarios script their own faults and count log positions.
     */
    private static SimConfig config(long seed, int nodes) {
        return new SimConfig(seed, nodes, 10_000, 10_000, 10, 1, 10, 0.0, 0.0, 0.0, 0, 3, 1000,
                new RaftConfig(10, 2, 32, 16, true, true, EnumSet.noneOf(TestMutation.class)),
                CacheLimits.DEFAULTS, EnumSet.noneOf(CacheMutation.class), 0, 0, EnumSet.noneOf(Fault.class), EnumSet.noneOf(TestMutation.class), true, 0);
    }

    private static String awaitLeader(Simulation sim) {
        for (int i = 0; i < 100; i++) {
            final String leader = sim.leaderId();
            if (leader != null) {
                return leader;
            }
            sim.runFor(50);
        }
        throw new AssertionError("no leader");
    }

    private static List<String> others(Simulation sim, String... excluded) {
        final List<String> result = new ArrayList<>();
        for (String id : sim.nodesForTest().keySet()) {
            if (!List.of(excluded).contains(id)) {
                result.add(id);
            }
        }
        return result;
    }

    // region Scenarios from the original RaftNodeTest

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5})
    void electsOneLeaderAndEveryoneFollowsIt(long seed) {
        final Simulation sim = Simulation.scripted(config(seed, 3));
        final String leader = awaitLeader(sim);
        sim.runFor(500);
        assertEquals(leader, sim.leaderId(), "a healthy cluster keeps its leader");
        for (String id : others(sim, leader)) {
            assertEquals(leader, sim.node(id).raft.leaderId());
            assertEquals(Role.FOLLOWER, sim.node(id).raft.role());
        }
        assertTrue(sim.finishScripted().passed());
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5})
    void reelectsAfterLeaderIsolatedAndOldLeaderRejoinsAsFollower(long seed) {
        final Simulation sim = Simulation.scripted(config(seed, 3));
        final String first = awaitLeader(sim);
        sim.isolate(first);
        sim.runFor(1000);
        final String second = awaitLeader(sim);
        assertNotEquals(first, second);
        assertNotEquals(Role.LEADER, sim.node(first).raft.role(), "check-quorum must depose the isolated leader");
        sim.healNetwork();
        sim.runFor(500);
        assertEquals(second, sim.leaderId());
        assertEquals(second, sim.node(first).raft.leaderId());
        assertTrue(sim.finishScripted().passed());
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5})
    void noLeaderWithoutAMajorityThenRecovers(long seed) {
        final Simulation sim = Simulation.scripted(config(seed, 3));
        final String leader = awaitLeader(sim);
        final List<String> followers = others(sim, leader);
        sim.isolate(followers.get(0));
        sim.isolate(followers.get(1));
        sim.runFor(2000);
        assertNull(sim.leaderId(), "a lone node must not lead");
        sim.healNetwork();
        sim.runFor(1000);
        assertNotNull(awaitLeader(sim));
        assertTrue(sim.finishScripted().passed());
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5})
    void replicatesWritesToEveryNode(long seed) {
        final Simulation sim = Simulation.scripted(config(seed, 3));
        final String leader = awaitLeader(sim);
        final List<Op> ops = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            ops.add(sim.write(leader, "k" + (i % 5), "v" + i));
            sim.runFor(2);
        }
        sim.runFor(500);
        ops.forEach(op -> assertEquals(Op.Status.OK, op.status, op.toString()));
        final byte[] expected = sim.node(leader).sm.snapshot();
        assertEquals(5, sim.node(leader).sm.size());
        for (String id : others(sim, leader)) {
            assertArrayEquals(expected, sim.node(id).sm.snapshot(), id);
        }
        assertTrue(sim.finishScripted().passed());
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3, 4, 5})
    void writesDuringLeaderChangeEitherCommitOrFailCleanly(long seed) {
        final Simulation sim = Simulation.scripted(config(seed, 5));
        final String first = awaitLeader(sim);
        final List<Op> ops = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            ops.add(sim.write(first, "k" + (i % 3), "a" + i));
        }
        sim.isolate(first); // most of those writes never leave the old leader
        sim.runFor(1500);
        final String second = awaitLeader(sim);
        for (int i = 0; i < 50; i++) {
            ops.add(sim.write(second, "k" + (i % 3), "b" + i));
        }
        sim.healNetwork();
        sim.runFor(1500);
        // The old leader's uncommitted writes are replaced by the new leader's log and reported FAIL;
        // none may be both acknowledged and lost (checked by linearizability and state machine safety).
        assertTrue(ops.stream().skip(50).allMatch(op -> op.status == Op.Status.OK));
        assertTrue(ops.stream().limit(50).anyMatch(op -> op.status == Op.Status.FAIL));
        final SimResult result = sim.finishScripted();
        assertTrue(result.passed(), result::report);
    }

    // endregion

    // region Cache

    /**
     * A client's write commits, but the client never hears back and retries, with the same
     * session and sequence number, at the next leader. The retry must return the original
     * result rather than writing again (Raft thesis §6.3).
     */
    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3})
    void aRetryAfterFailoverReturnsTheOriginalResultInsteadOfWritingAgain(long seed) {
        final Simulation sim = Simulation.scripted(config(seed, 3));
        final String first = awaitLeader(sim);
        final Op reg = sim.registerSession(first);
        sim.runFor(200);
        assertEquals(Op.Status.OK, reg.status);
        final long session = reg.writtenVersion;

        final Op original = sim.write(first, "k", "v", session, 1);
        sim.runFor(200); // committed and applied everywhere
        assertEquals(Op.Status.OK, original.status);
        final long version = original.writtenVersion;

        sim.isolate(first);
        sim.runFor(1500);
        final String second = awaitLeader(sim);
        assertNotEquals(first, second);
        sim.write(second, "other", "x"); // the log moves on
        final Op retry = sim.write(second, "k", "v", session, 1);
        sim.runFor(200);
        assertEquals(Op.Status.OK, retry.status);
        assertEquals(version, retry.writtenVersion, "the retry reports the original write");
        assertEquals(version, sim.node(second).sm.get("k").orElseThrow().version(), "and did not write again");

        sim.healNetwork();
        sim.runFor(1000);
        final SimResult result = sim.finishScripted();
        assertTrue(result.passed(), result::report);
    }

    /**
     * The classic stale read: a leader freezes (a long GC pause), the others elect a new leader
     * and commit a write, and the old leader wakes up still believing it leads. A read handed to
     * it before it hears from the network must not return the old value: ReadIndex makes it
     * confirm leadership with a majority first, and instead it learns the new term.
     */
    @ParameterizedTest
    @ValueSource(longs = {1, 2, 3})
    void aLeaderWakingFromAPauseDoesNotServeAStaleRead(long seed) {
        final StaleRead r = staleLeaderRead(seed, EnumSet.noneOf(TestMutation.class));
        assertNotEquals(Op.Status.OK, r.read().status, "the old leader must not confirm the read");
        assertTrue(r.result().passed(), r.result()::report);
    }

    @Test
    void aLeaderAnsweringReadsWithoutConfirmationIsCaught() {
        final StaleRead r = staleLeaderRead(1, EnumSet.of(TestMutation.STALE_READS));
        assertEquals(Op.Status.OK, r.read().status);
        assertEquals("v1", r.read().readValue, "the stale value");
        assertTrue(r.result().hasCategory("LINEARIZABILITY"), r.result()::report);
    }

    private record StaleRead(Op read, SimResult result) {
    }

    private static StaleRead staleLeaderRead(long seed, Set<TestMutation> mutations) {
        final Simulation sim = Simulation.scripted(config(seed, 3).withMutations(mutations));
        final String old = awaitLeader(sim);
        sim.write(old, "k", "v1");
        sim.runFor(300);
        sim.pause(old);
        sim.runFor(1500);
        final String current = awaitLeader(sim);
        assertNotEquals(old, current);
        final Op write = sim.write(current, "k", "v2");
        sim.runFor(300);
        assertEquals(Op.Status.OK, write.status);
        assertEquals(Role.LEADER, sim.node(old).raft.role(), "the old leader still believes it leads");
        final Op read = sim.resumeWithRead(old, "k");
        sim.runFor(1000);
        return new StaleRead(read, sim.finishScripted());
    }

    /**
     * The leader's wall clock jumps a day ahead. Leaders stamp with elapsed monotonic time, so
     * an entry with a minute to live is still there; stamping with the wall clock instead would
     * expire it at once (the step limit only slows the damage to a minute per entry).
     */
    @Test
    void aLeaderWallClockJumpDoesNotExpireEntriesEarly() {
        final ClockJump r = clockJump(EnumSet.noneOf(CacheMutation.class));
        assertTrue(r.stillThere());
        assertTrue(r.result().passed(), r.result()::report);
    }

    @Test
    void stampingWithTheWallClockIsCaught() {
        final ClockJump r = clockJump(EnumSet.of(CacheMutation.WALL_CLOCK_STAMPS));
        assertFalse(r.stillThere());
        assertTrue(r.result().violations().get(0).contains("expired only"), r.result()::report);
    }

    private record ClockJump(boolean stillThere, SimResult result) {
    }

    private static ClockJump clockJump(Set<CacheMutation> mutations) {
        final Simulation sim = Simulation.scripted(config(1, 3).withCacheMutations(mutations));
        final String leader = awaitLeader(sim);
        sim.writeWithTtl(leader, "k", "v", 60_000);
        sim.runFor(300);
        sim.jumpWallClock(leader, 86_400_000);
        sim.write(leader, "other", "x");
        sim.runFor(300);
        final boolean stillThere = sim.node(leader).sm.get("k").isPresent();
        return new ClockJump(stillThere, sim.finishScripted());
    }

    // endregion

    // region Raft paper Figure 8

    /**
     * Figure 8 of the Raft paper, three nodes. L holds an uncommitted entry X from its first
     * term. G later leads a term, appends its own entry at X's index, and is cut off. L leads
     * again and replicates X to F, so a majority holds X, but L's new-term no-op has not
     * replicated yet. If L commits X by counting replicas (the bug), it applies X; then G,
     * whose last entry has the higher term, wins with F's vote and overwrites X everywhere.
     * Two different entries are then applied at one index.
     */
    @Test
    void figure8CommittingAnEarlierTermEntryByCountingIsCaught() {
        final SimResult buggy = figure8(EnumSet.of(TestMutation.COMMIT_PRIOR_TERM_ENTRIES));
        assertFalse(buggy.passed(), "the simulator must catch the Figure 8 bug:\n" + buggy.report());
        // Caught when G leads without the committed X (Leader Completeness), before it even
        // overwrites X (State Machine Safety).
        final String first = buggy.violations().get(0);
        assertTrue(first.contains("Leader Completeness") || first.contains("State Machine Safety"), buggy::report);
    }

    @Test
    void figure8IsSafeWithTheCurrentTermCommitRule() {
        final SimResult correct = figure8(EnumSet.noneOf(TestMutation.class));
        assertTrue(correct.passed(), correct::report);
    }

    private static SimResult figure8(Set<TestMutation> mutations) {
        // One entry per append, so X can reach F without L's no-op riding along.
        final SimConfig cfg = config(7, 3)
                .withRaft(new RaftConfig(10, 2, 1, 16, true, true, EnumSet.noneOf(TestMutation.class)))
                .withMutations(mutations);
        final Simulation sim = Simulation.scripted(cfg);
        final String l = awaitLeader(sim);
        final List<String> rest = others(sim, l);
        final String f = rest.get(0);
        final String g = rest.get(1);
        sim.write(l, "k", "base");
        sim.runFor(300);

        // 1. L appends X while cut off: X exists only on L.
        sim.isolate(l);
        final Op x = sim.write(l, "k", "X");
        final long xIndex = sim.node(l).raft.lastIndex();

        // 2. G wins a term with F's vote (F is kept from campaigning), but its no-op at X's
        //    index never reaches F. Then G is cut off.
        sim.dropWhere(m -> m instanceof Message.RequestVote && m.from().equals(f));
        sim.dropWhere(m -> m instanceof Message.AppendEntries ae && ae.from().equals(g) && !ae.entries().isEmpty());
        for (int i = 0; i < 100 && !g.equals(sim.leaderId()); i++) {
            sim.runFor(20);
        }
        assertEquals(g, sim.leaderId(), "G should have won with F's vote");
        assertEquals(xIndex, sim.node(g).raft.lastIndex(), "G's no-op sits at X's index");
        sim.isolate(g);
        sim.clearDropRules();

        // 3. L comes back and wins a later term with F's vote. X reaches F; L's no-op does not.
        sim.reconnect(l);
        final long gTerm = sim.node(g).raft.term();
        // L's first probe (carrying its no-op) must get through so F rejects it and L backs up to
        // send X; once F holds X, the no-op is held back.
        sim.dropWhere(m -> m instanceof Message.AppendEntries ae && ae.from().equals(l)
                && sim.node(f).raft.lastIndex() >= xIndex
                && ae.entries().stream().anyMatch(e -> e.payload() instanceof Entry.Noop && e.term() > gTerm));
        for (int i = 0; i < 200 && !(l.equals(sim.leaderId()) && sim.node(f).raft.lastIndex() >= xIndex); i++) {
            sim.runFor(10);
        }
        assertEquals(l, sim.leaderId(), "L should lead again");
        sim.runFor(30); // F's acknowledgement of X reaches L (its no-op is still held back)
        assertEquals(xIndex, sim.node(f).raft.lastIndex(), "F holds X but not L's no-op");

        // 4. L is cut off; G returns and, with the higher last term, wins F's vote and
        //    replicates its own entry over X.
        sim.isolate(l);
        sim.clearDropRules();
        sim.reconnect(g);
        sim.runFor(3000);
        sim.healNetwork();
        sim.runFor(1000);
        assertNotEquals(Op.Status.PENDING, x.status);
        return sim.finishScripted();
    }

    // endregion
}
