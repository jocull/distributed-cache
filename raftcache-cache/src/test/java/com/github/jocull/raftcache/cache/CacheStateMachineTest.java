package com.github.jocull.raftcache.cache;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CacheStateMachineTest {
    /** Applies commands at consecutive indexes, stamped with a settable leader clock. */
    private static final class Replica {
        final CacheStateMachine sm;
        long index;
        long stamp = 1_000;

        Replica(CacheLimits limits) {
            this(limits, EnumSet.noneOf(CacheMutation.class));
        }

        Replica(CacheLimits limits, Set<CacheMutation> mutations) {
            sm = new CacheStateMachine(limits, mutations);
        }

        Applied apply(CacheCommand cmd) {
            return sm.apply(++index, CacheCodec.encode(stamp, cmd));
        }

        CacheResult run(CacheCommand cmd) {
            return apply(cmd).result();
        }

        long register() {
            return ((CacheResult.SessionRegistered) run(new CacheCommand.RegisterSession())).sessionId();
        }

        String value(String key) {
            return sm.get(key).map(v -> new String(v.value(), StandardCharsets.UTF_8)).orElse(null);
        }
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static CacheCommand.Put put(String key, String value) {
        return new CacheCommand.Put(0, 0, key, b(value));
    }

    private static CacheCommand.Put put(String key, String value, long ttlMs, long ifVersion) {
        return new CacheCommand.Put(0, 0, key, b(value), new TreeMap<>(), ttlMs, ifVersion);
    }

    private static Replica replica() {
        return new Replica(CacheLimits.DEFAULTS);
    }

    // region Basic operations

    @Test
    void putStoresValueAndMetadataAtTheLogIndexVersion() {
        final Replica r = replica();
        final TreeMap<String, String> meta = new TreeMap<>();
        meta.put("content-type", "text/plain");
        assertEquals(new CacheResult.Written(1), r.run(new CacheCommand.Put(0, 0, "k", b("v1"), meta, 0, -1)));
        r.index = 9; // Raft no-ops and config entries leave gaps in command indexes
        assertEquals(new CacheResult.Written(10), r.run(put("k", "v2")));
        final CacheValue v = r.sm.get("k").orElseThrow();
        assertArrayEquals(b("v2"), v.value());
        assertEquals(10, v.version());
        assertTrue(v.metadata().isEmpty(), "a put replaces metadata too");
        assertTrue(r.sm.get("missing").isEmpty());
    }

    @Test
    void valuesAreCopiedInAndOut() {
        final Replica r = replica();
        final byte[] value = b("abc");
        final CacheCommand.Put p = new CacheCommand.Put(0, 0, "k", value);
        value[0] = 'X';
        r.run(p);
        final byte[] read = r.sm.get("k").orElseThrow().value();
        read[0] = 'Y';
        assertEquals("abc", r.value("k"));
    }

    @Test
    void compareAndSetAppliesOnlyAtTheExpectedVersion() {
        final Replica r = replica();
        assertEquals(new CacheResult.Written(1), r.run(put("k", "a", 0, CacheCommand.ABSENT)), "create if absent");
        assertEquals(new CacheResult.ConditionFailed(1), r.run(put("k", "b", 0, CacheCommand.ABSENT)));
        assertEquals(new CacheResult.ConditionFailed(1), r.run(put("k", "b", 0, 7)));
        assertEquals("a", r.value("k"));
        assertEquals(new CacheResult.Written(4), r.run(put("k", "b", 0, 1)));
        assertEquals("b", r.value("k"));
    }

    @Test
    void deleteReportsWhetherTheKeyExistedAndHonorsItsCondition() {
        final Replica r = replica();
        r.run(put("k", "a"));
        assertEquals(new CacheResult.ConditionFailed(1), r.run(new CacheCommand.Delete(0, 0, "k", 5)));
        assertEquals(new CacheResult.Deleted(true), r.run(new CacheCommand.Delete(0, 0, "k", 1)));
        assertEquals(new CacheResult.Deleted(false), r.run(new CacheCommand.Delete(0, 0, "k", -1)));
        assertEquals(new CacheResult.ConditionFailed(0), r.run(new CacheCommand.Delete(0, 0, "k", 1)));
        assertEquals(0, r.sm.size());
        assertEquals(0, r.sm.usedBytes());
    }

    @Test
    void indexesMustIncrease() {
        final Replica r = replica();
        r.run(put("k", "a"));
        assertThrows(IllegalStateException.class, () -> r.sm.apply(1, CacheCodec.encode(0, put("k", "b"))));
    }

    @Test
    void undecodableCommandsAreRejectedAlikeEverywhere() {
        final Replica r = replica();
        final Applied a = r.sm.apply(1, new byte[]{9, 9, 9});
        assertInstanceOf(CacheResult.Invalid.class, a.result());
        assertEquals(1, r.sm.appliedIndex(), "the index is still consumed");
        assertEquals(0, r.sm.size());
    }

    // endregion

    // region Replicated clock and TTL

    @Test
    void entriesExpireWhenTheReplicatedClockPassesTheirDeadline() {
        final Replica r = replica();
        r.stamp = 1_000;
        r.run(put("k", "v", 100, -1));
        assertEquals(1_100, r.sm.get("k").orElseThrow().expiresAtMs());
        r.stamp = 1_099;
        assertTrue(r.apply(new CacheCommand.Tick()).removals().isEmpty());
        assertEquals("v", r.value("k"));
        r.stamp = 1_100;
        final Applied tick = r.apply(new CacheCommand.Tick());
        assertEquals(List.of(new Applied.Removal("k", 1, Applied.Reason.EXPIRED)), tick.removals());
        assertTrue(r.sm.get("k").isEmpty());
        assertEquals(0, r.sm.usedBytes());
    }

    @Test
    void theClockNeverMovesBackwardsWhenALeaderIsBehind() {
        final Replica r = replica();
        r.stamp = 5_000;
        r.run(new CacheCommand.Tick());
        r.stamp = 2_000; // a new leader whose clock is behind
        r.run(put("k", "v", 100, -1));
        assertEquals(5_000, r.sm.clockMs());
        assertEquals(5_100, r.sm.get("k").orElseThrow().expiresAtMs(), "TTL counts from the replicated clock");
        r.stamp = 5_099;
        r.run(new CacheCommand.Tick());
        assertEquals("v", r.value("k"));
    }

    @Test
    void overwritingReplacesTheDeadline() {
        final Replica r = replica();
        r.run(put("k", "short", 10, -1));
        r.run(put("k", "forever"));
        r.stamp += 1_000_000;
        assertTrue(r.apply(new CacheCommand.Tick()).removals().isEmpty());
        assertEquals("forever", r.value("k"));
    }

    @Test
    void hugeTtlsSaturateInsteadOfOverflowing() {
        final Replica r = replica();
        r.run(put("k", "v", Long.MAX_VALUE, -1));
        assertEquals(Long.MAX_VALUE, r.sm.get("k").orElseThrow().expiresAtMs());
        r.stamp = Long.MAX_VALUE - 1;
        r.run(new CacheCommand.Tick());
        assertEquals("v", r.value("k"));
    }

    @Test
    void writesExpireOtherKeysBeforeApplying() {
        final Replica r = replica();
        r.run(put("a", "v", 50, -1));
        r.stamp += 60;
        final Applied w = r.apply(put("b", "v"));
        assertEquals(List.of(new Applied.Removal("a", 1, Applied.Reason.EXPIRED)), w.removals());
        // A compare-and-set against an expired value sees it as absent.
        r.run(put("c", "v", 10, -1));
        r.stamp += 10;
        assertEquals(new CacheResult.Written(4), r.run(put("c", "new", 0, CacheCommand.ABSENT)));
    }

    // endregion

    // region Memory limit

    @Test
    void evictsLeastRecentlyWrittenEntriesToStayWithinBudget() {
        final long each = CacheStateMachine.entrySize("k1", 2, new TreeMap<>());
        final Replica r = new Replica(CacheLimits.DEFAULTS.withMaxBytes(3 * each));
        r.run(put("k1", "v1"));
        r.run(put("k2", "v2"));
        r.run(put("k3", "v3"));
        r.run(put("k1", "v4")); // rewriting k1 makes k2 the least recently written
        final Applied a = r.apply(put("k5", "v5"));
        assertEquals(List.of(new Applied.Removal("k2", 2, Applied.Reason.EVICTED)), a.removals());
        assertEquals(List.of("k1", "k3", "k5"), List.copyOf(r.sm.versions().keySet()));
        assertEquals(3 * each, r.sm.usedBytes());
    }

    @Test
    void aBigWriteEvictsAsManyEntriesAsItNeeds() {
        final long small = CacheStateMachine.entrySize("k1", 1, new TreeMap<>());
        final Replica r = new Replica(CacheLimits.DEFAULTS.withMaxBytes(4 * small));
        for (int i = 1; i <= 4; i++) {
            r.run(put("k" + i, "x"));
        }
        final Applied a = r.apply(put("k9", "x".repeat((int) (2 * small))));
        assertEquals(3, a.removals().size());
        assertEquals(List.of("k4", "k9"), List.copyOf(r.sm.versions().keySet()));
        assertTrue(r.sm.usedBytes() <= 4 * small);
    }

    @Test
    void aValueLargerThanTheBudgetIsRejectedWithoutEvictingAnything() {
        final Replica r = new Replica(CacheLimits.DEFAULTS.withMaxBytes(200));
        r.run(put("k", "v"));
        assertInstanceOf(CacheResult.TooLarge.class, r.run(put("big", "x".repeat(500))));
        assertEquals("v", r.value("k"));
    }

    @Test
    void metadataCountsTowardTheBudget() {
        final TreeMap<String, String> meta = new TreeMap<>();
        meta.put("content-type", "application/json");
        assertEquals(CacheStateMachine.ENTRY_OVERHEAD_BYTES + 1 + 2 + 12 + 16, CacheStateMachine.entrySize("k", 2, meta));
    }

    // endregion

    @Test
    void limitsChangeOnlyThroughTheLogAndShrinkingTheBudgetEvictsAtOnce() {
        final Replica r = replica();
        for (int i = 1; i <= 4; i++) {
            r.run(put("k" + i, "v"));
        }
        assertEquals(CacheLimits.DEFAULTS, r.sm.limits());
        final long each = CacheStateMachine.entrySize("k1", 1, new TreeMap<>());
        final Applied set = r.apply(new CacheCommand.SetLimits(CacheLimits.DEFAULTS.withMaxBytes(2 * each)));
        assertEquals(new CacheResult.LimitsSet(), set.result());
        assertEquals(List.of(new Applied.Removal("k1", 1, Applied.Reason.EVICTED),
                new Applied.Removal("k2", 2, Applied.Reason.EVICTED)), set.removals());
        assertEquals(2 * each, r.sm.limits().maxBytes());
    }

    @Test
    void aFrozenStateIsUnmovedByLaterWrites() {
        final Replica r = replica();
        final long session = r.register();
        for (int i = 0; i < 200; i++) {
            r.run(put("k" + i, "v" + i));
        }
        r.run(new CacheCommand.Put(session, 1, "s", b("x")));
        final byte[] expected = r.sm.snapshot();
        final CacheStateMachine.Frozen frozen = r.sm.freeze();
        assertEquals(r.index, frozen.appliedIndex());
        // Overwrite, delete (TreeMap deletion moves entries between nodes), add, advance the session.
        for (int i = 0; i < 200; i += 2) {
            r.run(put("k" + i, "changed"));
            r.run(new CacheCommand.Delete(0, 0, "k" + (i + 1), CacheCommand.ANY_VERSION));
        }
        r.run(put("new", "n"));
        r.run(new CacheCommand.Put(session, 2, "s", b("y")));
        r.run(new CacheCommand.SetLimits(new CacheLimits(10_000_000, 5_000, 9, 999)));
        assertArrayEquals(expected, frozen.write(), "the frozen state serializes as it was");
        assertFalse(java.util.Arrays.equals(expected, r.sm.snapshot()));
        final CacheStateMachine restored = new CacheStateMachine();
        restored.restore(frozen.write());
        assertEquals("v0", new String(restored.get("k0").orElseThrow().value(), StandardCharsets.UTF_8));
    }

    @Test
    void limitsTravelInSnapshots() {
        final Replica r = replica();
        final CacheLimits custom = new CacheLimits(10_000, 1_234, 7, 999);
        r.run(new CacheCommand.SetLimits(custom));
        final CacheStateMachine restored = new CacheStateMachine();
        restored.restore(r.sm.snapshot());
        assertEquals(custom, restored.limits());

        final Replica omit = new Replica(CacheLimits.DEFAULTS, EnumSet.of(CacheMutation.SNAPSHOT_OMITS_LIMITS));
        omit.run(new CacheCommand.SetLimits(custom));
        final CacheStateMachine forgetful = new CacheStateMachine();
        forgetful.restore(omit.sm.snapshot());
        assertEquals(CacheLimits.DEFAULTS, forgetful.limits(), "the mutation drops them");
    }

    // endregion

    // region Clock safety

    @Test
    void oneCommandCannotMoveTheClockFurtherThanTheStepLimit() {
        final Replica r = new Replica(CacheLimits.DEFAULTS.withMaxClockStepMs(1_000));
        r.stamp = 10_000;
        r.run(put("short", "v", 5_000, -1));
        r.run(put("long", "v", 3_600_000, -1));
        r.stamp = 10_000 + 3_600_000 * 24; // a leader whose clock is a day fast
        final Applied a = r.apply(new CacheCommand.Tick());
        assertEquals(11_000, r.sm.clockMs());
        assertTrue(a.removals().isEmpty(), "nothing expires early");
        assertEquals("v", r.value("short"));
        r.stamp = 15_000; // back to a sane leader: time continues from where it was
        r.run(new CacheCommand.Tick());
        assertEquals(12_000, r.sm.clockMs());
    }

    @Test
    void theFirstStampSetsTheStartingPoint() {
        final Replica r = new Replica(CacheLimits.DEFAULTS.withMaxClockStepMs(1_000));
        r.stamp = 1_700_000_000_000L;
        r.run(new CacheCommand.Tick());
        assertEquals(1_700_000_000_000L, r.sm.clockMs());
    }

    @Test
    void leaderClockIgnoresWallClockJumps() {
        final LeaderClock clock = new LeaderClock();
        final long wall = 1_700_000_000_000L;
        assertEquals(wall, clock.stamp(1, 0, wall, 0), "a fresh cluster starts at wall time");
        assertEquals(wall + 500, clock.stamp(1, 500, wall + 3_600_000, wall), "a wall jump is ignored");
        assertEquals(wall + 900, clock.stamp(1, 900, wall - 86_400_000, wall + 500), "so is a jump back");
        // A new term re-anchors at the replicated clock, wherever its own clocks are.
        assertEquals(wall + 900, clock.stamp(2, 5, 0, wall + 900));
        assertEquals(wall + 1_000, clock.stamp(2, 105, 0, wall + 900));
        // Never behind entries an earlier leader stamped later.
        assertEquals(wall + 5_000, clock.stamp(2, 110, 0, wall + 5_000));
        assertEquals(wall + 5_010, clock.stamp(2, 120, 0, wall + 5_000));

        final LeaderClock buggy = new LeaderClock(EnumSet.of(CacheMutation.WALL_CLOCK_STAMPS));
        assertEquals(wall + 3_600_000, buggy.stamp(1, 0, wall + 3_600_000, wall));
    }

    @Test
    void leaderClockTicksOnlyWhenIdleAndCommitted() {
        final LeaderClock clock = new LeaderClock();
        assertTrue(clock.shouldTick(0, 100, true));
        clock.stamp(1, 1_000, 0, 1);
        assertFalse(clock.shouldTick(1_099, 100, true));
        assertTrue(clock.shouldTick(1_100, 100, true));
        assertFalse(clock.shouldTick(1_100, 100, false), "not behind a backlog");
        assertFalse(clock.shouldTick(5_000, 0, true), "0 disables ticks");
    }

    // endregion

    // region Sessions

    @Test
    void aRetriedRequestReturnsTheFirstResponseAndAppliesOnce() {
        final Replica r = replica();
        final long s = r.register();
        assertEquals(1, s, "a session id is its registration index");
        final CacheCommand.Put p = new CacheCommand.Put(s, 1, "k", b("a"));
        assertEquals(new CacheResult.Written(2), r.run(p));
        r.run(put("k", "someone else"));
        final Applied retry = r.apply(p);
        assertTrue(retry.replayed());
        assertEquals(new CacheResult.Written(2), retry.result());
        assertEquals("someone else", r.value("k"), "the retry did not apply again");
        assertEquals(new CacheResult.Written(5), r.run(new CacheCommand.Put(s, 2, "k", b("b"))));
        assertEquals(new CacheResult.StaleRequest(2), r.run(p), "older than the latest request");
        assertEquals("b", r.value("k"));
    }

    @Test
    void aRetriedCompareAndSetReportsItsOriginalOutcome() {
        final Replica r = replica();
        final long s = r.register();
        final CacheCommand.Put cas = new CacheCommand.Put(s, 1, "k", b("a"), new TreeMap<>(), 0, CacheCommand.ABSENT);
        assertEquals(new CacheResult.Written(2), r.run(cas));
        // Re-executing would now fail the condition; the session remembers it succeeded.
        assertEquals(new CacheResult.Written(2), r.run(cas));
    }

    @Test
    void unknownSessionsAreRejected() {
        final Replica r = replica();
        assertEquals(new CacheResult.SessionExpired(), r.run(new CacheCommand.Put(42, 1, "k", b("v"))));
        assertEquals(0, r.sm.size());
    }

    @Test
    void idleSessionsExpireInReplicatedTime() {
        final Replica r = new Replica(CacheLimits.DEFAULTS.withSessions(1_000, 100));
        final long idle = r.register();
        final long busy = r.register();
        for (int i = 1; i <= 3; i++) {
            r.stamp += 400;
            r.run(new CacheCommand.Put(busy, i, "k", b("v" + i)));
        }
        assertFalse(r.sm.hasSession(idle));
        assertTrue(r.sm.hasSession(busy));
        assertEquals(new CacheResult.SessionExpired(), r.run(new CacheCommand.Put(idle, 1, "k", b("late"))));
        r.stamp += 999;
        r.run(new CacheCommand.Tick());
        assertTrue(r.sm.hasSession(busy), "ticks are not session activity, but 999ms is within the timeout");
        r.stamp += 1;
        r.run(new CacheCommand.Tick());
        assertFalse(r.sm.hasSession(busy));
    }

    @Test
    void theLeastRecentlyActiveSessionGoesWhenThereAreTooMany() {
        final Replica r = new Replica(CacheLimits.DEFAULTS.withSessions(60_000, 2));
        final long a = r.register();
        r.stamp++;
        final long b = r.register();
        r.stamp++;
        r.run(new CacheCommand.Put(a, 1, "k", b("v"))); // a is now more recent than b
        r.stamp++;
        final long c = r.register();
        assertTrue(r.sm.hasSession(a));
        assertFalse(r.sm.hasSession(b));
        assertTrue(r.sm.hasSession(c));
        assertEquals(2, r.sm.sessionCount());
    }

    @Test
    void sessionRequestsNeedASequenceNumber() {
        assertThrows(IllegalArgumentException.class, () -> new CacheCommand.Put(5, 0, "k", b("v")));
        assertThrows(IllegalArgumentException.class, () -> new CacheCommand.Delete(5, 0, "k", -1));
        assertThrows(IllegalArgumentException.class, () -> new CacheCommand.Put(0, 0, "", b("v")));
        assertThrows(IllegalArgumentException.class, () -> new CacheCommand.Put(0, 0, "x".repeat(1025), b("v")));
    }

    // endregion

    // region Test mutations behave as the bugs they stand for

    @Test
    void mutationsChangeBehavior() {
        final Replica skip = new Replica(CacheLimits.DEFAULTS, EnumSet.of(CacheMutation.SKIP_SESSION_DEDUP));
        final long s = skip.register();
        final CacheCommand.Put p = new CacheCommand.Put(s, 1, "k", b("a"));
        skip.run(p);
        assertEquals(new CacheResult.Written(3), skip.run(p), "re-executed");

        final Replica ignore = new Replica(CacheLimits.DEFAULTS, EnumSet.of(CacheMutation.IGNORE_VERSION_CHECK));
        ignore.run(put("k", "a"));
        assertEquals(new CacheResult.Written(2), ignore.run(put("k", "b", 0, 99)));

        final Replica omit = new Replica(CacheLimits.DEFAULTS, EnumSet.of(CacheMutation.SNAPSHOT_OMITS_SESSIONS));
        omit.register();
        final CacheStateMachine restored = new CacheStateMachine();
        restored.restore(omit.sm.snapshot());
        assertEquals(0, restored.sessionCount());
    }

    // endregion
}
