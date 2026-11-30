package com.github.jocull.raftcache.cache;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Seeded randomized tests: random logs (puts, compare-and-sets, deletes, TTLs, ticks, sessions
 * with retries, a clock that sometimes runs backwards, a tight memory budget) checked against a
 * reference model and against snapshot/restore at every point.
 */
class CachePropertyTest {
    private static final int SEEDS = 300;
    private static final int COMMANDS = 400;

    private record LogEntry(long index, byte[] data) {
    }

    /** A random log. Indexes have gaps (Raft no-ops and configuration entries). */
    private static List<LogEntry> randomLog(long seed, boolean withSessions) {
        final Random rnd = new Random(seed);
        final List<LogEntry> log = new ArrayList<>();
        final List<Long> sessions = new ArrayList<>();
        final TreeMap<Long, Long> nextSeq = new TreeMap<>();
        final List<CacheCommand> sent = new ArrayList<>();
        long index = 0;
        long stamp = 1_000;
        for (int i = 0; i < COMMANDS; i++) {
            index += 1 + (rnd.nextInt(5) == 0 ? rnd.nextInt(3) : 0);
            stamp += rnd.nextInt(10) == 0 ? -rnd.nextInt(500) : rnd.nextInt(60);
            final String key = "k" + rnd.nextInt(6);
            final int roll = rnd.nextInt(100);
            CacheCommand cmd;
            if (withSessions && (sessions.isEmpty() || roll < 3)) {
                cmd = new CacheCommand.RegisterSession();
                sessions.add(index);
                nextSeq.put(index, 1L);
            } else if (roll < 8) {
                cmd = new CacheCommand.Tick();
            } else if (roll < 10) {
                final long[] budgets = {Long.MAX_VALUE, 300, 600, 1_500};
                cmd = new CacheCommand.SetLimits(CacheLimits.DEFAULTS.withMaxBytes(budgets[rnd.nextInt(budgets.length)])
                        .withSessions(new long[]{200, 2_000, 60_000}[rnd.nextInt(3)], new int[]{2, 5, 1_000}[rnd.nextInt(3)]));
            } else if (withSessions && roll < 20 && !sent.isEmpty()) {
                cmd = sent.get(rnd.nextInt(sent.size())); // a retry, possibly stale
            } else {
                long session = 0;
                long seq = 0;
                if (withSessions && rnd.nextBoolean()) {
                    session = sessions.get(rnd.nextInt(sessions.size()));
                    seq = nextSeq.merge(session, 1L, Long::sum) - 1;
                }
                final long ifVersion = rnd.nextInt(4) == 0 ? rnd.nextInt((int) index + 1) - 1 : CacheCommand.ANY_VERSION;
                if (roll < 75) {
                    final TreeMap<String, String> meta = new TreeMap<>();
                    if (rnd.nextInt(4) == 0) {
                        meta.put("type", "t" + rnd.nextInt(3));
                    }
                    final long ttl = rnd.nextInt(3) == 0 ? 1 + rnd.nextInt(300) : 0;
                    final byte[] value = ("v" + i + "-".repeat(rnd.nextInt(40))).getBytes(StandardCharsets.UTF_8);
                    cmd = new CacheCommand.Put(session, seq, key, value, meta, ttl, ifVersion);
                } else {
                    cmd = new CacheCommand.Delete(session, seq, key, ifVersion);
                }
                if (session != 0) {
                    sent.add(cmd);
                }
            }
            log.add(new LogEntry(index, CacheCodec.encode(stamp, cmd)));
        }
        return log;
    }

    private static CacheLimits randomConfig(long seed) {
        final Random rnd = new Random(~seed);
        final long[] budgets = {Long.MAX_VALUE, 300, 600, 1_500};
        return CacheLimits.DEFAULTS
                .withMaxBytes(budgets[rnd.nextInt(budgets.length)])
                .withSessions(new long[]{200, 2_000, 60_000}[rnd.nextInt(3)], new int[]{2, 5, 1_000}[rnd.nextInt(3)]);
    }

    /**
     * Snapshot at every point of the log, restore into a fresh replica, and the two must stay
     * identical (results, removals and full state) for the rest of the log. A snapshot must also
     * survive a second round trip byte for byte.
     */
    @Test
    void restoringASnapshotAnywhereGivesAnIdenticalReplica() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            final CacheLimits cfg = randomConfig(seed);
            final List<LogEntry> log = randomLog(seed, true);
            final Random rnd = new Random(seed * 31);
            final CacheStateMachine original = new CacheStateMachine(cfg, EnumSet.noneOf(CacheMutation.class));
            CacheStateMachine copy = null;
            int restoredAt = -1;
            for (int i = 0; i < log.size(); i++) {
                if (copy == null && rnd.nextInt(log.size() - i) == 0) {
                    final byte[] snap = original.snapshot();
                    copy = new CacheStateMachine(cfg, EnumSet.noneOf(CacheMutation.class));
                    copy.restore(snap);
                    assertArrayEquals(snap, copy.snapshot(), "seed " + seed + ": snapshot round trip");
                    restoredAt = i;
                }
                final LogEntry e = log.get(i);
                final Applied a = original.apply(e.index(), e.data());
                if (copy != null) {
                    final Applied b = copy.apply(e.index(), e.data());
                    if (!a.equals(b)) {
                        fail("seed " + seed + " restored at " + restoredAt + ": diverged at index " + e.index()
                                + ": " + a + " vs " + b);
                    }
                }
            }
            assertTrue(copy != null);
            assertArrayEquals(original.snapshot(), copy.snapshot(), "seed " + seed);
            assertEquals(original.usedBytes(), copy.usedBytes());
        }
    }

    @Test
    void replicasApplyingTheSameLogAreIdentical() {
        for (long seed = 1; seed <= 50; seed++) {
            final CacheLimits cfg = randomConfig(seed);
            final List<LogEntry> log = randomLog(seed, true);
            final CacheStateMachine a = new CacheStateMachine(cfg, EnumSet.noneOf(CacheMutation.class));
            final CacheStateMachine b = new CacheStateMachine(cfg, EnumSet.noneOf(CacheMutation.class));
            for (LogEntry e : log) {
                assertEquals(a.apply(e.index(), e.data()), b.apply(e.index(), e.data()));
            }
            assertArrayEquals(a.snapshot(), b.snapshot());
        }
    }

    /**
     * Without sessions the cache is a versioned map with TTL and least-recently-written eviction;
     * check every result and the full contents against a straightforward model of exactly that.
     * Also checks the memory accounting after every command.
     */
    @Test
    void matchesAReferenceModel() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            final CacheLimits cfg = randomConfig(seed);
            final CacheStateMachine sm = new CacheStateMachine(cfg, EnumSet.noneOf(CacheMutation.class));
            final TreeMap<String, Model> model = new TreeMap<>();
            long maxBytes = cfg.maxBytes();
            long clock = 0;
            for (LogEntry e : randomLog(seed, false)) {
                final CacheCodec.Envelope env;
                try {
                    env = CacheCodec.decode(e.data());
                } catch (CacheCodec.MalformedException ex) {
                    throw new AssertionError(ex);
                }
                clock = Math.max(clock, env.stampMs());
                final long now = clock;
                final List<Applied.Removal> expected = new ArrayList<>();
                model.entrySet().stream()
                        .filter(m -> m.getValue().expiresAt() > 0 && m.getValue().expiresAt() <= now)
                        .sorted((x, y) -> x.getValue().expiresAt() != y.getValue().expiresAt()
                                ? Long.compare(x.getValue().expiresAt(), y.getValue().expiresAt())
                                : x.getKey().compareTo(y.getKey()))
                        .forEach(m -> expected.add(new Applied.Removal(m.getKey(), m.getValue().version(), Applied.Reason.EXPIRED)));
                expected.forEach(r -> model.remove(r.key()));

                final CacheResult expectedResult;
                final CacheCommand cmd = env.command();
                if (cmd instanceof CacheCommand.Put p) {
                    final Model cur = model.get(p.key());
                    final long curVersion = cur == null ? 0 : cur.version();
                    final long size = CacheStateMachine.entrySize(p.key(), p.valueLength(), p.metadata());
                    if (p.ifVersion() != -1 && p.ifVersion() != curVersion) {
                        expectedResult = new CacheResult.ConditionFailed(curVersion);
                    } else if (size > maxBytes) {
                        expectedResult = new CacheResult.TooLarge(size, maxBytes);
                    } else {
                        model.put(p.key(), new Model(new String(p.value(), StandardCharsets.UTF_8), e.index(),
                                p.ttlMs() == 0 ? 0 : now + p.ttlMs(), size));
                        evictOldest(model, maxBytes, expected);
                        expectedResult = new CacheResult.Written(e.index());
                    }
                } else if (cmd instanceof CacheCommand.Delete d) {
                    final Model cur = model.get(d.key());
                    final long curVersion = cur == null ? 0 : cur.version();
                    if (d.ifVersion() != -1 && d.ifVersion() != curVersion) {
                        expectedResult = new CacheResult.ConditionFailed(curVersion);
                    } else {
                        expectedResult = new CacheResult.Deleted(model.remove(d.key()) != null);
                    }
                } else if (cmd instanceof CacheCommand.SetLimits sl) {
                    maxBytes = sl.limits().maxBytes();
                    evictOldest(model, maxBytes, expected);
                    expectedResult = new CacheResult.LimitsSet();
                } else {
                    expectedResult = new CacheResult.Ticked();
                }

                final Applied actual = sm.apply(e.index(), e.data());
                assertEquals(new Applied(expectedResult, false, expected), actual, "seed " + seed + " index " + e.index());
                assertEquals(model.values().stream().mapToLong(Model::size).sum(), sm.usedBytes());
                assertTrue(sm.usedBytes() <= maxBytes);
                final TreeMap<String, Long> versions = new TreeMap<>();
                model.forEach((k, m) -> versions.put(k, m.version()));
                assertEquals(versions, sm.versions());
                for (var m : model.entrySet()) {
                    final CacheValue v = sm.get(m.getKey()).orElseThrow();
                    assertEquals(m.getValue().value(), new String(v.value(), StandardCharsets.UTF_8));
                    assertEquals(m.getValue().expiresAt(), v.expiresAtMs());
                }
            }
        }
    }

    private record Model(String value, long version, long expiresAt, long size) {
    }

    private static void evictOldest(TreeMap<String, Model> model, long maxBytes, List<Applied.Removal> removals) {
        while (model.values().stream().mapToLong(Model::size).sum() > maxBytes) {
            final Map.Entry<String, Model> oldest = model.entrySet().stream()
                    .min((x, y) -> Long.compare(x.getValue().version(), y.getValue().version())).orElseThrow();
            removals.add(new Applied.Removal(oldest.getKey(), oldest.getValue().version(), Applied.Reason.EVICTED));
            model.remove(oldest.getKey());
        }
    }

    /** Sessions make every retried request apply at most once, whatever the interleaving. */
    @Test
    void sessionRequestsApplyAtMostOnce() {
        for (long seed = 1; seed <= SEEDS; seed++) {
            final CacheLimits cfg = randomConfig(seed);
            final CacheStateMachine sm = new CacheStateMachine(cfg, EnumSet.noneOf(CacheMutation.class));
            final TreeMap<String, Applied> firstResult = new TreeMap<>(); // "session/seq" -> first execution
            for (LogEntry e : randomLog(seed, true)) {
                final Applied a = sm.apply(e.index(), e.data());
                final CacheCommand cmd;
                try {
                    cmd = CacheCodec.decode(e.data()).command();
                } catch (CacheCodec.MalformedException ex) {
                    throw new AssertionError(ex);
                }
                if (cmd.sessionId() == 0) {
                    continue;
                }
                final String id = cmd.sessionId() + "/" + cmd.sequence();
                final boolean executed = !a.replayed() && !(a.result() instanceof CacheResult.SessionExpired)
                        && !(a.result() instanceof CacheResult.StaleRequest);
                if (executed) {
                    assertTrue(firstResult.putIfAbsent(id, a) == null, "seed " + seed + ": " + id + " executed twice");
                } else if (a.replayed()) {
                    assertEquals(firstResult.get(id).result(), a.result(), "seed " + seed + ": replay differs");
                }
            }
        }
    }

    @Test
    void sessionDedupMutationIsDetectedByTheAtMostOnceProperty() {
        final CacheStateMachine sm = new CacheStateMachine(EnumSet.of(CacheMutation.SKIP_SESSION_DEDUP));
        int replays = 0;
        for (LogEntry e : randomLog(1, true)) {
            replays += sm.apply(e.index(), e.data()).replayed() ? 1 : 0;
        }
        assertEquals(0, replays);
    }

    @Test
    void malformedSnapshotsAreRejectedWithoutChangingState() {
        final CacheStateMachine sm = new CacheStateMachine();
        for (LogEntry e : randomLog(3, true)) {
            sm.apply(e.index(), e.data());
        }
        final byte[] before = sm.snapshot();
        final Random rnd = new Random(5);
        int rejected = 0;
        for (int i = 0; i < 2_000; i++) {
            final byte[] bad = rnd.nextBoolean() ? Arrays.copyOf(before, rnd.nextInt(before.length))
                    : Arrays.copyOf(before, before.length + 1 + rnd.nextInt(3));
            try {
                sm.restore(bad);
            } catch (IllegalArgumentException expected) {
                rejected++;
            }
            assertArrayEquals(before, sm.snapshot());
        }
        assertEquals(2_000, rejected);
        assertThrows(IllegalArgumentException.class, () -> sm.restore(new byte[]{2}));
    }
}
