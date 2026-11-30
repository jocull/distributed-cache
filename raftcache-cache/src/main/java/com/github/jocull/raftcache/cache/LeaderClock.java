package com.github.jocull.raftcache.cache;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/**
 * How a leader timestamps the commands it proposes, and when it proposes a clock tick. One per
 * node; the host calls it with readings of its own clocks, so it is deterministic and testable.
 *
 * <p>Replicated time must not trust the wall clock: a leader whose wall clock jumps an hour
 * ahead would expire every entry and session at once, and since replicated time never moves
 * backwards, nothing would expire for the next hour. So a leader stamps with
 * <em>elapsed monotonic time</em> anchored to the replicated clock: when it starts stamping in a
 * term it takes the replicated clock as its starting point and adds the time its monotonic clock
 * says has passed. The wall clock is read only once in the cluster's life, to give replicated
 * time a human-meaningful starting value before any command exists.
 *
 * <p>Consequences: wall-clock jumps and skew have no effect; time while there is no leader is
 * not counted, so an outage extends TTLs by up to its length (entries live longer, never
 * shorter); monotonic clocks drift only slightly, so TTLs are accurate to that drift.
 * {@link CacheLimits#maxClockStepMs()} bounds the damage if a stamp is wrong anyway.
 */
public final class LeaderClock {
    private final Set<CacheMutation> mutations;
    private long anchoredTerm = -1;
    private long anchorMonoMs;
    private long anchorTimeMs;
    private long lastStampMonoMs = Long.MIN_VALUE / 2;

    public LeaderClock() {
        this(EnumSet.noneOf(CacheMutation.class));
    }

    /** With test-only reintroduced bugs ({@link CacheMutation#WALL_CLOCK_STAMPS}). */
    public LeaderClock(Set<CacheMutation> mutations) {
        this.mutations = mutations.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(CacheMutation.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(mutations));
    }

    /**
     * The stamp for a command this leader proposes now.
     *
     * @param term              the leader's current term; a new term re-anchors
     * @param monotonicMs       a monotonic clock reading (never jumps; e.g. System.nanoTime / 1e6)
     * @param wallMs            the wall clock, used only if the replicated clock has never started
     * @param replicatedClockMs the state machine's clock as of this node's applied index
     *                          ({@link CacheStateMachine#clockMs()}), 0 if no command has applied
     */
    public long stamp(long term, long monotonicMs, long wallMs, long replicatedClockMs) {
        lastStampMonoMs = monotonicMs;
        if (mutations.contains(CacheMutation.WALL_CLOCK_STAMPS)) {
            return wallMs;
        }
        if (term != anchoredTerm) {
            anchoredTerm = term;
            anchorMonoMs = monotonicMs;
            anchorTimeMs = replicatedClockMs == 0 ? wallMs : replicatedClockMs;
        }
        long base = anchorTimeMs + (monotonicMs - anchorMonoMs);
        if (replicatedClockMs > base) {
            // Entries from earlier leaders carried later times; never stamp behind them.
            anchorTimeMs = replicatedClockMs;
            anchorMonoMs = monotonicMs;
            base = replicatedClockMs;
        }
        return base;
    }

    /**
     * Whether the leader should propose a {@link CacheCommand.Tick} now: only when it has stamped
     * nothing for {@code intervalMs} and its log is fully committed. The clock advances when
     * entries commit, so a tick behind a backlog adds load and nothing else; under overload,
     * ticks would compete with client writes (the simulator saw throughput collapse). With this
     * rule at most one tick is ever in flight.
     */
    public boolean shouldTick(long monotonicMs, long intervalMs, boolean logFullyCommitted) {
        return intervalMs > 0 && logFullyCommitted && monotonicMs - lastStampMonoMs >= intervalMs;
    }
}
