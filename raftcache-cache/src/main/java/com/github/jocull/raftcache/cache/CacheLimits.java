package com.github.jocull.raftcache.cache;

/**
 * Limits that decide evictions and expiry. They are replicated state, changed only by a
 * {@link CacheCommand.SetLimits} command through the log and carried in snapshots, never read
 * from a node's local configuration: replicas with different limits would evict and expire
 * different entries, and their state would diverge.
 *
 * @param maxBytes         memory budget for stored entries ({@link CacheStateMachine#entrySize});
 *                         when exceeded, the least recently written entries are evicted
 * @param sessionTimeoutMs a client session with no request for this long (in replicated time) expires
 * @param maxSessions      when exceeded, the least recently active session expires
 * @param maxClockStepMs   the most one command can advance the replicated clock. A leader stamping
 *                         from a wildly wrong clock can then only move time forward by this much
 *                         per entry, instead of expiring everything at once.
 */
public record CacheLimits(long maxBytes, long sessionTimeoutMs, int maxSessions, long maxClockStepMs) {
    /** What every replica starts with, before any {@code SetLimits}: no memory limit. */
    public static final CacheLimits DEFAULTS = new CacheLimits(Long.MAX_VALUE, 60_000, 100_000, 60_000);

    public CacheLimits {
        if (maxBytes < 1 || sessionTimeoutMs < 1 || maxSessions < 1 || maxClockStepMs < 1) {
            throw new IllegalArgumentException("limits must be positive");
        }
    }

    public CacheLimits withMaxBytes(long newMaxBytes) {
        return new CacheLimits(newMaxBytes, sessionTimeoutMs, maxSessions, maxClockStepMs);
    }

    public CacheLimits withSessions(long newTimeoutMs, int newMaxSessions) {
        return new CacheLimits(maxBytes, newTimeoutMs, newMaxSessions, maxClockStepMs);
    }

    public CacheLimits withMaxClockStepMs(long newMaxClockStepMs) {
        return new CacheLimits(maxBytes, sessionTimeoutMs, maxSessions, newMaxClockStepMs);
    }
}
