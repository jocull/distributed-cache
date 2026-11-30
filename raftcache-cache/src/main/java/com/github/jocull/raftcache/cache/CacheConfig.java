package com.github.jocull.raftcache.cache;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/**
 * State machine limits. Every replica of a group must use the same values, since they decide
 * evictions and session expiry, which must be identical everywhere.
 *
 * @param maxBytes         memory budget for stored entries ({@link CacheStateMachine#entrySize});
 *                         when a write exceeds it, the least recently written entries are evicted
 * @param sessionTimeoutMs a client session with no request for this long (in leader-stamped
 *                         time) expires, and its remembered response is dropped
 * @param maxSessions      when exceeded, the least recently active session expires
 * @param mutations        test-only reintroduced bugs; always empty in production
 */
public record CacheConfig(long maxBytes, long sessionTimeoutMs, int maxSessions, Set<CacheMutation> mutations) {
    public CacheConfig {
        if (maxBytes < 1 || sessionTimeoutMs < 1 || maxSessions < 1) {
            throw new IllegalArgumentException("limits must be positive");
        }
        mutations = mutations.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(CacheMutation.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(mutations));
    }

    /** No memory limit to speak of, 1-minute sessions, 100,000 sessions. */
    public static CacheConfig defaults() {
        return new CacheConfig(Long.MAX_VALUE, 60_000, 100_000, EnumSet.noneOf(CacheMutation.class));
    }

    public CacheConfig withMaxBytes(long newMaxBytes) {
        return new CacheConfig(newMaxBytes, sessionTimeoutMs, maxSessions, mutations);
    }

    public CacheConfig withSessions(long newTimeoutMs, int newMaxSessions) {
        return new CacheConfig(maxBytes, newTimeoutMs, newMaxSessions, mutations);
    }

    public CacheConfig withMutations(Set<CacheMutation> newMutations) {
        return new CacheConfig(maxBytes, sessionTimeoutMs, maxSessions, newMutations);
    }

    boolean has(CacheMutation m) {
        return mutations.contains(m);
    }
}
