package com.github.jocull.raftcache.cache;

import java.util.List;

/**
 * What applying one command did.
 *
 * @param replayed true when this was a retry and {@code result} is the remembered response
 *                 from the first time it applied (nothing changed)
 * @param removals entries removed as a side effect, in order: expired by the advancing clock,
 *                 then evicted for memory
 */
public record Applied(CacheResult result, boolean replayed, List<Removal> removals) {
    public Applied {
        removals = List.copyOf(removals);
    }

    public enum Reason { EXPIRED, EVICTED }

    public record Removal(String key, long version, Reason reason) {
    }
}
