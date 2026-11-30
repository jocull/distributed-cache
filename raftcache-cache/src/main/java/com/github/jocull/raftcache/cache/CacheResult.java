package com.github.jocull.raftcache.cache;

/** The response to an applied command. Identical on every replica for the same log index. */
public sealed interface CacheResult {
    record SessionRegistered(long sessionId) implements CacheResult {
    }

    /** A put took effect; {@code version} is the log index it was applied at. */
    record Written(long version) implements CacheResult {
    }

    record Deleted(boolean existed) implements CacheResult {
    }

    /** A conditional write did not apply: the key is at {@code currentVersion} (0 when absent). */
    record ConditionFailed(long currentVersion) implements CacheResult {
    }

    /** A value larger than the whole memory budget; nothing changed. */
    record TooLarge(long size, long limit) implements CacheResult {
    }

    /**
     * The session is unknown: it expired, or never existed. Nothing changed. Whether an earlier
     * attempt of the same request applied can no longer be told; the client must re-register.
     */
    record SessionExpired() implements CacheResult {
    }

    /** The session has already moved past this sequence number; nothing changed. */
    record StaleRequest(long latestSeq) implements CacheResult {
    }

    record Ticked() implements CacheResult {
    }

    record LimitsSet() implements CacheResult {
    }

    /** The command could not be decoded. Deterministic, so every replica rejects it alike. */
    record Invalid(String reason) implements CacheResult {
    }
}
