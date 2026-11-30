package com.github.jocull.raftcache.client;

/** What a put did: wrote, found its condition false, or was refused as too large. */
public sealed interface PutResult permits PutResult.Written, ConditionFailed, PutResult.TooLarge {
    /** The value was written; {@code version} is its new version. */
    record Written(long version) implements PutResult {
    }

    /** The value is bigger than the cache's whole memory budget; nothing was written. */
    record TooLarge(long size, long limit) implements PutResult {
    }
}
