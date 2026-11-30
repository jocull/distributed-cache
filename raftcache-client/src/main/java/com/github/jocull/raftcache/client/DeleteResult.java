package com.github.jocull.raftcache.client;

/** What a delete did: deleted (or found nothing to delete), or found its condition false. */
public sealed interface DeleteResult permits DeleteResult.Deleted, ConditionFailed {
    /** The key is now absent; {@code existed} says whether it was present before. */
    record Deleted(boolean existed) implements DeleteResult {
    }
}
