package com.github.jocull.raftcache.client;

/**
 * A conditional write's version did not match; nothing changed.
 *
 * @param currentVersion the key's version now, 0 if it is absent
 */
public record ConditionFailed(long currentVersion) implements PutResult, DeleteResult {
}
