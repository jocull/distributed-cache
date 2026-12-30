package com.github.jocull.raftcache.lib.data;

import java.util.Map;
import java.util.Optional;

/**
 * The cold (disk) tier of the hot/cold state machine
 * (design/HOT-COLD-TIERING.md, P1: design/HOT-COLD-TIERING-P1.md).
 *
 * <p>An append-only, per-partition segment store for flushed copies of
 * entries that have gone quiet. It is a <em>cache</em> tier, not a
 * durability mechanism: the cold index is in-memory only and starts empty
 * on every open, so a terminated node loses its cold tier exactly like its
 * hot memory and rebuilds state from the Raft log/snapshot.
 *
 * <p>{@link #put} is the flush-on-evict seam: it returns only after the
 * record is written, so a caller may evict the hot copy the moment
 * {@code put} returns. (No per-record force: the tier is not durable.)
 * {@link #get} never serves a stale or corrupt
 * record: a CRC, key, version, or expiry mismatch is a miss.
 */
public interface ColdStore extends AutoCloseable {

    /**
     * Appends {@code value} for {@code key} in {@code partition} and
     * returns once the write has landed in the OS page cache (no
     * {@code force()}: the tier is not durable); only then is the entry
     * indexed.
     *
     * @throws IllegalArgumentException if {@code key} or {@code value} is
     *                                  null, {@code partition} is negative, or
     *                                  the version is negative
     * @throws IllegalStateException    if the store is closed, or the write
     *                                  (including any needed rotation) fails
     */
    void put(int partition, String key, DataVersion value);

    /**
     * Drops the index entry for {@code key} only if it is still indexed at
     * exactly {@code version} — the deferred-cleanup form of
     * {@link #invalidate}: a flush completion whose stale copy must be
     * reaped cannot delete a newer copy a later flush has already landed.
     * No-op when the key is absent or indexed at another version.
     *
     * @return whether an entry was dropped
     */
    boolean invalidateIfVersion(int partition, String key, long version);

    /**
     * The cold copy of {@code key} in {@code partition}, when one is indexed
     * and still valid (unexpired, version and CRC intact). An absent index
     * entry, an expired entry, or a corrupt record is a miss, never an error.
     *
     * @throws IllegalArgumentException if {@code key} is null or
     *                                  {@code partition} is negative
     * @throws IllegalStateException    if the store is closed
     */
    Optional<DataVersion> get(int partition, String key);

    /**
     * Drops the index entry for {@code key} in {@code partition}: a write or
     * delete has superseded the disk record, which is reclaimed by the next
     * rotation. No-op when no cold copy is indexed.
     *
     * @throws IllegalArgumentException if {@code key} is null or
     *                                  {@code partition} is negative
     * @throws IllegalStateException    if the store is closed
     */
    void invalidate(int partition, String key);

    /** Drops every index entry (FLUSHALL): all disk records are superseded. */
    void invalidateAll();

    /**
     * Every live (unexpired, valid) cold entry of {@code partition}, as a
     * detached copy — the cold half of a snapshot capture. Expired or
     * corrupt records are reaped during the scan. Implementations decode
     * outside the partition lock and revalidate each record against the
     * index, so a concurrent put, invalidation, or rotation shows up as
     * a re-fetch (or a skip), never as a torn or stale entry.
     *
     * @throws IllegalArgumentException if {@code partition} is negative
     * @throws IllegalStateException    if the store is closed
     */
    Map<String, DataVersion> entries(int partition);

    /**
     * Whether {@code key} is currently indexed in {@code partition} at
     * exactly {@code version} — an index-only probe, no disk read. Used to
     * revalidate a cold fetch made outside the caller's lock before
     * installing it: a write, delete, or invalidation in between shows up
     * here as a different version or no entry at all.
     *
     * @throws IllegalArgumentException if {@code key} is null or
     *                                  {@code partition} is negative
     * @throws IllegalStateException    if the store is closed
     */
    boolean isIndexed(int partition, String key, long version);

    /**
     * Drops every indexed entry expired at {@code nowEpochMillis} (by the
     * stamp recorded at {@code put} time) and returns how many were dropped.
     * Silent: an expired cold entry is already served as absent, so no
     * event is owed. The on-disk records are reclaimed by the next
     * rotation; this only clears the index.
     *
     * @throws IllegalStateException if the store is closed
     */
    int sweepExpired(long nowEpochMillis);

    /** The number of indexed cold entries, across all partitions. */
    int entryCount();

    /** Forces and closes every segment file. Idempotent. */
    @Override
    void close();
}
