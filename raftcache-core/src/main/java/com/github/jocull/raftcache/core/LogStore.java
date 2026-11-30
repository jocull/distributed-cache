package com.github.jocull.raftcache.core;

import java.util.List;

/**
 * Storage for the Raft log. Indexes run from {@link #snapshotIndex()} (the last entry folded
 * into a snapshot, 0 if none) to {@link #lastIndex()}. Only entries after the snapshot index
 * are present; the term of the snapshot index itself is still known.
 */
public interface LogStore {
    long snapshotIndex();

    long snapshotTerm();

    long lastIndex();

    /** Term of the entry at {@code index}, for snapshotIndex <= index <= lastIndex. */
    long term(long index);

    /** The entry at {@code index}, for snapshotIndex < index <= lastIndex. */
    Entry entry(long index);

    /** Entries from {@code from} to {@code toInclusive}; both in (snapshotIndex, lastIndex]. */
    List<Entry> entries(long from, long toInclusive);

    /**
     * Appends contiguous entries, first discarding any existing entries at or after the first
     * new index. The first new index must be in (snapshotIndex, lastIndex + 1].
     */
    void append(List<Entry> entries);

    /** Discards every entry after {@code index}, for snapshotIndex <= index <= lastIndex. */
    void truncateAfter(long index);

    /** Folds entries up to and including {@code index} into the snapshot base. */
    void compact(long index);

    /** Discards everything and restarts the log after a snapshot at (index, term). */
    void reset(long index, long term);
}
