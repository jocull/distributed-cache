package com.github.jocull.raftcache.core;

import java.util.Objects;

/**
 * The application state as of {@code index} (inclusive), together with the configuration in
 * effect at that point. {@code data} is opaque to Raft.
 */
public record Snapshot(long index, long term, Membership membership, byte[] data) {
    public Snapshot {
        if (index < 1 || term < 1) {
            throw new IllegalArgumentException("snapshot index and term must be >= 1");
        }
        Objects.requireNonNull(membership);
        data = Objects.requireNonNull(data).clone();
    }

    /** A copy of the snapshot bytes; the snapshot itself is immutable. */
    @Override
    public byte[] data() {
        return data.clone();
    }
}
