package com.github.jocull.raftcache.core;

import java.util.Arrays;
import java.util.Objects;
import java.util.zip.CRC32C;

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

    public int size() {
        return data.length;
    }

    /** A copy of {@code length} bytes starting at {@code offset}. */
    public byte[] slice(int offset, int length) {
        return Arrays.copyOfRange(data, offset, offset + length);
    }

    /** CRC32C of the data, carried with every chunk so a reassembled snapshot can be verified. */
    public int checksum() {
        return checksum(data);
    }

    public static int checksum(byte[] bytes) {
        final CRC32C crc = new CRC32C();
        crc.update(bytes);
        return (int) crc.getValue();
    }
}
