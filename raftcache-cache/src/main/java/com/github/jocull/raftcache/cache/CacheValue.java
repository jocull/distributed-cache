package com.github.jocull.raftcache.cache;

import java.util.Arrays;
import java.util.Collections;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A stored value as a read returns it.
 *
 * @param version     the log index of the write that stored it
 * @param expiresAtMs leader-stamped time it expires at, or 0 if it never does
 */
public record CacheValue(byte[] value, SortedMap<String, String> metadata, long version, long expiresAtMs) {
    public CacheValue {
        value = Objects.requireNonNull(value).clone();
        metadata = Collections.unmodifiableSortedMap(new TreeMap<>(metadata));
    }

    @Override
    public byte[] value() {
        return value.clone();
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof CacheValue v && Arrays.equals(value, v.value) && metadata.equals(v.metadata)
                && version == v.version && expiresAtMs == v.expiresAtMs;
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(value), metadata, version, expiresAtMs);
    }

    @Override
    public String toString() {
        return "CacheValue[" + value.length + " bytes, version=" + version
                + (expiresAtMs > 0 ? ", expiresAt=" + expiresAtMs : "") + "]";
    }
}
