package com.github.jocull.raftcache.client;

import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.Collections;

/**
 * A value read from the cache.
 *
 * @param version the log index of the write that produced it; changes on every write, and is
 *                what compare-and-set compares
 */
public record Entry(byte[] value, SortedMap<String, String> metadata, long version) {
    public Entry {
        value = Objects.requireNonNull(value).clone();
        metadata = Collections.unmodifiableSortedMap(new TreeMap<>(Objects.requireNonNull(metadata)));
    }

    /** A copy of the value. */
    @Override
    public byte[] value() {
        return value.clone();
    }

    /** The value as UTF-8 text. */
    public String text() {
        return new String(value, java.nio.charset.StandardCharsets.UTF_8);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Entry e && java.util.Arrays.equals(value, e.value) && metadata.equals(e.metadata)
                && version == e.version;
    }

    @Override
    public int hashCode() {
        return Objects.hash(java.util.Arrays.hashCode(value), metadata, version);
    }

    @Override
    public String toString() {
        return "Entry[" + value.length + " bytes, metadata=" + metadata + ", version=" + version + "]";
    }

    static Entry of(byte[] value, Map<String, String> metadata, long version) {
        return new Entry(value, new TreeMap<>(metadata), version);
    }
}
