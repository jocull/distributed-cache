package com.github.jocull.raftcache.client;

import java.time.Duration;
import java.util.Collections;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Optional parts of a put: metadata stored with the value, a time to live, and a version
 * condition (compare-and-set). Immutable; each {@code with} method returns a copy.
 */
public final class PutOptions {
    /** No metadata, no expiry, unconditional. */
    public static final PutOptions NONE = new PutOptions(new TreeMap<>(), 0, OptionalLong.empty());

    private final SortedMap<String, String> metadata;
    private final long ttlMs;
    private final OptionalLong ifVersion;

    private PutOptions(SortedMap<String, String> metadata, long ttlMs, OptionalLong ifVersion) {
        this.metadata = Collections.unmodifiableSortedMap(metadata);
        this.ttlMs = ttlMs;
        this.ifVersion = ifVersion;
    }

    public PutOptions withMetadata(String name, String value) {
        final TreeMap<String, String> m = new TreeMap<>(metadata);
        m.put(Objects.requireNonNull(name), Objects.requireNonNull(value));
        return new PutOptions(m, ttlMs, ifVersion);
    }

    /** Expire the entry this long after the write applies (in the cluster's replicated time). */
    public PutOptions withTtl(Duration ttl) {
        if (ttl.isNegative() || ttl.isZero()) {
            throw new IllegalArgumentException("ttl must be positive");
        }
        return new PutOptions(new TreeMap<>(metadata), ttl.toMillis(), ifVersion);
    }

    /** Write only if the key's version is {@code version}; 0 means only if the key is absent. */
    public PutOptions ifVersion(long version) {
        if (version < 0) {
            throw new IllegalArgumentException("version must be >= 0");
        }
        return new PutOptions(new TreeMap<>(metadata), ttlMs, OptionalLong.of(version));
    }

    public SortedMap<String, String> metadata() {
        return metadata;
    }

    /** 0 means no expiry. */
    public long ttlMs() {
        return ttlMs;
    }

    public OptionalLong ifVersion() {
        return ifVersion;
    }
}
