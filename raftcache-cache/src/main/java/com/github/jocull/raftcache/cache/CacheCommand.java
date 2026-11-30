package com.github.jocull.raftcache.cache;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A command replicated through the log. Writes carry a client session and sequence number so a
 * retried request is applied at most once (Raft thesis §6.3); session {@link #NO_SESSION} opts
 * out of deduplication.
 */
public sealed interface CacheCommand {
    long NO_SESSION = 0;
    /** {@code ifVersion} meaning "unconditional". */
    long ANY_VERSION = -1;
    /** {@code ifVersion} meaning "only if the key is absent"; also the version reported for an absent key. */
    long ABSENT = 0;
    int MAX_KEY_BYTES = 1024;

    /** Opens a client session. Its id is the log index this command lands at. */
    record RegisterSession() implements CacheCommand {
    }

    /**
     * Carries only the leader's timestamp. Leaders propose it periodically so the replicated
     * clock advances, and expired entries are removed, even when no client is writing.
     */
    record Tick() implements CacheCommand {
    }

    /** Replaces the replicated limits. A smaller memory budget evicts at once. */
    record SetLimits(CacheLimits limits) implements CacheCommand {
        public SetLimits {
            java.util.Objects.requireNonNull(limits);
        }
    }

    /**
     * Stores a value. With {@code ifVersion} other than {@link #ANY_VERSION} it is a
     * compare-and-set: it applies only if the key's current version equals it.
     *
     * @param ttlMs time to live from when it is applied (in leader-stamped time); 0 for none
     */
    record Put(long session, long seq, String key, byte[] value, SortedMap<String, String> metadata, long ttlMs,
               long ifVersion) implements CacheCommand {
        public Put {
            validateKey(key);
            value = Objects.requireNonNull(value).clone();
            metadata = Collections.unmodifiableSortedMap(new TreeMap<>(Objects.requireNonNull(metadata)));
            if (ttlMs < 0 || ifVersion < ANY_VERSION) {
                throw new IllegalArgumentException("negative ttl or invalid ifVersion");
            }
            validateSession(session, seq);
        }

        public Put(long session, long seq, String key, byte[] value) {
            this(session, seq, key, value, new TreeMap<>(), 0, ANY_VERSION);
        }

        @Override
        public byte[] value() {
            return value.clone();
        }

        int valueLength() {
            return value.length;
        }

        byte[] valueUnsafe() {
            return value;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Put p && session == p.session && seq == p.seq && key.equals(p.key)
                    && java.util.Arrays.equals(value, p.value) && metadata.equals(p.metadata)
                    && ttlMs == p.ttlMs && ifVersion == p.ifVersion;
        }

        @Override
        public int hashCode() {
            return Objects.hash(session, seq, key, java.util.Arrays.hashCode(value), metadata, ttlMs, ifVersion);
        }

        @Override
        public String toString() {
            return "Put[session=" + session + ", seq=" + seq + ", key=" + key + ", " + value.length + " bytes"
                    + (metadata.isEmpty() ? "" : ", metadata=" + metadata) + (ttlMs > 0 ? ", ttl=" + ttlMs : "")
                    + (ifVersion != ANY_VERSION ? ", ifVersion=" + ifVersion : "") + "]";
        }
    }

    /** Removes a key; with {@code ifVersion} other than {@link #ANY_VERSION}, only at that version. */
    record Delete(long session, long seq, String key, long ifVersion) implements CacheCommand {
        public Delete {
            validateKey(key);
            if (ifVersion < ANY_VERSION) {
                throw new IllegalArgumentException("invalid ifVersion");
            }
            validateSession(session, seq);
        }
    }

    static void validateSession(long session, long seq) {
        if (session < 0 || seq < 0 || (session != NO_SESSION && seq < 1)) {
            throw new IllegalArgumentException("session requests need a sequence number >= 1");
        }
    }

    static void validateKey(String key) {
        Objects.requireNonNull(key, "key");
        final int len = key.getBytes(StandardCharsets.UTF_8).length;
        if (len == 0 || len > MAX_KEY_BYTES) {
            throw new IllegalArgumentException("key must be 1.." + MAX_KEY_BYTES + " UTF-8 bytes, was " + len);
        }
    }

    /** The session a write belongs to, or {@link #NO_SESSION}. */
    default long sessionId() {
        if (this instanceof Put p) {
            return p.session();
        }
        if (this instanceof Delete d) {
            return d.session();
        }
        return NO_SESSION;
    }

    default long sequence() {
        if (this instanceof Put p) {
            return p.seq();
        }
        if (this instanceof Delete d) {
            return d.seq();
        }
        return 0;
    }
}
