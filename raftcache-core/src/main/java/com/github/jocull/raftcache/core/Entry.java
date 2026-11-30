package com.github.jocull.raftcache.core;

import java.util.Objects;

/** One log entry. Index and term together identify it uniquely (Log Matching). */
public record Entry(long index, long term, Payload payload) {
    public Entry {
        if (index < 1) {
            throw new IllegalArgumentException("index must be >= 1: " + index);
        }
        if (term < 1) {
            throw new IllegalArgumentException("term must be >= 1: " + term);
        }
        Objects.requireNonNull(payload);
    }

    public sealed interface Payload {
    }

    /**
     * An opaque application command. The bytes are copied in and out, so no caller can change
     * an entry after it has been proposed or replicated (which would make logs diverge).
     */
    public record Command(byte[] data) implements Payload {
        public Command {
            data = Objects.requireNonNull(data).clone();
        }

        @Override
        public byte[] data() {
            return data.clone();
        }

        public int size() {
            return data.length;
        }
    }

    /** Appended by every new leader so it can commit (and serve reads) in its own term. */
    public record Noop() implements Payload {
    }

    /** A new cluster configuration. Takes effect as soon as it is appended to a log. */
    public record ConfigChange(Membership membership) implements Payload {
        public ConfigChange {
            Objects.requireNonNull(membership);
        }
    }
}
