package com.github.jocull.raftcache.client;

import java.util.concurrent.ThreadLocalRandom;

/** Exponential backoff with "equal jitter": the n-th pause is random in [d/2, d], d = min(cap, base·2^(n−1)). */
record Backoff(long baseNanos, long capNanos) {
    Backoff {
        if (baseNanos < 1 || capNanos < baseNanos) {
            throw new IllegalArgumentException("backoff needs 0 < base <= cap");
        }
    }

    /** The pause before the {@code n}-th backed-off retry, n >= 1. */
    long delayNanos(int n) {
        final int shift = Math.min(Math.max(n, 1) - 1, 40);
        final long d = baseNanos > (capNanos >> shift) ? capNanos : Math.min(capNanos, baseNanos << shift);
        return d / 2 + ThreadLocalRandom.current().nextLong(d / 2 + 1);
    }
}
