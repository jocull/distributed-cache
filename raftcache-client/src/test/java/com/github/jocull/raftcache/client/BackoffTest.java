package com.github.jocull.raftcache.client;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

class BackoffTest {
    @Test
    void pausesDoubleWithinEqualJitterUpToTheCap() {
        final Backoff b = new Backoff(20, 1_000);
        for (int i = 0; i < 1_000; i++) {
            for (int n = 1; n <= 70; n++) {
                final long d = Math.min(1_000, 20L << Math.min(n - 1, 40));
                final long pause = b.delayNanos(n);
                assertTrue(pause >= d / 2 && pause <= d, "attempt " + n + ": " + pause + " outside [" + d / 2 + ", " + d + "]");
            }
        }
    }
}
