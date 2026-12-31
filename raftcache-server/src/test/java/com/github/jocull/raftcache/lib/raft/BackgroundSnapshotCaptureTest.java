package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.data.Snapshot;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the P3 background capture thread (design/SNAPSHOT-CAPTURE-REDESIGN.md):
 * captures run on its own daemon thread, a sealed pair is taken once, a newer
 * capture supersedes (and deletes) an un-consumed pair, and unusable or
 * failing captures never displace a good pair.
 */
class BackgroundSnapshotCaptureTest {

    private static void awaitLatest(BackgroundSnapshotCapture capture, String description) throws Exception {
        final long deadline = System.currentTimeMillis() + 5_000L;
        while (capture.peekLatest().isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10L);
        }
        assertTrue(capture.peekLatest().isPresent(), "no sealed pair sealed: " + description);
    }

    @Test
    void triggerCapture_sealsOnTheCaptureThread_andTakeConsumesOnce() throws Exception {
        final AtomicReference<String> captureThread = new AtomicReference<>();
        final Snapshot payload = new Snapshot(1, 7, Map.of());
        try (final var capture = new BackgroundSnapshotCapture(() -> {
            captureThread.set(Thread.currentThread().getName());
            return payload;
        }, Duration.ofMinutes(1))) {
            capture.triggerCapture();
            awaitLatest(capture, "triggered capture");

            assertEquals("raftcache-snapshot-capture", captureThread.get(),
                    "capture must run on the daemon capture thread, never the caller");
            assertTrue(capture.peekLatest().isPresent(), "peek does not consume");
            final var pair = capture.takeLatest();
            assertTrue(pair.isPresent());
            assertEquals(payload, pair.get().payload);
            assertEquals(7L, pair.get().boundaryIndex);
            assertEquals(1, pair.get().boundaryTerm);
            assertEquals(Files.size(pair.get().spool), pair.get().length);
            assertTrue(capture.takeLatest().isEmpty(), "a sealed pair is used once");
        }
    }

    @Test
    void newerCapture_supersedesAndDeletesThePreviousPair() throws Exception {
        final AtomicReference<Snapshot> current = new AtomicReference<>(new Snapshot(1, 3, Map.of()));
        try (final var capture = new BackgroundSnapshotCapture(current::get, Duration.ofMinutes(1))) {
            capture.triggerCapture();
            awaitLatest(capture, "first capture");
            final java.nio.file.Path firstSpool = capture.peekLatest().orElseThrow().spool;

            current.set(new Snapshot(1, 4, Map.of()));
            capture.triggerCapture();
            // Wait until the second pair has sealed (boundary 4), not just the first.
            final long deadline = System.currentTimeMillis() + 5_000L;
            while (capture.peekLatest().filter(p -> p.boundaryIndex == 4L).isEmpty()
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(10L);
            }
            assertTrue(capture.peekLatest().filter(p -> p.boundaryIndex == 4L).isPresent(),
                    "second capture must seal");
            assertFalse(Files.exists(firstSpool), "a superseded pair's spool is deleted");
        }
    }

    @Test
    void unusableOrFailingCapture_keepsThePreviousPair() throws Exception {
        final AtomicReference<Supplier<Object>> behavior = new AtomicReference<>();
        behavior.set(() -> new Snapshot(1, 5, Map.of()));
        try (final var capture = new BackgroundSnapshotCapture(() -> behavior.get().get(), Duration.ofMinutes(1))) {
            capture.triggerCapture();
            awaitLatest(capture, "initial good capture");

            behavior.set(() -> null);
            capture.triggerCapture();
            Thread.sleep(100L);
            assertEquals(5L, capture.peekLatest().orElseThrow().boundaryIndex,
                    "a null capture must not displace the good pair");

            behavior.set(() -> new Snapshot(1, 0, Map.of()));
            capture.triggerCapture();
            Thread.sleep(100L);
            assertEquals(5L, capture.peekLatest().orElseThrow().boundaryIndex,
                    "an index-0 capture must not displace the good pair");

            behavior.set(() -> {
                throw new IllegalStateException("simulated capture failure");
            });
            capture.triggerCapture();
            Thread.sleep(100L);
            assertEquals(5L, capture.peekLatest().orElseThrow().boundaryIndex,
                    "a failing capture must not displace the good pair");

            behavior.set(() -> {
                throw new OutOfMemoryError("simulated heap exhaustion");
            });
            capture.triggerCapture();
            Thread.sleep(100L);
            assertEquals(5L, capture.peekLatest().orElseThrow().boundaryIndex,
                    "an Error from the supplier must not displace the good pair");
        }
    }

    @Test
    void errorFromTheSupplier_doesNotKillTheCaptureThread() throws Exception {
        final AtomicReference<Supplier<Object>> behavior = new AtomicReference<>();
        behavior.set(() -> {
            throw new OutOfMemoryError("simulated heap exhaustion");
        });
        try (final var capture = new BackgroundSnapshotCapture(() -> behavior.get().get(), Duration.ofMinutes(1))) {
            capture.triggerCapture();
            Thread.sleep(100L);
            assertTrue(capture.peekLatest().isEmpty(), "an Error seals nothing");

            behavior.set(() -> new Snapshot(1, 9, Map.of()));
            capture.triggerCapture();
            awaitLatest(capture, "capture after an Error");
            assertEquals(9L, capture.peekLatest().orElseThrow().boundaryIndex,
                    "the capture thread survives an Error and seals the next good capture");
        }
    }
}
