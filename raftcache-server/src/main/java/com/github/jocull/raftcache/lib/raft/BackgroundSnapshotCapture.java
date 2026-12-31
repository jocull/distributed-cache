package com.github.jocull.raftcache.lib.raft;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Background snapshot capture (design/SNAPSHOT-CAPTURE-REDESIGN.md P3):
 * a daemon thread that periodically captures through the snapshot
 * supplier and seals each usable capture as a {@link SealedSnapshotPair}
 * — the payload object plus its one-time JDK serialization spooled to
 * disk. The leader polls the latest sealed pair for compaction and
 * laggard pins instead of capturing on the raft executor; a pair is
 * taken once and discarded when consumed or superseded.
 *
 * <p>Captures are never published when the supplier yields nothing, a
 * payload without capture coordinates, or an index-0 capture, and a
 * failing capture keeps the previous pair in place. {@link #triggerCapture}
 * wakes the thread immediately (the compaction gate calls it when its
 * preconditions first hold); the cadence bounds staleness otherwise.
 */
public final class BackgroundSnapshotCapture implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(BackgroundSnapshotCapture.class);

    /** One sealed capture: the payload and its spooled serialization. */
    public static final class SealedSnapshotPair {
        final Object payload;
        final Path spool;
        final long length;
        final long boundaryIndex;
        final int boundaryTerm;

        SealedSnapshotPair(Object payload, Path spool, long length, long boundaryIndex, int boundaryTerm) {
            this.payload = payload;
            this.spool = spool;
            this.length = length;
            this.boundaryIndex = boundaryIndex;
            this.boundaryTerm = boundaryTerm;
        }

        void discard() {
            try {
                Files.deleteIfExists(spool);
            } catch (IOException ignore) {
                // A leaked temp file is reaped by the OS; the pair is over either way.
            }
        }
    }

    private final Supplier<Object> supplier;
    private final Duration interval;
    private final AtomicReference<SealedSnapshotPair> latest = new AtomicReference<>();
    private final Object lock = new Object();
    private boolean closed;
    private boolean captureRequested;
    private final Thread thread;

    public BackgroundSnapshotCapture(Supplier<Object> supplier, Duration interval) {
        if (supplier == null) {
            throw new IllegalArgumentException("supplier must not be null");
        }
        if (interval == null || interval.isNegative() || interval.isZero()) {
            throw new IllegalArgumentException("interval must be positive: " + interval);
        }
        this.supplier = supplier;
        this.interval = interval;
        this.thread = new Thread(this::run, "raftcache-snapshot-capture");
        this.thread.setDaemon(true);
        this.thread.start();
    }

    /** Wakes the capture thread to seal a fresh pair now (coalesced). */
    public void triggerCapture() {
        synchronized (lock) {
            if (!closed) {
                captureRequested = true;
                lock.notifyAll();
            }
        }
    }

    /** The latest sealed pair, without consuming it. */
    public Optional<SealedSnapshotPair> peekLatest() {
        return Optional.ofNullable(latest.get());
    }

    /** The latest sealed pair, consumed: a second call returns empty until the next capture seals. */
    public Optional<SealedSnapshotPair> takeLatest() {
        return Optional.ofNullable(latest.getAndSet(null));
    }

    /** Stops the thread and discards any un-consumed pair. The thread exits after any in-flight capture. */
    public void close() {
        synchronized (lock) {
            closed = true;
            lock.notifyAll();
        }
        final SealedSnapshotPair pending = latest.getAndSet(null);
        if (pending != null) {
            pending.discard();
        }
    }

    private void run() {
        while (true) {
            synchronized (lock) {
                if (closed) {
                    return;
                }
                // A trigger that landed before this wait must not be lost.
                if (!captureRequested) {
                    try {
                        lock.wait(interval.toMillis());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (closed) {
                    return;
                }
                captureRequested = false;
            }
            try {
                captureAndPublish();
            } catch (Throwable failure) {
                // An Error (heap exhaustion, say) must not end the cadence;
                // the sync fallback covers the gap until the next tick.
                LOGGER.warn("Background snapshot capture threw ({}: {}); keeping the previous sealed pair",
                        failure.getClass().getSimpleName(), failure.getMessage());
            }
        }
    }

    private void captureAndPublish() {
        final Object payload;
        try {
            payload = supplier.get();
        } catch (RuntimeException e) {
            LOGGER.warn("Background snapshot capture failed ({}: {}); keeping the previous sealed pair",
                    e.getClass().getSimpleName(), e.getMessage());
            return;
        }
        if (!(payload instanceof CoordinatedSnapshot coordinated) || coordinated.index() <= 0) {
            return;
        }
        final RaftNodeBehaviorLeader.SerializedSnapshot serialized;
        try {
            serialized = RaftNodeBehaviorLeader.serializeSnapshotPayload(payload);
        } catch (RuntimeException e) {
            LOGGER.warn("Background snapshot serialization failed ({}: {}); keeping the previous sealed pair",
                    e.getClass().getSimpleName(), e.getMessage());
            return;
        }
        final SealedSnapshotPair pair = new SealedSnapshotPair(payload, serialized.file, serialized.length,
                coordinated.index(), (int) coordinated.term());
        final SealedSnapshotPair previous = latest.getAndSet(pair);
        if (previous != null) {
            previous.discard();
        }
    }
}
