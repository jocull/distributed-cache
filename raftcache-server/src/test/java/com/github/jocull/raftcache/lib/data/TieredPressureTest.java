package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sustained pressure on both tiers at 128 KB – 1 MB values: concurrent
 * writers fill past a small hot budget under a running demoter while a
 * snapshotter captures once per quartile of the fill and installs into a
 * follower, then concurrent readers verify every byte while a snapshotter
 * repeatedly captures the tiered map and installs into a follower, then a
 * rewrite sweep lands on top. Reports write/read latency quantiles, GC
 * counts and times, heap, demoter pass durations, queue high-water mark,
 * cold rotation counts, and watermark-capture outcomes — the
 * stall/locking/GC evidence a volume-only run cannot give.
 *
 * <p>Scale is a system property: {@code -Dtiering.pressure.totalMB}
 * (default 32). Run {@code -Dtiering.pressure.totalMB=3072} for the
 * 3 GB pass; the hot budget stays bounded, so peak hot memory does not
 * grow with the volume.
 */
class TieredPressureTest {

    private static final int[] VALUE_SIZES = {128 * 1024, 256 * 1024, 512 * 1024, 1024 * 1024};

    private record Expected(int size, long hash) {
    }

    private static int totalMb() {
        return Integer.parseInt(System.getProperty("tiering.pressure.totalMB", "32"));
    }

    private static int writers() {
        return Integer.parseInt(System.getProperty("tiering.pressure.writers", "4"));
    }

    private static int readers() {
        return Integer.parseInt(System.getProperty("tiering.pressure.readers", "4"));
    }

    private static int snapshotInstalls() {
        return Integer.parseInt(System.getProperty("tiering.pressure.snapshotInstalls", "3"));
    }

    private static long hotBudget() {
        return Long.parseLong(System.getProperty("tiering.pressure.hotBudgetMB", "8")) * 1024L * 1024L;
    }

    // 0 = unpaced. The demoter can only demote batchFraction x budget per
    // interval (40 MB/s at the defaults), so an unpaced fill of GBs grows
    // the hot tier until the heap dies — the P4 pause-not-block tradeoff,
    // not a flush defect. Pace the fill when the volume needs it.
    private static long fillRateMBps() {
        return Long.parseLong(System.getProperty("tiering.pressure.fillRateMBps", "0"));
    }

    private static byte[] valueFor(long generation, long index, int size) {
        final byte[] bytes = new byte[size];
        new Random(1_000_003L * index + 7L + 7919L * generation).nextBytes(bytes);
        return bytes;
    }

    private static long fnv(byte[] bytes) {
        long hash = 0xcbf29ce484222325L;
        for (final byte b : bytes) {
            hash ^= b & 0xffL;
            hash *= 0x100000001b3L;
        }
        return hash;
    }

    private static KeyDataInput input(String key, byte[] data) {
        return new KeyDataInput(key, Map.of("data", data));
    }

    private static void awaitCondition(String description, java.util.function.BooleanSupplier condition,
                                       long timeoutMillis) throws InterruptedException {
        final long deadline = System.currentTimeMillis() + timeoutMillis;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out waiting for: " + description);
            }
            Thread.sleep(50L);
        }
    }

    private static long percentile(List<Long> values, double fraction) {
        final List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        return sorted.get((int) Math.min(sorted.size() - 1, fraction * sorted.size()));
    }

    private record GcStats(long collections, long timeMillis, long heapUsedBytes) {
        static GcStats now() {
            long collections = 0L;
            long timeMillis = 0L;
            for (final GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
                collections += bean.getCollectionCount();
                timeMillis += bean.getCollectionTime();
            }
            return new GcStats(collections, timeMillis,
                    ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        }
    }

    private static void report(String phase, GcStats before) {
        final GcStats now = GcStats.now();
        System.out.printf("[tiering-pressure] phase=%s gc +%d collections / +%d ms, heap used=%.1f MB%n",
                phase, now.collections() - before.collections(), now.timeMillis() - before.timeMillis(),
                now.heapUsedBytes() / 1024.0 / 1024.0);
    }

    // Captures once and installs into an untiered follower, verifying the
    // install holds exactly the snapshot's entries. Hashes are checked
    // against `expected` only when the writer has recorded them (a capture
    // during the fill may legitimately see a key before its expected entry
    // lands, so completeness against `expected` is not asserted here).
    private static void captureAndVerifyIntoFollower(PartitionMap source, PartitionMap follower,
                                                     Map<String, Expected> expected,
                                                     List<Long> captureLatencies, List<Long> installLatencies) {
        final long captureStart = System.nanoTime();
        final Snapshot snapshot = source.captureState();
        captureLatencies.add(System.nanoTime() - captureStart);
        final long installStart = System.nanoTime();
        assertTrue(follower.installSnapshot(snapshot), "snapshot installs into follower");
        installLatencies.add(System.nanoTime() - installStart);
        for (final Map.Entry<String, DataVersion> entry : snapshot.entries().entrySet()) {
            final var got = follower.getData(entry.getKey());
            assertTrue(got.isPresent(), "follower has " + entry.getKey());
            assertEquals(fnv(entry.getValue().getData().get("data")),
                    fnv(got.get().getData().get("data")), "follower bytes for " + entry.getKey());
            final Expected want = expected.get(entry.getKey());
            if (want != null) {
                assertEquals(want.hash(), fnv(entry.getValue().getData().get("data")),
                        "captured bytes for " + entry.getKey());
            }
        }
        // Release the decoded copies before the next capture: a capture
        // transiently materializes the whole state, so holding every
        // install would pin GBs of heap.
        follower.restore(Map.of());
    }

    @Test
    void concurrentFillReadSnapshotOverwrite_underDemotion_losesNothing(@TempDir Path dir) throws Exception {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        final FileColdStore store = new FileColdStore(dir, clock);
        final PartitionMap map = new PartitionMap(new EventBus(), 4, clock, store);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(hotBudget(), 0.8, 0.6, 0L, 0.5));
        final Map<String, Expected> expected = new ConcurrentHashMap<>();
        final List<Long> writeLatencies = Collections.synchronizedList(new ArrayList<>());
        final List<Long> readLatencies = Collections.synchronizedList(new ArrayList<>());
        final List<Long> captureLatencies = Collections.synchronizedList(new ArrayList<>());
        final List<Long> installLatencies = Collections.synchronizedList(new ArrayList<>());
        try {
            demoter.start(Duration.ofMillis(100L));
            final long targetBytes = totalMb() * 1024L * 1024L;

            // Fill: concurrent writers, each index written exactly once.
            GcStats gc = GcStats.now();
            final AtomicLong nextIndex = new AtomicLong();
            final AtomicLong writtenBytes = new AtomicLong();
            final long fillStart = System.nanoTime();
            // Snapshotter during the fill: one capture per quartile of bytes
            // written, so watermark outcomes are measured with writers (and
            // the demoter) still active, not only on the quiesced map.
            final AtomicBoolean fillDone = new AtomicBoolean();
            final AtomicReference<Throwable> fillSnapshotFailure = new AtomicReference<>();
            final PartitionMap fillFollower = new PartitionMap(new EventBus(), 4, clock);
            final Thread fillSnapshotter = new Thread(() -> {
                try {
                    for (int step = 1; step <= 4; step++) {
                        final long threshold = targetBytes * step / 4;
                        while (writtenBytes.get() < threshold && !fillDone.get()) {
                            Thread.sleep(25L);
                        }
                        captureAndVerifyIntoFollower(map, fillFollower, expected,
                                captureLatencies, installLatencies);
                    }
                } catch (Throwable cause) {
                    fillSnapshotFailure.compareAndSet(null, cause);
                }
            });
            final long fillWatermarkAttempts0 = map.watermarkCaptureAttempts();
            final long fillWatermarkHits0 = map.watermarkCaptureHits();
            final long fillWatermarkFallbacks0 = map.watermarkCaptureFallbacks();
            fillSnapshotter.start();
            final ExecutorService writePool = Executors.newFixedThreadPool(writers());
            final List<Future<?>> writeFutures = new ArrayList<>();
            for (int w = 0; w < writers(); w++) {
                writeFutures.add(writePool.submit(() -> {
                    while (writtenBytes.get() < targetBytes) {
                        if (fillRateMBps() > 0L) {
                            // Recompute inside the loop: an overshoot by one
                            // entry must not sleep on a stale allowance.
                            while (writtenBytes.get() > (long) ((System.nanoTime() - fillStart) / 1_000_000_000.0
                                    * fillRateMBps() * 1024L * 1024L)) {
                                try {
                                    Thread.sleep(10L);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    return;
                                }
                            }
                        }
                        final long index = nextIndex.getAndIncrement();
                        final int size = VALUE_SIZES[(int) (index % VALUE_SIZES.length)];
                        final byte[] bytes = valueFor(0L, index, size);
                        final long t0 = System.nanoTime();
                        map.setData(input("p-" + index, bytes));
                        writeLatencies.add(System.nanoTime() - t0);
                        expected.put("p-" + index, new Expected(size, fnv(bytes)));
                        writtenBytes.addAndGet(size);
                    }
                }));
            }
            for (final Future<?> future : writeFutures) {
                future.get(600L, TimeUnit.SECONDS);
            }
            fillDone.set(true);
            fillSnapshotter.join(600_000L);
            writePool.shutdown();
            if (fillSnapshotFailure.get() != null) {
                throw new AssertionError("fill-phase snapshot failed", fillSnapshotFailure.get());
            }
            final double fillSeconds = (System.nanoTime() - fillStart) / 1_000_000_000.0;
            report("fill", gc);
            System.out.printf("[tiering-pressure] wrote %d entries, %.1f MB in %.2f s (%.1f MB/s)%n",
                    expected.size(), writtenBytes.get() / 1024.0 / 1024.0, fillSeconds,
                    writtenBytes.get() / 1024.0 / 1024.0 / fillSeconds);
            System.out.printf("[tiering-pressure] fill captures: watermarkAttempts=%d watermarkHits=%d watermarkFallbacks=%d%n",
                    map.watermarkCaptureAttempts() - fillWatermarkAttempts0,
                    map.watermarkCaptureHits() - fillWatermarkHits0,
                    map.watermarkCaptureFallbacks() - fillWatermarkFallbacks0);
            awaitCondition("demoter converges hot bytes under the budget",
                    () -> map.hotBytes() <= hotBudget(), 180_000L);

            // Read + snapshot: verified concurrent reads while a snapshotter
            // captures the tiered map and installs into a follower.
            gc = GcStats.now();
            final PartitionMap follower = new PartitionMap(new EventBus(), 4, clock);
            final List<String> keys = new ArrayList<>(expected.keySet());
            final ExecutorService readPool = Executors.newFixedThreadPool(readers() + 1);
            final List<Future<?>> readFutures = new ArrayList<>();
            for (int r = 0; r < readers(); r++) {
                final int reader = r;
                readFutures.add(readPool.submit(() -> {
                    for (int i = reader; i < keys.size(); i += readers()) {
                        final String key = keys.get(i);
                        final Expected want = expected.get(key);
                        final long t0 = System.nanoTime();
                        final var got = map.getData(key);
                        readLatencies.add(System.nanoTime() - t0);
                        assertTrue(got.isPresent(), key);
                        assertEquals(want.size(), got.get().getData().get("data").length);
                        assertEquals(want.hash(), fnv(got.get().getData().get("data")), key);
                    }
                }));
            }
            readFutures.add(readPool.submit(() -> {
                for (int s = 0; s < snapshotInstalls(); s++) {
                    final long t0 = System.nanoTime();
                    final Snapshot snapshot = map.captureState();
                    captureLatencies.add(System.nanoTime() - t0);
                    final long installStart = System.nanoTime();
                    assertTrue(follower.installSnapshot(snapshot), "snapshot installs into follower");
                    installLatencies.add(System.nanoTime() - installStart);
                    for (final Map.Entry<String, Expected> entry : expected.entrySet()) {
                        final var got = follower.getData(entry.getKey());
                        assertTrue(got.isPresent(), "follower has " + entry.getKey());
                        assertEquals(entry.getValue().size(), got.get().getData().get("data").length);
                        assertEquals(entry.getValue().hash(), fnv(got.get().getData().get("data")),
                                "follower bytes for " + entry.getKey());
                    }
                    // Release the decoded copies before the next capture:
                    // a capture transiently materializes the whole state,
                    // so holding every install would pin GBs of heap.
                    follower.restore(Map.of());
                    Thread.sleep(200L);
                }
                return null;
            }));
            for (final Future<?> future : readFutures) {
                future.get(600L, TimeUnit.SECONDS);
            }
            readPool.shutdown();
            report("read+snapshot", gc);
            System.out.printf("[tiering-pressure] read p50=%.1f ms p95=%.1f ms max=%.1f ms; "
                            + "capture max=%.1f ms, install max=%.1f ms%n",
                    percentile(readLatencies, 0.5) / 1_000_000.0, percentile(readLatencies, 0.95) / 1_000_000.0,
                    Collections.max(readLatencies) / 1_000_000.0,
                    Collections.max(captureLatencies) / 1_000_000.0, Collections.max(installLatencies) / 1_000_000.0);

            // Overwrite sweep: every tenth key to generation 1, then verify.
            gc = GcStats.now();
            for (final String key : keys) {
                final long index = Long.parseLong(key.substring(2));
                if (index % 10 != 0L) {
                    continue;
                }
                final int size = VALUE_SIZES[(int) (index % VALUE_SIZES.length)];
                final byte[] bytes = valueFor(1L, index, size);
                map.setData(input(key, bytes));
                expected.put(key, new Expected(size, fnv(bytes)));
            }
            for (final String key : keys) {
                if (Long.parseLong(key.substring(2)) % 10 != 0L) {
                    continue;
                }
                final var got = map.getData(key);
                assertTrue(got.isPresent(), key);
                assertEquals(expected.get(key).hash(), fnv(got.get().getData().get("data")),
                        "generation-1 bytes for " + key);
            }
            awaitCondition("demoter re-converges after the overwrite sweep",
                    () -> map.hotBytes() <= hotBudget(), 180_000L);
            report("overwrite", gc);

            System.out.printf("[tiering-pressure] summary: entries=%d, write max=%.1f ms, "
                            + "demoter passes=%d demotions=%d maxPass=%d ms maxQueue=%d flushFailures=%d, "
                            + "cold rotations=%d maxRotation=%d ms maxRotationLock=%d ms, "
                            + "map maxCapture=%d ms (cold share %d ms), "
                            + "watermarkAttempts=%d watermarkHits=%d watermarkFallbacks=%d%n",
                    expected.size(), Collections.max(writeLatencies) / 1_000_000.0,
                    demoter.passes(), demoter.demotions(), demoter.maxPassDurationMillis(),
                    demoter.maxQueueDepth(), demoter.flushFailures(),
                    store.rotations(), store.maxRotationMillis(), store.maxRotationLockMillis(),
                    map.maxCaptureMillis(), map.maxColdCaptureMillis(),
                    map.watermarkCaptureAttempts(), map.watermarkCaptureHits(),
                    map.watermarkCaptureFallbacks());
            assertTrue(Collections.max(writeLatencies) < 120_000_000_000L, "no write stalled over 120 s");
            assertTrue(Collections.max(readLatencies) < 120_000_000_000L, "no read stalled over 120 s");
            assertEquals(0L, demoter.flushFailures(), "no flush failed under pressure");
        } finally {
            demoter.close();
            store.close();
        }
    }
}
