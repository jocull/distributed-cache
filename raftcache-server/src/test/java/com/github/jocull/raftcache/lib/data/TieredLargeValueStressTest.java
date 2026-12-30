package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Volume/stress validation for hot/cold tiering (HOT-COLD-TIERING.md
 * §§10–11): 128 KB – 1 MB values written past a small hot budget, byte
 * (hash) verification after demotion, hot-vs-cold read timing, TTL expiry
 * off disk, and concurrent writers under a running demoter.
 *
 * <p>Scale is a system property: {@code -Dtiering.stress.totalMB} (default
 * 32). Run with e.g. {@code -Dtiering.stress.totalMB=1024} for a GB-scale
 * pass; the hot budget stays bounded (4 MB, or 16 MB at 256 MB+), so peak
 * hot memory does not grow with the volume.
 */
class TieredLargeValueStressTest {

    private static final int[] VALUE_SIZES = {128 * 1024, 256 * 1024, 512 * 1024, 1024 * 1024};

    private record Expected(int size, long hash) {
    }

    private static int totalMb() {
        return Integer.parseInt(System.getProperty("tiering.stress.totalMB", "32"));
    }

    private static long hotBudget() {
        return totalMb() >= 256 ? 16L * 1024 * 1024 : 4L * 1024 * 1024;
    }

    private static byte[] valueFor(int index, int size) {
        final byte[] bytes = new byte[size];
        new Random(1_000_003L * index + 7L).nextBytes(bytes);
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

    private static long median(List<Long> values) {
        final List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        return sorted.get(sorted.size() / 2);
    }

    @Test
    void largeValuesExceedingTheHotBudget_demoteAndReadBackByteExact(@TempDir Path dir) throws Exception {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        final FileColdStore store = new FileColdStore(dir, clock);
        final PartitionMap map = new PartitionMap(new EventBus(), 4, clock, store);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(hotBudget(), 0.8, 0.6, 0L, 0.1));
        final Map<String, Expected> expected = new LinkedHashMap<>();
        try {
            demoter.start(Duration.ofMillis(100L));

            long writtenBytes = 0L;
            int index = 0;
            final long start = System.nanoTime();
            while (writtenBytes < totalMb() * 1024L * 1024L) {
                final int size = VALUE_SIZES[index % VALUE_SIZES.length];
                final byte[] bytes = valueFor(index, size);
                final String key = "vol-" + index;
                map.setData(input(key, bytes));
                expected.put(key, new Expected(size, fnv(bytes)));
                writtenBytes += size;
                index++;
            }
            final double writeSeconds = (System.nanoTime() - start) / 1_000_000_000.0;
            System.out.printf("[tiering-stress] wrote %d entries, %.1f MB in %.2f s (%.1f MB/s)%n",
                    expected.size(), writtenBytes / 1024.0 / 1024.0, writeSeconds,
                    writtenBytes / 1024.0 / 1024.0 / writeSeconds);

            // The demoter must converge the hot tier back under its budget.
            awaitCondition("demoter converges hot bytes under the budget",
                    () -> map.hotBytes() <= hotBudget(), 120_000L);
            System.out.printf("[tiering-stress] after drain: hot=%d entries (%d bytes), cold=%d, demotions=%d%n",
                    map.hotEntryCount(), map.hotBytes(), map.coldEntryCount(), demoter.demotions());

            // Force every remaining hot entry cold so the timing phase is pure promotion.
            // A sync demote of a key whose async flush is pending is refused; wait
            // for those flushes to complete instead.
            for (final String key : expected.keySet()) {
                map.demote(key);
            }
            awaitCondition("all entries cold before the timing phase",
                    () -> map.hotEntryCount() == 0, 30_000L);
            assertEquals(expected.size(), map.coldEntryCount());

            final List<Long> firstTouch = new ArrayList<>();
            final List<Long> hotHit = new ArrayList<>();
            for (final Map.Entry<String, Expected> entry : expected.entrySet()) {
                long t0 = System.nanoTime();
                final var got = map.getData(entry.getKey());
                firstTouch.add(System.nanoTime() - t0);
                assertTrue(got.isPresent(), entry.getKey());
                assertEquals(entry.getValue().size(), got.get().getData().get("data").length);
                assertEquals(entry.getValue().hash(), fnv(got.get().getData().get("data")), entry.getKey());

                t0 = System.nanoTime();
                assertTrue(map.getData(entry.getKey()).isPresent(), entry.getKey() + " second read");
                hotHit.add(System.nanoTime() - t0);
            }
            System.out.printf("[tiering-stress] read timing: cold first-touch median=%.1f us, hot median=%.1f us%n",
                    median(firstTouch) / 1000.0, median(hotHit) / 1000.0);
            assertTrue(median(firstTouch) > median(hotHit),
                    "a cold promotion (disk fetch + install) must cost more than a hot hit");
            assertEquals((long) expected.size(), map.promotions(), "every first-touch read promoted");
        } finally {
            demoter.close();
            store.close();
        }
    }

    @Test
    void singleEntryLargerThanTheWholeBudget_stillDemotes(@TempDir Path dir) {
        final PartitionMap map = new PartitionMap(new EventBus(), 4, new MutableClock(Instant.EPOCH),
                new FileColdStore(dir, new MutableClock(Instant.EPOCH)));
        final byte[] bytes = valueFor(42, 1024 * 1024);
        map.setData(input("huge", bytes));
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(64L * 1024L, 0.8, 0.6, 0L, 1.0));

        assertEquals(1, demoter.demotePass(), "one oversized entry demotes in one pass");
        assertEquals(0L, map.hotBytes());
        final var got = map.getData("huge");
        assertTrue(got.isPresent());
        assertEquals(fnv(bytes), fnv(got.get().getData().get("data")));
    }

    @Test
    void ttlOnLargeColdValues_expiresAndSweepsOffDisk(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        final FileColdStore store = new FileColdStore(dir, clock);
        final PartitionMap map = new PartitionMap(new EventBus(), 4, clock, store);
        try {
            for (int i = 0; i < 8; i++) {
                map.setData(input("ttl-vol-" + i, valueFor(i, 256 * 1024)));
                assertTrue(map.expireData(new KeyDataExpireInput("ttl-vol-" + i, Duration.ofMillis(1000L))));
                assertTrue(map.demote("ttl-vol-" + i));
            }
            assertEquals(8, map.coldEntryCount());

            clock.advanceMillis(1001L);
            assertEquals(8, map.reapExpiredCold(), "all eight cold entries expire off disk at once");
            assertEquals(0, map.coldEntryCount());
            for (int i = 0; i < 8; i++) {
                assertTrue(map.getData("ttl-vol-" + i).isEmpty());
            }
        } finally {
            store.close();
        }
    }

    @Test
    void concurrentWritersUnderADemoter_loseNoAcknowledgedWrite(@TempDir Path dir) throws Exception {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        final FileColdStore store = new FileColdStore(dir, clock);
        final PartitionMap map = new PartitionMap(new EventBus(), 4, clock, store);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(512L * 1024L, 0.8, 0.6, 0L, 0.1));
        final int writers = 4, keysPerWriter = 8, generations = 20, size = 64 * 1024;
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        try {
            demoter.start(Duration.ofMillis(20L));
            final ExecutorService pool = Executors.newFixedThreadPool(writers);
            final CountDownLatch start = new CountDownLatch(1);
            for (int w = 0; w < writers; w++) {
                final int writer = w;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int gen = 0; gen < generations && failure.get() == null; gen++) {
                            for (int k = 0; k < keysPerWriter; k++) {
                                final String key = "w" + writer + "-k" + k;
                                final byte[] bytes = new byte[size];
                                java.util.Arrays.fill(bytes, (byte) (writer + 1));
                                bytes[0] = (byte) gen;
                                map.setData(input(key, bytes));
                                final var got = map.getData(key);
                                if (got.isEmpty() || got.get().getData().get("data")[0] != (byte) gen) {
                                    throw new AssertionError("read-after-write lost for " + key + " gen " + gen);
                                }
                            }
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                });
            }
            start.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(120L, TimeUnit.SECONDS), "writers finished");
            if (failure.get() != null) {
                throw new AssertionError("concurrent writer failed", failure.get());
            }
            for (int w = 0; w < writers; w++) {
                for (int k = 0; k < keysPerWriter; k++) {
                    final var got = map.getData("w" + w + "-k" + k);
                    assertTrue(got.isPresent());
                    assertEquals((byte) (generations - 1), got.get().getData().get("data")[0],
                            "final generation for w" + w + "-k" + k);
                }
            }
        } finally {
            demoter.close();
            store.close();
        }
    }
}
