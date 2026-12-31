package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the P4 async flush queue (design/HOT-COLD-TIERING-P4.md): the
 * two-phase demote must never drop a newer hot version, resurrect a
 * deleted entry, or lose a flush that failed. The async pass test starts
 * the demoter with a one-hour interval so only the manual pass enqueues.
 */
class HotTierDemoterAsyncTest {

    private static KeyDataInput input(String key, String value) {
        return new KeyDataInput(key, Map.of("data", value.getBytes(StandardCharsets.UTF_8)));
    }

    private static PartitionMap tiered(Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        return new PartitionMap(new EventBus(), 4, clock, new FileColdStore(dir, clock));
    }

    private static void awaitCondition(String description, java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        final long deadline = System.currentTimeMillis() + 5000L;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out waiting for: " + description);
            }
            Thread.sleep(25L);
        }
    }

    @Test
    void beginFlushComplete_demotesWhenTheEntryIsUnchanged(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        map.setData(input("key", "v1"));
        final Optional<DataVersion> snapshot = map.beginDemote("key");
        assertTrue(snapshot.isPresent());
        assertTrue(map.beginDemote("key").isEmpty(), "a second begin while pending is refused");

        map.flushCold("key", snapshot.get());
        assertTrue(map.completeDemote("key", snapshot.get()));
        assertEquals(0, map.hotEntryCount());
        assertEquals(1, map.coldEntryCount());
    }

    @Test
    void completeAfterAWrite_keepsTheNewVersion(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        map.setData(input("key", "v1"));
        final DataVersion snapshot = map.beginDemote("key").orElseThrow();

        map.setData(input("key", "v2")); // write during the flush: pending cleared
        map.flushCold("key", snapshot);
        assertFalse(map.completeDemote("key", snapshot), "the flushed version is stale");
        assertEquals("v2", new String(
                map.getData("key").orElseThrow().getData().get("data"), StandardCharsets.UTF_8));
        assertEquals(0, map.coldEntryCount(), "the stale cold copy must be invalidated");
    }

    @Test
    void completeAfterADelete_doesNotResurrect(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        map.setData(input("key", "v1"));
        final DataVersion snapshot = map.beginDemote("key").orElseThrow();

        assertTrue(map.deleteData("key"));
        map.flushCold("key", snapshot);
        assertFalse(map.completeDemote("key", snapshot));
        assertTrue(map.getData("key").isEmpty(), "a flushed snapshot must not resurrect a deleted key");
        assertEquals(0, map.coldEntryCount());
    }

    @Test
    void failDemote_allowsARetry(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        map.setData(input("key", "v1"));
        final DataVersion snapshot = map.beginDemote("key").orElseThrow();
        map.failDemote("key", snapshot);
        assertTrue(map.beginDemote("key").isPresent(), "after a failed flush the entry demotes again");
    }

    @Test
    void flushColdOnAnUntieredMap_throws(@TempDir Path dir) {
        final PartitionMap map = new PartitionMap(new EventBus(), 4);
        assertThrows(IllegalStateException.class,
                () -> map.flushCold("key", new DataVersion(Map.of("data", new byte[]{1}), 1L)));
    }

    @Test
    void promotions_areCountedOnlyOnColdReads(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        map.setData(input("key", "v1"));
        map.demote("key");
        assertEquals(0L, map.promotions());
        assertTrue(map.getData("key").isPresent());
        assertEquals(1L, map.promotions());
        assertTrue(map.getData("key").isPresent());
        assertEquals(1L, map.promotions(), "a hot hit is not a promotion");
    }

    @Test
    void asyncPass_enqueuesAndTheFlushThreadCompletes(@TempDir Path dir) throws InterruptedException {
        final PartitionMap map = tiered(dir);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(320L, 0.8, 0.6, 60_000L, 1.0));
        for (int i = 1; i <= 4; i++) {
            map.setData(input("k" + i, "value-" + i));
        }
        try {
            demoter.start(Duration.ofHours(1L)); // scheduled passes stay out of the way
            // 77-byte entries: the pass stops at the 192 low watermark after two.
            assertEquals(2, demoter.demotePass(), "two enqueued through the queue");
            awaitCondition("flush thread to drain the queue",
                    () -> map.hotEntryCount() == 2 && map.coldEntryCount() == 2);
            assertEquals(2L, demoter.demotions());
            assertEquals(0, demoter.queueDepth());
            for (int i = 1; i <= 4; i++) {
                assertTrue(map.getData("k" + i).isPresent(), "demoted keys still read via promotion");
            }
        } finally {
            demoter.close();
        }
    }

    @Test
    void flushWorkerSurvivesAnErrorFromFlushCold(@TempDir Path dir) throws InterruptedException {
        final AtomicInteger flushAttempts = new AtomicInteger();
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        final PartitionMap map = new PartitionMap(new EventBus(), 4, clock,
                new FileColdStore(dir, clock)) {
            @Override
            public void flushCold(String key, DataVersion flushed) {
                if (flushAttempts.incrementAndGet() == 1) {
                    throw new OutOfMemoryError("simulated heap exhaustion");
                }
                super.flushCold(key, flushed);
            }
        };
        final HotTierDemoter demoter = new HotTierDemoter(map,
                // budget 64: the 77-byte entry trips the 51-byte high watermark,
                // so the pass enqueues it (the idle-only path would skip it).
                new HotTierDemoter.Config(64L, 0.8, 0.6, 60_000L, 1.0), 8, 1);
        map.setData(input("k1", "value-1"));
        try {
            demoter.start(Duration.ofHours(1L));
            assertEquals(1, demoter.demotePass(), "the entry enqueues through the flush queue");
            awaitCondition("the failed flush to be counted", () -> demoter.flushFailures() == 1);
            // The Error must not take the worker with it: failDemote releases the
            // hold, so a later pass can re-enqueue and the surviving worker flushes.
            awaitCondition("a retry to enqueue after the Error", () -> demoter.demotePass() == 1);
            awaitCondition("the surviving worker to flush the retry",
                    () -> map.coldEntryCount() == 1);
            assertEquals(1L, demoter.demotions());
        } finally {
            demoter.close();
        }
    }
}
