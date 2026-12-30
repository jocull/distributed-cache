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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the P3 demoter (design/HOT-COLD-TIERING-P3.md): watermark batching,
 * low-watermark stop, idle-first largest-first selection, touch survival,
 * and flush-failure retry semantics. Passes are driven directly against a
 * pinned clock; the estimate for a value of N bytes under key "k1" with
 * field "data" is 64 + 2 + 4 + N.
 */
class HotTierDemoterTest {

    private static KeyDataInput input(String key, int valueBytes) {
        return new KeyDataInput(key, Map.of("data", new byte[valueBytes]));
    }

    private static PartitionMap tiered(Path dir, MutableClock clock) {
        return new PartitionMap(new EventBus(), 4, clock, new FileColdStore(dir, clock));
    }

    private static PartitionMap tiered(Path dir) {
        return tiered(dir, new MutableClock(Instant.EPOCH));
    }

    @Test
    void highWatermarkPass_demotesOneBatchAndStops(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(320L, 0.8, 0.6, 60_000L, 0.1));
        for (int i = 1; i <= 4; i++) {
            map.setData(input("k" + i, 10)); // 80 bytes each, 320 total > 256 high
        }

        assertEquals(1, demoter.demotePass(), "batch cap (32 bytes) stops after the first entry");
        assertEquals(3, map.hotEntryCount());
        assertEquals(1, map.coldEntryCount());
        assertEquals(1L, demoter.highWatermarkTrips());
        assertEquals(0, demoter.demotePass(), "240 bytes is under the high watermark; nothing is idle");
    }

    @Test
    void overBudgetPass_stopsAtTheLowWatermark(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(320L, 0.8, 0.6, 60_000L, 1.0));
        for (int i = 1; i <= 4; i++) {
            map.setData(input("k" + i, 10));
        }

        assertEquals(2, demoter.demotePass(), "two entries leave 160 bytes, under the 192 low watermark");
        assertEquals(2, map.hotEntryCount());
        assertEquals(2, map.coldEntryCount());
    }

    @Test
    void overBudgetPass_demotesLargestFirst(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(320L, 0.8, 0.6, 60_000L, 0.1));
        map.setData(input("small", 1));
        map.setData(input("large", 100));
        map.setData(input("medium", 10));

        assertEquals(1, demoter.demotePass());
        assertTrue(map.getData("large").isPresent(), "demoted, then promoted by this read");
        assertEquals(1, map.coldEntryCount());
        // The demoted entry was the largest: small and medium were never flushed.
        assertTrue(map.demote("small"));
        assertTrue(map.demote("medium"));
        assertEquals(3, map.coldEntryCount());
    }

    @Test
    void idlePass_demotesUntouchedEntriesUnderTheWatermark(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        final PartitionMap map = tiered(dir, clock);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(10_000L, 0.8, 0.6, 1000L, 1.0));
        map.setData(input("a", 10));
        map.setData(input("b", 10));
        assertEquals(0, demoter.demotePass(), "nothing is idle yet");

        clock.advanceMillis(1001L);
        assertEquals(2, demoter.demotePass(), "both entries went idle");
        assertEquals(0, map.hotEntryCount());
        assertEquals(2, map.coldEntryCount());
    }

    @Test
    void touchedEntry_survivesAnIdlePass(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        final PartitionMap map = tiered(dir, clock);
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(10_000L, 0.8, 0.6, 1000L, 1.0));
        map.setData(input("a", 10));
        map.setData(input("b", 10));
        clock.advanceMillis(500L);
        assertTrue(map.getData("a").isPresent(), "touch a at t=500");
        clock.advanceMillis(600L); // t=1100: a age 600, b age 1100

        assertEquals(1, demoter.demotePass(), "only b is idle");
        assertTrue(map.getData("a").isPresent());
        assertEquals(1, map.hotEntryCount());
    }

    @Test
    void hotBytes_estimatesKeyPlusFieldsPlusOverhead(@TempDir Path dir) {
        final PartitionMap map = tiered(dir);
        map.setData(input("k", 10));
        assertEquals(64L + 1L + 4L + 10L, map.hotBytes());
        assertEquals(1, map.hotEntryCount());

        map.demote("k");
        assertEquals(0L, map.hotBytes());
        assertEquals(0, map.hotEntryCount());
    }

    @Test
    void untieredMap_passDemotesNothing(@TempDir Path dir) {
        final PartitionMap map = new PartitionMap(new EventBus(), 4);
        map.setData(input("k", 10));
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(10L, 0.8, 0.6, 0L, 1.0));

        assertEquals(0, demoter.demotePass());
        assertEquals(1, map.hotEntryCount());
    }

    @Test
    void flushFailure_stopsThePassAndKeepsTheEntryHot() {
        final ColdStore failing = new ColdStore() {
            @Override
            public void put(int partition, String key, DataVersion value) {
                throw new IllegalStateException("disk full");
            }

            @Override
            public Optional<DataVersion> get(int partition, String key) {
                return Optional.empty();
            }

            @Override
            public void invalidate(int partition, String key) {
            }

            @Override
            public boolean invalidateIfVersion(int partition, String key, long version) {
                return false;
            }

            @Override
            public void invalidateAll() {
            }

            @Override
            public Map<String, DataVersion> entries(int partition) {
                return Map.of();
            }

            @Override
            public int sweepExpired(long nowEpochMillis) {
                return 0;
            }

            @Override
            public boolean isIndexed(int partition, String key, long version) {
                return false;
            }

            @Override
            public int entryCount() {
                return 0;
            }

            @Override
            public void close() {
            }
        };
        final PartitionMap map = new PartitionMap(new EventBus(), 4, new MutableClock(Instant.EPOCH), failing);
        map.setData(input("k", 10));
        final HotTierDemoter demoter = new HotTierDemoter(map,
                new HotTierDemoter.Config(10L, 0.8, 0.6, 0L, 1.0));

        assertEquals(0, demoter.demotePass());
        assertEquals(1L, demoter.flushFailures());
        assertEquals(1, map.hotEntryCount(), "a failed flush never evicts the hot copy");
        assertTrue(map.getData("k").isPresent());
    }

    @Test
    void invalidConfigs_areRejected() {
        final PartitionMap map = new PartitionMap(new EventBus(), 4);
        assertThrows(IllegalArgumentException.class, () -> new HotTierDemoter.Config(0L, 0.8, 0.6, 0L, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new HotTierDemoter.Config(10L, 0.0, 0.6, 0L, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new HotTierDemoter.Config(10L, 0.8, 0.8, 0L, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new HotTierDemoter.Config(10L, 0.8, 0.6, -1L, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new HotTierDemoter.Config(10L, 0.8, 0.6, 0L, 0.0));
    }

    @Test
    void startTwice_throwsAndCloseIsIdempotent(@TempDir Path dir) {
        final HotTierDemoter demoter = new HotTierDemoter(tiered(dir),
                new HotTierDemoter.Config(10L, 0.8, 0.6, 0L, 1.0));
        demoter.start(Duration.ofMillis(50L));
        assertThrows(IllegalStateException.class, () -> demoter.start(Duration.ofMillis(50L)));
        demoter.close();
        demoter.close();
    }
}
