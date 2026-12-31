package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the P2 hot/cold wiring (design/HOT-COLD-TIERING-P2.md): demotion
 * flushes before the hot copy drops, reads promote cold entries, writes
 * invalidate the cold copy, and capture/install read through both tiers.
 * The cold store lives in a JUnit {@code @TempDir} and shares the map's
 * {@link MutableClock} with it.
 */
class PartitionMapTieringTest {

    private static KeyDataInput input(String key, String value) {
        return new KeyDataInput(key, Map.of("data", value.getBytes(StandardCharsets.UTF_8)));
    }

    private record Tiered(PartitionMap map, FileColdStore store) implements AutoCloseable {
        @Override
        public void close() {
            store.close();
        }
    }

    private static Tiered tiered(Path dir, MutableClock clock) {
        final FileColdStore store = new FileColdStore(dir, clock);
        return new Tiered(new PartitionMap(new EventBus(), 4, clock, store), store);
    }

    private static Tiered tiered(Path dir) {
        return tiered(dir, new MutableClock(Instant.EPOCH));
    }

    @Test
    void demoteThenRead_promotesTheColdEntry(@TempDir Path dir) {
        try (Tiered t = tiered(dir)) {
            t.map().setData(input("key", "v1"));
            assertTrue(t.map().demote("key"), "a live hot entry demotes");
            assertEquals(1, t.map().coldEntryCount());

            final var got = t.map().getData("key");
            assertTrue(got.isPresent(), "a cold entry still reads");
            assertEquals("v1", new String(got.get().getData().get("data"), StandardCharsets.UTF_8));
            assertTrue(t.map().demote("key"), "a promoted entry can demote again");
        }
    }

    @Test
    void writeAfterDemote_allocatesHotAndInvalidatesCold(@TempDir Path dir) {
        try (Tiered t = tiered(dir)) {
            t.map().setData(input("key", "v1"));
            t.map().demote("key");
            assertEquals(1, t.map().coldEntryCount());

            t.map().setData(input("key", "v2"));
            assertEquals(0, t.map().coldEntryCount(), "the write supersedes the cold copy");
            assertTrue(t.map().demote("key"));
            assertEquals("v2", new String(
                    t.map().getData("key").orElseThrow().getData().get("data"), StandardCharsets.UTF_8));
        }
    }

    @Test
    void expiredOverwriteAfterDemote_doesNotResurrectTheColdCopy(@TempDir Path dir) {
        // The setData invalidation is load-bearing for read consistency, not
        // cache hygiene: if the cold V1 lingered, the read below would
        // resurrect it once V2 expires (design/COLD-STORE-LOCKING.md §4).
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (Tiered t = tiered(dir, clock)) {
            t.map().setData(input("key", "v1"));
            assertTrue(t.map().expireData(new KeyDataExpireInput("key", Duration.ofMillis(10_000L))));
            assertTrue(t.map().demote("key"), "V1 flushes to cold with its TTL");
            assertEquals(1, t.map().coldEntryCount());

            t.map().setData(input("key", "v2"));
            assertEquals(0, t.map().coldEntryCount(), "the write supersedes the cold copy");
            assertTrue(t.map().expireData(new KeyDataExpireInput("key", Duration.ofMillis(5_000L))));

            clock.advanceMillis(6_000L); // V2 expired; a lingering cold V1 would still be live
            assertTrue(t.map().getData("key").isEmpty(),
                    "an expired overwrite must not resurrect the demoted original");
            assertEquals(0, t.map().coldEntryCount());
        }
    }

    @Test
    void deleteOfAColdOnlyEntry_reportsDeletedAndClearsCold(@TempDir Path dir) {
        try (Tiered t = tiered(dir)) {
            t.map().setData(input("key", "v1"));
            t.map().demote("key");

            assertTrue(t.map().deleteData("key"), "deleting a cold-only entry is a delete");
            assertTrue(t.map().getData("key").isEmpty());
            assertEquals(0, t.map().coldEntryCount());
        }
    }

    @Test
    void deleteAfterPromotion_clearsBothTiers(@TempDir Path dir) {
        try (Tiered t = tiered(dir)) {
            t.map().setData(input("key", "v1"));
            t.map().demote("key");
            assertTrue(t.map().getData("key").isPresent(), "promotion fills the hot tier");
            assertEquals(1, t.map().coldEntryCount(), "promotion leaves a flushable cold shadow");

            assertTrue(t.map().deleteData("key"));
            assertTrue(t.map().getData("key").isEmpty());
            assertEquals(0, t.map().coldEntryCount(), "the shadow must not survive the delete");
        }
    }

    @Test
    void expireOfAColdOnlyEntry_promotesThenExpires(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (Tiered t = tiered(dir, clock)) {
            t.map().setData(input("key", "v1"));
            t.map().demote("key");

            assertTrue(t.map().expireData(new KeyDataExpireInput("key", Duration.ofMillis(1000L))));
            assertEquals(1000L, t.map().ttlMillis("key"));
            clock.advanceMillis(1000L);
            assertTrue(t.map().getData("key").isEmpty(), "the expired entry serves as absent");
        }
    }

    @Test
    void persistOfAColdOnlyEntry_clearsTheTtl(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (Tiered t = tiered(dir, clock)) {
            t.map().setData(input("key", "v1"));
            assertTrue(t.map().expireData(new KeyDataExpireInput("key", Duration.ofMillis(1000L))));
            t.map().demote("key");

            assertTrue(t.map().persistData(new KeyDataPersistInput("key")));
            assertEquals(-1L, t.map().ttlMillis("key"));
            clock.advanceMillis(5000L);
            assertTrue(t.map().getData("key").isPresent(), "a persisted cold entry survives its deadline");
        }
    }

    @Test
    void ttlMillisOfAColdOnlyEntry_countsDown(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (Tiered t = tiered(dir, clock)) {
            t.map().setData(input("key", "v1"));
            t.map().expireData(new KeyDataExpireInput("key", Duration.ofMillis(2000L)));
            t.map().demote("key");

            assertEquals(2000L, t.map().ttlMillis("key"));
            clock.advanceMillis(500L);
            assertEquals(1500L, t.map().ttlMillis("key"));
        }
    }

    @Test
    void flush_clearsTheColdTier(@TempDir Path dir) {
        try (Tiered t = tiered(dir)) {
            t.map().setData(input("a", "1"));
            t.map().setData(input("b", "2"));
            t.map().demote("a");
            t.map().demote("b");
            assertEquals(2, t.map().coldEntryCount());

            t.map().flush();
            assertTrue(t.map().getData("a").isEmpty());
            assertTrue(t.map().getData("b").isEmpty());
            assertEquals(0, t.map().coldEntryCount());
        }
    }

    @Test
    void captureReadsThroughBothTiers(@TempDir Path dir) {
        try (Tiered t = tiered(dir)) {
            t.map().setData(input("hot", "h"));
            t.map().setData(input("cold", "c"));
            t.map().demote("cold");

            final Map<String, DataVersion> captured = t.map().capture();
            assertEquals("h", new String(captured.get("hot").getData().get("data"), StandardCharsets.UTF_8));
            assertEquals("c", new String(captured.get("cold").getData().get("data"), StandardCharsets.UTF_8));
            assertEquals(1L, captured.get("hot").getVersion());
            assertEquals(2L, captured.get("cold").getVersion());

            final Snapshot state = t.map().captureState();
            assertTrue(state.entries().containsKey("hot"));
            assertTrue(state.entries().containsKey("cold"),
                    "a snapshot built from hot memory alone would drop the cold entry");
        }
    }

    @Test
    void installSnapshot_landsHotAndClearsTheTargetsColdTier(@TempDir Path sourceDir, @TempDir Path targetDir) {
        final Snapshot snapshot;
        try (Tiered source = tiered(sourceDir)) {
            source.map().setData(input("from-cold", "c"));
            source.map().setData(input("from-hot", "h"));
            source.map().demote("from-cold");
            snapshot = source.map().captureState();
        }
        try (Tiered target = tiered(targetDir)) {
            target.map().setData(input("stale", "s"));
            target.map().demote("stale");
            assertEquals(1, target.map().coldEntryCount());

            assertTrue(target.map().installSnapshot(snapshot));
            assertEquals("c", new String(
                    target.map().getData("from-cold").orElseThrow().getData().get("data"), StandardCharsets.UTF_8));
            assertTrue(target.map().getData("stale").isEmpty(), "the installed state replaces prior cold state");
            assertEquals(0, target.map().coldEntryCount());
        }
    }

    @Test
    void keysIncludesColdEntriesExactlyOnce(@TempDir Path dir) {
        try (Tiered t = tiered(dir)) {
            t.map().setData(input("user:1", "v"));
            t.map().setData(input("user:2", "v"));
            t.map().demote("user:2");

            assertEquals(List.of("user:1", "user:2"), t.map().keys("user:*"));
            assertTrue(t.map().getData("user:2").isPresent(), "promote the cold entry");
            assertEquals(List.of("user:1", "user:2"), t.map().keys("user:*"),
                    "hot + cold shadow must enumerate once");
        }
    }

    @Test
    void sweepExpired_reapsHotOnlyAndReapExpiredCold_handlesTheColdTier(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (Tiered t = tiered(dir, clock)) {
            t.map().setData(input("cold-dead", "v"));
            t.map().expireData(new KeyDataExpireInput("cold-dead", Duration.ofMillis(1000L)));
            t.map().demote("cold-dead");
            t.map().setData(input("hot-dead", "v"));
            t.map().expireData(new KeyDataExpireInput("hot-dead", Duration.ofMillis(1000L)));
            t.map().setData(input("live", "v"));
            assertEquals(1, t.map().coldEntryCount());

            clock.advanceMillis(1000L);
            assertEquals(1, t.map().sweepExpired(), "the hot sweep removes only the hot entry");
            assertEquals(1, t.map().coldEntryCount(), "cold reap is a separate, slower cadence");
            assertEquals(1, t.map().reapExpiredCold());
            assertEquals(0, t.map().coldEntryCount());
            assertTrue(t.map().getData("cold-dead").isEmpty());
            assertTrue(t.map().getData("live").isPresent());
        }
    }

    @Test
    void demoteOfAbsentExpiredOrUntiered_returnsFalse(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (Tiered t = tiered(dir, clock)) {
            assertFalse(t.map().demote("absent"));
            t.map().setData(input("key", "v"));
            t.map().expireData(new KeyDataExpireInput("key", Duration.ofMillis(1000L)));
            clock.advanceMillis(1000L);
            assertFalse(t.map().demote("key"), "an expired entry is swept, not demoted");
        }
        final PartitionMap untiered = new PartitionMap(new EventBus(), 4);
        untiered.setData(input("key", "v"));
        assertFalse(untiered.demote("key"));
        assertEquals(0, untiered.coldEntryCount());
        assertTrue(untiered.getData("key").isPresent());
    }

    @Test
    void captureState_doesNotHoldMonitorDuringColdScan(@TempDir Path dir) throws Exception {
        // 128 MB of cold records: a capture scanning them must not block a
        // write. Under the old locked captureState the setData below would
        // queue on the monitor until the scan finished (capture thread dead
        // when the write returns); the watermark path lets it through, and
        // the retry then seals.
        try (Tiered t = tiered(dir)) {
            final int keys = 512;
            final byte[] payload = new byte[256 * 1024];
            Arrays.fill(payload, (byte) 7);
            for (int k = 0; k < keys; k++) {
                t.map().setData(new KeyDataInput("k" + k, Map.of("data", payload)));
                assertTrue(t.map().demote("k" + k));
            }
            assertEquals(keys, t.map().coldEntryCount());
            final long hitsBefore = t.map().watermarkCaptureHits();
            final var captured = new AtomicReference<Snapshot>();
            final var failure = new AtomicReference<Throwable>();
            final Thread capturer = new Thread(() -> {
                try {
                    captured.set(t.map().captureState());
                } catch (Throwable cause) {
                    failure.compareAndSet(null, cause);
                }
            });
            capturer.start();
            Thread.sleep(200L);
            t.map().setData(input("during", "new"));
            assertTrue(capturer.isAlive(), "write must complete while captureState() is still scanning");
            capturer.join(30_000L);
            assertFalse(capturer.isAlive(), "captureState() did not finish");
            if (failure.get() != null) {
                throw new AssertionError("concurrent captureState() failed", failure.get());
            }
            assertTrue(t.map().watermarkCaptureHits() > hitsBefore,
                    "the final capture must seal via the watermark, not the locked fallback");
            for (int k = 0; k < keys; k++) {
                assertTrue(captured.get().entries().containsKey("k" + k));
            }
            assertTrue(captured.get().entries().containsKey("during"));
        }
    }
}
