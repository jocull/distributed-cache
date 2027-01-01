package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.MutableClock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the {@link FileColdStore} contract (design/HOT-COLD-TIERING-P1.md):
 * forced puts, version/expiry-guarded reads, invalidate, per-partition
 * rotation, and the discard-on-open rule. The directory is a JUnit
 * {@code @TempDir}, so the tests never touch a shared location.
 */
class FileColdStoreTest {

    private static DataVersion value(long version, String field, byte[] bytes) {
        return new DataVersion(Map.of(field, bytes), version);
    }

    private static void assertDataEquals(DataVersion expected, DataVersion actual) {
        assertEquals(expected.getVersion(), actual.getVersion());
        assertEquals(expected.getExpiresAtEpochMillis(), actual.getExpiresAtEpochMillis());
        assertEquals(expected.getData().keySet(), actual.getData().keySet());
        for (final Map.Entry<String, byte[]> field : expected.getData().entrySet()) {
            assertArrayEquals(field.getValue(), actual.getData().get(field.getKey()), field.getKey());
        }
    }

    private static List<Path> segmentFiles(Path dir) {
        try (var list = Files.list(dir)) {
            return list.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".seg"))
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new IllegalStateException("failed to list " + dir, e);
        }
    }

    @Test
    void putThenGet_roundTripsDataVersionAndExpiry(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            final DataVersion value = new DataVersion(
                    Map.of("data", new byte[]{1, 2, 3}, "meta", new byte[]{9}), 7L, 1_800_000_000_000L);
            store.put(2, "key-1", value);

            final Optional<DataVersion> got = store.get(2, "key-1");
            assertTrue(got.isPresent());
            assertDataEquals(value, got.get());
            assertEquals(1, store.entryCount());
        }
    }

    @Test
    void getOnMissingKeyPartitionOrFreshStore_isEmpty(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            assertTrue(store.get(0, "absent").isEmpty());
            assertEquals(0, store.entryCount());
            store.put(1, "key", value(1L, "data", new byte[]{1}));
            assertTrue(store.get(0, "key").isEmpty(), "the key lives in partition 1, not 0");
            assertTrue(store.get(1, "other").isEmpty());
        }
    }

    @Test
    void overwrite_latestPutWinsAndCountsOnce(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            store.put(0, "key", value(1L, "data", new byte[]{1}));
            store.put(0, "key", value(2L, "data", new byte[]{2, 3}));

            final Optional<DataVersion> got = store.get(0, "key");
            assertTrue(got.isPresent());
            assertDataEquals(value(2L, "data", new byte[]{2, 3}), got.get());
            assertEquals(1, store.entryCount());
        }
    }

    @Test
    void expiredEntry_isAMissAndReaped(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            store.put(0, "key", new DataVersion(Map.of("data", new byte[]{1}), 1L,
                    System.currentTimeMillis() - 1L));

            assertTrue(store.get(0, "key").isEmpty(), "an expired cold entry is never served");
            assertEquals(0, store.entryCount(), "the miss reaps the index entry");
        }
    }

    @Test
    void invalidate_dropsTheColdCopyUntilRePut(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            store.put(0, "key", value(1L, "data", new byte[]{1}));
            store.invalidate(0, "key");
            assertTrue(store.get(0, "key").isEmpty());
            assertEquals(0, store.entryCount());

            store.put(0, "key", value(2L, "data", new byte[]{2}));
            assertDataEquals(value(2L, "data", new byte[]{2}), store.get(0, "key").orElseThrow());
        }
    }

    @Test
    void invalidateAll_dropsEveryPartition(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            store.put(0, "a", value(1L, "data", new byte[]{1}));
            store.put(3, "b", value(1L, "data", new byte[]{2}));
            store.invalidateAll();

            assertTrue(store.get(0, "a").isEmpty());
            assertTrue(store.get(3, "b").isEmpty());
            assertEquals(0, store.entryCount());
        }
    }

    @Test
    void entries_returnsOnlyThePartitionsLiveEntries(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            store.put(0, "a", value(1L, "data", new byte[]{1}));
            store.put(0, "expired", new DataVersion(Map.of("data", new byte[]{1}), 1L,
                    System.currentTimeMillis() - 1L));
            store.put(1, "b", value(1L, "data", new byte[]{2}));

            assertEquals(Map.of("a", value(1L, "data", new byte[]{1})).keySet(),
                    store.entries(0).keySet(), "expired entries are excluded");
            assertDataEquals(value(1L, "data", new byte[]{1}), store.entries(0).get("a"));
            assertEquals(1, store.entries(1).size());
            assertTrue(store.entries(2).isEmpty());
            assertEquals(2, store.entryCount(), "the expired entry is reaped by the scan");
        }
    }

    @Test
    void rotation_rewritesLiveRecordsAndDropsSupersededOnes(@TempDir Path dir) throws IOException {
        // A 120-byte cap fits header + two ~48-byte records; the third put rotates.
        try (FileColdStore store = new FileColdStore(dir, 120L)) {
            store.put(0, "k1", value(1L, "data", new byte[]{1}));
            store.put(0, "k2", value(1L, "data", new byte[]{2}));
            store.put(0, "k3", value(1L, "data", new byte[]{3}));

            assertTrue(segmentFiles(dir).size() >= 1, "rotation leaves live segments");
            assertDataEquals(value(1L, "data", new byte[]{1}), store.get(0, "k1").orElseThrow());
            assertDataEquals(value(1L, "data", new byte[]{2}), store.get(0, "k2").orElseThrow());
            assertDataEquals(value(1L, "data", new byte[]{3}), store.get(0, "k3").orElseThrow());

            // Overwrite k1, then force another rotation: the old k1 record must not resurface.
            store.put(0, "k1", value(2L, "data", new byte[]{9, 9}));
            store.put(0, "k4", value(1L, "data", new byte[]{4}));
            assertDataEquals(value(2L, "data", new byte[]{9, 9}), store.get(0, "k1").orElseThrow());
            for (final Path file : segmentFiles(dir)) {
                assertTrue(Files.size(file) <= 120L + 64L, "every segment stays within the cap plus a record");
            }
        }
    }

    @Test
    void reopen_discardsTheColdTier(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            store.put(0, "key", value(1L, "data", new byte[]{1}));
            assertTrue(store.get(0, "key").isPresent());
        }
        try (FileColdStore reopened = new FileColdStore(dir)) {
            assertTrue(reopened.get(0, "key").isEmpty(),
                    "the cold tier is discarded on open (HOT-COLD-TIERING.md §5)");
            assertEquals(0, reopened.entryCount());
            reopened.put(0, "fresh", value(1L, "data", new byte[]{5}));
            assertTrue(reopened.get(0, "fresh").isPresent());
        }
    }

    @Test
    void corruptRecord_isAMissNotABadServe(@TempDir Path dir) throws IOException {
        try (FileColdStore store = new FileColdStore(dir)) {
            store.put(0, "key", value(1L, "data", new byte[]{1, 2, 3}));
            final Path segment = segmentFiles(dir).get(0);
            final byte[] raw = Files.readAllBytes(segment);
            raw[12] ^= 0xFF; // inside the first record's payload: breaks its CRC
            Files.write(segment, raw);

            assertTrue(store.get(0, "key").isEmpty(), "a corrupt record is never served");
            assertEquals(0, store.entryCount(), "the corrupt index entry is dropped");
        }
    }

    @Test
    void entries_corruptRecord_isAMissAndReaped(@TempDir Path dir) throws IOException {
        try (FileColdStore store = new FileColdStore(dir)) {
            store.put(0, "key", value(1L, "data", new byte[]{1, 2, 3}));
            final Path segment = segmentFiles(dir).get(0);
            final byte[] raw = Files.readAllBytes(segment);
            raw[12] ^= 0xFF; // inside the first record's payload: breaks its CRC
            Files.write(segment, raw);

            assertTrue(store.entries(0).isEmpty(), "a corrupt record is never served");
            assertEquals(0, store.entryCount(), "the corrupt index entry is dropped");
        }
    }

    @Test
    void entries_concurrentWithRotationAndOverwrites_returnsOnlyConsistentLiveSet(@TempDir Path dir)
            throws Exception {
        // Small cap forces a rotation on most puts; every value encodes its
        // own version in its payload byte, so a torn or stale decode shows
        // up as a byte/version mismatch.
        try (FileColdStore store = new FileColdStore(dir, 256L)) {
            final int keys = 10, rounds = 200;
            for (int k = 0; k < keys; k++) {
                store.put(0, "k" + k, value(1L, "data", new byte[]{1}));
            }
            final var start = new java.util.concurrent.CountDownLatch(1);
            final var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            final Thread writer = new Thread(() -> {
                try {
                    start.await();
                    for (int round = 2; round <= rounds + 1; round++) {
                        for (int k = 0; k < keys; k++) {
                            store.put(0, "k" + k, value(round, "data", new byte[]{(byte) round}));
                        }
                    }
                } catch (Throwable cause) {
                    failure.compareAndSet(null, cause);
                }
            });
            final Thread reader = new Thread(() -> {
                try {
                    start.await();
                    for (int i = 0; i < rounds; i++) {
                        for (final Map.Entry<String, DataVersion> entry : store.entries(0).entrySet()) {
                            final byte[] data = entry.getValue().getData().get("data");
                            if (data == null || data.length != 1 || data[0] != (byte) entry.getValue().getVersion()) {
                                throw new AssertionError("torn or stale entry for " + entry.getKey()
                                        + ": version " + entry.getValue().getVersion() + " but data "
                                        + Arrays.toString(data));
                            }
                        }
                    }
                } catch (Throwable cause) {
                    failure.compareAndSet(null, cause);
                }
            });
            writer.start();
            reader.start();
            start.countDown();
            writer.join(30_000L);
            reader.join(30_000L);
            assertFalse(writer.isAlive() || reader.isAlive(), "concurrent capture/rotation did not finish");
            if (failure.get() != null) {
                throw new AssertionError("concurrent entries() failed", failure.get());
            }
            final Map<String, DataVersion> settled = store.entries(0);
            assertEquals(keys, settled.size(), "exactly the live set, no lost or duplicated keys");
            for (int k = 0; k < keys; k++) {
                final DataVersion latest = settled.get("k" + k);
                assertEquals(rounds + 1L, latest.getVersion());
                assertArrayEquals(new byte[]{(byte) (rounds + 1)}, latest.getData().get("data"));
            }
        }
    }

    @Test
    void concurrentPutInvalidateGetChurn_staysConsistent(@TempDir Path dir) throws Exception {
        // Small cap forces a rotation on most puts, so reads race compaction
        // retiring sealed generations; every value encodes its own version in
        // its payload byte, so a torn or stale serve shows up as a mismatch.
        try (FileColdStore store = new FileColdStore(dir, 256L)) {
            final int writers = 4, keysPerWriter = 8, rounds = 200;
            final var start = new java.util.concurrent.CountDownLatch(1);
            final var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            final List<Thread> threads = new java.util.ArrayList<>();
            // One writer per partition over a per-partition key range: versions
            // are monotonic per writer, so the settled state is exactly `rounds`.
            for (int w = 0; w < writers; w++) {
                final int partition = w;
                final Thread t = new Thread(() -> {
                    try {
                        start.await();
                        for (int round = 1; round <= rounds; round++) {
                            for (int k = 0; k < keysPerWriter; k++) {
                                store.put(partition, "k" + k, value(round, "data", new byte[]{(byte) round}));
                            }
                        }
                    } catch (Throwable cause) {
                        failure.compareAndSet(null, cause);
                    }
                });
                threads.add(t);
            }
            final java.util.Random random = new java.util.Random(42L);
            for (int i = 0; i < 2; i++) {
                final Thread t = new Thread(() -> {
                    try {
                        start.await();
                        for (int n = 0; n < rounds * keysPerWriter; n++) {
                            store.invalidate(random.nextInt(writers), "k" + random.nextInt(keysPerWriter));
                        }
                    } catch (Throwable cause) {
                        failure.compareAndSet(null, cause);
                    }
                });
                threads.add(t);
            }
            for (int i = 0; i < 2; i++) {
                final Thread t = new Thread(() -> {
                    try {
                        start.await();
                        for (int n = 0; n < rounds * keysPerWriter; n++) {
                            final Optional<DataVersion> got =
                                    store.get(random.nextInt(writers), "k" + random.nextInt(keysPerWriter));
                            if (got.isPresent()) {
                                final DataVersion v = got.get();
                                final byte[] data = v.getData().get("data");
                                if (data == null || data.length != 1 || data[0] != (byte) v.getVersion()) {
                                    throw new AssertionError("torn or stale serve: version " + v.getVersion()
                                            + " but data " + Arrays.toString(data));
                                }
                            }
                        }
                    } catch (Throwable cause) {
                        failure.compareAndSet(null, cause);
                    }
                });
                threads.add(t);
            }
            for (final Thread t : threads) {
                t.start();
            }
            start.countDown();
            for (final Thread t : threads) {
                t.join(60_000L);
                assertFalse(t.isAlive(), "churn thread did not finish");
            }
            if (failure.get() != null) {
                throw new AssertionError("concurrent churn failed", failure.get());
            }
            // Settled state: every key reads exactly the last version its
            // writer put, and the index agrees.
            for (int w = 0; w < writers; w++) {
                for (int k = 0; k < keysPerWriter; k++) {
                    store.put(w, "k" + k, value(rounds + 1L, "data", new byte[]{(byte) (rounds + 1)}));
                }
            }
            assertEquals(writers * keysPerWriter, store.entryCount(), "exactly the live set, no lost keys");
            for (int w = 0; w < writers; w++) {
                for (int k = 0; k < keysPerWriter; k++) {
                    final DataVersion latest = store.get(w, "k" + k).orElseThrow();
                    assertEquals(rounds + 1L, latest.getVersion());
                    assertArrayEquals(new byte[]{(byte) (rounds + 1)}, latest.getData().get("data"));
                    assertTrue(store.isIndexed(w, "k" + k, rounds + 1L));
                }
            }
        }
    }

    @Test
    void invalidArguments_areRejected(@TempDir Path dir) {
        assertThrows(IllegalArgumentException.class, () -> new FileColdStore((Path) null));
        assertThrows(IllegalArgumentException.class, () -> new FileColdStore(dir, 9L));
        assertThrows(IllegalArgumentException.class, () -> new FileColdStore(dir, 0L));

        try (FileColdStore store = new FileColdStore(dir)) {
            assertThrows(IllegalArgumentException.class, () -> store.put(-1, "key", value(1L, "data", new byte[]{1})));
            assertThrows(IllegalArgumentException.class, () -> store.put(0, null, value(1L, "data", new byte[]{1})));
            assertThrows(IllegalArgumentException.class, () -> store.put(0, "key", null));
            assertThrows(IllegalArgumentException.class, () -> store.put(0, "key", value(-1L, "data", new byte[]{1})));
            assertThrows(IllegalArgumentException.class, () -> store.get(-1, "key"));
            assertThrows(IllegalArgumentException.class, () -> store.get(0, null));
            assertThrows(IllegalArgumentException.class, () -> store.invalidate(0, null));
            assertThrows(IllegalArgumentException.class, () -> store.entries(-1));
            assertEquals(0, store.entryCount(), "rejected puts store nothing");
        }
    }

    @Test
    void sweepExpired_dropsOnlyExpiredIndexEntries(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            final long now = System.currentTimeMillis();
            store.put(0, "live", value(1L, "data", new byte[]{1}));
            store.put(0, "dead", new DataVersion(Map.of("data", new byte[]{1}), 1L, now - 1L));
            store.put(1, "dead-too", new DataVersion(Map.of("data", new byte[]{1}), 1L, now - 1L));

            assertEquals(2, store.sweepExpired(now), "both expired entries are reaped");
            assertEquals(1, store.entryCount());
            assertTrue(store.get(0, "live").isPresent());
            assertTrue(store.get(0, "dead").isEmpty());
            assertEquals(0, store.sweepExpired(now), "a second sweep finds nothing new");
        }
    }

    @Test
    void recordLargerThanTheSegmentCap_stillRoundTrips(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir, 64L * 1024L)) {
            final byte[] payload = new byte[512 * 1024];
            Arrays.fill(payload, (byte) 7);
            store.put(0, "big", value(1L, "data", payload));

            final Optional<DataVersion> got = store.get(0, "big");
            assertTrue(got.isPresent());
            assertArrayEquals(payload, got.get().getData().get("data"));
            assertEquals(1, segmentFiles(dir).size(), "an oversized record lands alone, no rotation loop");
        }
    }

    @Test
    void rotationWithLargeValues_preservesEveryLiveRecord(@TempDir Path dir) throws IOException {
        try (FileColdStore store = new FileColdStore(dir, 256L * 1024L)) {
            store.put(0, "big-1", value(1L, "data", filled(200 * 1024, (byte) 1)));
            store.put(0, "big-2", value(1L, "data", filled(200 * 1024, (byte) 2)));
            store.put(0, "big-3", value(1L, "data", filled(200 * 1024, (byte) 3)));

            for (final Path file : segmentFiles(dir)) {
                assertTrue(Files.size(file) <= 256L * 1024L + 200L * 1024L + 16L,
                        "large records spread across bounded segments: " + file);
            }
            assertArrayEquals(filled(200 * 1024, (byte) 1),
                    store.get(0, "big-1").orElseThrow().getData().get("data"));
            assertArrayEquals(filled(200 * 1024, (byte) 2),
                    store.get(0, "big-2").orElseThrow().getData().get("data"));
            assertArrayEquals(filled(200 * 1024, (byte) 3),
                    store.get(0, "big-3").orElseThrow().getData().get("data"));
        }
    }

    @Test
    void liveSetBeyondTheSegmentCap_spreadsAcrossBoundedSegments(@TempDir Path dir) throws IOException {
        // Regression: rotation used to rewrite the whole partition's live set
        // into one segment, so once live bytes passed the cap every put
        // rewrote everything (the 256 MB stress run: 0.2 MB/s). Compaction
        // is per segment now: live records spread across bounded files.
        try (FileColdStore store = new FileColdStore(dir, 64L * 1024L)) {
            for (int i = 0; i < 40; i++) {
                store.put(0, "k" + i, value(1L, "data", filled(4096, (byte) i)));
            }
            final List<Path> files = segmentFiles(dir);
            assertTrue(files.size() >= 3, "160 KB live over a 64 KB cap must span several segments, got " + files);
            for (final Path file : files) {
                assertTrue(Files.size(file) <= 64L * 1024L + 4096L + 16L,
                        "no segment grows past the cap plus one record: " + file);
            }
            for (int i = 0; i < 40; i++) {
                assertArrayEquals(filled(4096, (byte) i),
                        store.get(0, "k" + i).orElseThrow().getData().get("data"));
            }
        }
    }

    @Test
    void overwriteChurn_keepsTheColdDirectoryBounded(@TempDir Path dir) throws IOException {
        // Regression: two-phase rotation must not let the cold directory grow
        // with total appends. Under pure overwrite churn every pack generation
        // is orphaned the rotation after it is written; the phase-3 reap has
        // to reclaim it, or the file count climbs linearly with the churn.
        final long cap = 64L * 1024L;
        try (FileColdStore store = new FileColdStore(dir, cap)) {
            final int keys = 64;
            final int rounds = 10_000;
            for (int round = 1; round <= rounds; round++) {
                for (int k = 0; k < keys; k++) {
                    store.put(0, "k" + k, value(round, "data", new byte[]{(byte) round}));
                }
            }
            final List<Path> files = segmentFiles(dir);
            assertTrue(files.size() <= 16, "overwrite churn must not accumulate segments, got " + files.size());
            long bytes = 0;
            for (final Path file : files) {
                bytes += Files.size(file);
            }
            assertTrue(bytes <= 8 * cap, "cold directory must stay near the cap under churn: " + bytes);
            for (int k = 0; k < keys; k++) {
                assertEquals(rounds, store.get(0, "k" + k).orElseThrow().getVersion());
            }
        }
    }

    private static byte[] filled(int length, byte fill) {
        final byte[] bytes = new byte[length];
        Arrays.fill(bytes, fill);
        return bytes;
    }

    @Test
    void isIndexed_matchesOnlyTheIndexedVersion(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            assertFalse(store.isIndexed(0, "key", 1L));
            store.put(0, "key", value(1L, "data", new byte[]{1}));
            assertTrue(store.isIndexed(0, "key", 1L));
            assertFalse(store.isIndexed(0, "key", 2L), "a different version is not indexed");
            assertFalse(store.isIndexed(1, "key", 1L), "the key lives in partition 0");
            store.invalidate(0, "key");
            assertFalse(store.isIndexed(0, "key", 1L));
        }
    }

    @Test
    void concurrentPutsAndGets_acrossPartitions_allLand(@TempDir Path dir) throws Exception {
        try (FileColdStore store = new FileColdStore(dir)) {
            final int threads = 4, perThread = 50;
            final var pool = java.util.concurrent.Executors.newFixedThreadPool(threads);
            final var start = new java.util.concurrent.CountDownLatch(1);
            final var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            final java.util.List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int partition = t;
                futures.add(pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < perThread; i++) {
                            store.put(partition, "k" + i, value(i + 1L, "data", new byte[]{(byte) i}));
                        }
                        for (int i = 0; i < perThread; i++) {
                            final var got = store.get(partition, "k" + i);
                            if (got.isEmpty() || got.get().getData().get("data")[0] != (byte) i) {
                                throw new AssertionError("lost or wrong record in partition " + partition);
                            }
                        }
                    } catch (Throwable failureCause) {
                        failure.compareAndSet(null, failureCause);
                    }
                }));
            }
            start.countDown();
            for (final var future : futures) {
                future.get(30L, java.util.concurrent.TimeUnit.SECONDS);
            }
            pool.shutdown();
            if (failure.get() != null) {
                throw new AssertionError("concurrent cold-store worker failed", failure.get());
            }
            assertEquals(threads * perThread, store.entryCount());
        }
    }

    @Test
    void entries_doesNotHoldPartitionLockDuringDecode(@TempDir Path dir) throws Exception {
        // 256 MB of records takes long enough to decode that a put issued
        // mid-scan must complete while entries() is still running — under
        // the old decode-under-lock shape it would block until the scan
        // finished, and the reader thread would already be dead here.
        try (FileColdStore store = new FileColdStore(dir, 512L * 1024 * 1024)) {
            final int keys = 1024;
            for (int k = 0; k < keys; k++) {
                store.put(0, "k" + k, value(1L, "data", filled(256 * 1024, (byte) k)));
            }
            final var captured = new java.util.concurrent.atomic.AtomicReference<Map<String, DataVersion>>();
            final var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            final Thread reader = new Thread(() -> {
                try {
                    captured.set(store.entries(0));
                } catch (Throwable cause) {
                    failure.compareAndSet(null, cause);
                }
            });
            reader.start();
            Thread.sleep(200L);
            store.put(0, "during", value(1L, "data", new byte[]{9}));
            assertTrue(reader.isAlive(), "put must complete while entries() is still decoding");
            reader.join(30_000L);
            assertFalse(reader.isAlive(), "entries() did not finish");
            if (failure.get() != null) {
                throw new AssertionError("concurrent entries() failed", failure.get());
            }
            final Map<String, DataVersion> result = captured.get();
            assertEquals(keys, result.size(), "the index snapshot predates the put: exactly the pre-scan set");
            for (int k = 0; k < keys; k++) {
                assertTrue(result.containsKey("k" + k));
            }
        }
    }

    @Test
    void invalidateIfVersion_dropsOnlyTheIndexedVersion(@TempDir Path dir) {
        try (FileColdStore store = new FileColdStore(dir)) {
            assertFalse(store.invalidateIfVersion(0, "key", 1L), "nothing indexed yet");
            store.put(0, "key", value(1L, "data", new byte[]{1}));
            assertFalse(store.invalidateIfVersion(0, "key", 2L), "a different version survives");
            assertTrue(store.isIndexed(0, "key", 1L));
            store.put(0, "key", value(2L, "data", new byte[]{2}));
            assertTrue(store.invalidateIfVersion(0, "key", 2L), "the indexed version drops");
            assertFalse(store.isIndexed(0, "key", 2L));
        }
    }

    @Test
    void useAfterClose_throwsAndDoubleCloseIsANoOp(@TempDir Path dir) {
        final FileColdStore store = new FileColdStore(dir);
        store.put(0, "key", value(1L, "data", new byte[]{1}));
        store.close();
        store.close();

        assertThrows(IllegalStateException.class, () -> store.get(0, "key"));
        assertThrows(IllegalStateException.class, () -> store.put(0, "key", value(1L, "data", new byte[]{1})));
        assertThrows(IllegalStateException.class, store::entryCount);
    }

    // --- decoded-value cache -------------------------------------------------
    //
    // The cache memoizes validated reads: an IndexEntry is immutable, so while the
    // index points at the same entry the decoded value cannot change. It must be
    // transparent (identical values), bounded (byte cap), and dropped whenever the
    // index moves (overwrite, invalidate, sweep).

    private static final String CACHE_MAX_PROPERTY = "cache.coldDecodedCacheMaxBytes";

    private static FileColdStore uncachedStore(Path dir) {
        return new FileColdStore(dir, 16L * 1024 * 1024, java.time.Clock.systemUTC(), 0L);
    }

    @Test
    void decodedCache_repeatedReadsMemoizeTheValidatedValue(@TempDir Path dir) throws IOException {
        final FileColdStore store = new FileColdStore(dir, 16L * 1024 * 1024,
                java.time.Clock.systemUTC(), 64L * 1024 * 1024);
        try (store) {
            store.put(0, "key", value(1L, "data", new byte[]{1, 2, 3}));

            assertEquals(0L, store.decodedCacheHits(), "nothing cached before the first read");
            assertDataEquals(value(1L, "data", new byte[]{1, 2, 3}), store.get(0, "key").orElseThrow());
            assertEquals(0L, store.decodedCacheHits(), "the first read is a miss");
            assertEquals(1L, store.decodedCacheMisses());

            // The second read is served from the cache: same value, no re-read.
            assertDataEquals(value(1L, "data", new byte[]{1, 2, 3}), store.get(0, "key").orElseThrow());
            assertEquals(1L, store.decodedCacheHits());
            assertEquals(3 + 128, store.decodedCacheBytes(), "payload + per-entry overhead");

            // Memoization semantics: a value cached for an index entry survives
            // corruption of the segment under that same entry — the cold tier is
            // not a durability mechanism (it is rebuilt from the Raft log), so
            // this is not a contract the store promises to police.
            for (final Path segment : segmentFiles(dir)) {
                Files.write(segment, new byte[]{9, 9, 9});
            }
            assertDataEquals(value(1L, "data", new byte[]{1, 2, 3}), store.get(0, "key").orElseThrow());
            assertEquals(2L, store.decodedCacheHits());
        }
    }

    @Test
    void decodedCache_overwriteInvalidationAndSweepDropTheStaleValue(@TempDir Path dir) {
        final FileColdStore store = new FileColdStore(dir, 16L * 1024 * 1024,
                java.time.Clock.systemUTC(), 64L * 1024 * 1024);
        try (store) {
            store.put(0, "key", value(1L, "data", new byte[]{1}));
            assertDataEquals(value(1L, "data", new byte[]{1}), store.get(0, "key").orElseThrow());
            assertEquals(0L, store.decodedCacheHits(), "the first read misses");
            assertDataEquals(value(1L, "data", new byte[]{1}), store.get(0, "key").orElseThrow());
            assertEquals(1L, store.decodedCacheHits(), "the second read hits");

            // Overwrite: the new index entry is a different tag, so the cached
            // value is a miss and the new value is served and cached.
            store.put(0, "key", value(2L, "data", new byte[]{2}));
            assertDataEquals(value(2L, "data", new byte[]{2}), store.get(0, "key").orElseThrow());
            assertDataEquals(value(2L, "data", new byte[]{2}), store.get(0, "key").orElseThrow());

            // Invalidation drops the cached value.
            store.invalidate(0, "key");
            assertTrue(store.get(0, "key").isEmpty());
            assertEquals(0L, store.decodedCacheBytes());

            // A version-guarded invalidation does the same.
            store.put(0, "key", value(3L, "data", new byte[]{3}));
            store.get(0, "key");
            assertTrue(store.invalidateIfVersion(0, "key", 3L));
            assertTrue(store.get(0, "key").isEmpty());
            assertEquals(0L, store.decodedCacheBytes());

            // invalidateAll clears the whole cache.
            store.put(0, "key", value(4L, "data", new byte[]{4}));
            store.get(0, "key");
            assertTrue(store.decodedCacheBytes() > 0);
            store.invalidateAll();
            assertEquals(0L, store.decodedCacheBytes());
            assertTrue(store.get(0, "key").isEmpty());
        }
    }

    @Test
    void decodedCache_entriesSweepHitsOnTheSecondPass(@TempDir Path dir) {
        final FileColdStore store = new FileColdStore(dir, 16L * 1024 * 1024,
                java.time.Clock.systemUTC(), 64L * 1024 * 1024);
        try (store) {
            for (int i = 0; i < 16; i++) {
                store.put(0, "k" + i, value(1L, "data", new byte[]{(byte) i}));
            }

            final Map<String, DataVersion> first = store.entries(0);
            assertEquals(16, first.size());
            assertEquals(0L, store.decodedCacheHits(), "a cold sweep misses everything");

            final Map<String, DataVersion> second = store.entries(0);
            assertEquals(16, second.size());
            assertEquals(16L, store.decodedCacheHits(), "the second sweep is all hits");
            assertEquals(16 * (1 + 128), store.decodedCacheBytes(), "16 cached values, nothing evicted");
            for (final Map.Entry<String, DataVersion> entry : second.entrySet()) {
                assertDataEquals(first.get(entry.getKey()), entry.getValue());
            }
        }
    }

    @Test
    void decodedCache_staysWithinTheByteCap(@TempDir Path dir) {
        // One cached entry costs payload (3 bytes) + the fixed overhead; cap the
        // cache at three entries' worth and verify eviction keeps the bound while
        // every read still returns the right value.
        final long entryBytes = 3L + 128L;
        final FileColdStore store = new FileColdStore(dir, 16L * 1024 * 1024,
                java.time.Clock.systemUTC(), 3 * entryBytes);
        try (store) {
            assertEquals(3 * entryBytes, store.decodedCacheMaxBytes());
            for (int i = 0; i < 8; i++) {
                store.put(0, "k" + i, value(1L, "data", new byte[]{1, 2, 3}));
                assertDataEquals(value(1L, "data", new byte[]{1, 2, 3}), store.get(0, "k" + i).orElseThrow());
                assertTrue(store.decodedCacheBytes() <= 3 * entryBytes,
                        "the bound holds after reading k" + i + ": " + store.decodedCacheBytes());
            }
            assertTrue(store.decodedCacheEvictions() >= 5,
                    "eight entries through a three-entry cap evict: " + store.decodedCacheEvictions());
            // Evicted keys re-read from disk correctly (a miss is never wrong).
            for (int i = 0; i < 8; i++) {
                assertDataEquals(value(1L, "data", new byte[]{1, 2, 3}), store.get(0, "k" + i).orElseThrow());
            }
        }
    }

    @Test
    void decodedCache_disabledWhenTheCapIsZero(@TempDir Path dir) {
        try (final FileColdStore store = uncachedStore(dir)) {
            store.put(0, "key", value(1L, "data", new byte[]{1, 2, 3}));
            assertDataEquals(value(1L, "data", new byte[]{1, 2, 3}), store.get(0, "key").orElseThrow());
            assertDataEquals(value(1L, "data", new byte[]{1, 2, 3}), store.get(0, "key").orElseThrow());
            assertEquals(0L, store.decodedCacheHits());
            assertEquals(0L, store.decodedCacheMisses());
            assertEquals(0L, store.decodedCacheBytes());
            assertEquals(1, store.entries(0).size());
            assertEquals(0L, store.decodedCacheHits(), "disabled caching never records a hit");
        }
    }

    @Test
    void decodedCache_sweepExpiredDropsTheCachedValue(@TempDir Path dir) {
        final MutableClock clock = new MutableClock(java.time.Instant.ofEpochMilli(1_000_000L));
        final FileColdStore store = new FileColdStore(dir, 16L * 1024 * 1024, clock, 64L * 1024 * 1024);
        try (store) {
            store.put(0, "doomed", new DataVersion(Map.of("data", new byte[]{1, 2, 3}), 1L, 2_000_000L));

            // Cached while live...
            assertDataEquals(new DataVersion(Map.of("data", new byte[]{1, 2, 3}), 1L, 2_000_000L),
                    store.get(0, "doomed").orElseThrow());
            assertEquals(3 + 128, store.decodedCacheBytes());

            // ...then expired and swept: the index entry and its cached value
            // both go, and the byte charge follows.
            clock.set(java.time.Instant.ofEpochMilli(3_000_000L));
            assertEquals(1, store.sweepExpired(clock.millis()));
            assertEquals(0L, store.decodedCacheBytes());
            assertTrue(store.get(0, "doomed").isEmpty());
        }
    }

    @Test
    void decodedCacheMaxBytes_readFromTheProperty(@TempDir Path dir) {
        final String previous = System.getProperty(CACHE_MAX_PROPERTY);
        try {
            System.setProperty(CACHE_MAX_PROPERTY, "12345");
            try (final FileColdStore store = new FileColdStore(dir)) {
                assertEquals(12345L, store.decodedCacheMaxBytes());
            }
            System.setProperty(CACHE_MAX_PROPERTY, "not-a-number");
            try (final FileColdStore store = new FileColdStore(dir)) {
                assertEquals(64L * 1024 * 1024, store.decodedCacheMaxBytes(), "invalid falls back to the default");
            }
            System.clearProperty(CACHE_MAX_PROPERTY);
            try (final FileColdStore store = new FileColdStore(dir)) {
                assertEquals(64L * 1024 * 1024, store.decodedCacheMaxBytes());
            }
        } finally {
            if (previous == null) {
                System.clearProperty(CACHE_MAX_PROPERTY);
            } else {
                System.setProperty(CACHE_MAX_PROPERTY, previous);
            }
        }
    }
}
