package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Scan-storm validation: a 100k-key keyspace under continuous {@code KEYS} and
 * paged {@code SCAN} load while writers keep committing puts through Raft.
 * The bars are the ones the small-keyspace stress tests cannot prove:
 * <ul>
 *   <li>writers never fail terminally and write-ACK latency stays bounded while
 *       scans saturate the leader;</li>
 *   <li>no spurious election: the same leader, at the same term, survives the storm;</li>
 *   <li>enumeration stays exact: {@code KEYS} returns every seeded key, sorted,
 *       and a full {@code SCAN} walk covers the same set exactly once.</li>
 * </ul>
 * Seeding writes straight into each node's {@code PartitionMap} (identical on all
 * three nodes, as replication would leave them): the storm itself still travels
 * the wire and the Raft commit path, only the 100k-entry fixture bypasses it.
 */
class CacheVerbsScanStormTest {
    private static final long WAIT_SECONDS = 30L;
    private static final int KEYSPACE = 100_000;
    private static final int HOT_KEYS = 1_000;
    private static final long BASELINE_MILLIS = 5_000L;
    private static final long STORM_MILLIS = 15_000L;

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS)
    void scanStormDoesNotStallWritesOrElect() throws Exception {
        try (ClusterKit kit = new ClusterKit()) {
            kit.awaitLeader("no leader before the storm", WAIT_SECONDS, TimeUnit.SECONDS);
            final RaftNode leaderBefore = kit.awaitLeader("no leader", WAIT_SECONDS, TimeUnit.SECONDS);
            final int termBefore = leaderBefore.getCurrentTermIndex().join().getTerm();
            seed(kit);
            final List<com.github.jocull.raftcache.lib.topology.NodeAddress> bootstrap = kit.bootstrap();
            // Pre-storm probe: one KEYS and one SCAN page, quiesced, timed.
            try (RemoteCacheClient probe = new RemoteCacheClient(bootstrap)) {
                final long keysStart = System.nanoTime();
                final List<String> probeKeys = probe.keys("storm:*").join();
                final long keysMs = (System.nanoTime() - keysStart) / 1_000_000;
                final long scanStart = System.nanoTime();
                final KeyScanResult probePage = probe.scan("0", "storm:*", 1_000).join();
                final long scanMs = (System.nanoTime() - scanStart) / 1_000_000;
                System.out.printf("scan-storm probe: KEYS %d keys in %d ms; SCAN page %d keys cursor=%s in %d ms%n",
                        probeKeys.size(), keysMs, probePage.keys().size(), probePage.nextCursor(), scanMs);
            }

            final ConcurrentLinkedQueue<String> failures = new ConcurrentLinkedQueue<>();
            final ConcurrentLinkedQueue<Long> baselineWriteNanos = new ConcurrentLinkedQueue<>();
            final ConcurrentLinkedQueue<Long> stormWriteNanos = new ConcurrentLinkedQueue<>();
            final AtomicLong scans = new AtomicLong();
            final AtomicLong keysCalls = new AtomicLong();

            // Writers run through the whole test; their samples split into a
            // scan-free baseline phase and the storm phase.
            final AtomicBoolean storming = new AtomicBoolean(false);
            final CountDownLatch writersDone = new CountDownLatch(2);
            for (int w = 0; w < 2; w++) {
                final int writer = w;
                new Thread(() -> {
                    try (RemoteCacheClient client = new RemoteCacheClient(bootstrap)) {
                        final AtomicLong seq = new AtomicLong();
                        while (!Thread.currentThread().isInterrupted()) {
                            final String key = String.format("storm:%06d", (writer * 500 + seq.incrementAndGet()) % HOT_KEYS);
                            final long start = System.nanoTime();
                            try {
                                client.put(key, Map.of("value",
                                        ("v" + seq.get()).getBytes(StandardCharsets.UTF_8))).join();
                                (storming.get() ? stormWriteNanos : baselineWriteNanos)
                                        .add(System.nanoTime() - start);
                            } catch (RuntimeException failure) {
                                final Throwable cause = failure.getCause() == null ? failure : failure.getCause();
                                if (!(cause instanceof NoLeaderException
                                        || cause instanceof java.util.concurrent.TimeoutException)) {
                                    if (failures.size() < 20) {
                                        failures.add("writer " + writer + " on " + key + ": " + failure);
                                    }
                                }
                            }
                        }
                    } finally {
                        writersDone.countDown();
                    }
                }, "scan-storm-writer-" + w).start();
            }

            try {
                TimeUnit.MILLISECONDS.sleep(BASELINE_MILLIS);
                storming.set(true);

                // Scanners: one hammers KEYS, two walk SCAN pages end to end.
                final CountDownLatch scannersDone = new CountDownLatch(3);
                for (int s = 0; s < 3; s++) {
                    final int scanner = s;
                    new Thread(() -> {
                        try (RemoteCacheClient client = new RemoteCacheClient(bootstrap)) {
                            while (storming.get()) {
                                try {
                                    if (scanner == 0) {
                                        final List<String> keys = client.keys("storm:*").join();
                                        keysCalls.incrementAndGet();
                                        if (keys.size() != KEYSPACE || !isSorted(keys)) {
                                            failures.add("scanner " + scanner + ": KEYS size=" + keys.size()
                                                    + " sorted=" + isSorted(keys));
                                            break;
                                        }
                                    } else {
                                        String cursor = "0";
                                        for (int page = 0; page < 200; page++) {
                                            final KeyScanResult next = client.scan(cursor, "storm:*", 1_000).join();
                                            scans.incrementAndGet();
                                            if (next.keys().size() > 1_000 || !isSorted(next.keys())) {
                                                failures.add("scanner " + scanner + ": bad page at cursor "
                                                        + cursor + ": " + next.keys().size() + " keys");
                                                break;
                                            }
                                            cursor = next.nextCursor();
                                            if ("0".equals(cursor)) {
                                                break;
                                            }
                                        }
                                        if (!"0".equals(cursor) && failures.isEmpty()) {
                                            failures.add("scanner " + scanner + ": SCAN walk did not terminate");
                                            break;
                                        }
                                    }
                                } catch (RuntimeException failure) {
                                    final Throwable cause = failure.getCause() == null ? failure : failure.getCause();
                                    if (!(cause instanceof NoLeaderException
                                            || cause instanceof java.util.concurrent.TimeoutException)) {
                                        if (failures.size() < 20) {
                                            failures.add("scanner " + scanner + ": " + failure);
                                        }
                                        break;
                                    }
                                }
                            }
                        } finally {
                            scannersDone.countDown();
                        }
                    }, "scan-storm-scanner-" + s).start();
                }

                TimeUnit.MILLISECONDS.sleep(STORM_MILLIS);
                storming.set(false);
                assertTrue(scannersDone.await(60L, TimeUnit.SECONDS), "scanners must wind down");
            } finally {
                storming.set(false);
            }

            // Stop the writers, then assert on the measurements.
            for (final Thread thread : Thread.getAllStackTraces().keySet()) {
                if (thread.getName().startsWith("scan-storm-writer-")) {
                    thread.interrupt();
                }
            }
            assertTrue(writersDone.await(30L, TimeUnit.SECONDS), "writers must wind down");
            assertTrue(failures.isEmpty(), "no verb may fail terminally under the scan storm: " + failures);
            assertTrue(keysCalls.get() > 0, "KEYS must have been exercised");
            assertTrue(scans.get() > 0, "SCAN pages must have been exercised");

            final long baselineP99 = percentile(baselineWriteNanos, 99);
            final long stormP99 = percentile(stormWriteNanos, 99);
            final long stormMax = stormWriteNanos.stream().mapToLong(Long::longValue).max().orElse(0L);
            System.out.printf("scan-storm: baseline writes p99=%d ms (n=%d); storm writes p99=%d ms max=%d ms (n=%d); KEYS calls=%d, SCAN pages=%d%n",
                    baselineP99 / 1_000_000, baselineWriteNanos.size(),
                    stormP99 / 1_000_000, stormMax / 1_000_000, stormWriteNanos.size(),
                    keysCalls.get(), scans.get());
            // The storm burns CPU (each page re-enumerates the keyspace), so write
            // throughput dips — but ACK latency must stay bounded: scans must not
            // stall the raft thread. Before the SCAN_EXECUTOR offload this read ~500 ms.
            assertTrue(stormWriteNanos.size() >= 1_000, "storm phase must sample enough writes");
            assertTrue(stormP99 < 250_000_000L, "storm write p99 must stay bounded, was " + stormP99 / 1_000_000 + " ms");

            // The storm must not have cost an election: same leader, same term.
            kit.awaitSingleLeader("cluster must still have exactly one leader after the storm",
                    WAIT_SECONDS, TimeUnit.SECONDS);
            final RaftNode leaderAfter = kit.awaitLeader("no leader after the storm", WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(leaderBefore, leaderAfter, "the scan storm must not force a leader change");
            assertEquals(termBefore, leaderAfter.getCurrentTermIndex().join().getTerm(),
                    "the scan storm must not advance the term");

            // Exact enumeration, quiesced.
            try (RemoteCacheClient client = new RemoteCacheClient(kit.bootstrap())) {
                final List<String> keys = client.keys("storm:*").join();
                assertEquals(KEYSPACE, keys.size(), "KEYS must return every seeded key");
                assertTrue(isSorted(keys), "KEYS must be sorted");
                final java.util.Set<String> seen = new java.util.HashSet<>();
                String cursor = "0";
                for (int page = 0; page < 200; page++) {
                    final KeyScanResult next = client.scan(cursor, "storm:*", 1_000).join();
                    assertTrue(seen.addAll(next.keys()), "SCAN must not return a key twice");
                    cursor = next.nextCursor();
                    if ("0".equals(cursor)) {
                        break;
                    }
                }
                assertEquals("0", cursor, "SCAN must terminate");
                assertEquals(new java.util.HashSet<>(keys), seen, "SCAN walk must cover exactly the KEYS set");
            }
        }
    }

    private static void seed(ClusterKit kit) {
        final byte[] value = "seed".getBytes(StandardCharsets.UTF_8);
        for (int n = 0; n < kit.nodeCount(); n++) {
            for (int i = 0; i < KEYSPACE; i++) {
                kit.map(n).setData(new KeyDataInput(String.format("storm:%06d", i), Map.of("value", value)));
            }
        }
    }

    private static long percentile(java.util.Collection<Long> samples, int pct) {
        final List<Long> sorted = new ArrayList<>();
        samples.forEach(sorted::add);
        if (sorted.isEmpty()) {
            return 0L;
        }
        sorted.sort(Long::compareTo);
        return sorted.get((int) Math.min(sorted.size() - 1, Math.ceil(pct / 100.0 * sorted.size()) - 1));
    }

    private static boolean isSorted(List<String> keys) {
        final List<String> sorted = new ArrayList<>(keys);
        sorted.sort(String::compareTo);
        return sorted.equals(keys);
    }
}
