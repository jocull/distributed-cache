package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Stress for the new verb surface (PERSIST / TTL / PTTL / EXISTS / KEYS / SCAN):
 * four clients hammer a 3-node cluster with a mixed op stream over a shared
 * 256-key space while the main thread kills the leader, restarts it, and
 * partitions a follower. The bars are what the unit tests cannot prove:
 * <ul>
 *   <li>no verb ever fails terminally under churn (retryable NoLeader/timeout
 *       during elections is absorbed by bounded retries, then must be zero);</li>
 *   <li>KEYS/SCAN answers stay sorted, glob-clean and page-bounded while the
 *       keyspace moves under them;</li>
 *   <li>after quiesce, every node agrees on every key, and KEYS and a full SCAN
 *       walk return exactly the locally-present set.</li>
 * </ul>
 */
class CacheVerbsStressTest {
    private static final long WAIT_SECONDS = 30L;
    private static final int KEYSPACE = 256;
    private static final int WORKERS = 4;
    private static final long RUN_MILLIS = 20_000L;

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void mixedVerbWorkloadSurvivesLeaderKillAndPartition() {
        try (ClusterKit kit = new ClusterKit()) {
            kit.awaitLeader("no leader before the workload", WAIT_SECONDS, TimeUnit.SECONDS);
            final List<com.github.jocull.raftcache.lib.topology.NodeAddress> bootstrap = kit.bootstrap();
            final ConcurrentLinkedQueue<String> failures = new ConcurrentLinkedQueue<>();
            final CountDownLatch done = new CountDownLatch(WORKERS);
            final long deadline = System.currentTimeMillis() + RUN_MILLIS;

            for (int w = 0; w < WORKERS; w++) {
                final int worker = w;
                new Thread(() -> {
                    try (RemoteCacheClient client = new RemoteCacheClient(bootstrap)) {
                        final Random random = new Random(42L + worker);
                        final AtomicLong seq = new AtomicLong();
                        while (System.currentTimeMillis() < deadline) {
                            final String key = "verb:" + random.nextInt(KEYSPACE);
                            try {
                                retry(() -> exercise(client, key, random, seq));
                            } catch (RuntimeException failure) {
                                if (failures.size() < 20) {
                                    failures.add("worker " + worker + " on " + key + ": " + failure);
                                }
                            }
                        }
                    } catch (RuntimeException failure) {
                        if (failures.size() < 20) {
                            failures.add("worker " + worker + " client failed: " + failure);
                        }
                    } finally {
                        done.countDown();
                    }
                }, "verb-stress-" + w).start();
            }

            // Chaos: kill the leader and restart it mid-run; partition a follower.
            try {
                TimeUnit.MILLISECONDS.sleep(6_000L);
                final RaftNode leader = kit.awaitLeader("no leader before chaos", WAIT_SECONDS, TimeUnit.SECONDS);
                final int leaderIdx = kit.indexOf(leader);
                // Capture the term BEFORE the kill: hardStop shuts the node's
                // executor down, so a join() on it afterwards never completes.
                final int leaderTerm = leader.getCurrentTermIndex().join().getTerm();
                kit.hardStop(leaderIdx);
                kit.awaitNewLeader(leader, leaderTerm,
                        "no new leader after the kill", WAIT_SECONDS, TimeUnit.SECONDS);
                kit.restart(leaderIdx);
                kit.awaitSingleLeader("cluster did not settle after restart", WAIT_SECONDS, TimeUnit.SECONDS);

                TimeUnit.MILLISECONDS.sleep(5_000L);
                final int followerIdx = kit.followers().isEmpty() ? 0 : kit.indexOf(kit.followers().get(0));
                kit.interrupt(followerIdx);
                TimeUnit.MILLISECONDS.sleep(2_000L);
                kit.restore(followerIdx);
                kit.awaitSingleLeader("cluster did not settle after restore", WAIT_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("chaos thread interrupted", interrupted);
            }

            try {
                assertTrue(done.await(60L, TimeUnit.SECONDS), "workers must finish within the run window");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("test interrupted while joining workers", interrupted);
            }
            assertTrue(failures.isEmpty(), "no verb may fail terminally under churn: " + failures);

            // Quiesce, then verify exact agreement and the enumeration verbs.
            final RaftNode leader = kit.awaitLeader("no leader after the run", WAIT_SECONDS, TimeUnit.SECONDS);
            final int leaderIdx = kit.indexOf(leader);
            kit.awaitAppliedAll(kit.cache(leaderIdx).getLastAppliedIndex(),
                    "nodes must converge after the run", WAIT_SECONDS, TimeUnit.SECONDS);

            final Set<String> present = new HashSet<>();
            for (int i = 0; i < KEYSPACE; i++) {
                final String key = "verb:" + i;
                final boolean first = kit.localHas(0, key);
                for (int n = 1; n < kit.nodeCount(); n++) {
                    assertEquals(first, kit.localHas(n, key), "node " + n + " disagrees on presence of " + key);
                    if (first) {
                        assertArrayEquals(kit.localViewOf(0, key).getData().get("value"),
                                kit.localViewOf(n, key).getData().get("value"),
                                "node " + n + " disagrees on the value of " + key);
                    }
                }
                if (first) {
                    present.add(key);
                }
            }

            try (RemoteCacheClient client = new RemoteCacheClient(kit.bootstrap())) {
                final List<String> keys = client.keys("verb:*").join();
                assertEquals(present, new HashSet<>(keys), "KEYS must return exactly the present set");
                assertTrue(isSorted(keys), "KEYS must be sorted");

                final Set<String> scanned = new HashSet<>();
                String cursor = "0";
                for (int page = 0; page < 100; page++) {
                    final KeyScanResult next = client.scan(cursor, "verb:*", 13).join();
                    assertTrue(next.keys().size() <= 13, "a SCAN page must respect COUNT");
                    assertTrue(isSorted(next.keys()), "a SCAN page must be sorted");
                    assertTrue(scanned.addAll(next.keys()), "SCAN must not return a key twice");
                    cursor = next.nextCursor();
                    if ("0".equals(cursor)) {
                        break;
                    }
                }
                assertEquals("0", cursor, "SCAN must terminate");
                assertEquals(present, scanned, "a full SCAN walk must return exactly the present set");

                for (final String key : present) {
                    assertTrue(client.exists(key).join(), key + " must exist");
                    final long pttl = client.pttl(key).join();
                    assertTrue(pttl == -1L || pttl >= 0L, key + " PTTL must be -1 or >= 0, was " + pttl);
                }
            }
        }
    }

    private static void exercise(RemoteCacheClient client, String key, Random random, AtomicLong seq) {
        final int op = random.nextInt(20);
        if (op < 6) {
            client.put(key, Map.of("value", ("v" + seq.incrementAndGet()).getBytes(StandardCharsets.UTF_8))).join();
        } else if (op < 9) {
            client.expire(key, Duration.ofSeconds(60L)).join();
        } else if (op < 11) {
            client.persist(key).join();
        } else if (op < 13) {
            client.delete(key).join();
        } else if (op < 16) {
            client.get(key).join();
        } else if (op < 17) {
            client.exists(key).join();
        } else if (op < 18) {
            final long pttl = client.pttl(key).join();
            if (pttl < -1L) {
                throw new AssertionError("PTTL below -1 for " + key + ": " + pttl);
            }
        } else if (op < 19) {
            final List<String> keys = client.keys("verb:*").join();
            if (!isSorted(keys) || keys.stream().anyMatch(k -> !k.startsWith("verb:"))) {
                throw new AssertionError("KEYS returned an unsorted or unglobbed set");
            }
        } else {
            final KeyScanResult page = client.scan("0", "verb:*", 7).join();
            if (page.keys().size() > 7 || !isSorted(page.keys())) {
                throw new AssertionError("SCAN page out of bounds or unsorted");
            }
        }
    }

    private static boolean isSorted(List<String> keys) {
        final List<String> sorted = new ArrayList<>(keys);
        sorted.sort(String::compareTo);
        return sorted.equals(keys);
    }

    private interface Op {
        void run();
    }

    private static void retry(Op op) {
        RuntimeException last = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            try {
                op.run();
                return;
            } catch (RuntimeException failure) {
                final Throwable cause = failure.getCause() == null ? failure : failure.getCause();
                if (cause instanceof NoLeaderException || cause instanceof java.util.concurrent.TimeoutException) {
                    last = failure;
                    continue;
                }
                throw failure;
            }
        }
        throw last;
    }
}
