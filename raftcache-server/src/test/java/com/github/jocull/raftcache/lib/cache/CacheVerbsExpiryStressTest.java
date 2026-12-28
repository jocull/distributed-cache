package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TTL expiry under chaos: the shared {@link MutableClock} advances while four
 * clients churn put/expire/persist/delete, and the leader is killed and
 * restarted mid-run. With a shared clock every node's deadline resolution is
 * deterministic, so after quiescing and advancing past every TTL, all nodes
 * must agree on presence and the enumeration verbs must return exactly the
 * surviving set — expiry must not diverge across replicas, and a PERSIST
 * committed before a deadline must survive it.
 */
class CacheVerbsExpiryStressTest {
    private static final long WAIT_SECONDS = 30L;
    private static final int KEYSPACE = 128;
    private static final int WORKERS = 4;
    private static final long RUN_MILLIS = 16_000L;

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void expiryUnderChaosAgreesClusterWide() {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (ClusterKit kit = new ClusterKit(clock)) {
            kit.awaitLeader("no leader before the workload", WAIT_SECONDS, TimeUnit.SECONDS);
            final List<com.github.jocull.raftcache.lib.topology.NodeAddress> bootstrap = kit.bootstrap();
            final ConcurrentLinkedQueue<String> failures = new ConcurrentLinkedQueue<>();
            final CountDownLatch done = new CountDownLatch(WORKERS);
            final long deadline = System.currentTimeMillis() + RUN_MILLIS;

            for (int w = 0; w < WORKERS; w++) {
                final int worker = w;
                new Thread(() -> {
                    try (RemoteCacheClient client = new RemoteCacheClient(bootstrap)) {
                        final Random random = new Random(7L + worker);
                        final AtomicLong seq = new AtomicLong();
                        while (System.currentTimeMillis() < deadline) {
                            final String key = "exp:" + random.nextInt(KEYSPACE);
                            try {
                                final int op = random.nextInt(10);
                                if (op < 4) {
                                    client.put(key, Map.of("value",
                                            ("v" + seq.incrementAndGet()).getBytes(StandardCharsets.UTF_8))).join();
                                } else if (op < 7) {
                                    client.expire(key, Duration.ofMillis(2000L)).join();
                                } else if (op < 8) {
                                    client.persist(key).join();
                                } else if (op < 9) {
                                    client.delete(key).join();
                                } else {
                                    final long pttl = client.pttl(key).join();
                                    if (pttl < -2L) {
                                        throw new AssertionError("PTTL below -2 for " + key + ": " + pttl);
                                    }
                                }
                            } catch (RuntimeException failure) {
                                if (chainContains(failure, NoLeaderException.class)
                                        || chainContains(failure, java.util.concurrent.TimeoutException.class)) {
                                    continue; // election in flight; the next op retries naturally
                                }
                                if (failures.size() < 20) {
                                    failures.add("worker " + worker + " on " + key + ": " + failure);
                                }
                            }
                        }
                    } finally {
                        done.countDown();
                    }
                }, "expiry-stress-" + w).start();
            }

            // Advance the shared clock while the workload runs, and kill the
            // leader once — deadlines resolve at apply time on every node, so
            // expiry must converge even across the takeover.
            try {
                for (int step = 0; step < 3; step++) {
                    TimeUnit.MILLISECONDS.sleep(2000L);
                    clock.advanceMillis(1000L);
                }
                final RaftNode leader = kit.awaitLeader("no leader before chaos", WAIT_SECONDS, TimeUnit.SECONDS);
                final int leaderIdx = kit.indexOf(leader);
                final int leaderTerm = leader.getCurrentTermIndex().join().getTerm();
                kit.hardStop(leaderIdx);
                kit.awaitNewLeader(leader, leaderTerm, "no new leader after the kill",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                kit.restart(leaderIdx);
                kit.awaitSingleLeader("cluster did not settle after restart", WAIT_SECONDS, TimeUnit.SECONDS);
                assertTrue(done.await(60L, TimeUnit.SECONDS), "workers must finish within the run window");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("chaos thread interrupted", interrupted);
            }
            assertTrue(failures.isEmpty(), "no verb may fail terminally under churn: " + failures);

            // Advance past every TTL ever issued (max 2000ms from apply, plus the
            // steps already taken), then quiesce and verify agreement exactly.
            clock.advanceMillis(60_000L);
            final RaftNode leader = kit.awaitLeader("no leader after the run", WAIT_SECONDS, TimeUnit.SECONDS);
            final int leaderIdx = kit.indexOf(leader);
            kit.awaitAppliedAll(kit.cache(leaderIdx).getLastAppliedIndex(),
                    "nodes must converge after the run", WAIT_SECONDS, TimeUnit.SECONDS);

            final Set<String> present = new HashSet<>();
            for (int i = 0; i < KEYSPACE; i++) {
                final String key = "exp:" + i;
                final boolean first = kit.localHas(0, key);
                for (int n = 1; n < kit.nodeCount(); n++) {
                    assertEquals(first, kit.localHas(n, key), "node " + n + " disagrees on presence of " + key);
                    if (first) {
                        assertEquals(kit.map(0).ttlMillis(key), kit.map(n).ttlMillis(key),
                                "node " + n + " disagrees on the remaining TTL of " + key);
                    }
                }
                if (first) {
                    present.add(key);
                }
            }

            try (RemoteCacheClient client = new RemoteCacheClient(kit.bootstrap())) {
                assertEquals(present, new HashSet<>(client.keys("exp:*").join()),
                        "KEYS after mass expiry must return exactly the surviving set");
                final Set<String> scanned = new HashSet<>();
                String cursor = "0";
                for (int page = 0; page < 100; page++) {
                    final KeyScanResult next = client.scan(cursor, "exp:*", 11).join();
                    scanned.addAll(next.keys());
                    cursor = next.nextCursor();
                    if ("0".equals(cursor)) {
                        break;
                    }
                }
                assertEquals("0", cursor, "SCAN must terminate");
                assertEquals(present, scanned, "a full SCAN walk must return exactly the surviving set");
            }
        }
    }

    private static boolean chainContains(Throwable failure, Class<? extends Throwable> type) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return true;
            }
        }
        return false;
    }
}
