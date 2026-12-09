package com.github.jocull.raftcache.lib.client;

import com.github.jocull.raftcache.lib.cache.RemoteCacheClient;
import com.github.jocull.raftcache.lib.cache.StressCluster;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The driver's operator-interrupt contract (the CLI's Ctrl+C path): an interrupt
 * <em>never</em> throws — it unblocks every in-flight writer (their clients are closed,
 * which fails each in-flight request with a typed error; an interrupt alone cannot
 * unblock a {@code join()}), reaps the threads with a bounded join, and returns the
 * PARTIAL report — while leaving the cluster quorate and answering a fresh client.
 */
class WorkloadDriverInterruptTest {

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void interruptMidRunReturnsPartialReportPromptlyAndLeavesTheClusterQuorate() throws Exception {
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("interrupt test: a healthy cluster elects a leader before the run",
                    5, TimeUnit.SECONDS);

            final CountDownLatch resolvedFive = new CountDownLatch(5);
            final WorkloadDriver.Listener listener = new WorkloadDriver.Listener() {
                @Override
                public void onResolved(WorkloadDriver.ResolvedOp op) {
                    resolvedFive.countDown(); // countDown at zero or below is a no-op
                }
            };

            // Put-only, small keyspace, two writers — and a duration no test will ever let
            // elapse: the ONLY way run() may return inside the join bound below is the
            // interrupt contract itself (an uninterrupted 120 s run would exceed it).
            final DriverOptions options = new DriverOptions(
                    Duration.ofSeconds(120), // duration
                    20,                      // ops/s
                    1, 0, 0, 0,             // mix: put only
                    0L,                      // seed
                    16,                      // keyspace
                    2,                       // threads
                    3,                       // maxAttempts
                    0,                       // burst: steady only
                    Duration.ofMillis(250)); // requestTimeout

            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, listener);

            // run() blocks for the full duration plus drain: drive it from a separate thread
            // and interrupt that thread once work is visibly flowing.
            final WorkloadDriver.RunReport[] report = new WorkloadDriver.RunReport[1];
            final RuntimeException[] fault = new RuntimeException[1];
            final Thread worker = new Thread(() -> {
                try {
                    report[0] = driver.run();
                } catch (RuntimeException e) {
                    fault[0] = e;
                }
            }, "interrupt-driver");
            worker.start();
            assertTrue(resolvedFive.await(15, TimeUnit.SECONDS),
                    "at least five PUTs should resolve against the healthy cluster before the interrupt");

            final long interruptAt = System.nanoTime();
            worker.interrupt(); // the operator's Ctrl+C: the command thread wakes, the writers must follow
            worker.join(15_000L);
            final long unwindMs = (System.nanoTime() - interruptAt) / 1_000_000L;
            assertFalse(worker.isAlive(),
                    "driver.run() must return promptly after an operator interrupt (unwind took " + unwindMs + " ms)");
            assertNull(fault[0], "an operator interrupt must never throw:"
                    + (fault[0] == null ? "" : " " + fault[0]));
            assertNotNull(report[0], "driver.run() must return the PARTIAL report on interrupt");

            final WorkloadDriver.RunReport rep = report[0];
            assertTrue(rep.resolvedPut() >= 5,
                    "expected at least five resolved PUTs before the interrupt: " + rep);
            assertTrue(rep.elapsed().compareTo(Duration.ofMinutes(1)) < 0,
                    "the partial run must stop well short of its configured 120 s: " + rep.elapsed());
            assertTrue(rep.rawViolations() == 0, "no impossible value may be observed: " + rep);

            // The cluster must still be quorate and answering a fresh client — the interrupt
            // unwound the run, not the system.
            cluster.awaitLeader("interrupt test: the cluster stays quorate after the interrupt",
                    5, TimeUnit.SECONDS);
            try (RemoteCacheClient probe = new RemoteCacheClient(cluster.bootstrap(), Duration.ofSeconds(2))) {
                probe.put("interrupt-probe", Map.of("f", "ok".getBytes(StandardCharsets.UTF_8)))
                        .get(5, TimeUnit.SECONDS);
                final Optional<KeyDataOutput> back = probe.get("interrupt-probe").get(5, TimeUnit.SECONDS);
                assertTrue(back.isPresent() && back.get().getData() != null
                                && back.get().getData().containsKey("f"),
                        "a fresh client must read back its own write after the interrupt (cluster quorate)");
            }
        }
    }
}
