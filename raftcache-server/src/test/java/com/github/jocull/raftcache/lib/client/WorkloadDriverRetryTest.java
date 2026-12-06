package com.github.jocull.raftcache.lib.client;

import com.github.jocull.raftcache.lib.cache.NoLeaderException;
import com.github.jocull.raftcache.lib.cache.StressCluster;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The driver-level half of the retry contract that
 * {@code RemoteCacheClientTest#t9} pins at the client level. The client contract (t9, green)
 * is: a peer silent past the request timeout surfaces as the client's typed
 * {@link TimeoutException} — carried as the <em>terminal</em> cause under the unchecked
 * wrapper the client's completion path must produce ({@code RemoteCacheClient#unwrap}: a
 * checked cause cannot be thrown from the completion lambdas, so it becomes the cause of an
 * {@code IllegalStateException}, and the javadoc tells callers to walk {@code getCause()}
 * to the terminal cause). The driver's documented contract (class javadoc, "Writes,
 * retries, and the ledger seam") is one step on top: a write failing with a
 * <em>retryable</em> cause — {@link TimeoutException} (peer silent past the request
 * timeout) or {@link NoLeaderException} (discovery found no leader) — is retried with a
 * fresh sequence number, up to {@code maxAttempts}, before it is abandoned.
 *
 * <p>Classification must therefore look at the <em>whole</em> cause chain, not the single
 * frame the driver directly receives: the first post-seal write lands on the client's
 * still-cached leader, so it fails as the wrapped {@code IllegalStateException →
 * TimeoutException} shape, and a single-frame {@code instanceof} sees the wrapper,
 * classifies the timeout as non-retryable, and abandons the op on its <em>first</em>
 * attempt — zero retries against a failure that both contracts above call retryable.
 * (The later post-seal writes surface as the bare {@link NoLeaderException} once the
 * client has lost its leader, and that type is recognized per-frame even by the naive
 * check — so their full attempt budget masks the first op's shortfall in any aggregate
 * retry count.)
 *
 * <p>The test reproduces the silence in production shape: one PUT resolves against the
 * healthy 3-node cluster first (which also sets the client's cached leader and fans its
 * discovery out over the bootstrap list, so no later dial can hang), then
 * <em>all three</em> nodes are sealed two-way ({@link StressCluster#interrupt(int)}):
 * from then on every client→node frame is consumed but never routed and every
 * node→client frame is dropped, so every write attempt ends in the client's request
 * timeout (first op) or a failed discovery (later ops).
 *
 * <p>The discriminating assertion is <em>per-op</em>: each abandoned write is paired
 * with the retries the driver fired for it. One writer thread ⇒ the driver's per-op
 * events arrive strictly in order (an op's retries, then its terminal
 * resolved/abandoned event, before the next op starts), so a counter that
 * accumulates {@code onRetry} and is consumed by the terminal event attributes
 * retries to the op that burned them. A write whose failure chain carries a retryable
 * cause must have been retried at least once before being abandoned; the buggy
 * single-frame classification abandons the wrapped-timeout op with zero.
 */
class WorkloadDriverRetryTest {

    /** One abandoned write: its terminal failure chain plus the retries fired for it. */
    private record AbandonedOp(String key, Throwable last, int retries) {
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void it1AbandonedWriteWithRetryableCauseWasRetried() throws InterruptedException {
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("retry test: a healthy cluster elects a leader before the seal",
                    5, TimeUnit.SECONDS);

            final CountDownLatch firstResolvedPut = new CountDownLatch(1);
            final AtomicInteger pendingRetries = new AtomicInteger();
            final List<AbandonedOp> abandonedOps = Collections.synchronizedList(new ArrayList<>());

            // Short, put-only, single-writer profile: the first op is immediate, the
            // seal lands within the first second, and each post-seal attempt burns at
            // most requestTimeout of wall per op (3 attempts × 250 ms).
            final DriverOptions options = new DriverOptions(
                    Duration.ofSeconds(5),   // duration
                    20,                      // ops/s
                    1, 0, 0, 0,             // mix: put only
                    0L,                      // seed
                    16,                      // keyspace
                    1,                       // threads: one writer, per-op events in order
                    3,                       // maxAttempts
                    0,                       // burst: steady only
                    Duration.ofMillis(250)); // requestTimeout

            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options,
                    new WorkloadDriver.Listener() {
                        @Override
                        public void onResolved(WorkloadDriver.ResolvedOp op) {
                            if (op.verb() == Verb.PUT) {
                                firstResolvedPut.countDown();
                            }
                            // This op's retries are done; never let them bleed into the
                            // next op's attribution.
                            pendingRetries.set(0);
                        }

                        @Override
                        public void onRetry(Verb verb, String key, int attempt, Throwable cause) {
                            pendingRetries.incrementAndGet();
                        }

                        @Override
                        public void onAbandoned(Verb verb, String key, Throwable lastCause) {
                            abandonedOps.add(
                                    new AbandonedOp(key, lastCause, pendingRetries.getAndSet(0)));
                        }
                    });

            // run() blocks for the full duration plus writer drain, so drive it from a
            // separate thread and seal as soon as the first write has resolved.
            final WorkloadDriver.RunReport[] report = new WorkloadDriver.RunReport[1];
            final Thread worker = new Thread(() -> report[0] = driver.run(),
                    "retry-ability-driver");
            worker.start();
            assertTrue(firstResolvedPut.await(10, TimeUnit.SECONDS),
                    "a PUT should resolve against the healthy cluster before any seal");
            for (int i = 0; i < cluster.nodeCount(); i++) {
                cluster.interrupt(i); // every write from here on: silent, so request timeout
            }
            worker.join(30_000L);
            assertFalse(worker.isAlive(), "the driver run should finish once the duration elapses");
            assertNotNull(report[0], "driver.run() produced no report");

            final WorkloadDriver.RunReport rep = report[0];
            assertTrue(rep.resolvedPut() >= 1,
                    "expected at least one resolved PUT against the healthy cluster: " + rep);
            assertTrue(rep.writesAbandoned() >= 1,
                    "expected at least one write to exhaust its attempts after the seal: " + rep);
            assertTrue(rep.writesAbandoned() == abandonedOps.size(),
                    "the listener must see every abandoned write: report=" + rep
                            + " listener saw " + abandonedOps.size());
            assertTrue(rep.rawViolations() == 0,
                    "no impossible value may be observed on any readback: " + rep);

            for (final AbandonedOp op : abandonedOps) {
                final boolean retryableCause =
                        chainContains(op.last(), TimeoutException.class)
                                || chainContains(op.last(), NoLeaderException.class);
                assertTrue(!retryableCause || op.retries() >= 1,
                        "write " + op.key() + " failed with the retryable cause "
                                + describeChain(op.last()) + " but was abandoned after "
                                + op.retries() + " retry(ies). The driver's isRetryable "
                                + "must walk the whole cause chain: the silent-peer "
                                + "timeout is typed by the client (RemoteCacheClient#unwrap) "
                                + "as the terminal cause under an unchecked "
                                + "IllegalStateException wrapper, so a single-frame "
                                + "instanceof sees the wrapper, classifies the timeout as "
                                + "non-retryable and abandons the op on its first attempt");
                assertTrue(chainContains(op.last(), TimeoutException.class)
                                || chainContains(op.last(), NoLeaderException.class),
                        "the abandoned op's cause chain should carry a typed failure "
                                + "(request timeout or NoLeaderException), got "
                                + describeChain(op.last()));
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

    private static String describeChain(Throwable failure) {
        final StringBuilder sb = new StringBuilder();
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (sb.length() > 0) {
                sb.append(" -> ");
            }
            sb.append(cause.getClass().getName());
            if (cause.getMessage() != null) {
                sb.append("(\"").append(cause.getMessage()).append("\")");
            }
        }
        return sb.length() == 0 ? "null" : sb.toString();
    }
}
