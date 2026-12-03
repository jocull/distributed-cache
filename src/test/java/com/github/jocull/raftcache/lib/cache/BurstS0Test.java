package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase P5 of {@code HARDENING-PLAN.md} :181–191 (gap 4) — burst load into the S0
 * profile: the exact S0 profile with {@code burstPercent=20} added, so the run's final
 * 20% (6 s of the 30 s) drives at 2× the steady 300 ops/s. This is the driver's
 * {@code --burst} tail, which no scenario had ever set — a load-shaping leg, not a new
 * property.
 *
 * <p>Bars unchanged from S0 (plan :185) — same verifier, same dump funnel
 * ({@code target/chaos-dump-S0B.txt}), higher peak load:
 * <ol>
 *   <li>zero abandoned writes;</li>
 *   <li>zero impossible values;</li>
 *   <li>at-most-one-leader-per-term;</li>
 *   <li>convergence;</li>
 *   <li>the sound per-key invariant over the entire key space.</li>
 * </ol>
 *
 * <p>Mutation proof: N/A per the plan (:189) — load shaping, not a new property.
 *
 * <p>Soft SLO: p99 write-ACK latency ≤ 250 ms — measured by the run, emitted to the log
 * with its MET/MISSED verdict, never asserted (SCOPE.md #4); a burst tail is exactly the
 * load at which the SLO becomes interesting, so the report line matters most here.
 */
class BurstS0Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(BurstS0Test.class);

    private static final long WAIT_SECONDS = 30;

    /** The S0 profile's burst tail: the run's final 20% at 2× the steady rate. */
    private static final int BURST_PERCENT = 20;

    /**
     * P5 — S0 profile + burst tail; bars per the class javadoc. Budget: the 30 s run
     * (the burst tail does not lengthen it) plus bring-up, quiesce and verification —
     * the same shape as S0's 120 s budget.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void s0WithBurstTailConvergesAndClosesTheLedger() {
        final DriverOptions options = new DriverOptions(
                Duration.ofSeconds(30), // run (S0 profile)
                300,                    // ops/s steady — the final 6 s drives 600
                6, 2, 1, 1,             // mix put:get:delete:expire (S0 profile)
                0L,                     // seed (S0 profile — DriverOptions.defaults())
                4096,                   // key space (S0 profile)
                4,                      // writer threads (S0 profile)
                3,                      // write attempts (S0 profile)
                BURST_PERCENT,          // the P5 addition: final 20% at 2×
                Duration.ofSeconds(2)); // request timeout (S0 profile)
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("S0B: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            final DurabilityLedger ledger = new DurabilityLedger();
            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            final WorkloadDriver.RunReport report = driver.run();
            assertTrue(report.resolvedTotal() > 0, "S0B: the run must have resolved work (report=" + report + ")");

            // Bar 1 — zero abandoned writes (the per-key invariant's soundness premise).
            assertEquals(0L, ledger.abandoned(),
                    "S0B: zero abandoned writes — the no-impossible-value and direction bars are "
                            + "sound only when nothing is given up; samples="
                            + ledger.abandonedSamples());
            // Bar 2 — zero impossible values on raw readbacks and plain GETs.
            assertEquals(0L, ledger.rawViolations(),
                    "S0B: zero impossible values; samples=" + ledger.violationSamples());

            // Bars 3–5 — at-most-one-leader-per-term, convergence, the sound per-key
            // invariant (throws after writing target/chaos-dump-S0B.txt on any failure).
            new StressVerifier().verify(cluster, ledger, options, report, "S0B");

            // Soft SLO — reported, never gated (SCOPE.md #4); the burst tail is where it
            // becomes interesting, so the verdict line matters most in this scenario.
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("S0B: soft SLO {} (burst tail, 2× rate for the final {}%) — reported only, not gating",
                        verdict, BURST_PERCENT);
            } else {
                LOGGER.info("S0B: soft SLO {}", verdict);
            }
        }
    }
}
