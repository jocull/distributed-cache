package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Scenario S0 of {@code STRESS-CHAOS.md} §6 — "mixed workload, healthy cluster": a 30 s
 * deterministic mixed op stream ({@code 6:2:1:1} put:get:delete:expire, K = 4096 keys,
 * T = 4 writer threads) driven by the main-scope {@link WorkloadDriver} against a
 * production-shaped 3-node socket cluster, then verified against the
 * {@link DurabilityLedger} journal.
 *
 * <p>The §5 bars for S0 (all hard; the SLO is soft and reported, {@code SCOPE.md} #4):
 * <ol>
 *   <li><b>zero abandoned writes</b> — the soundness premise under which "every value on
 *       a node traces to a resolved op" (a given-up write may still have committed, which
 *       would make the per-key invariant unsound for that key);</li>
 *   <li><b>zero impossible values</b> — each ACKed put/delete raw-readback and every plain
 *       GET observed a value the run's resolved puts established (the §5 no-impossible-value
 *       form of read-your-own-write under shared keys);</li>
 *   <li><b>at-most-one-leader-per-term</b> — asserted on every poll sample by
 *       {@link StressCluster} and again on the final states; a split-brain fails the sample
 *       that sees it;</li>
 *   <li><b>convergence</b> — all nodes applied to the leader's applied index;</li>
 *   <li><b>the sound per-key invariant over the entire key space</b> (no sampling) — every
 *       live node agrees on (present, value); a present value is one this run's resolved
 *       puts established; and a resolved put with no resolved delete implies presence.</li>
 * </ol>
 *
 * <p>Soft SLO: p99 write-ACK latency ≤ 250 ms — measured by the run, emitted to the log
 * with its MET/MISSED verdict, never asserted.
 */
class StressScenarioS0Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressScenarioS0Test.class);

    private static final long WAIT_SECONDS = 30;

    /**
     * S0 — see the class javadoc for the bars. Budget: the 30 s run plus bring-up,
     * quiesce and verification (the suite baseline is 2:46 and S0 must not regress it).
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1MixedWorkloadConvergesByteExact() {
        final DriverOptions options = DriverOptions.defaults(); // §6 S0 profile: 30 s, 300 ops/s, 6:2:1:1, K=4096, T=4
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("S0: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            final DurabilityLedger ledger = new DurabilityLedger();
            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            final WorkloadDriver.RunReport report = driver.run();
            assertTrue(report.resolvedTotal() > 0, "S0: the run must have resolved work (report=" + report + ")");

            // Bar 1 — zero abandoned writes (the per-key invariant's soundness premise).
            assertEquals(0L, ledger.abandoned(),
                    "S0: zero abandoned writes — the no-impossible-value and direction bars are "
                            + "sound only when nothing is given up; samples="
                            + ledger.abandonedSamples());
            // Bar 2 — zero impossible values on raw readbacks and plain GETs.
            assertEquals(0L, ledger.rawViolations(),
                    "S0: zero impossible values; samples=" + ledger.violationSamples());

            // Bars 3–5 — at-most-one-leader-per-term, convergence, the sound per-key
            // invariant (throws after writing target/chaos-dump-S0.txt on any failure).
            new StressVerifier().verify(cluster, ledger, options, report, "S0");

            // Soft SLO — reported, never gated (SCOPE.md #4).
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("S0: soft SLO {} — reported only, not gating", verdict);
            } else {
                LOGGER.info("S0: soft SLO {}", verdict);
            }
        }
    }
}
