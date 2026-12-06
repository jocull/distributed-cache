package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.DurabilityLedger;
import com.github.jocull.raftcache.lib.cache.StressCluster;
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
 * Phase P3 guard ({@code HARDENING-PLAN.md}): the driver's "no impossible value" check
 * as a <em>position</em> bar — a read (RAW readback or plain GET) returning a value
 * whose seq is above the max seq this run <em>issued</em> for that key is a value this
 * run never sent for that key and must never be served, under concurrent readers and
 * writers sharing a small key space (the shared keys are what put cross-thread reads
 * against freshly-issued writes on the same key).
 *
 * <p>Bar shape — <em>issued</em> frontier, not ACKed frontier (deviation from the
 * plan's literal wording, documented in {@code WorkloadDriver} §5): on a healthy
 * cluster every served value is committed and every committed value was issued before
 * its client call went out, so the issued frontier makes the check deterministic.
 * Recording the frontier at ACK (the plan's literal shape) races the ACK delivery
 * itself: reads landing between commit and the record would flag values that are
 * fully legal (applied, committed — read-your-own-write), and the plan's own mutation
 * (sleep between ACK and record) is then indistinguishable from the natural window —
 * the bar could not be both deterministic-green and mutation-sensitive.
 *
 * <p>Mutation proof (landed green with the bar): making {@code writePut} encode the
 * value it sends with a seq past the issued frontier — the cluster then serves a
 * value the run never issued — turns this test <em>red</em> ({@code rawViolations >
 * 0} on the affected readbacks/GETs). With the mutation removed the same test is the
 * guard: any regression that serves a value beyond the run's issued seqs (corrupted
 * value, wrong key/value mapping, seq-derivation error) surfaces here.
 */
class ConcurrentReadFrontierTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(ConcurrentReadFrontierTest.class);

    private static final long WAIT_SECONDS = 30;

    /**
     * P3 — zero position-bar violations under shared-key concurrent reads. Budget: the
     * 10 s run plus cluster bring-up, quiesce and teardown; timeout is 2× that.
     */
    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void it1ConcurrentSharedKeyReadsNeverSeeUncommittedSeqs() {
        // Small key space on purpose: 8 keys over 4 writer threads force heavy key
        // sharing, so plain GETs race freshly-ACKed writes on the same key.
        final DriverOptions options = new DriverOptions(
                Duration.ofSeconds(10), // run
                200,                    // ops/s aggregate
                6, 2, 1, 1,             // mix put:get:delete:expire
                42L,                    // deterministic seed
                8,                      // key space (shared keys)
                4,                      // writer threads
                3,                      // write attempts
                0,                      // no burst
                Duration.ofSeconds(2)); // request timeout
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("P3: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            final DurabilityLedger ledger = new DurabilityLedger();
            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            final WorkloadDriver.RunReport report = driver.run();
            assertTrue(report.resolvedTotal() > 0, "P3: the run must have resolved work (report=" + report + ")");
            LOGGER.info("P3: {} resolved ({} abandoned, {} position violations)",
                    report.resolvedTotal(), report.writesAbandoned(), report.rawViolations());

            // Soundness premise — a healthy cluster gives up nothing.
            assertEquals(0L, report.writesAbandoned(),
                    "P3: zero abandoned writes; samples=" + ledger.abandonedSamples());
            // The bar — no read returned a value the run never issued for that key.
            assertEquals(0L, report.rawViolations(),
                    "P3: zero impossible values (seq above the key's issued frontier); samples="
                            + ledger.violationSamples());
        }
    }
}
