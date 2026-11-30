package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Scenario S3 of {@code STRESS-CHAOS.md} §6 (bar row 222) — "seal a non-leader
 * {@code interrupt(K)} for a hold window, then {@code restore(K)}: quorum intact ⇒ commit
 * continues; the sealed node falls behind; on restore it catches up (convergence)":
 *
 * <ul>
 *   <li>the workload runs the S0 profile (30 s steady, 300 ops/s, {@code 6:2:1:1});</li>
 *   <li>at <b>0.60</b> of the duration the {@link ChaosDirector} seals a <em>non-leader</em>
 *       slot two-way (its outbound drops at the door, its inbound is consumed and discarded,
 *       so the leader and the other follower keep a live quorum of 2 of 3);</li>
 *   <li>at <b>0.70</b> it restores the slot (a 10% hold window, ~3 s at this profile);</li>
 *   <li><b>commit continues through the window</b> — concretely via the §5 run bars: the run
 *       resolves work, zero abandoned writes (the quorum never required the sealed node; a
 *       verb mis-routed to it fails retryably and re-targets the leader), zero impossible
 *       values;</li>
 *   <li><b>the sealed node falls behind</b> — measured as its commit lag behind the leader's
 *       at the moment of restore (reported with the outcome, not gated);</li>
 *   <li><b>on restore it catches up</b> — §8 soft SLO: cluster live again incl. catch-up
 *       ≤ 10 s, measured on the chaos thread right after the restore while the run is still
 *       flowing (reported, never gated); the hard convergence bar — every live slot at the
 *       leader's commit position with the sound per-key invariant — is the verifier's fold
 *       over all three live slots after the run.</li>
 * </ul>
 *
 * <p>Seal discipline: the sealed slot STAYS live (its objects run on; only its wire is
 * shut), so {@code awaitCommittedAll} must not be called while it is sealed (its commit
 * position is frozen and the wait would stall) — the catch-up wait inside the restore action
 * starts only after {@code restore()}, and the verifier's fold runs after the run, when both
 * scripted actions have fired. Any bar failure — the run bars as well as the §5 fold — is
 * funneled through {@link StressVerifier#fail(String, DriverOptions, WorkloadDriver.RunReport,
 * DurabilityLedger, List)}, so no S3 miss degrades into a dumpless harness failure: the dump
 * is {@code target/chaos-dump-S3.txt}.
 */
class StressScenarioS3Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressScenarioS3Test.class);

    private static final long WAIT_SECONDS = 30;

    /** Mid-steady, past the ramp, well inside the 30 s run. */
    private static final double SEAL_FRACTION = 0.60;

    /** 10% later: the hold window is ~3 s at this profile. */
    private static final double RESTORE_FRACTION = 0.70;

    /** §8 soft SLO — cluster live again after restore, incl. catch-up. Reported, never gated. */
    private static final long RE_LIVE_BAR_MS = 10_000L;

    /**
     * The bar outcomes latched by the chaos thread (measured while the run is still flowing).
     * {@code victimLagAtRestore < 0} or {@code reLiveMs < 0} = the restore action could not
     * measure (recorded as a miss below / reported, the hard bars are the run bars + the fold).
     */
    private record SealBars(long victimLagAtRestore, long reLiveMs) { }

    /**
     * S3 — see the class javadoc for the bars. Budget: the 30 s run (seal and restore inside
     * it) plus bring-up, the catch-up wait and verification, inside the suite's established
     * wall-clock shape.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1SealNonLeaderForHoldWindowCommitContinuesAndCatchUpConverges() {
        final DriverOptions options = DriverOptions.defaults(); // S0 profile: 30 s, 300 ops/s, 6:2:1:1, K=4096, T=4
        final StressVerifier verifier = new StressVerifier();
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("S3: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            // The victim is a non-leader: the first slot that is not the current leader.
            // Read-ordering contract: observe the state, THEN the term paired with that sample.
            final RaftNode leader = cluster.leaders().get(0);
            leader.getNodeState().join();
            final int leaderSlot = cluster.indexOf(leader);
            final int victimSlot = leaderSlot == 0 ? 1 : 0;

            // Both actions run on the director's ticker thread — while the workload is still
            // flowing — and record-don't-throw (the test-thread funnel dumps + fails on any
            // hard bar miss, so a bar miss never degrades into a dumpless harness crash).
            final AtomicReference<SealBars> bars = new AtomicReference<>();
            final ChaosDirector chaos = new ChaosDirector(options.duration());
            chaos.schedule("S3: seal non-leader slot " + victimSlot + " for a hold window", SEAL_FRACTION, () -> {
                cluster.interrupt(victimSlot);
                // Seal fired: latch with both measurements pending (the restore action fills them).
                bars.set(new SealBars(-1L, -1L));
            });
            chaos.schedule("S3: restore slot " + victimSlot, RESTORE_FRACTION, () -> {
                // "The sealed node falls behind" — its commit lag behind the leader's, read
                // just before the seal is lifted (both sides of the gap are real, live values).
                final long victimCommitted = cluster.node(victimSlot).getCommittedTermIndex().join().getIndex();
                final long leaderCommitted = cluster.node(leaderSlot).getCommittedTermIndex().join().getIndex();
                final long lag = leaderCommitted - victimCommitted;
                final long restoreNs = System.nanoTime();
                cluster.restore(victimSlot);
                // §8 soft SLO: live again (incl. the sealed node's catch-up) — a stable leader
                // plus every live slot's commit position at the leader's. Only measurable AFTER
                // the seal is lifted: the sealed slot's commit position is frozen, so the
                // catch-up wait must not run while the slot is sealed.
                long reLiveMs = -1L;
                try {
                    final RaftNode l = cluster.awaitLeader("S3: no stable leader after restore",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                    final long target = l.getCommittedTermIndex().join().getIndex();
                    cluster.awaitCommittedAll(target, "S3: sealed node did not catch up after restore",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                    reLiveMs = (System.nanoTime() - restoreNs) / 1_000_000L;
                } catch (AssertionError ex) {
                    // Missed (recorded below) — not rethrown: the funnel writes the dump and
                    // fails with the outcome; the hard bars are the run bars and the §5 fold.
                }
                final SealBars b = bars.get();
                bars.set(new SealBars(lag, reLiveMs));
                if (b == null) {
                    LOGGER.warn("S3: the restore action ran before the seal action completed — seal outcome unknown");
                }
            });

            final DurabilityLedger ledger = new DurabilityLedger();
            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            final long anchorNs = System.nanoTime(); // the run's phase anchor, immediately before the barrier
            chaos.start(anchorNs);
            WorkloadDriver.RunReport report;
            try (chaos) {
                report = driver.run();
                // The whole scenario IS the seal + restore: both scripted actions must have fired.
                chaos.awaitFinished("S3: the seal/restore script did not complete within the run window",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(2, chaos.firedLabels().size(),
                        "S3: exactly two chaos actions were scripted (seal, restore) and must have fired, got "
                                + chaos.firedLabels());

                // Funnel every S3 hard bar — the run bars (quorum intact ⇒ commit continues) —
                // into one dump + fail: target/chaos-dump-S3.txt on any bar failure.
                final List<String> failures = new ArrayList<>();
                if (report.resolvedTotal() == 0) {
                    failures.add("the run resolved no work (report=" + report + ")");
                }
                // Bar 1 — zero abandoned writes: the quorum (leader + the other non-leader)
                // never required the sealed node; a verb mis-routed to it fails retryably
                // (the client's per-request timeout) and re-targets the leader.
                if (ledger.abandoned() != 0L) {
                    failures.add("abandoned writes=" + ledger.abandoned() + "; samples="
                            + ledger.abandonedSamples());
                }
                // Bar 2 — zero impossible values on raw readbacks and plain GETs.
                if (ledger.rawViolations() != 0L) {
                    failures.add("impossible values=" + ledger.rawViolations() + "; samples="
                            + ledger.violationSamples());
                }
                if (!failures.isEmpty()) {
                    verifier.fail("S3", options, report, ledger, failures);
                }

                // §5 bars 3–5 — at-most-one-leader-per-term, convergence (all three live slots,
                // the sealed-then-restored one included), the sound per-key invariant (throws
                // after writing target/chaos-dump-S3.txt on any failure). Both scripted
                // actions have fired by now, so no slot is sealed during the fold.
                verifier.verify(cluster, ledger, options, report, "S3");
            }

            // Soft SLOs — reported, never gated (SCOPE.md #4).
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("S3: soft SLO {} — reported only, not gating", verdict);
            } else {
                LOGGER.info("S3: soft SLO {}", verdict);
            }
            final SealBars b = bars.get();
            if (b == null) {
                LOGGER.warn("S3: the seal action left no bar record (see the chaos script log above)");
            } else {
                if (b.reLiveMs() < 0) {
                    LOGGER.warn("S3: cluster was not live again (incl. catch-up) within {} s of the restore "
                            + "(the hard convergence bar is the verifier's fold, reported green or failed above) "
                            + "— reported only, not gating", WAIT_SECONDS);
                } else if (b.reLiveMs() > RE_LIVE_BAR_MS) {
                    LOGGER.warn("S3: cluster live again (incl. catch-up) {} ms after the restore — the §8 "
                            + "soft budget is <= {} ms; reported only, not gating", b.reLiveMs(), RE_LIVE_BAR_MS);
                } else {
                    LOGGER.info("S3: cluster live again (incl. catch-up) {} ms after the restore (<= {} ms budget)",
                            b.reLiveMs(), RE_LIVE_BAR_MS);
                }
                LOGGER.info("S3: sealed node's commit lag behind the leader's at restore time: {} entries",
                        b.victimLagAtRestore());
            }
        }
    }
}
