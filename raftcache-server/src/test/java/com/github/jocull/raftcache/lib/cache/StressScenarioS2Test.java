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

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Scenario S2 of {@code STRESS-CHAOS.md} §6 (bar row 213) — "a non-leader dies during the
 * burst, the cluster keeps ACKing, and the restarted node re-converges":
 *
 * <ul>
 *   <li>the workload runs the S2 profile — the S0 baseline with a burst: the run's final
 *       10% at 2× rate ({@code --burst 10});</li>
 *   <li>at <b>0.95</b> of the duration (inside the burst window {@code [0.90, 1.0]}) the
 *       {@link ChaosDirector} hard-stops a <em>non-leader</em> slot;</li>
 *   <li><b>the cluster keeps ACKing through the burst and quiesce</b> — concretely via the
 *       §5 bars: the run resolves work, zero abandoned writes, zero impossible values (a
 *       quorum of the leader + the other non-leader still forms without the victim);</li>
 *   <li>a {@code restart(K)} of the victim slot (process-restart semantics: fresh wire
 *       address, empty log, same Raft id) plus quiesce must yield <b>100% convergence</b> —
 *       every live node, victim included, applied to the leader's index and holding the
 *       sound per-key invariant across the entire key space — and at-most-one-leader-
 *       per-term.</li>
 * </ul>
 *
 * <p>Any bar failure — the run bars as well as the §5 fold — leaves
 * {@code target/chaos-dump-S2.txt}: the run bars are funneled through
 * {@link StressVerifier#fail(String, DriverOptions, WorkloadDriver.RunReport, DurabilityLedger, List)}
 * rather than raw assertions, so no S2 miss degrades into a dumpless harness failure.
 */
class StressScenarioS2Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressScenarioS2Test.class);

    private static final long WAIT_SECONDS = 30;

    /** Inside the burst window ({@code --burst 10} = the run's final 10%). */
    private static final double KILL_FRACTION = 0.95;

    /**
     * S2 — see the class javadoc for the bars. Budget: the 30 s run (burst at its tail, the
     * kill inside it) plus bring-up, the victim's restart + convergence, and verification,
     * inside the suite's established wall-clock shape.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1KillNonLeaderDuringBurstKeepsAckingAndRestartConverges() {
        // S2 profile: the S0 baseline minus nothing, plus the 10% burst at 2× rate.
        final DriverOptions options = DriverOptions.fromFlags("--duration", "30s", "--burst", "10");
        final StressVerifier verifier = new StressVerifier();
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("S2: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            // The victim is a non-leader: the first slot that is not the current leader.
            // Read-ordering contract: observe the state, THEN the term paired with that sample.
            final RaftNode leader = cluster.leaders().get(0);
            leader.getNodeState().join();
            final int leaderSlot = cluster.indexOf(leader);
            final int leaderTerm = leader.getCurrentTermIndex().join().getTerm();
            final int victimSlot = leaderSlot == 0 ? 1 : 0;

            final ChaosDirector chaos = new ChaosDirector(options.duration());
            chaos.schedule("S2: hard-stop non-leader slot " + victimSlot + " during the burst", KILL_FRACTION,
                    () -> cluster.hardStop(victimSlot));

            final DurabilityLedger ledger = new DurabilityLedger();
            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            final long anchorNs = System.nanoTime(); // the run's phase anchor, immediately before the barrier
            chaos.start(anchorNs);
            WorkloadDriver.RunReport report;
            try (chaos) {
                report = driver.run();
                // The whole scenario IS the kill: the script must have completed exactly once.
                chaos.awaitFinished("S2: the mid-burst kill did not fire within the run window",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(1, chaos.firedLabels().size(),
                        "S2: exactly one chaos action was scripted and must have fired, got " + chaos.firedLabels());

                // The cluster kept ACKing through the burst and quiesce, victim down — funnel
                // every run bar into one dump + fail, so any S2 bar miss leaves
                // target/chaos-dump-S2.txt (not a dumpless harness assert).
                final List<String> failures = new ArrayList<>();
                if (report.resolvedTotal() == 0) {
                    failures.add("the run resolved no work (report=" + report + ")");
                }
                // Bar 1 — zero abandoned writes (quorum never required the victim).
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
                    verifier.fail("S2", options, report, ledger, failures);
                }

                // restart(K): the victim slot comes back with process-restart semantics and must
                // re-converge to the cluster's state before verification (the §5 bars then fold
                // over all three live slots — 100% convergence including the restarted node).
                cluster.restart(victimSlot);
                cluster.awaitLeader("S2: no leader after the victim's restart", WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(3, cluster.liveNodes().size(),
                        "S2: all three slots must be live for the 100% convergence check, live=" + cluster.liveNodes());

                // Convergence (the restarted node included) is the verifier's job: bar 2 waits for
                // every live slot's Raft commit position to reach the leader's. The applied-index
                // counter cannot be the post-restart signal — restart() rebuilds the survivors'
                // facades and each rebuilt bridge's counter starts at 0 with nothing left to
                // apply — while the commit position moves only when a slot holds the full log and
                // is never reset by a facade swap. The restarted node's thousands-of-entries
                // catch-up (log push or snapshot+tail) can take well longer than a poll slice,
                // which is exactly why the wait polls until every live slot has it.

                // Bars 3–5 — at-most-one-leader-per-term, convergence (victim included), the
                // sound per-key invariant on every node (throws after writing
                // target/chaos-dump-S2.txt on any failure).
                verifier.verify(cluster, ledger, options, report, "S2");
            }

            // Soft SLO — reported, never gated (SCOPE.md #4).
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("S2: soft SLO {} — reported only, not gating", verdict);
            } else {
                LOGGER.info("S2: soft SLO {}", verdict);
            }
        }
    }
}
