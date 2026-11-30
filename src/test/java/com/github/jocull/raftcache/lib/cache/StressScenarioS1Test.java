package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Scenario S1 of {@code STRESS-CHAOS.md} §6 (bar row 212) — "the cluster keeps working and
 * converges after a leader loss, mid-workload":
 *
 * <ul>
 *   <li>the workload runs the usual S0 profile (30 s, 300 ops/s, {@code 6:2:1:1});</li>
 *   <li>at <b>0.60</b> of the duration (mid-steady, the deterministic phase position) the
 *       {@link ChaosDirector} hard-stops the run's leader slot;</li>
 *   <li><b>the §8 bar (row 246): a new authoritative leader is up within ≤ 5 s of the kill</b>
 *       — checked on the chaos thread <em>right after the kill, while the workload is still
 *       flowing</em> (measured from the instant the kill action began: pessimistically, it
 *       covers the kill's teardown itself on top of the election);</li>
 *   <li><b>reads succeed immediately after</b> — a fresh client on a survivor serving a
 *       pre-converged canary key (seeded outside the driver's key space and applied on every
 *       node before the run), again on the chaos thread at the moment of the loss;</li>
 *   <li>in-flight ops: the driver's retry budget re-issues them — made concrete by the run's
 *       own bars: zero abandoned writes, zero impossible values (the run finishes with the
 *       leader dead and 2 of 3 nodes carrying all state);</li>
 *   <li>the durability bars survive — the usual §5 bars, now over the two live slots
 *       (the verifier's sound per-key invariant, over the two survivors).</li>
 * </ul>
 *
 * <p>Why the bars are checked by the chaos thread and not after {@code run()}: the spec's
 * bars are about the cluster's behavior <em>at the moment of the kill, mid-workload</em>.
 * Waiting for the run to finish would measure the driver's remaining tail (the run ends
 * 12 s after a 0.60 kill), not the election, and could hide a slow re-election inside a
 * passing scenario. The action therefore only <em>records</em> the bar outcomes — it never
 * throws on a bar miss — and the test thread funnels every bar (run bars included) into one
 * {@link StressVerifier#fail(String, DriverOptions, WorkloadDriver.RunReport,
 * DurabilityLedger, List)}: any S1 failure leaves {@code target/chaos-dump-S1.txt}.
 */
class StressScenarioS1Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressScenarioS1Test.class);

    private static final long WAIT_SECONDS = 30;

    /** The §8 bar: a new authoritative leader ≤ 5 s after the kill. */
    private static final long NEW_LEADER_BAR_MS = 5_000L;

    /** Mid-steady: past the ramp, long before the (absent in this profile) burst window. */
    private static final double KILL_FRACTION = 0.60;

    /**
     * The "reads OK immediately after" canary: outside the driver's key space
     * ({@code k-0}..{@code k-K-1}), so it never collides with the fold the verifier checks.
     * Seeded and applied on every node before the run, so its presence on a survivor after
     * the kill says "reads are served", not "the key raced the kill".
     */
    private static final String CANARY_KEY = "s1-canary";
    private static final byte[] CANARY_VALUE = "s1-canary-value".getBytes(StandardCharsets.UTF_8);

    /** Budget for the post-kill canary read (the bar is that the read succeeds, not its latency). */
    private static final long CANARY_READ_WAIT_SECONDS = 5;

    /**
     * The bar outcomes latched by the chaos thread (measured while the run is still flowing).
     * {@code newLeaderSlot < 0} = no new higher-term leader within the action's budget.
     */
    private record KillBars(int newLeaderSlot, long newLeaderElapsedMs, boolean canaryServed) { }

    /**
     * S1 — see the class javadoc for the bars. Budget: the 30 s run (with the kill inside it)
     * plus bring-up, the ≤ 5 s election bar, quiesce and verification, inside the suite's
     * established wall-clock shape.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1KillLeaderMidSteadyEletsNewLeaderInFiveSecondsAndFoldSurvives() {
        final DriverOptions options = DriverOptions.defaults(); // S0 profile: 30 s, 300 ops/s, 6:2:1:1, K=4096, T=4
        final StressVerifier verifier = new StressVerifier();
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("S1: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            // The victim: the leader slot and the term that must be superseded.
            // Read-ordering contract: observe the state, THEN the term paired with that sample.
            final RaftNode preLeader = cluster.leaders().get(0);
            preLeader.getNodeState().join();
            final int preLeaderSlot = cluster.indexOf(preLeader);
            final int preLeaderTerm = preLeader.getCurrentTermIndex().join().getTerm();
            final int survivorSlot = preLeaderSlot == 0 ? 1 : 0;

            // The canary, fully converged before everything starts (the leader leg included).
            final long canaryIndex;
            try {
                canaryIndex = cluster.cache(preLeaderSlot)
                        .put(CANARY_KEY, Map.of(WorkloadDriver.VALUE_FIELD, CANARY_VALUE))
                        .get(WAIT_SECONDS, TimeUnit.SECONDS)
                        .getTermIndex().getIndex();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("S1: interrupted while seeding the canary", ex);
            } catch (java.util.concurrent.ExecutionException ex) {
                throw new IllegalStateException("S1: the canary put did not resolve", ex);
            } catch (java.util.concurrent.TimeoutException ex) {
                throw new IllegalStateException("S1: the canary put timed out", ex);
            }
            cluster.awaitAppliedAll(canaryIndex,
                    "S1: the canary did not converge on every node before the workload",
                    WAIT_SECONDS, TimeUnit.SECONDS);

            // The chaos action runs on the director's ticker thread — while the workload is still
            // flowing — and latches each bar's outcome (record, don't throw: the test-thread
            // funnel dumps + fails, so a bar miss never degrades into a dumpless harness crash).
            final AtomicReference<KillBars> bars = new AtomicReference<>();
            final ChaosDirector chaos = new ChaosDirector(options.duration());
            chaos.schedule("S1: hard-stop leader slot " + preLeaderSlot + " mid-steady", KILL_FRACTION, () -> {
                final long killNs = System.nanoTime();
                cluster.hardStop(preLeaderSlot);
                // §8 bar — a new higher-term leader, measured from the kill's start.
                RaftNode newLeader = null;
                try {
                    newLeader = cluster.awaitNewLeader(preLeader, preLeaderTerm,
                            "S1: no new higher-term leader elected after the kill",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                } catch (AssertionError ex) {
                    // No new leader within budget — the bar is missed (recorded below); not
                    // rethrown: the funnel writes the dump and fails with the outcome.
                }
                // "Reads OK immediately after" — a fresh client, single survivor bootstrap,
                // serving the pre-converged canary (local-serving: the survivor answers).
                boolean canaryServed;
                try (RemoteCacheClient canary = new RemoteCacheClient(
                        List.of(cluster.node(survivorSlot).getNodeAddress()))) {
                    canaryServed = canary.get(CANARY_KEY)
                            .get(CANARY_READ_WAIT_SECONDS, TimeUnit.SECONDS)
                            .isPresent();
                } catch (Exception ex) {
                    canaryServed = false; // the read failed — the bar is missed
                }
                final long elapsedMs = (System.nanoTime() - killNs) / 1_000_000L;
                bars.set(new KillBars(newLeader == null ? -1 : cluster.indexOf(newLeader),
                        elapsedMs, canaryServed));
            });

            final DurabilityLedger ledger = new DurabilityLedger();
            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            final long anchorNs = System.nanoTime(); // the run's phase anchor, immediately before the barrier
            chaos.start(anchorNs);
            WorkloadDriver.RunReport report;
            try (chaos) {
                report = driver.run();
                // The whole scenario IS the kill: the script must have completed exactly once.
                chaos.awaitFinished("S1: the mid-steady kill did not fire within the run window",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(1, chaos.firedLabels().size(),
                        "S1: exactly one chaos action was scripted and must have fired, got " + chaos.firedLabels());

                // Funnel every S1 bar — the chaos-thread bars (measured mid-run) and the run's own
                // — into one dump + fail: target/chaos-dump-S1.txt on any bar failure.
                final List<String> failures = new ArrayList<>();
                final KillBars b = bars.get();
                if (b == null) {
                    failures.add("the kill action did not complete (see the chaos script log above)");
                } else {
                    if (b.newLeaderSlot() < 0) {
                        failures.add("no new higher-term leader elected within " + WAIT_SECONDS + " s of the kill"
                                + " — the §8 bar is a new leader <= " + NEW_LEADER_BAR_MS + " ms");
                    } else if (b.newLeaderElapsedMs() > NEW_LEADER_BAR_MS) {
                        failures.add("new leader (node slot " + b.newLeaderSlot() + ") elected "
                                + b.newLeaderElapsedMs() + " ms after the kill — the §8 bar is <= "
                                + NEW_LEADER_BAR_MS + " ms");
                    }
                    if (!b.canaryServed()) {
                        failures.add("reads did not succeed immediately after the leader loss — canary '"
                                + CANARY_KEY + "' (converged before the run) was not served by survivor"
                                + " slot " + survivorSlot);
                    }
                }
                if (report.resolvedTotal() == 0) {
                    failures.add("the run resolved no work (report=" + report + ")");
                }
                // Zero abandoned writes — the fold is sound only when nothing is given up.
                if (ledger.abandoned() != 0L) {
                    failures.add("abandoned writes=" + ledger.abandoned() + "; samples="
                            + ledger.abandonedSamples());
                }
                // Zero impossible values on raw readbacks and plain GETs.
                if (ledger.rawViolations() != 0L) {
                    failures.add("impossible values=" + ledger.rawViolations() + "; samples="
                            + ledger.violationSamples());
                }
                if (!failures.isEmpty()) {
                    verifier.fail("S1", options, report, ledger, failures);
                }

                // Bars 1–3 — at-most-one-leader-per-term (live slots), convergence, the
                // sound per-key invariant across both survivors (throws after writing
                // target/chaos-dump-S1.txt on any failure).
                verifier.verify(cluster, ledger, options, report, "S1");
            }

            // Soft SLO — reported, never gated (SCOPE.md #4).
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("S1: soft SLO {} — reported only, not gating", verdict);
            } else {
                LOGGER.info("S1: soft SLO {}", verdict);
            }
        }
    }
}
