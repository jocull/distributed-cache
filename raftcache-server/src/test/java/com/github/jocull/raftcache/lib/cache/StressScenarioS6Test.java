package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Scenario S6 of {@code STRESS-CHAOS.md} §6 (bar row 236) — the churn soak:
 * "kill a random node → wait → {@code restart} → hold steady → repeat, with an
 * occasional burst overlaid" — the "run it and watch it not break" scenario:
 *
 * <ul>
 *   <li>the workload runs the <b>soak profile</b> — the S0 baseline stretched to a
 *       60 s run with the run's final 10% at 2× rate ({@code --burst 10}); one
 *       {@code WorkloadDriver.run()} over the whole soak, so the churn is interleaved with a
 *       continuously flowing, then bursting, workload (a mid-run burst is not expressible by
 *       the driver, so the burst is the run's tail — which is exactly where the last
 *       round's kill lands, so a kill is exercised under the elevated rate);</li>
 *   <li>the churn is R rounds (R = 3 by default; {@code -Dstress.repeat=1} is the spec's
 *       runner-pressure escape valve, §7) of {@code kill(slot) → hold → restart(slot)} at
 *       fixed fractions of the run's duration — deterministic by construction (§4: phase
 *       fractions, never wall-clock) — with the rounds spread from just past the ramp to the
 *       burst window, so "hold steady" is the gaps between rounds;</li>
 *   <li><b>after each round</b> (measured on the chaos thread right after the
 *       {@code restart}, while the soak is still flowing): the cluster is back to exactly
 *       one leader and there is at most one leader per term — the round's latched
 *       record-don't-throw outcome (S1's funnel pattern);</li>
 *   <li><b>across rounds</b>: zero correctness violations — the run's own bars (work
 *       resolved, zero impossible values) plus the §5 bars (at-most-one-leader-per-term,
 *       convergence, the sound per-key invariant over the entire key space on every live
 *       slot, all three restarted nodes included) are the durability/convergence word after
 *       the soak, with every slot live again;</li>
 *   <li>abandoned writes are <b>reported, not gated</b>: a write racing a kill may exhaust
 *       the driver's retry budget while its client re-discovers the (freshly addressed)
 *       leader — the recorded residual of mid-run restart reachability, printed with a
 *       bounded sample; the hard correctness bars above are what the spec gates on
 *       (zero impossible values / split brain / fold), and they hold regardless.</li>
 * </ul>
 *
 * <p>Any hard bar failure — the per-round bars, the run bars, or the §5 fold — leaves
 * {@code target/chaos-dump-S6.txt}: the mid-run bars are latched by the chaos thread
 * (record, don't throw — a faulting action must never abort the remaining rounds) and
 * funneled through
 * {@link StressVerifier#fail(String, DriverOptions, WorkloadDriver.RunReport, DurabilityLedger, List)}
 * rather than raw assertions, so no S6 miss degrades into a dumpless harness failure.
 */
class StressScenarioS6Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressScenarioS6Test.class);

    private static final long WAIT_SECONDS = 30;

    /** Fixed seed for the victim permutation — deterministic chaos (§4), same kill order every run. */
    private static final long VICTIM_SEED = 0x5E6D_0003L;

    /**
     * The last round sits inside the burst window ({@code --burst 10} = the run's final 10%):
     * a kill under the elevated rate. The first round starts just past the ramp (first 20%).
     */
    private static final double FIRST_KILL = 0.12;
    private static final double LAST_KILL = 0.93;
    private static final double LAST_RESTART = 0.97;

    /** The per-round bar outcome latched by the chaos thread (record, don't throw). */
    private record RoundBars(int round, int victimSlot, boolean passed, String detail) {
        static RoundBars ok(int round, int victimSlot) {
            return new RoundBars(round, victimSlot, true, null);
        }

        static RoundBars miss(int round, int victimSlot, String detail) {
            return new RoundBars(round, victimSlot, false, detail);
        }
    }

    /**
     * S6 — see the class javadoc for the bars. Budget: the 60 s soak (R rounds of
     * kill/hold/restart inside it) plus bring-up, the per-round single-leader waits and the
     * post-soak fold, inside the suite's established wall-clock shape.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1ChurnSoakKeepsOneLeaderPerTermAndConvergenceAcrossRounds() {
        final int repeats = repeatCount();
        // S6 profile: the soak — S0 baseline stretched to 60 s with the final 10% at 2× rate.
        final DriverOptions options = DriverOptions.fromFlags("--duration", "60s", "--burst", "10");
        final double[] killFractions = killFractions(repeats);
        final double[] restartFractions = restartFractions(repeats);
        validateSchedule(killFractions, restartFractions);

        final StressVerifier verifier = new StressVerifier();
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("S6: no leader elected before the soak", WAIT_SECONDS, TimeUnit.SECONDS);

            // One victim per round, a seeded PERMUTATION of the slots (deterministic):
            // every node is killed and reborn exactly once, so the churn spans leader and
            // follower victims (whichever node the election made leader at the moment of the
            // kill) rather than re-picking one slot every round (the old seeded nextInt
            // sequence degenerated to a single slot for the default R = 3). Every round ends
            // in a restart, so all slots are up at the start of each round.
            final List<Integer> slots = new ArrayList<>();
            for (int s = 0; s < cluster.nodeCount(); s++) {
                slots.add(s);
            }
            Collections.shuffle(slots, new Random(VICTIM_SEED));
            final int[] victimSlots = new int[repeats];
            for (int r = 0; r < repeats; r++) {
                victimSlots[r] = slots.get(r % slots.size());
            }

            // The churn script: kill at killFractions[r], restart at restartFractions[r], per
            // round. Schedule order = fire order (the ticker fires due actions in schedule
            // order), so each restart lands after its kill. Both actions run on the chaos
            // thread while the soak is still flowing.
            final List<RoundBars> bars = new CopyOnWriteArrayList<>();
            final ChaosDirector chaos = new ChaosDirector(options.duration());
            for (int r = 0; r < repeats; r++) {
                final int victim = victimSlots[r];
                final int round = r + 1;
                chaos.schedule("S6: round " + round + "/" + repeats + " — kill slot " + victim,
                        killFractions[r], () -> cluster.hardStop(victim));
                chaos.schedule("S6: round " + round + "/" + repeats + " — restart slot " + victim,
                        restartFractions[r], () -> {
                            cluster.restart(victim);
                            // The round's bar (record, don't throw — a miss must never abort the
                            // remaining rounds): the cluster is back to exactly one leader and
                            // there is no split brain, measured while the soak is still flowing.
                            try {
                                cluster.awaitSingleLeader("S6: round " + round + " — no single leader after "
                                        + "restarting slot " + victim, WAIT_SECONDS, TimeUnit.SECONDS);
                                cluster.assertAtMostOneLeaderPerTerm();
                                bars.add(RoundBars.ok(round, victim));
                            } catch (AssertionError ex) {
                                bars.add(RoundBars.miss(round, victim, ex.getMessage()));
                            }
                        });
            }

            final DurabilityLedger ledger = new DurabilityLedger();
            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            final long anchorNs = System.nanoTime(); // the run's phase anchor, immediately before the barrier
            chaos.start(anchorNs);
            WorkloadDriver.RunReport report;
            try (chaos) {
                report = driver.run();
                // The whole scenario IS the churn: every kill and every restart must have fired.
                chaos.awaitFinished("S6: the churn script did not complete within the run window",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(2 * repeats, chaos.firedLabels().size(),
                        "S6: exactly " + (2 * repeats) + " chaos actions were scripted "
                                + "(kill + restart per round × " + repeats + ") and must have fired, got "
                                + chaos.firedLabels());

                // Funnel every S6 hard bar — the per-round bars (measured mid-run) and the run's
                // own — into one dump + fail: target/chaos-dump-S6.txt on any bar failure.
                final List<String> failures = new ArrayList<>();
                if (bars.size() != repeats) {
                    failures.add("only " + bars.size() + " of " + repeats
                            + " churn rounds latched a bar record (see the chaos script log above)");
                }
                for (final RoundBars b : bars) {
                    if (!b.passed()) {
                        failures.add("round " + b.round() + "/" + repeats + " (victim slot " + b.victimSlot()
                                + "): convergence / one-leader-per-term missed — " + b.detail());
                    }
                }
                if (report.resolvedTotal() == 0) {
                    failures.add("the soak resolved no work (report=" + report + ")");
                }
                // Bar — zero impossible values on raw readbacks and plain GETs, across all rounds.
                if (ledger.rawViolations() != 0L) {
                    failures.add("impossible values=" + ledger.rawViolations() + "; samples="
                            + ledger.violationSamples());
                }
                if (!failures.isEmpty()) {
                    verifier.fail("S6", options, report, ledger, failures);
                }

                // Every round ended in a restart, so all three slots are live again: the §5 fold
                // over the entire key space, on every node (restarted ones included), is the
                // across-rounds "zero correctness violations" bar — at-most-one-leader-per-term,
                // convergence, the sound per-key invariant (throws after writing
                // target/chaos-dump-S6.txt on any failure).
                assertEquals(3, cluster.liveNodes().size(),
                        "S6: all three slots must be live for the fold, live=" + cluster.liveNodes());
                verifier.verify(cluster, ledger, options, report, "S6");
            }

            // Soft SLO + the residual report — reported, never gated (SCOPE.md #4).
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("S6: soft SLO {} — reported only, not gating", verdict);
            } else {
                LOGGER.info("S6: soft SLO {}", verdict);
            }
            LOGGER.info("S6: {} churn round(s) (R={}); agg ops/s={}; abandoned writes={} — a write racing a "
                            + "kill may exhaust the retry budget while its client re-discovers the leader "
                            + "(reported, not gated); samples={}",
                    repeats, repeats, String.format("%.1f", report.aggOpsPerSec()),
                    ledger.abandoned(), ledger.abandonedSamples());
        }
    }

    /**
     * The spec's runner-pressure escape valve (§7): R churn rounds, R = 3 by default,
     * {@code -Dstress.repeat=1} under runner pressure.
     */
    private static int repeatCount() {
        final String raw = System.getProperty("stress.repeat", "3");
        final int r;
        try {
            r = Integer.parseInt(raw.trim());
        } catch (NumberFormatException ex) {
            throw new IllegalStateException("-Dstress.repeat must be a positive integer, got '" + raw + "'", ex);
        }
        if (r < 1) {
            throw new IllegalStateException("-Dstress.repeat must be >= 1, got " + r);
        }
        return r;
    }

    /**
     * The kill fractions for R rounds: the last round's kill always lands in the burst window
     * (0.93) and the first just past the ramp (0.12). R = 1 / 2 / 3 use the hand-tuned
     * fractions from the scenario's settled shape; larger R spreads evenly.
     */
    private static double[] killFractions(int repeats) {
        switch (repeats) {
            case 1:
                return new double[] { 0.93 };
            case 2:
                return new double[] { 0.45, 0.93 };
            case 3:
                return new double[] { 0.12, 0.45, 0.93 };
            default:
                break;
        }
        final double[] kills = new double[repeats];
        kills[repeats - 1] = LAST_KILL;
        for (int i = 0; i < repeats - 1; i++) {
            kills[i] = FIRST_KILL + (LAST_KILL - FIRST_KILL) * i / (repeats - 1);
        }
        return kills;
    }

    /**
     * The restart fractions: each round's restart sits in the "hold steady" gap before the next
     * round's kill, and the last round's restart is 0.97 (inside the burst, just after its kill).
     */
    private static double[] restartFractions(int repeats) {
        switch (repeats) {
            case 1:
                return new double[] { 0.97 };
            case 2:
                return new double[] { 0.60, 0.97 };
            case 3:
                return new double[] { 0.28, 0.60, 0.97 };
            default:
                break;
        }
        final double[] kills = killFractions(repeats);
        final double[] restarts = new double[repeats];
        for (int i = 0; i < repeats - 1; i++) {
            restarts[i] = (kills[i] + kills[i + 1]) / 2.0;
        }
        restarts[repeats - 1] = LAST_RESTART;
        return restarts;
    }

    /**
     * The schedule must be strictly alternating and in-bounds: kill(r) &lt; restart(r)
     * &lt; kill(r+1), all in [0, 1] — otherwise a round could restart before its kill fires or
     * two rounds could overlap.
     */
    private static void validateSchedule(double[] kills, double[] restarts) {
        if (kills.length != restarts.length) {
            throw new IllegalStateException("S6: kill/restart fraction arrays differ in length");
        }
        for (int i = 0; i < kills.length; i++) {
            if (kills[i] < 0.0 || kills[i] >= 1.0 || restarts[i] < 0.0 || restarts[i] >= 1.0) {
                throw new IllegalStateException("S6: a churn fraction is out of [0, 1): kills="
                        + java.util.Arrays.toString(kills) + " restarts=" + java.util.Arrays.toString(restarts));
            }
            if (!(kills[i] < restarts[i])) {
                throw new IllegalStateException("S6: round " + (i + 1) + "'s restart (" + restarts[i]
                        + ") must fire after its kill (" + kills[i] + ")");
            }
            if (i + 1 < kills.length && !(restarts[i] < kills[i + 1])) {
                throw new IllegalStateException("S6: round " + (i + 1) + "'s restart (" + restarts[i]
                        + ") must fire before round " + (i + 2) + "'s kill (" + kills[i + 1] + ")");
            }
        }
    }
}
