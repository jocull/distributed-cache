package com.github.jocull.raftcache;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Out-of-process S6 of {@code STRESS-CHAOS.md} §6 (bar row 291) + §9 — the churn soak:
 * "kill a random node → wait → {@code restart} → hold steady → repeat, with an occasional
 * burst overlaid" — the "run it and watch it not break" scenario over the real OS-process
 * boundary (an unclean {@code SIGKILL} and a real JVM rebirth on the same fixed port, which
 * the in-JVM twin's in-process {@code hardStop}/{@code restart} cannot see):
 *
 * <ul>
 *   <li>the workload runs the <b>soak profile</b> as its own {@code ClientMain bench} JVM —
 *       the S0 baseline stretched to a 60 s run with the run's final 10% at 2× rate
 *       ({@code --burst 10}), 100 ops/s, {@code 6:2:1:1} — one run over the whole soak, so
 *       the churn is interleaved with a continuously flowing, then bursting, workload (the
 *       last round's kill lands in the burst window: a kill under the elevated rate);</li>
 *   <li>the churn is R = 3 rounds (fixed in the OOP matrix; the in-JVM suite's
 *       {@code -Dstress.repeat} valve is that suite's) of {@code kill(slot) → hold →
 *       restart(slot)} at fixed fractions of the run's duration — deterministic by
 *       construction (§4: phase fractions, never wall-clock) — with the rounds spread from
 *       just past the ramp (0.12) to the burst window (0.93 / 0.97), so "hold steady" is
 *       the gaps between rounds; the victim of each round is a seeded permutation of the
 *       three slots, so every node is killed and reborn exactly once (a mix of leader and
 *       follower victims — leader-kill is the hardest case, covered head-on by H1);</li>
 *   <li><b>after each round</b> (measured right after the {@code restart}, while the soak is
 *       still flowing): the cluster is back to a leader and there is at most one leader per
 *       term — the round's latched record-don't-throw outcome (a faulting round must never
 *       abort the remaining rounds);</li>
 *   <li><b>across rounds</b>: zero correctness violations — the run's own bars (work
 *       resolved, zero impossible values) plus the §5 bars (at-most-one-leader-per-term,
 *       convergence over the canary fold on every live slot, all three reborn nodes
 *       included) are the durability/convergence word after the soak;</li>
 *   <li>all six chaos actions are evidenced — the kill leaves the process dead
 *       ({@code Process.waitFor}) and the restart leaves it alive ({@code Process.isAlive});</li>
 *   <li>abandoned writes are <b>reported, not gated</b>: a write racing a kill may exhaust
 *       the client budget while its client re-discovers the (freshly elected) leader — the
 *       recorded residual of mid-run restart reachability; the hard correctness bars above
 *       are what the spec gates on (zero impossible values / split brain / fold), and they
 *       hold regardless.</li>
 * </ul>
 *
 * <p>Any hard bar failure — a round's latched outcome, an unevidenced action, the run bars
 * or the §5 fold — is funneled through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-S6.txt}, so no S6 miss degrades into a dumpless harness failure.
 *
 * <p>Soft (reported, never gated — {@code STRESS-CHAOS.md} §8): the run's p99 write-ACK
 * SLO (≤ 250 ms).
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessS6Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessS6Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 60;
    private static final int RATE_OPS_PER_S = 100;
    private static final String BURST_PERCENT = "10"; // the soak profile: the run's final 10% at 2× rate

    /** R = 3 rounds — fixed in the OOP matrix (the in-JVM suite's {@code -Dstress.repeat} valve is that suite's). */
    private static final int ROUNDS = 3;

    /** Fixed seed for the victim permutation — deterministic chaos (§4), same kill order every run. */
    private static final long VICTIM_SEED = 0x5E6D_0003L;

    /**
     * The last round sits inside the burst window ({@code --burst 10} = the run's final 10%):
     * a kill under the elevated rate. The first round starts just past the ramp (first 20%).
     */
    private static final double[] KILL_FRACTIONS = { 0.12, 0.45, 0.93 };

    /** Each round's restart sits in the "hold steady" gap before the next round's kill. */
    private static final double[] RESTART_FRACTIONS = { 0.28, 0.60, 0.97 };

    /** §8 soft SLO: p99 write-ACK ≤ 250 ms — reported, never gated. */
    private static final double P99_SLO_MS = 250.0;

    /** Liveness / readiness / anchor / serve polling deadlines. */
    private static final long READY_DEADLINE_S = 30;
    private static final long ELECTION_DEADLINE_S = 15;
    private static final long SERVE_DEADLINE_S = 30;
    private static final long ANCHOR_DEADLINE_MS = 30_000L;
    private static final long DEATH_DEADLINE_S = 10;

    /** Hard cap for the async bench JVM — its own duration plus bring-up/teardown slack. */
    private static final int HARD_CAP_S = 100;

    /** The canary prefix (outside the driver key space {@code k-0..k-K-1}). */
    private static final String CANARY_PREFIX = "oop-s6-canary";

    /** The per-round bar outcome latched right after the restart (record, don't throw). */
    private record RoundBars(int round, int victimSlot, boolean passed, String detail) {
        static RoundBars ok(int round, int victimSlot) {
            return new RoundBars(round, victimSlot, true, null);
        }

        static RoundBars miss(int round, int victimSlot, String detail) {
            return new RoundBars(round, victimSlot, false, detail);
        }
    }

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS) // 2× the ~250 s expected budget
    void s6ChurnSoakKeepsOneLeaderPerTermAndConvergenceAcrossRounds() throws IOException {
        validateSchedule(KILL_FRACTIONS, RESTART_FRACTIONS);
        final OutProcessVerifier verifier = new OutProcessVerifier();
        final List<String> failures = new ArrayList<>();
        ProcessCluster.BenchReport report = null;
        try (ProcessCluster cluster = new ProcessCluster("S6", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // The pre-run fold: canaries quorum-committed AND converged on every node — so its
            // presence on a REBORN slot after its kill/restart round says "it re-replicated",
            // not "the key raced the restart".
            final Map<String, byte[]> fold = seedCanaries(cluster, CANARY_PREFIX);
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "pre-run, node-" + port));
            }

            // -- Phase 1: the soak profile as its own JVM — 60 s, the final 10% at 2× rate.
            final ProcessCluster.ClientHandle handle = cluster.startClient("s6-bench",
                    "bench", "--duration", String.valueOf(BENCH_SECONDS),
                    "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42",
                    "--burst", BURST_PERCENT);

            // Anchor the chaos to what the client actually logged — the round fractions are
            // then where the spec says, no matter how long the JVM took to start.
            long driverStart = -1;
            try {
                driverStart = cluster.awaitFirstLogTimestamp(handle, ANCHOR_DEADLINE_MS);
            } catch (AssertionError e) {
                failures.add("no chaos anchor (first client log line) within " + ANCHOR_DEADLINE_MS
                        + " ms: " + e.getMessage());
            }

            if (driverStart >= 0) {
                // One victim per round, a seeded PERMUTATION of the three slots (deterministic):
                // every node is killed and reborn exactly once, so the churn spans leader and
                // follower victims (whichever node the election made leader at the moment of the
                // kill) rather than re-picking one slot every round. Every round ends in a
                // restart, so all three slots are up at the start of each round.
                final List<Integer> slots = new ArrayList<>(List.of(PORT_A, PORT_B, PORT_C));
                Collections.shuffle(slots, new Random(VICTIM_SEED));
                final List<RoundBars> bars = new ArrayList<>();
                for (int r = 0; r < ROUNDS; r++) {
                    final int victim = slots.get(r % slots.size());
                    final int round = r + 1;

                    // -- Kill: SIGKILL (unclean — bypasses the shutdown hook; the rebirth on
                    //    the same fixed port is the OOP face H1/S6 exist to see).
                    final long killAt = driverStart + (long) (KILL_FRACTIONS[r] * BENCH_SECONDS * 1000L);
                    sleepMillis(Math.max(0L, killAt - ProcessCluster.wallMsOfDay()));
                    LOGGER.info("S6: round {}/{} — kill slot {}", round, ROUNDS, victim);
                    cluster.kill9(victim);
                    if (!cluster.awaitDeath(victim, DEATH_DEADLINE_S)) {
                        failures.add("the kill action left no bar record: node-" + victim
                                + " is still alive after SIGKILL (kill unevaluable)");
                    }

                    // -- Restart: a real JVM rebirth on the same fixed identity; then the
                    //    round's bar (record, don't throw — a miss must never abort the
                    //    remaining rounds): the cluster is back to a leader and there is no
                    //    split brain, measured while the soak is still flowing.
                    final long restartAt = driverStart + (long) (RESTART_FRACTIONS[r] * BENCH_SECONDS * 1000L);
                    sleepMillis(Math.max(0L, restartAt - ProcessCluster.wallMsOfDay()));
                    LOGGER.info("S6: round {}/{} — restart slot {}", round, ROUNDS, victim);
                    cluster.startNode(victim);
                    if (!cluster.isAlive(victim)) {
                        failures.add("the restart action left no bar record: node-" + victim
                                + " is not alive after the rebirth (restart unevaluable)");
                    }
                    try {
                        cluster.awaitLeader(ELECTION_DEADLINE_S);
                        final List<String> violations = cluster.leaderPerTermViolations();
                        if (!violations.isEmpty()) {
                            throw new AssertionError(String.join("; ", violations));
                        }
                        bars.add(RoundBars.ok(round, victim));
                        LOGGER.info("S6: round {}/{} — back to a leader, at most one leader per term",
                                round, ROUNDS);
                    } catch (AssertionError ex) {
                        bars.add(RoundBars.miss(round, victim, ex.getMessage()));
                        LOGGER.warn("S6: round {}/{} (victim node-{}) — convergence / one-leader-per-term "
                                + "missed: {}", round, ROUNDS, victim, ex.getMessage());
                    }
                }

                // Funnel every S6 hard bar — the per-round bars (measured mid-run) and the
                // actions' evidence — into one dump + fail.
                if (bars.size() != ROUNDS) {
                    failures.add("only " + bars.size() + " of " + ROUNDS
                            + " churn rounds latched a bar record (see the chaos script log above)");
                }
                for (final RoundBars b : bars) {
                    if (!b.passed()) {
                        failures.add("round " + b.round() + "/" + ROUNDS + " (victim slot " + b.victimSlot()
                                + "): convergence / one-leader-per-term missed — " + b.detail());
                    }
                }
            }

            // -- Phase 2: the soak's own ledger closes.
            final ProcessCluster.ClientInvocation inv = handle.join(HARD_CAP_S);
            if (inv.hardTimeout()) {
                failures.add("the bench hit its hard cap (durability face unevaluable)");
            }
            try {
                report = cluster.benchReportFrom(inv);
                LOGGER.info("S6: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the ledger is unevaluable).
                failures.add("the bench did not complete (S6 bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the soak resolved no work (report=" + report.line() + ")");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S6 bar: zero — no "
                            + "impossible value, across all rounds)");
                }
                // Abandoned writes — a write racing a kill may exhaust the client budget while
                // its client re-discovers the (freshly elected) leader.
                LOGGER.info("S6: {} churn round(s) (R={}); abandoned writes={} — a write racing a kill may "
                        + "exhaust the retry budget while its client re-discovers the leader (reported, "
                        + "not gated)", ROUNDS, ROUNDS, report.abandoned());
                // The §8 soft SLO — reported, never gated (SCOPE.md #4).
                if (report.p99Ms() > P99_SLO_MS) {
                    LOGGER.warn("S6: soft SLO missed — p99 ACK {} ms > {} ms (reported only, not gating)",
                            report.p99Ms(), P99_SLO_MS);
                } else {
                    LOGGER.info("S6: soft SLO met — p99 ACK {} ms <= {} ms", report.p99Ms(), P99_SLO_MS);
                }
            }

            // -- Phase 3: every round ended in a restart, so all three slots are live again:
            //    the §5 convergence over the canary fold on every slot (reborn victims
            //    included) is the across-rounds "zero correctness violations" bar.
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                if (!cluster.isAlive(port)) {
                    failures.add("node-" + port + " is not live after the soak — all three slots must be "
                            + "live for the fold");
                }
                failures.addAll(checkNodeServesFold(cluster, port, fold, "node-" + port + " after the soak"));
            }

            // -- Phase 4: the safety net, mined over every process instance, including every
            //    rebirth (at most one leader PER TERM, across the whole churn).
            failures.addAll(cluster.leaderPerTermViolations());

            if (!failures.isEmpty()) {
                verifier.fail("S6", cluster, report, failures); // writes target/chaos-dump-S6.txt and throws
            }
        }
    }

    // -----------------------------------------------------------------------
    // Canaries + polling + schedule
    // -----------------------------------------------------------------------

    /** Three printable canaries + one 256-byte binary canary (the {@code @file} path), seeded. */
    private static Map<String, byte[]> seedCanaries(ProcessCluster cluster, String keyPrefix) throws IOException {
        final Map<String, byte[]> canaries = new LinkedHashMap<>();
        for (int i = 0; i < 3; i++) {
            final String key = keyPrefix + "-" + i;
            final byte[] value = (keyPrefix + "-value-" + i).getBytes(StandardCharsets.UTF_8);
            canaries.put(key, value);
            cluster.put("seed-" + key, key, new String(value, StandardCharsets.UTF_8));
        }
        final String binKey = keyPrefix + "-bin";
        final byte[] bin = new byte[256];
        new Random(42).nextBytes(bin); // deterministic — a reproducible binary canary
        final Path file = cluster.dir().resolve(keyPrefix + "-bin.bin");
        Files.write(file, bin);
        canaries.put(binKey, bin);
        cluster.putFile("seed-" + binKey, binKey, file);
        return canaries;
    }

    /** Fails one bar line per canary the node does not serve byte-identically within the deadline. */
    private static List<String> checkNodeServesFold(ProcessCluster cluster, int port,
                                                    Map<String, byte[]> fold, String who) {
        final List<String> bad = new ArrayList<>();
        for (final Map.Entry<String, byte[]> c : fold.entrySet()) {
            final String expected = ClientMain.renderValue(c.getValue());
            final ProcessCluster.GetResult got = awaitNodeServes(cluster, port, c.getKey(), expected);
            if (!got.ok() || !expected.equals(got.payload())) {
                bad.add(who + " does not serve '" + c.getKey() + "' byte-identically: " + describe(got));
            }
        }
        return bad;
    }

    /**
     * Polls one node process for a canary until it serves the expected payload (or the
     * deadline) — the bar is byte-identity, not first-attempt latency (a read may still be
     * racing a reborn node's re-replication apply after its round).
     */
    private static ProcessCluster.GetResult awaitNodeServes(ProcessCluster cluster, int port,
                                                            String key, String expected) {
        final long deadline = System.nanoTime() + SERVE_DEADLINE_S * 1_000_000_000L;
        ProcessCluster.GetResult last = new ProcessCluster.GetResult(false, false, true, null, -1);
        while (true) {
            last = cluster.getAt("127.0.0.1:" + port, "canary-" + key, key);
            if (last.ok() && expected.equals(last.payload())) {
                return last;
            }
            if (System.nanoTime() >= deadline) {
                return last;
            }
            sleepMillis(500);
        }
    }

    /**
     * The schedule must be strictly alternating and in-bounds: kill(r) &lt; restart(r)
     * &lt; kill(r+1), all in [0, 1) — otherwise a round could restart before its kill fires or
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

    private static String describe(ProcessCluster.GetResult got) {
        return "ok=" + got.ok() + " absent=" + got.absent() + " hardFailure=" + got.hardFailure()
                + " rc=" + got.rc() + (got.ok() ? " payload='" + got.payload() + "'" : "");
    }

    private static void sleepMillis(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while polling", e);
        }
    }
}
