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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Out-of-process S1 of {@code STRESS-CHAOS.md} §6 (line 286) + §9 — "kill the leader
 * mid-steady" over the real OS-process boundary: three separate {@link NodeMain} JVMs on
 * fixed loopback ports (9301–9303, the OOP matrix's reserved range) and the workload as
 * its own {@code ClientMain bench} JVM, with the chaos — a {@code kill -9} of the current
 * leader — fired at 0.60·D of the run. The kill is anchored to the client's <em>first
 * logged line</em> (the moment the driver dispatches), not to the JVM spawn: JVM startup
 * skew is irrelevant to when the chaos lands on the phase timeline.
 *
 * <p>Hard bars (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-S1.txt}):
 * <ol>
 *   <li>a new leader at a term above the killed leader's is elected (liveness);</li>
 *   <li>the two survivors keep serving the pre-converged canary fold byte-identically —
 *       "reads succeed immediately after" the death;</li>
 *   <li>the two survivors commit a post-kill write (quorum liveness) and serve it back;</li>
 *   <li>the run's own ledger closes: work resolved, {@code abandoned=0} (in-flight ops
 *       either ACK with the correct value or fail loudly and retry — no silent loss),
 *       {@code rawViolations=0} (no impossible value);</li>
 *   <li>at-most-one-leader-per-term, mined over every node instance's log.</li>
 * </ol>
 *
 * <p>Soft (reported, never gated — {@code STRESS-CHAOS.md} §8): new leader elected
 * ≤ 5 s after the kill. Cross-process anchoring (log clocks + a spawned JVM) is noisier
 * than the in-JVM twin's in-process timer, so the bound is a reported SLO, not a bar.
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessS1Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessS1Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 30;
    private static final int RATE_OPS_PER_S = 100;

    /** Where the kill lands on the phase timeline: 0.60·D, mid-steady (the §6 row). */
    private static final double KILL_FRACTION = 0.60;

    /** §8 soft SLO: new leader elected ≤ 5 s after the kill — reported, never gated. */
    private static final long NEW_LEADER_SLO_MS = 5_000L;

    /** Liveness / readiness / anchor polling deadlines. */
    private static final long READY_DEADLINE_S = 30;
    private static final long ELECTION_DEADLINE_S = 15;
    private static final long LIVENESS_DEADLINE_S = 20;
    private static final long SERVE_DEADLINE_S = 30;
    private static final long ANCHOR_DEADLINE_MS = 30_000L;

    /** Hard cap for the async bench JVM — its own duration plus bring-up/teardown slack. */
    private static final int HARD_CAP_S = (int) BENCH_SECONDS + 40;

    /** The post-kill fold entry — the survivors commit it while the leader is dead. */
    private static final String POST_KILL_KEY = "oop-s1-postkill";
    private static final String POST_KILL_VALUE = "oop-s1-postkill-fold";

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS) // 2× the ~150 s expected budget
    void s1LeaderKilledMidSteadyAndTheSurvivorsKeepServingTheFold() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        final List<String> failures = new ArrayList<>();
        ProcessCluster.BenchReport report = null;
        try (ProcessCluster cluster = new ProcessCluster("S1", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // The pre-run fold: canaries quorum-committed AND converged on every node —
            // "pre-converged" is part of the bar (the in-JVM twin awaits applied-all too).
            final Map<String, byte[]> fold = seedCanaries(cluster, "oop-s1-canary");
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "pre-run, node-" + port));
            }

            // -- Phase 1: the workload, as its own JVM (the chaos fires mid-run).
            final ProcessCluster.ClientHandle handle = cluster.startClient("s1-bench",
                    "bench", "--duration", String.valueOf(BENCH_SECONDS),
                    "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42");

            // Anchor the chaos to what the client actually logged, not to the JVM spawn.
            long driverStart = -1;
            try {
                driverStart = cluster.awaitFirstLogTimestamp(handle, ANCHOR_DEADLINE_MS);
            } catch (AssertionError e) {
                failures.add("no chaos anchor (first client log line) within " + ANCHOR_DEADLINE_MS
                        + " ms: " + e.getMessage());
            }

            if (driverStart >= 0) {
                // -- Phase 2: kill -9 the current leader at 0.60·D.
                final long killAt = driverStart + (long) (KILL_FRACTION * BENCH_SECONDS * 1000L);
                sleepMillis(Math.max(0L, killAt - ProcessCluster.wallMsOfDay()));
                final ProcessCluster.LeaderEvent leader = cluster.awaitLeader(ELECTION_DEADLINE_S);
                final int victim = leader.port();
                LOGGER.info("S1: kill -9 node-{} (current leader, term {})", victim, leader.term());
                final long killWallMs = ProcessCluster.wallMsOfDay();
                cluster.kill9(victim);
                if (!cluster.awaitDeath(victim, 10)) {
                    throw new AssertionError("S1: node-" + victim + " still alive 10 s after kill -9 (harness fault)");
                }

                // -- Phase 3: a new leader at a term above the victim's (liveness — hard;
                //    the ≤ 5 s bound is the §8 soft SLO, reported only).
                final Optional<ProcessCluster.LeaderEvent> newLeader =
                        awaitNewLeader(cluster, leader.term(), ELECTION_DEADLINE_S);
                if (newLeader.isEmpty()) {
                    failures.add("no new leader elected within " + ELECTION_DEADLINE_S + " s of the kill -9 of node-"
                            + victim + " (liveness)");
                } else {
                    final long electionMs = newLeader.get().tsMs() - killWallMs;
                    if (electionMs > NEW_LEADER_SLO_MS) {
                        LOGGER.warn("S1: soft SLO missed — new leader node-{} (term {}) in {} ms > {} ms (reported only)",
                                newLeader.get().port(), newLeader.get().term(), electionMs, NEW_LEADER_SLO_MS);
                    } else {
                        LOGGER.info("S1: soft SLO met — new leader node-{} (term {}) in {} ms",
                                newLeader.get().port(), newLeader.get().term(), electionMs);
                    }
                }

                // -- Phase 4: the survivors keep serving — reads of the pre-converged fold…
                for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                    if (port == victim) {
                        continue;
                    }
                    failures.addAll(checkNodeServesFold(cluster, port, fold,
                            "survivor node-" + port + " after the kill"));
                }

                // …and commit new work (quorum = the two survivors). The post-kill entry joins the fold.
                final ProcessCluster.ClientInvocation postKill =
                        awaitPut(cluster, "s1-postkill-put", POST_KILL_KEY, POST_KILL_VALUE, LIVENESS_DEADLINE_S);
                if (!postKill.ok()) {
                    failures.add("the two survivors could not commit a write after the kill (quorum liveness): put "
                            + POST_KILL_KEY + " rc=" + postKill.rc() + (postKill.hardTimeout() ? " (hard timeout)" : ""));
                } else {
                    fold.put(POST_KILL_KEY, POST_KILL_VALUE.getBytes(StandardCharsets.UTF_8));
                    for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                        if (port == victim) {
                            continue;
                        }
                        failures.addAll(checkNodeServesFold(cluster, port, fold,
                                "survivor node-" + port + " after the post-kill write"));
                    }
                }
            }

            // -- Phase 5: the workload completes — in-flight ops either ACK (correct value) or fail
            //    loudly and retry, never silently lost — and its own ledger closes.
            final ProcessCluster.ClientInvocation inv = handle.join(HARD_CAP_S);
            if (inv.hardTimeout()) {
                failures.add("the bench hit its hard cap (durability face unevaluable)");
            }
            try {
                report = cluster.benchReportFrom(inv);
                LOGGER.info("S1: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the ledger is unevaluable).
                failures.add("the bench did not complete (S1 bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned writes=" + report.abandoned() + " (S1 bar: zero abandoned writes)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S1 bar: zero)");
                }
            }

            failures.addAll(cluster.leaderPerTermViolations());
            if (!failures.isEmpty()) {
                verifier.fail("S1", cluster, report, failures); // writes target/chaos-dump-S1.txt and throws
            }
        }
    }

    // -----------------------------------------------------------------------
    // Canaries + polling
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
     * racing a re-replication apply or a leader hand-off).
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

    /** Polls a quorum write until it ACKs (or the deadline) — leader discovery may still be settling. */
    private static ProcessCluster.ClientInvocation awaitPut(ProcessCluster cluster, String tag,
                                                            String key, String value, long deadlineSeconds) {
        final long deadline = System.nanoTime() + deadlineSeconds * 1_000_000_000L;
        ProcessCluster.ClientInvocation last = null;
        while (true) {
            last = cluster.runClient(tag, "put", key, value);
            if (last.ok() || System.nanoTime() >= deadline) {
                return last;
            }
            sleepMillis(500);
        }
    }

    /** Polls for the first leadership event strictly above {@code minTerm} (or the deadline). */
    private static Optional<ProcessCluster.LeaderEvent> awaitNewLeader(ProcessCluster cluster, int minTerm,
                                                                       long deadlineSeconds) {
        final long deadline = System.nanoTime() + deadlineSeconds * 1_000_000_000L;
        while (true) {
            final Optional<ProcessCluster.LeaderEvent> ev = cluster.newLeaderAfterTerm(minTerm);
            if (ev.isPresent() || System.nanoTime() >= deadline) {
                return ev;
            }
            sleepMillis(500);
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
