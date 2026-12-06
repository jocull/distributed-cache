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
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Out-of-process S2 of {@code STRESS-CHAOS.md} §6 (line 287) + §9 — "kill a non-leader
 * during the burst" over the real OS-process boundary: three separate {@link NodeMain}
 * JVMs on fixed loopback ports (9301–9303, the OOP matrix's reserved range) and the
 * workload as its own {@code ClientMain bench} JVM with {@code --burst 10}. The chaos —
 * a {@code kill -9} of a <em>non-leader</em> — fires at 0.95·D, inside the burst window
 * (the final {@code BURST_PERCENT} of the run) <em>by construction</em>: the kill is
 * anchored to the client's first logged line (the moment the driver dispatches), so JVM
 * startup skew cannot shift it out of the window.
 *
 * <p>Hard bars (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-S2.txt}):
 * <ol>
 *   <li>the cluster keeps ACKing through the burst — the run's own ledger closes with
 *       work resolved, {@code abandoned=0} (in-flight ops either ACK with the correct
 *       value or fail loudly and retry — no silent loss) and {@code rawViolations=0}
 *       (no impossible value);</li>
 *   <li>after the victim is restarted on its fixed port: all three slots live again, a
 *       leader exists, and the reborn victim re-replicates from the live quorum — every
 *       canary (and a post-restart write, so the reborn node is proven a live quorum
 *       member) byte-identical on all three nodes (convergence 100%);</li>
 *   <li>at-most-one-leader-per-term, mined over every node instance's log
 *       (corpse and rebirth alike).</li>
 * </ol>
 *
 * <p>Soft (reported, never gated — {@code STRESS-CHAOS.md} §8): the run's p99 write-ACK
 * SLO (≤ 250 ms) under the burst.
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessS2Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessS2Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 30;
    private static final int RATE_OPS_PER_S = 100;

    /** Where the kill lands on the phase timeline: 0.95·D — inside the burst window [0.90·D, D]. */
    private static final double KILL_FRACTION = 0.95;

    /** The burst: the final 10% of the run at 2× target rate (the §6 row "ramp → burst"). */
    private static final int BURST_PERCENT = 10;

    /** §8 soft SLO: p99 write-ACK ≤ 250 ms — reported, never gated. */
    private static final double P99_SLO_MS = 250.0;

    /** Liveness / readiness / anchor polling deadlines. */
    private static final long READY_DEADLINE_S = 30;
    private static final long ELECTION_DEADLINE_S = 15;
    private static final long LIVENESS_DEADLINE_S = 20;
    private static final long SERVE_DEADLINE_S = 30;
    private static final long ANCHOR_DEADLINE_MS = 30_000L;

    /** Hard cap for the async bench JVM — its own duration plus bring-up/teardown slack. */
    private static final int HARD_CAP_S = (int) BENCH_SECONDS + 40;

    /** The post-restart fold entry — proves the reborn victim is a live quorum member. */
    private static final String RESTART_KEY = "oop-s2-postrestart";
    private static final String RESTART_VALUE = "oop-s2-postrestart-fold";

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS) // 2× the ~150 s expected budget
    void s2NonLeaderKilledDuringTheBurstAndTheClusterConvergesAfterTheRestart() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        final List<String> failures = new ArrayList<>();
        ProcessCluster.BenchReport report = null;
        try (ProcessCluster cluster = new ProcessCluster("S2", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // The pre-run fold: canaries quorum-committed AND converged on every node —
            // what the reborn victim must re-replicate from the live quorum.
            final Map<String, byte[]> fold = seedCanaries(cluster, "oop-s2-canary");
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "pre-run, node-" + port));
            }

            // -- Phase 1: the workload with the burst, as its own JVM.
            final ProcessCluster.ClientHandle handle = cluster.startClient("s2-bench",
                    "bench", "--duration", String.valueOf(BENCH_SECONDS),
                    "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42",
                    "--burst", String.valueOf(BURST_PERCENT));

            // Anchor the chaos to what the client actually logged — 0.95·D is then provably
            // inside the burst window [0.90·D, D], no matter how long the JVM took to start.
            long driverStart = -1;
            try {
                driverStart = cluster.awaitFirstLogTimestamp(handle, ANCHOR_DEADLINE_MS);
            } catch (AssertionError e) {
                failures.add("no chaos anchor (first client log line) within " + ANCHOR_DEADLINE_MS
                        + " ms: " + e.getMessage());
            }

            int victim = -1;
            if (driverStart >= 0) {
                // -- Phase 2: kill -9 a NON-leader during the burst (the leader keeps serving).
                final long killAt = driverStart + (long) (KILL_FRACTION * BENCH_SECONDS * 1000L);
                sleepMillis(Math.max(0L, killAt - ProcessCluster.wallMsOfDay()));
                final ProcessCluster.LeaderEvent leader = cluster.awaitLeader(ELECTION_DEADLINE_S);
                victim = List.of(PORT_A, PORT_B, PORT_C).stream()
                        .filter(p -> p != leader.port())
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("S2: no non-leader slot to kill (harness fault)"));
                LOGGER.info("S2: kill -9 node-{} (non-leader; leader node-{} at term {})",
                        victim, leader.port(), leader.term());
                cluster.kill9(victim);
                if (!cluster.awaitDeath(victim, 10)) {
                    throw new AssertionError("S2: node-" + victim + " still alive 10 s after kill -9 (harness fault)");
                }
            }

            // -- Phase 3: the cluster kept ACKing through the burst (in-flight ops either ACK
            //    with the correct value or fail loudly and retry — no silent loss) and the
            //    run's own ledger closes.
            final ProcessCluster.ClientInvocation inv = handle.join(HARD_CAP_S);
            if (inv.hardTimeout()) {
                failures.add("the bench hit its hard cap (durability face unevaluable)");
            }
            try {
                report = cluster.benchReportFrom(inv);
                LOGGER.info("S2: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the ledger is unevaluable).
                failures.add("the bench did not complete (S2 bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned writes=" + report.abandoned() + " (S2 bar: zero abandoned writes)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S2 bar: zero)");
                }
                // The §8 soft SLO — reported, never gated (SCOPE.md #4).
                if (report.p99Ms() > P99_SLO_MS) {
                    LOGGER.warn("S2: soft SLO missed — p99 ACK {} ms > {} ms (reported only, not gating)",
                            report.p99Ms(), P99_SLO_MS);
                } else {
                    LOGGER.info("S2: soft SLO met — p99 ACK {} ms <= {} ms", report.p99Ms(), P99_SLO_MS);
                }
            }

            if (victim >= 0) {
                // -- Phase 4: restart the victim on its fixed port; all three slots live again…
                cluster.startNode(victim);
                for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                    if (!cluster.isAlive(port)) {
                        failures.add("node-" + port + " is not alive after the restart (all three slots live)");
                    }
                }
                // …the cluster has a leader again with the reborn node in the quorum…
                try {
                    cluster.awaitLeader(ELECTION_DEADLINE_S);
                } catch (AssertionError e) {
                    failures.add("no leader after the victim restart (liveness): " + e.getMessage());
                }
                // …commits new work (the reborn node must be a live quorum member)…
                final ProcessCluster.ClientInvocation postRestart =
                        awaitPut(cluster, "s2-postrestart-put", RESTART_KEY, RESTART_VALUE, LIVENESS_DEADLINE_S);
                if (!postRestart.ok()) {
                    failures.add("the cluster could not commit a write after the restart (the reborn node "
                            + "must be a live quorum member): put " + RESTART_KEY + " rc=" + postRestart.rc()
                            + (postRestart.hardTimeout() ? " (hard timeout)" : ""));
                } else {
                    fold.put(RESTART_KEY, RESTART_VALUE.getBytes(StandardCharsets.UTF_8));
                }

                // -- Phase 5: convergence 100% — every canary (incl. the post-restart entry)
                //    byte-identical on all three nodes, the reborn victim having re-replicated
                //    the whole fold from the live quorum.
                for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                    failures.addAll(checkNodeServesFold(cluster, port, fold, "node-" + port + " after the restart"));
                }
            }

            // -- Phase 6: the safety net, mined over every process instance (corpse and rebirth alike).
            failures.addAll(cluster.leaderPerTermViolations());

            if (!failures.isEmpty()) {
                verifier.fail("S2", cluster, report, failures); // writes target/chaos-dump-S2.txt and throws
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
     * racing a re-replication apply on the reborn node).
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
