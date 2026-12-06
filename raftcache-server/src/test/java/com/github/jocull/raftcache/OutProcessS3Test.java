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
 * Out-of-process S3 of {@code STRESS-CHAOS.md} §6 (bar row 222) + §9 — "seal a non-leader
 * for a hold window, then restore: quorum intact ⇒ commit continues; the sealed node falls
 * behind; on restore it catches up (convergence)" over the real OS-process boundary. The
 * "seal" is a {@code SIGSTOP} of a <em>non-leader</em> {@link NodeMain} JVM (its threads
 * freeze in place; the other two keep a live 2-of-3 quorum) and the "restore" a
 * {@code SIGCONT}; the workload is its own {@code ClientMain bench} JVM on the S0 profile
 * (15 s steady, 100 ops/s, {@code 6:2:1:1}). The chaos is anchored to the client's first
 * logged line, so the 0.60·D / 0.70·D hold window (10% ≈ 1.5 s at this profile) lands where
 * the spec says no matter how long the JVMs took to start.
 *
 * <p>Hard bars (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-S3.txt}):
 * <ol>
 *   <li>both chaos actions fired — the victim is observed in a {@code T} (stopped) state
 *       during the hold and not stopped after the restore (the OOP proof of "seal" /
 *       "restore", via {@code /proc/<pid>/stat});</li>
 *   <li>commit continued through the window — the run's own ledger closes with work
 *       resolved, {@code abandoned=0} (the 2-of-3 quorum never required the sealed node; a
 *       verb mis-routed to it fails retryably and re-targets the leader) and
 *       {@code rawViolations=0} (no impossible value);</li>
 *   <li>catch-up on restore — the sealed-then-restored victim serves the pre-run canary
 *       fold byte-identically (convergence over all three slots after the run);</li>
 *   <li>at-most-one-leader-per-term, mined over every node instance's log.</li>
 * </ol>
 *
 * <p>The in-JVM twin's "sealed node falls behind" (commit-lag) face is not measured OOP —
 * the node logs carry no committed-index progress lines, so the lag is unrecoverable from
 * the process boundary; the catch-up face (bar 3) is the OOP stand-in.
 *
 * <p>Soft (reported, never gated — {@code STRESS-CHAOS.md} §8): the run's p99 write-ACK SLO
 * (≤ 250 ms) and the cluster-live-again-incl.-catch-up budget after the restore (≤ 10 s).
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessS3Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessS3Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 15;
    private static final int RATE_OPS_PER_S = 100;

    /** Mid-steady, well inside the run: the seal lands at 0.60·D. */
    private static final double SEAL_FRACTION = 0.60;

    /** 10% later: the hold window is ~1.5 s at this profile. */
    private static final double RESTORE_FRACTION = 0.70;

    /** §8 soft SLO: p99 write-ACK ≤ 250 ms — reported, never gated. */
    private static final double P99_SLO_MS = 250.0;

    /** §8 soft SLO: cluster live again (incl. catch-up) ≤ 10 s after the restore — reported, never gated. */
    private static final long RE_LIVE_SOFT_MS = 10_000L;

    /** Liveness / readiness / anchor / serve polling deadlines. */
    private static final long READY_DEADLINE_S = 30;
    private static final long ELECTION_DEADLINE_S = 15;
    private static final long SERVE_DEADLINE_S = 30;
    private static final long ANCHOR_DEADLINE_MS = 30_000L;

    /** Hard cap for the async bench JVM — its own duration plus bring-up/teardown slack. */
    private static final int HARD_CAP_S = (int) BENCH_SECONDS + 40;

    /** The canary prefix (outside the driver key space {@code k-0..k-K-1}). */
    private static final String CANARY_PREFIX = "oop-s3-canary";

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS) // 2× the ~150 s expected budget
    void s3SealNonLeaderForHoldWindowCommitContinuesAndCatchUpConverges() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        final List<String> failures = new ArrayList<>();
        ProcessCluster.BenchReport report = null;
        try (ProcessCluster cluster = new ProcessCluster("S3", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // The pre-run fold: canaries quorum-committed AND converged on every node —
            // what the sealed (then restored) victim must catch up to after the hold.
            final Map<String, byte[]> fold = seedCanaries(cluster, CANARY_PREFIX);
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "pre-run, node-" + port));
            }

            // -- Phase 1: the S0-profile workload as its own JVM.
            final ProcessCluster.ClientHandle handle = cluster.startClient("s3-bench",
                    "bench", "--duration", String.valueOf(BENCH_SECONDS),
                    "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42");

            // Anchor the chaos to what the client actually logged — 0.60·D / 0.70·D are then
            // where the spec says, no matter how long the JVM took to start.
            long driverStart = -1;
            try {
                driverStart = cluster.awaitFirstLogTimestamp(handle, ANCHOR_DEADLINE_MS);
            } catch (AssertionError e) {
                failures.add("no chaos anchor (first client log line) within " + ANCHOR_DEADLINE_MS
                        + " ms: " + e.getMessage());
            }

            if (driverStart >= 0) {
                // -- Phase 2: SEAL — SIGSTOP a NON-leader (the other two keep a 2-of-3 quorum).
                final long sealAt = driverStart + (long) (SEAL_FRACTION * BENCH_SECONDS * 1000L);
                sleepMillis(Math.max(0L, sealAt - ProcessCluster.wallMsOfDay()));
                final ProcessCluster.LeaderEvent leader = cluster.awaitLeader(ELECTION_DEADLINE_S);
                final int victim = List.of(PORT_A, PORT_B, PORT_C).stream()
                        .filter(p -> p != leader.port())
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("S3: no non-leader slot to seal (harness fault)"));
                LOGGER.info("S3: sealing node-{} via SIGSTOP (non-leader; leader node-{} at term {})",
                        victim, leader.port(), leader.term());
                cluster.stop(victim);
                if (!cluster.awaitStopped(victim, 5_000L)) {
                    failures.add("the seal action left no bar record: node-" + victim
                            + " is not in a stopped state after SIGSTOP (seal unevaluable)");
                }

                // -- Phase 3: RESTORE — SIGCONT; the sealed node must catch up (convergence).
                final long restoreAt = driverStart + (long) (RESTORE_FRACTION * BENCH_SECONDS * 1000L);
                sleepMillis(Math.max(0L, restoreAt - ProcessCluster.wallMsOfDay()));
                final long restoreWall = ProcessCluster.wallMsOfDay();
                cluster.cont(victim);
                if (cluster.awaitStopped(victim, 5_000L)) {
                    failures.add("the restore action left no bar record: node-" + victim
                            + " is still in a stopped state after SIGCONT (restore unevaluable)");
                }
                // Catch-up face (HARD): the restored victim serves the pre-run fold byte-identically.
                final List<String> catchUpBad = checkNodeServesFold(
                        cluster, victim, fold, "node-" + victim + " after the restore");
                final long reLiveMs = ProcessCluster.wallMsOfDay() - restoreWall;
                if (!catchUpBad.isEmpty()) {
                    failures.addAll(catchUpBad);
                }
                // §8 soft SLO: live again incl. catch-up ≤ 10 s — reported, never gated.
                if (reLiveMs > RE_LIVE_SOFT_MS) {
                    LOGGER.warn("S3: cluster live again (incl. catch-up) {} ms after the restore — the §8 "
                            + "soft budget is <= {} ms; reported only, not gating", reLiveMs, RE_LIVE_SOFT_MS);
                } else {
                    LOGGER.info("S3: cluster live again (incl. catch-up) {} ms after the restore (<= {} ms budget)",
                            reLiveMs, RE_LIVE_SOFT_MS);
                }
            }

            // -- Phase 4: the run's own ledger closes — quorum intact ⇒ commit continued.
            final ProcessCluster.ClientInvocation inv = handle.join(HARD_CAP_S);
            if (inv.hardTimeout()) {
                failures.add("the bench hit its hard cap (durability face unevaluable)");
            }
            try {
                report = cluster.benchReportFrom(inv);
                LOGGER.info("S3: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the ledger is unevaluable).
                failures.add("the bench did not complete (S3 bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned writes=" + report.abandoned()
                            + " (S3 bar: zero — quorum intact ⇒ commit continues through the hold)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S3 bar: zero)");
                }
                // The §8 soft SLO — reported, never gated (SCOPE.md #4).
                if (report.p99Ms() > P99_SLO_MS) {
                    LOGGER.warn("S3: soft SLO missed — p99 ACK {} ms > {} ms (reported only, not gating)",
                            report.p99Ms(), P99_SLO_MS);
                } else {
                    LOGGER.info("S3: soft SLO met — p99 ACK {} ms <= {} ms", report.p99Ms(), P99_SLO_MS);
                }
            }

            // -- Phase 5: convergence 100% — every canary byte-identical on all three nodes,
            //    the sealed-then-restored victim having caught up.
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "node-" + port + " after the run"));
            }

            // -- Phase 6: the safety net, mined over every process instance.
            failures.addAll(cluster.leaderPerTermViolations());

            if (!failures.isEmpty()) {
                verifier.fail("S3", cluster, report, failures); // writes target/chaos-dump-S3.txt and throws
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
     * deadline) — the bar is byte-identity, not first-attempt latency (the read may still be
     * racing the victim's catch-up apply right after the restore).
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
