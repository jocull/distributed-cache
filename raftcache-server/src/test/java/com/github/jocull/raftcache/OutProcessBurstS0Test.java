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
 * Out-of-process phase P5 of {@code HARDENING-PLAN.md} :181–191 (gap 4) — burst load
 * into the OOP S0 profile: the exact {@link OutProcessS0Test} profile (15 s @ 100 ops/s,
 * mix {@code 6:2:1:1}, seed 42, one JVM per call) with {@code --burst 20} added, so the
 * run's final 20% (3 s) drives at 2× the steady rate. The driver's burst tail, which no
 * OOP scenario had ever set — a load-shaping leg over the real OS-process boundary, not
 * a new property.
 *
 * <p>Bars unchanged from OOP S0 (plan :185) — same verifier funnel
 * ({@code target/chaos-dump-S0B.txt}), higher peak load:
 * <ol>
 *   <li>zero abandoned writes ({@code BenchReport abandoned=0});</li>
 *   <li>zero impossible values ({@code rawViolations=0}) plus the pre-run canaries
 *       byte-identical after the run;</li>
 *   <li>convergence — every canary readable byte-identical from every node process;</li>
 *   <li>at-most-one-leader-per-term, mined over all node instances' logs.</li>
 * </ol>
 *
 * <p>Mutation proof: N/A per the plan (:189) — load shaping, not a new property.
 *
 * <p>The §8 p99 write-ACK SLO (≤ 250 ms) is measured and reported, never gated
 * (SCOPE.md #4); the burst tail is the load at which the SLO becomes interesting, so the
 * report line matters most here.
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessBurstS0Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessBurstS0Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 15;
    private static final int RATE_OPS_PER_S = 100;

    /** The P5 addition (S0 profile + burstPercent=20): the final 20% drives at 2×. */
    private static final int BURST_PERCENT = 20;

    /** The §8 soft SLO: p99 write-ACK ≤ 250 ms — reported, never gated. */
    private static final double P99_SLO_MS = 250.0;

    /** Readiness / per-read polling deadlines (seconds). */
    private static final long READY_DEADLINE_S = 30;
    private static final long READ_DEADLINE_S = 20;

    @Test
    @Timeout(value = 240, unit = TimeUnit.SECONDS) // 2× the ~120 s expected budget (same shape as S0)
    void s0WithBurstTailOnHealthyClusterResolvesEveryOpAndCanariesSurviveByteIdentical() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        try (ProcessCluster cluster = new ProcessCluster("S0B", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // Seeded (quorum-committed, applied) before the run — their post-run
            // byte-identity on every node is the durability / no-impossible-value /
            // convergence evidence at the process boundary.
            final Map<String, byte[]> canaries = seedCanaries(cluster, "oop-s0b-canary");
            LOGGER.info("S0B: seeded {} canaries (binary canary: {} bytes)", canaries.size(),
                    canaries.get("oop-s0b-canary-bin").length);

            final List<String> failures = new ArrayList<>();
            ProcessCluster.BenchReport report = null;
            try {
                report = cluster.bench(BENCH_SECONDS, "s0b-bench",
                        "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42",
                        "--burst", String.valueOf(BURST_PERCENT));
                LOGGER.info("S0B: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the durability / liveness faces
                // are unevaluable) — funnel it for the node logs + transcript, not just this message.
                failures.add("the bench did not complete (S0B bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned writes=" + report.abandoned() + " (S0B bar: zero abandoned writes)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S0B bar: zero)");
                }
            }

            // Convergence + durability, per node: every node process serves every canary
            // byte-identically after the run (a read from one node may still be racing a
            // apply — poll within the deadline before calling it a miss).
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                for (final Map.Entry<String, byte[]> c : canaries.entrySet()) {
                    final String expected = ClientMain.renderValue(c.getValue());
                    final ProcessCluster.GetResult got = awaitNodeCanary(cluster, port, c.getKey(), expected);
                    if (!got.ok() || !expected.equals(got.payload())) {
                        failures.add("node-" + port + " does not serve canary '" + c.getKey()
                                + "' byte-identically after the run: expected '" + expected + "', got "
                                + describe(got));
                    }
                }
            }

            failures.addAll(cluster.leaderPerTermViolations());
            if (!failures.isEmpty()) {
                verifier.fail("S0B", cluster, report, failures);
            }

            // The §8 soft SLO — reported, never gated (SCOPE.md #4); the burst tail is the
            // load at which it becomes interesting.
            if (report != null) {
                if (report.p99Ms() > P99_SLO_MS) {
                    LOGGER.warn("S0B: soft SLO missed — p99 ACK {} ms > {} ms (burst tail, 2× rate for the "
                                    + "final {}%) — reported only, not gating",
                            report.p99Ms(), P99_SLO_MS, BURST_PERCENT);
                } else {
                    LOGGER.info("S0B: soft SLO met — p99 ACK {} ms <= {} ms", report.p99Ms(), P99_SLO_MS);
                }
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

    /**
     * Polls one node process for a canary until it serves the expected payload (or the
     * deadline) — the post-run reads are the bar, not their first-attempt latency.
     */
    private static ProcessCluster.GetResult awaitNodeCanary(ProcessCluster cluster, int port,
                                                             String key, String expected) {
        final long deadline = System.nanoTime() + READ_DEADLINE_S * 1_000_000_000L;
        ProcessCluster.GetResult last = new ProcessCluster.GetResult(false, true, true, null, -1);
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
