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
 * Out-of-process S0 of {@code STRESS-CHAOS.md} §9 — "mixed workload, healthy cluster"
 * over the real OS-process boundary: three separate {@link NodeMain} JVMs on fixed
 * loopback ports (9301–9303, the OOP matrix's reserved range — 41811/41812 are the
 * SocketChannelMiddleware fixed-port tests, 42901–42903 the NodeMain tests, 9101–9103
 * the demo script's) and a one-shot {@link ClientMain} JVM per verb, including the
 * workload itself ({@code ClientMain bench}, the D-track surface).
 *
 * <p>The §5 bars for S0, expressed at the process boundary (hard — a miss funnels
 * through {@link OutProcessVerifier#fail} into {@code target/chaos-dump-S0.txt}):
 * <ol>
 *   <li><b>zero abandoned writes</b> — the run's own ledger bar
 *       ({@code BenchReport abandoned=0});</li>
 *   <li><b>zero impossible values</b> — the run's own readback bar
 *       ({@code rawViolations=0}) plus the pre-run canaries, which must come back
 *       byte-identical after the run;</li>
 *   <li><b>convergence</b> — the canaries (printable and binary) readable
 *       byte-identical from <em>every</em> of the three node processes after the run;</li>
 *   <li><b>at-most-one-leader-per-term</b> — mined over all node instances' logs,
 *       the split-brain net at the OS boundary.</li>
 * </ol>
 *
 * <p>The §8 p99 write-ACK SLO (≤ 250 ms) is measured and reported, never gated
 * ({@code SCOPE.md} #4). The canaries sit outside the driver's key space
 * ({@code k-0}..{@code k-4095}), so they never collide with the fold the run itself
 * verifies; the binary one exercises the {@code put <key> @<file>} / hex-render path.
 *
 * <p>Profile: 15 s @ 100 ops/s, mix {@code 6:2:1:1}, seed 42 — the in-JVM S0 runs
 * 30 s @ 300 ops/s; the OOP matrix deliberately runs lighter (correctness under chaos,
 * not a throughput benchmark, §4) to hold the gate's wall time with one JVM per call.
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessS0Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessS0Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 15;
    private static final int RATE_OPS_PER_S = 100;

    /** The §8 soft SLO: p99 write-ACK ≤ 250 ms — reported, never gated. */
    private static final double P99_SLO_MS = 250.0;

    /** Readiness / per-read polling deadlines (seconds). */
    private static final long READY_DEADLINE_S = 30;
    private static final long READ_DEADLINE_S = 20;

    @Test
    @Timeout(value = 240, unit = TimeUnit.SECONDS) // 2× the ~120 s expected budget
    void s0MixedWorkloadOnHealthyClusterResolvesEveryOpAndCanariesSurviveByteIdentical() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        try (ProcessCluster cluster = new ProcessCluster("S0", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // Seeded (quorum-committed, applied) before the run — their post-run
            // byte-identity on every node is the durability / no-impossible-value /
            // convergence evidence at the process boundary.
            final Map<String, byte[]> canaries = seedCanaries(cluster, "oop-s0-canary");
            LOGGER.info("S0: seeded {} canaries (binary canary: {} bytes)", canaries.size(),
                    canaries.get("oop-s0-canary-bin").length);

            final List<String> failures = new ArrayList<>();
            ProcessCluster.BenchReport report = null;
            try {
                report = cluster.bench(BENCH_SECONDS, "s0-bench",
                        "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42");
                LOGGER.info("S0: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the durability / liveness faces
                // are unevaluable) — funnel it for the node logs + transcript, not just this message.
                failures.add("the bench did not complete (S0 bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned writes=" + report.abandoned() + " (S0 bar: zero abandoned writes)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S0 bar: zero)");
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
                verifier.fail("S0", cluster, report, failures);
            }

            // The §8 soft SLO — reported, never gated (SCOPE.md #4).
            if (report != null) {
                if (report.p99Ms() > P99_SLO_MS) {
                    LOGGER.warn("S0: soft SLO missed — p99 ACK {} ms > {} ms (reported only, not gating)",
                            report.p99Ms(), P99_SLO_MS);
                } else {
                    LOGGER.info("S0: soft SLO met — p99 ACK {} ms <= {} ms", report.p99Ms(), P99_SLO_MS);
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
