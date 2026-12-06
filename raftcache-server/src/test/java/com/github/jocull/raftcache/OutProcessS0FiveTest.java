package com.github.jocull.raftcache;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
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
 * Out-of-process phase P6 of {@code HARDENING-PLAN.md} :195–208 (enabler) — the S0
 * profile at N=5: the exact {@link OutProcessS0Test} profile (15 s @ 100 ops/s, mix
 * {@code 6:2:1:1}, seed 42, one JVM per call) over five {@link NodeMain} JVMs on
 * 9301–9305, via the parameterized harness ({@link ProcessCluster#ofNodeCount}).
 *
 * <p>The plan's manual 2026-12-02 verification of a 5-node cluster (all bars pass,
 * p99 26.6 ms, ~830 MB total RSS) becomes a repeatable leg here. Quorum is already
 * N-generic ({@code getMajorityCount()}); this is the harness proof, not a new
 * property — the §5 bars are the S0 bars re-expressed over all five node processes:
 * <ol>
 *   <li>zero abandoned writes ({@code BenchReport abandoned=0});</li>
 *   <li>zero impossible values ({@code rawViolations=0}) plus the pre-run canaries
 *       byte-identical after the run;</li>
 *   <li>convergence — every canary readable byte-identical from <em>every</em> of the
 *       five node processes after the run;</li>
 *   <li>at-most-one-leader-per-term, mined over all five instances' logs.</li>
 * </ol>
 *
 * <p>Gated off the default run by {@code -Dstress.n=5} (plan :203–205) to keep the
 * default gate's wall time flat — the default gate runs this class with the property
 * unset and skips it. Run it with:
 * {@code mvn -o -B test -Dtest=OutProcessS0FiveTest -Dstress.n=5}.
 *
 * <p>Mutation proof: N/A — parameterization of an existing bar (the S0 legs already
 * carry the suite's mutation evidence; the 5-node leg adds quorum breadth, not a
 * property).
 */
@EnabledIfSystemProperty(named = "stress.n", matches = "5")
@Tag("oop")
class OutProcessS0FiveTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessS0FiveTest.class);

    private static final int PORT_BASE = 9301; // 9301–9305 — the OOP matrix's reserved range
    private static final int N_NODES = 5;

    private static final long BENCH_SECONDS = 15;
    private static final int RATE_OPS_PER_S = 100;

    /** The §8 soft SLO: p99 write-ACK ≤ 250 ms — reported, never gated. */
    private static final double P99_SLO_MS = 250.0;

    /** Readiness / per-read polling deadlines (seconds). */
    private static final long READY_DEADLINE_S = 30;
    private static final long READ_DEADLINE_S = 20;

    @Test
    @Timeout(value = 280, unit = TimeUnit.SECONDS) // 2× the ~140 s expected budget (5-node bring-up + S0 profile)
    void s0MixedWorkloadOnFiveNodeClusterResolvesEveryOpAndCanariesSurviveByteIdentical() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        try (ProcessCluster cluster = ProcessCluster.ofNodeCount("S0F", PORT_BASE, N_NODES)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // Seeded (quorum-committed, applied) before the run — their post-run
            // byte-identity on every node is the durability / no-impossible-value /
            // convergence evidence at the process boundary, now over the larger quorum.
            final Map<String, byte[]> canaries = seedCanaries(cluster, "oop-s0f-canary");
            LOGGER.info("S0F: seeded {} canaries (binary canary: {} bytes)", canaries.size(),
                    canaries.get("oop-s0f-canary-bin").length);

            final List<String> failures = new ArrayList<>();
            ProcessCluster.BenchReport report = null;
            try {
                report = cluster.bench(BENCH_SECONDS, "s0f-bench",
                        "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42");
                LOGGER.info("S0F: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the durability / liveness faces
                // are unevaluable) — funnel it for the node logs + transcript, not just this message.
                failures.add("the bench did not complete (S0F bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned writes=" + report.abandoned() + " (S0F bar: zero abandoned writes)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S0F bar: zero)");
                }
            }

            // Convergence + durability, per node: every node process serves every canary
            // byte-identically after the run (a read from one node may still be racing a
            // apply — poll within the deadline before calling it a miss).
            for (final int port : cluster.ports()) {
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
                verifier.fail("S0F", cluster, report, failures);
            }

            // The §8 soft SLO — reported, never gated (SCOPE.md #4).
            if (report != null) {
                if (report.p99Ms() > P99_SLO_MS) {
                    LOGGER.warn("S0F: soft SLO missed — p99 ACK {} ms > {} ms (reported only, not gating)",
                            report.p99Ms(), P99_SLO_MS);
                } else {
                    LOGGER.info("S0F: soft SLO met — p99 ACK {} ms <= {} ms", report.p99Ms(), P99_SLO_MS);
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
