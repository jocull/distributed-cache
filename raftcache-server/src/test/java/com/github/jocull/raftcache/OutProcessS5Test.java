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
 * Out-of-process S5 of {@code STRESS-CHAOS.md} §6 (bar row 290) + §9 — "seal two nodes
 * (quorum lost, 1 of 3): zero new ACKs during the window (quorum discipline, graced); verbs
 * fail and are counted; on restore: cluster re-live within budget, then an S1-style
 * durability pass over the window boundary" over the real OS-process boundary. The two seals
 * are {@code SIGSTOP}s of the <em>leader</em> {@link NodeMain} JVM first and then one follower
 * (schedule order = fire order, as the in-JVM twin's director fires them); the only live node
 * left is a single follower — no quorum exists any more (a write needs 2 of 3) and no
 * election is possible either (a candidate needs 2 votes), so the old leader stays a leader
 * zombie at the old term, quorum-less, and nothing in the cluster can commit or ACK. The
 * "restore" is a {@code SIGCONT} of both; the workload is its own {@code ClientMain bench}
 * JVM on the S0 profile (30 s steady, 100 ops/s, {@code 6:2:1:1}). The chaos is anchored to
 * the client's first logged line.
 *
 * <p>Hard bars (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-S5.txt}):
 * <ol>
 *   <li>all three chaos actions fired — both victims observed in a {@code T} (stopped) state
 *       after the seals and not stopped after the restore ({@code /proc/<pid>/stat});</li>
 *   <li><b>zero new write ACKs during the window</b> — the inverse of S4's in-window bar:
 *       a one-shot probe {@code put} (single attempt, whole verb bounded by
 *       {@code --timeout PT3S}, no retry loop) issued while the window is still open must
 *       <em>never</em> ACK before the restore's scheduled instant (rc ≠ 0 in-window is the
 *       expected quorum discipline; rc = 0 before that instant is the spurious-ACK miss —
 *       the probe was issued after the seals, so nothing is in flight at seal time and the
 *       in-JVM twin's in-flight grace does not apply);</li>
 *   <li><b>no ghost commits</b> — the probe key is absent (rc = 3) on ALL THREE slots after
 *       the restore: an in-window write that ends up abandoned could only surface as a
 *       ghost value if some node had committed it, impossible without a quorum (the
 *       S1-style durability pass over the window boundary, per-key face);</li>
 *   <li>the run's own ledger closes with work resolved and {@code rawViolations=0} (no
 *       impossible value — "no client ever saw a value no quorum committed", over the
 *       window included);</li>
 *   <li>re-live after the restore — the cluster commits a fresh write (the old leader,
 *       still the leader at its old term, commits with the quorum back) and the
 *       S1-style post-restore write is served byte-identically on all three slots;</li>
 *   <li>no torn value on any key — convergence over ALL THREE slots (canaries, the
 *       post-restore write) plus at-most-one-leader-per-term, mined over every node
 *       instance's log.</li>
 * </ol>
 *
 * <p>Soft (reported, never gated — {@code STRESS-CHAOS.md} §8): the cluster re-live within
 * 10 s of the restore (the re-joined slots converging at the old leader's commit position);
 * the run's p99 write-ACK SLO (≤ 250 ms); the in-window reads on the survivor (the bar
 * targets <em>write</em> verbs only). In-window write verbs that exhaust the client budget
 * are <b>abandoned, counted and reported — not gated</b>: a minority must be allowed to
 * fail verbs, that is the assertion (unlike S3/S4, where zero abandons is a bar).
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessS5Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessS5Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 30;
    private static final int RATE_OPS_PER_S = 100;

    /** 0.55·D / 0.70·D — a 4.5 s sealed window at this profile (the in-JVM twin's shape). */
    private static final double SEAL_FRACTION = 0.55;

    /** The sealed window ends here (4.5 s wide at this profile). */
    private static final double RESTORE_FRACTION = 0.70;

    /** §8 soft SLO (row 255): cluster re-live ≤ 10 s after the restore — reported, never gated. */
    private static final long RE_LIVE_SOFT_MS = 10_000L;

    /** §8 soft SLO: p99 write-ACK ≤ 250 ms — reported, never gated. */
    private static final double P99_SLO_MS = 250.0;

    /** Liveness / readiness / anchor / serve polling deadlines. */
    private static final long READY_DEADLINE_S = 30;
    private static final long ELECTION_DEADLINE_S = 15;
    private static final long LIVENESS_DEADLINE_S = 20;
    private static final long SERVE_DEADLINE_S = 30;
    private static final long ANCHOR_DEADLINE_MS = 30_000L;

    /** Hard cap for the async bench JVM — its own duration plus bring-up/teardown slack. */
    private static final int HARD_CAP_S = (int) BENCH_SECONDS + 40;

    /** The canary prefix (outside the driver key space {@code k-0..k-K-1}). */
    private static final String CANARY_PREFIX = "oop-s5-canary";

    /**
     * The quorum-discipline probe — a FRESH key, outside the driver key space. One shot,
     * the inverse of S4's in-window bar: it must NOT ACK inside the sealed window.
     */
    private static final String PROBE_KEY = "oop-s5-probe";
    private static final String PROBE_VALUE = "oop-s5-probe-window";

    /** The S1-style post-restore write — proves the re-joined slots converge (re-live). */
    private static final String POST_KEY = "oop-s5-postrestore";
    private static final String POST_VALUE = "oop-s5-postrestore-fold";

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS) // 2× the ~150 s expected budget
    void s5SealQuorumZeroSpuriousAcksVerbsFailAndDurabilityPassOnRestore() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        final List<String> failures = new ArrayList<>();
        ProcessCluster.BenchReport report = null;
        try (ProcessCluster cluster = new ProcessCluster("S5", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // The pre-run fold: canaries quorum-committed AND converged on every node (the
            // survivor leg included) — so its presence on the survivor after the seals says
            // "reads are served", not "the key raced the seal".
            final Map<String, byte[]> fold = seedCanaries(cluster, CANARY_PREFIX);
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "pre-run, node-" + port));
            }

            // -- Phase 1: the S0-profile workload as its own JVM.
            final ProcessCluster.ClientHandle handle = cluster.startClient("s5-bench",
                    "bench", "--duration", String.valueOf(BENCH_SECONDS),
                    "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42");

            // Anchor the chaos to what the client actually logged — 0.55·D / 0.70·D are then
            // where the spec says, no matter how long the JVM took to start.
            long driverStart = -1;
            try {
                driverStart = cluster.awaitFirstLogTimestamp(handle, ANCHOR_DEADLINE_MS);
            } catch (AssertionError e) {
                failures.add("no chaos anchor (first client log line) within " + ANCHOR_DEADLINE_MS
                        + " ms: " + e.getMessage());
            }

            if (driverStart >= 0) {
                // -- Phase 2: SEAL — SIGSTOP the LEADER first, then one FOLLOWER: the only live
                //    node left is a single follower, so no quorum exists any more (a write
                //    needs 2 of 3) and no election is possible either (a candidate needs 2
                //    votes). The old leader stays a leader zombie at the old term, quorum-less.
                final long sealAt = driverStart + (long) (SEAL_FRACTION * BENCH_SECONDS * 1000L);
                sleepMillis(Math.max(0L, sealAt - ProcessCluster.wallMsOfDay()));
                final long sealWall = ProcessCluster.wallMsOfDay();
                final List<Integer> slots = List.of(PORT_A, PORT_B, PORT_C);
                final ProcessCluster.LeaderEvent leader = cluster.awaitLeader(ELECTION_DEADLINE_S);
                final int leaderSlot = slots.indexOf(leader.port());
                if (leaderSlot < 0) {
                    throw new AssertionError("S5: the leader's slot is not in the slot list (harness fault)");
                }
                final int followerSlot = (leaderSlot + 1) % 3;
                final int survivorSlot = (leaderSlot + 2) % 3;
                LOGGER.info("S5: seal leader slot {} (quorum lost: 1 of 3 live)", leaderSlot);
                cluster.stop(slots.get(leaderSlot));
                if (!cluster.awaitStopped(slots.get(leaderSlot), 5_000L)) {
                    failures.add("the seal action left no bar record: node-" + slots.get(leaderSlot)
                            + " is not in a stopped state after SIGSTOP (seal unevaluable)");
                }
                LOGGER.info("S5: seal follower slot {} (survivor: slot {})", followerSlot, survivorSlot);
                cluster.stop(slots.get(followerSlot));
                if (!cluster.awaitStopped(slots.get(followerSlot), 5_000L)) {
                    failures.add("the seal action left no bar record: node-" + slots.get(followerSlot)
                            + " is not in a stopped state after SIGSTOP (seal unevaluable)");
                }

                // -- Phase 3: the in-window bars. (1) reads were served after the seals — the
                //    pre-converged canary on the survivor (soft: the bar targets write verbs
                //    only, reported, never gated). (2) the quorum-discipline probe — the
                //    INVERSE of S4's in-window bar: a one-shot put (single attempt, whole verb
                //    bounded by --timeout PT3S, no retry loop) must NEVER ACK before the
                //    restore's scheduled instant — no quorum existed in the window, so no node
                //    could have committed it, and a leader applies before it ACKs.
                final long restoreAt = driverStart + (long) (RESTORE_FRACTION * BENCH_SECONDS * 1000L);
                final String readKey = fold.keySet().iterator().next();
                final String readExpected = ClientMain.renderValue(fold.get(readKey));
                final ProcessCluster.GetResult read = cluster.getAt("127.0.0.1:" + slots.get(survivorSlot),
                        "s5-canary-read", readKey);
                if (!read.ok() || !readExpected.equals(read.payload())) {
                    LOGGER.warn("S5: in-window reads were not served by the survivor node-{} — canary "
                            + "'{}' (converged before the run): {}. Reported only, not gating (the bar "
                            + "targets write verbs only)", slots.get(survivorSlot), readKey, describe(read));
                } else {
                    LOGGER.info("S5: in-window reads served by the survivor node-{} — canary '{}' "
                            + "byte-identical", slots.get(survivorSlot), readKey);
                }
                boolean probeIssued = false;
                boolean probeAcked = false;
                ProcessCluster.ClientInvocation probe = null;
                if (restoreAt - ProcessCluster.wallMsOfDay() >= 3_500L) { // JVM bring-up (~1 s) + the 3 s verb budget
                    probeIssued = true;
                    probe = cluster.runClient(8, "s5-probe-put",
                            "--timeout", "PT3S", "put", PROBE_KEY, PROBE_VALUE);
                    final long ackWall = ProcessCluster.wallMsOfDay();
                    if (probe.ok()) {
                        probeAcked = ackWall < restoreAt;
                        if (probeAcked) {
                            LOGGER.warn("S5: the in-window probe put '{}' ACKed ({} ms after the first seal, "
                                    + "{} ms inside the window) — quorum was lost; this is the spurious-ACK "
                                    + "bar miss", PROBE_KEY, ackWall - sealWall, restoreAt - ackWall);
                        } else {
                            LOGGER.info("S5: the probe put '{}' ACKed only after the restore's scheduled "
                                    + "instant (the quorum was back) — not an in-window commit", PROBE_KEY);
                        }
                    } else {
                        LOGGER.info("S5: the in-window probe put failed as the quorum discipline requires "
                                + "(rc={} in {} ms; a minority must be allowed to fail verbs)",
                                probe.rc(), probe.elapsedMs());
                    }
                } else {
                    LOGGER.warn("S5: the probe did not fit between the seals and the restore's scheduled "
                            + "instant — the quorum-discipline bar is unevaluable");
                }
                if (probeAcked) {
                    failures.add("spurious write ACKs: 1 write ACKed between the first seal and the restore — "
                            + "the §8 hard bar is 0 beyond the in-flight grace (0); the quorum was lost "
                            + "(1 of 3 live), so no node could have committed any of them");
                }

                // -- Phase 4: RESTORE — SIGCONT both sealed slots.
                sleepMillis(Math.max(0L, restoreAt - ProcessCluster.wallMsOfDay()));
                final long restoreWall = ProcessCluster.wallMsOfDay();
                LOGGER.info("S5: restore both sealed slots");
                cluster.cont(slots.get(leaderSlot));
                if (cluster.awaitStopped(slots.get(leaderSlot), 5_000L)) {
                    failures.add("the restore action left no bar record: node-" + slots.get(leaderSlot)
                            + " is still in a stopped state after SIGCONT (restore unevaluable)");
                }
                cluster.cont(slots.get(followerSlot));
                if (cluster.awaitStopped(slots.get(followerSlot), 5_000L)) {
                    failures.add("the restore action left no bar record: node-" + slots.get(followerSlot)
                            + " is still in a stopped state after SIGCONT (restore unevaluable)");
                }

                // -- Phase 5: re-live (soft) + the window-boundary passes. No new leader was ever
                //    elected in the window (one survivor cannot elect), so the old leader at the
                //    old term is still THE leader — re-live is the re-joined slots converging at
                //    its commit position: the S1-style post-restore write commits and is served
                //    on every slot.
                long reLiveMs = -1;
                final ProcessCluster.ClientInvocation post =
                        awaitPut(cluster, "s5-postrestore-put", POST_KEY, POST_VALUE, LIVENESS_DEADLINE_S);
                reLiveMs = ProcessCluster.wallMsOfDay() - restoreWall;
                if (reLiveMs > RE_LIVE_SOFT_MS) {
                    LOGGER.warn("S5: cluster re-live {} ms after the restore — the §8 soft budget is <= {} ms; "
                            + "reported only, not gating", reLiveMs, RE_LIVE_SOFT_MS);
                } else if (reLiveMs >= 0) {
                    LOGGER.info("S5: cluster re-live {} ms after the restore (<= {} ms budget)",
                            reLiveMs, RE_LIVE_SOFT_MS);
                }
                if (!post.ok()) {
                    failures.add("the cluster could not commit a write after the restore (the re-joined slots "
                            + "must converge at the old leader's commit position): put " + POST_KEY
                            + " rc=" + post.rc() + (post.hardTimeout() ? " (hard timeout)" : ""));
                } else {
                    fold.put(POST_KEY, POST_VALUE.getBytes(StandardCharsets.UTF_8));
                }
                // No ghost commits: the probe key is absent on ALL THREE slots — an in-window
                // write that ends up abandoned could only surface as a ghost value if some node
                // had committed it, impossible without a quorum (the per-key face of the
                // S1-style durability pass over the window boundary).
                if (probeIssued && !probeAcked) {
                    for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                        final ProcessCluster.GetResult ghost =
                                cluster.getAt("127.0.0.1:" + port, "s5-probe-absent-" + port, PROBE_KEY);
                        if (ghost.ok()) {
                            failures.add("the in-window probe write '" + PROBE_KEY + "' is present on node-"
                                    + port + " after the restore — a ghost commit: no quorum existed in the "
                                    + "sealed window, so no node could have committed it");
                        } else if (!ghost.absent()) {
                            failures.add("the in-window probe write '" + PROBE_KEY + "' is unevaluable on "
                                    + "node-" + port + " after the restore (the no-ghost-commit bar is "
                                    + "unevaluable): " + describe(ghost));
                        }
                    }
                } else if (probeIssued && probeAcked) {
                    // The probe ACKed after the window (legitimate commit): its readback must be
                    // byte-exact on every slot — no torn value on any key.
                    final String probeExpected = ClientMain.renderValue(PROBE_VALUE.getBytes(StandardCharsets.UTF_8));
                    for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                        final ProcessCluster.GetResult readback = awaitNodeServes(cluster, port, PROBE_KEY, probeExpected);
                        if (!readback.ok() || !probeExpected.equals(readback.payload())) {
                            failures.add("the probe write '" + PROBE_KEY + "' ACKed after the window but its "
                                    + "readback on node-" + port + " was not byte-exact — a torn or lost write: "
                                    + describe(readback));
                        }
                    }
                    fold.put(PROBE_KEY, PROBE_VALUE.getBytes(StandardCharsets.UTF_8));
                }
            }

            // -- Phase 6: the run's own ledger closes — in-window write verbs exhaust the client
            //    budget on slots that answer nothing and are abandoned; reads keep resolving on
            //    the survivor. "Verbs fail and are counted" — the spec's own expected outcome.
            final ProcessCluster.ClientInvocation inv = handle.join(HARD_CAP_S);
            if (inv.hardTimeout()) {
                failures.add("the bench hit its hard cap (durability face unevaluable)");
            }
            try {
                report = cluster.benchReportFrom(inv);
                LOGGER.info("S5: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the ledger is unevaluable).
                failures.add("the bench did not complete (S5 bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S5 bar: zero — the "
                            + "'no client ever saw a value no quorum committed' face of quorum discipline, "
                            + "over the window included)");
                }
                // "Verbs fail and are counted" — in-window writes exhaust the retry budget on
                // slots that answer nothing; the spec's own expected outcome, reported here
                // (unlike S3/S4, zero abandons is not a bar in S5).
                LOGGER.info("S5: in-window verb outcomes — abandoned writes={} (expected: the quorum was "
                        + "lost, so in-window writes cannot resolve)", report.abandoned());
                // The §8 soft SLO — reported, never gated (SCOPE.md #4).
                if (report.p99Ms() > P99_SLO_MS) {
                    LOGGER.warn("S5: soft SLO missed — p99 ACK {} ms > {} ms (reported only, not gating)",
                            report.p99Ms(), P99_SLO_MS);
                } else {
                    LOGGER.info("S5: soft SLO met — p99 ACK {} ms <= {} ms", report.p99Ms(), P99_SLO_MS);
                }
            }

            // -- Phase 7: no torn value on any key — convergence over ALL THREE slots (canaries,
            //    the S1-style post-restore write), both sealed-then-restored slots included.
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "node-" + port + " after the restore"));
            }

            // -- Phase 8: the safety net, mined over every process instance (no leader was ever
            //    elected in the sealed window — one survivor cannot elect — but the bar holds over
            //    every instance: at most one leader PER TERM).
            failures.addAll(cluster.leaderPerTermViolations());

            if (!failures.isEmpty()) {
                verifier.fail("S5", cluster, report, failures); // writes target/chaos-dump-S5.txt and throws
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
     * racing the re-joined slots' re-replication apply after the restore).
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
