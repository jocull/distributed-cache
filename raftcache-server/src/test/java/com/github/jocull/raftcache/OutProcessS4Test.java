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
 * Out-of-process S4 of {@code STRESS-CHAOS.md} §6 (bar row 223) + §9 — "seal the leader:
 * the old leader loses quorum, its verbs fail or redirect and <em>never ACK a minority
 * write</em>; a new leader commits throughout; on restore the old leader steps down, the
 * cluster converges, and <b>no torn value on any key</b> — the split-brain headline" over
 * the real OS-process boundary. The "seal" is a {@code SIGSTOP} of the <em>leader</em>
 * {@link NodeMain} JVM (its quorum is now itself, 1 of 3: it can commit nothing new and its
 * reply frames never leave the box, so it can ACK nothing), the "restore" a {@code SIGCONT};
 * the workload is its own {@code ClientMain bench} JVM on the S0 profile (30 s steady,
 * 100 ops/s, {@code 6:2:1:1}). The chaos is anchored to the client's first logged line.
 *
 * <p>Hard bars (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-S4.txt}):
 * <ol>
 *   <li>both chaos actions fired — the victim observed in a {@code T} (stopped) state during
 *       the hold and not stopped after the restore ({@code /proc/<pid>/stat});</li>
 *   <li>reads were served after the seal — the pre-converged canary, byte-identical, served
 *       by the survivor (fresh client, single-survivor bootstrap);</li>
 *   <li>a new leader's quorum commits throughout the window — an in-window write of a fresh
 *       key, on the <b>full 3-node bootstrap</b> (the client must find the new leader
 *       wherever the election churn leaves it — a put pinned to one survivor node hangs in
 *       an election it cannot see), ACKed <em>before the restore's scheduled instant</em>
 *       (the boundary the in-JVM twin pins, not the moment the restore actually fires),
 *       read back byte-exact after the restore; the sealed old leader can neither commit
 *       nor ACK it;</li>
 *   <li>the run's own ledger closes with work resolved, {@code abandoned=0} (verbs that hit
 *       the sealed leader fail retryably and re-target the new leader) and
 *       {@code rawViolations=0} (no impossible value);</li>
 *   <li>step-down on restore — a higher-term leader exists and the cluster commits and
 *       serves new work (behavioral: {@code src/main} logs no "stepped down" line);</li>
 *   <li>no torn value on any key — convergence over ALL THREE slots (canaries, the in-window
 *       write, the post-restore write) plus at-most-one-leader-per-term, mined over every
 *       node instance's log (the zombie leader at the old term is tolerated per term).</li>
 * </ol>
 *
 * <p>Soft (reported, never gated — {@code STRESS-CHAOS.md} §8): a new authoritative leader
 * ≤ 5 s after the seal (deliberate OOP divergence: the in-JVM twin hard-gates its
 * deterministic-clock §8 bar, the OOP matrix reports §8 as SLOs), measured from the node
 * logs' own stamps; the run's p99 write-ACK SLO (≤ 250 ms).
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessS4Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessS4Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 30;
    private static final int RATE_OPS_PER_S = 100;

    /**
     * 0.40·D / 0.80·D — a 12 s sealed window at this profile. The in-JVM twin's 1.5 s window
     * (0.55/0.70) is sized to its deterministic clock, where the 2-of-3 election after a sealed
     * leader lands in ~200 ms; on the real process boundary the same election churns for
     * several seconds (observed red run: a new leader exists within ~2 s of the seal, but a
     * former successor keeps campaigning — and a put client pinned to that node hangs in an
     * election it cannot see — long after the first term has landed). The OOP window therefore
     * assumes ≥ ~8 s of election churn and the in-window put uses the full 3-node bootstrap
     * so it finds the new leader wherever the churn leaves it.
     */
    private static final double SEAL_FRACTION = 0.40;

    /** The sealed window ends here (12 s wide at this profile). */
    private static final double RESTORE_FRACTION = 0.80;

    /** §8 (row 254): new leader ≤ 5 s after the seal — SOFT in the OOP matrix (reported, never gated). */
    private static final long NEW_LEADER_SOFT_MS = 5_000L;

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
    private static final String CANARY_PREFIX = "oop-s4-canary";

    /** The "commits throughout" canary write — a FRESH key, outside the driver key space. */
    private static final String WRITE_KEY = "oop-s4-canary-w";
    private static final String WRITE_VALUE = "oop-s4-canary-write-window";

    /** The post-restore commit — proves the old leader stepped down (the cluster commits + serves). */
    private static final String POST_KEY = "oop-s4-postrestore";
    private static final String POST_VALUE = "oop-s4-postrestore-fold";

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS) // 2× the ~150 s expected budget
    void s4SealLeaderNewLeaderCommitsAndNoTornValueAfterRestore() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        final List<String> failures = new ArrayList<>();
        ProcessCluster.BenchReport report = null;
        try (ProcessCluster cluster = new ProcessCluster("S4", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // The pre-run fold: canaries quorum-committed AND converged on every node (the
            // survivor leg included) — so its presence on the survivor after the seal says
            // "reads are served", not "the key raced the seal".
            final Map<String, byte[]> fold = seedCanaries(cluster, CANARY_PREFIX);
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "pre-run, node-" + port));
            }

            // -- Phase 1: the S0-profile workload as its own JVM.
            final ProcessCluster.ClientHandle handle = cluster.startClient("s4-bench",
                    "bench", "--duration", String.valueOf(BENCH_SECONDS),
                    "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42");

            // Anchor the chaos to what the client actually logged — 0.40·D / 0.80·D are then
            // where the spec says, no matter how long the JVM took to start.
            long driverStart = -1;
            try {
                driverStart = cluster.awaitFirstLogTimestamp(handle, ANCHOR_DEADLINE_MS);
            } catch (AssertionError e) {
                failures.add("no chaos anchor (first client log line) within " + ANCHOR_DEADLINE_MS
                        + " ms: " + e.getMessage());
            }

            if (driverStart >= 0) {
                // -- Phase 2: SEAL — SIGSTOP the LEADER (quorum = itself, 1 of 3: it can commit
                //    nothing new, and its reply frames never leave the box, so it can ACK nothing).
                final long sealAt = driverStart + (long) (SEAL_FRACTION * BENCH_SECONDS * 1000L);
                sleepMillis(Math.max(0L, sealAt - ProcessCluster.wallMsOfDay()));
                final long sealWall = ProcessCluster.wallMsOfDay();
                final ProcessCluster.LeaderEvent leader = cluster.awaitLeader(ELECTION_DEADLINE_S);
                final int victim = leader.port();
                final int victimTerm = leader.term();
                final int survivor = List.of(PORT_A, PORT_B, PORT_C).stream()
                        .filter(p -> p != victim)
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("S4: no survivor slot (harness fault)"));
                LOGGER.info("S4: sealing leader node-{} (term {}) via SIGSTOP; survivor node-{}",
                        victim, victimTerm, survivor);
                cluster.stop(victim);
                if (!cluster.awaitStopped(victim, 5_000L)) {
                    failures.add("the seal action left no bar record: node-" + victim
                            + " is not in a stopped state after SIGSTOP (seal unevaluable)");
                }

                // -- Phase 3: the in-window bars (a verb that reaches the sealed leader can
                //    never ACK; only the new leader's 2-of-3 quorum can commit and serve).
                //    The read stays pinned to the survivor — proving THAT node serves reads
                //    with the leader sealed. The put uses the FULL bootstrap — the election
                //    churn after a sealed leader outlives any single node (red run: the
                //    pinned node kept campaigning while the real leader sat on the other).
                // (1) reads were served after the seal — the pre-converged canary, byte-identical.
                final String readKey = fold.keySet().iterator().next();
                final String readExpected = ClientMain.renderValue(fold.get(readKey));
                final ProcessCluster.GetResult read = cluster.getAt("127.0.0.1:" + survivor,
                        "s4-canary-read", readKey);
                if (!read.ok() || !readExpected.equals(read.payload())) {
                    failures.add("reads were not served after the seal — canary '" + readKey
                            + "' (converged before the run) was not served by survivor node-"
                            + survivor + ": " + describe(read));
                }
                // (2) the in-window write — a FRESH key, committed by the new leader's quorum
                //    (2 of 3): the ACK must land before the restore's SCHEDULED instant (the
                //    same anchor the sleeps derive from — not the moment the restore fires).
                //    Full bootstrap, so the client finds the new leader wherever the churn
                //    leaves it. One long attempt is the wrong shape against a flapping
                //    election (red run: a single put hung its entire 10 s client budget on
                //    PreVote spam from two campaigning followers while the window closed) —
                //    so the in-window bar is a RETRY LOOP of short-budget puts (each attempt
                //    a clean rc via --timeout PT3S), issued while the window is still open:
                //    the bar is met when ANY attempt ACKs before the scheduled instant, and
                //    missed only when no attempt does.
                final long restoreAt = driverStart + (long) (RESTORE_FRACTION * BENCH_SECONDS * 1000L);
                boolean putAcked = false;
                ProcessCluster.ClientInvocation putLast = null;
                int attempts = 0;
                while (true) {
                    final long remainingMs = restoreAt - ProcessCluster.wallMsOfDay();
                    // A clean attempt needs JVM bring-up (~1 s) + its 3 s verb budget: stop
                    // once no full attempt fits inside the window.
                    if (remainingMs < 4_500L) {
                        break;
                    }
                    attempts++;
                    putLast = cluster.runClient(8, "s4-canary-put-" + attempts,
                            "--timeout", "PT3S", "put", WRITE_KEY, WRITE_VALUE);
                    final long ackWall = ProcessCluster.wallMsOfDay();
                    if (putLast.ok()) {
                        if (ackWall < restoreAt) {
                            putAcked = true;
                            LOGGER.info("S4: in-window canary write '{}' ACKed on attempt {} ({} ms "
                                    + "after the seal, {} ms inside the window) by the new leader's quorum",
                                    WRITE_KEY, attempts, ackWall - sealWall, restoreAt - ackWall);
                        } else {
                            LOGGER.warn("S4: in-window canary write '{}' ACKed only after the restore's "
                                    + "scheduled instant (attempt {})", WRITE_KEY, attempts);
                        }
                        break; // the ACK happened — inside or outside the window is the bar's call
                    }
                    LOGGER.info("S4: in-window put attempt {} failed (rc={} in {} ms) — the election is "
                            + "still churning; retrying inside the sealed window",
                            attempts, putLast.rc(), putLast.elapsedMs());
                    sleepMillis(500);
                }
                if (!putAcked) {
                    final String last = putLast == null ? "no attempt fit inside the window"
                            : "last attempt rc=" + putLast.rc()
                                    + (putLast.hardTimeout() ? " (hard timeout)" : "")
                                    + " after " + attempts + " attempt(s)";
                    if (putLast != null && putLast.ok()) {
                        failures.add("the in-window canary write '" + WRITE_KEY + "' ACKed only after the "
                                + "restore — 'a new leader commits throughout' is not observed inside the "
                                + "sealed window");
                    } else {
                        failures.add("the in-window canary write '" + WRITE_KEY + "' was never ACKed before "
                                + "the restore's scheduled instant (" + last + ") — the new leader's quorum "
                                + "committed nothing between seal and restore");
                    }
                }

                // -- Phase 4: RESTORE — SIGCONT; the old leader receives the higher-term state
                //    and steps down to a follower.
                sleepMillis(Math.max(0L, restoreAt - ProcessCluster.wallMsOfDay()));
                cluster.cont(victim);
                if (cluster.awaitStopped(victim, 5_000L)) {
                    failures.add("the restore action left no bar record: node-" + victim
                            + " is still in a stopped state after SIGCONT (restore unevaluable)");
                }

                // -- Phase 5: step-down + the in-window write's readback (after the restore —
                //    exactness does not depend on the in-window timing).
                // A higher-term leader must exist — the state the old leader steps down to.
                final Optional<ProcessCluster.LeaderEvent> newLeader =
                        awaitNewLeader(cluster, victimTerm, ELECTION_DEADLINE_S);
                if (newLeader.isEmpty()) {
                    failures.add("no leader above the old leader's term (" + victimTerm + ") after the "
                            + "restore — the old leader did not step down to a follower");
                } else {
                    // §8 SOFT (OOP: reported, never gated): how long after the seal the election
                    // landed, from the node logs' own stamps.
                    final long newLeaderMs = newLeader.get().tsMs() - sealWall;
                    if (newLeaderMs > NEW_LEADER_SOFT_MS) {
                        LOGGER.warn("S4: new leader (node-{} at term {}) landed {} ms after the seal — "
                                + "the §8 budget is <= {} ms; reported only, not gating",
                                newLeader.get().port(), newLeader.get().term(), newLeaderMs,
                                NEW_LEADER_SOFT_MS);
                    } else {
                        LOGGER.info("S4: new leader (node-{} at term {}) landed {} ms after the seal "
                                + "(<= {} ms budget)", newLeader.get().port(), newLeader.get().term(),
                                newLeaderMs, NEW_LEADER_SOFT_MS);
                    }
                }
                if (putAcked) {
                    final String writeExpected = ClientMain.renderValue(WRITE_VALUE.getBytes(StandardCharsets.UTF_8));
                    final ProcessCluster.GetResult readback = awaitNodeServes(
                            cluster, survivor, WRITE_KEY, writeExpected);
                    if (!readback.ok() || !writeExpected.equals(readback.payload())) {
                        failures.add("the in-window canary write '" + WRITE_KEY + "' ACKed but its "
                                + "readback was not byte-exact — a torn or lost write: " + describe(readback));
                    } else {
                        fold.put(WRITE_KEY, WRITE_VALUE.getBytes(StandardCharsets.UTF_8));
                    }
                }
                // The behavioral step-down proof: post-restore writes commit and are served.
                final ProcessCluster.ClientInvocation post =
                        awaitPut(cluster, "s4-postrestore-put", POST_KEY, POST_VALUE, LIVENESS_DEADLINE_S);
                if (!post.ok()) {
                    failures.add("the cluster could not commit a write after the restore (the old leader "
                            + "must have stepped down to a follower): put " + POST_KEY + " rc=" + post.rc()
                            + (post.hardTimeout() ? " (hard timeout)" : ""));
                } else {
                    fold.put(POST_KEY, POST_VALUE.getBytes(StandardCharsets.UTF_8));
                }
            }

            // -- Phase 6: the run's own ledger closes — verbs that hit the sealed leader fail
            //    retryably and re-target the new leader; nothing is lost.
            final ProcessCluster.ClientInvocation inv = handle.join(HARD_CAP_S);
            if (inv.hardTimeout()) {
                failures.add("the bench hit its hard cap (durability face unevaluable)");
            }
            try {
                report = cluster.benchReportFrom(inv);
                LOGGER.info("S4: bench finished — {}", report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the ledger is unevaluable).
                failures.add("the bench did not complete (S4 bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned writes=" + report.abandoned()
                            + " (S4 bar: zero — the retry budget re-issues verbs that hit the sealed leader)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (S4 bar: zero — the "
                            + "'never ACK a minority write' property, observable face)");
                }
                // The §8 soft SLO — reported, never gated (SCOPE.md #4).
                if (report.p99Ms() > P99_SLO_MS) {
                    LOGGER.warn("S4: soft SLO missed — p99 ACK {} ms > {} ms (reported only, not gating)",
                            report.p99Ms(), P99_SLO_MS);
                } else {
                    LOGGER.info("S4: soft SLO met — p99 ACK {} ms <= {} ms", report.p99Ms(), P99_SLO_MS);
                }
            }

            // -- Phase 7: the split-brain headline — no torn value on any key: convergence over
            //    ALL THREE slots (canaries, the in-window write, the post-restore write), the
            //    restored former leader included.
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "node-" + port + " after the restore"));
            }

            // -- Phase 8: the safety net, mined over every process instance (the zombie leader
            //    at the old term is tolerated: at most one leader PER TERM).
            failures.addAll(cluster.leaderPerTermViolations());

            if (!failures.isEmpty()) {
                verifier.fail("S4", cluster, report, failures); // writes target/chaos-dump-S4.txt and throws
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
     * racing the restored former leader's re-replication apply).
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

    /** Polls for a leader strictly above {@code minTerm} (the step-down target) or the deadline. */
    private static Optional<ProcessCluster.LeaderEvent> awaitNewLeader(ProcessCluster cluster,
                                                                       int minTerm, long deadlineSeconds) {
        final long deadline = System.nanoTime() + deadlineSeconds * 1_000_000_000L;
        while (true) {
            final Optional<ProcessCluster.LeaderEvent> e = cluster.newLeaderAfterTerm(minTerm);
            if (e.isPresent() || System.nanoTime() >= deadline) {
                return e;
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
