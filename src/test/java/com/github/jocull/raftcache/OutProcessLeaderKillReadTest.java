package com.github.jocull.raftcache;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Out-of-process phase P4 of {@code HARDENING-PLAN.md} :162–177 (gap 5) — "leader kill
 * during in-flight reads": SIGKILL the current leader <em>while the read stream is flowing</em>
 * and prove no read resolves to garbage. Same shape as {@link OutProcessS1Test} (three
 * {@link NodeMain} JVMs on the OOP matrix's reserved ports 9301–9303, the workload as its
 * own {@code ClientMain bench} JVM, the kill anchored to the client's first logged line and
 * fired at 0.60·D) — this test's differentiator is the <b>overlap bar</b>, which the plan
 * names in place of a mutation proof (:173–175): the kill window must actually straddle
 * in-flight reads, or the other bars are vacuous for reads.
 *
 * <p>How overlap is witnessed: the driver now emits a progress heartbeat every 500 ms
 * ({@code WorkloadDriver: progress … get=<n> …}, cumulative resolved GETs, log-stamped). The
 * kill falls inside the gap between consecutive heartbeats; the resolved-GET delta between
 * the last heartbeat at-or-before the kill and the first at least 1 s after it is the
 * "resolved reads during the window" the plan asks for (&gt; 0 required). The 1 s post-kill
 * margin — not the immediately-next 500 ms line — keeps the window at ~1.5–2 s of client
 * work: with the 6:2:1:1 mix a fifth of ops are GETs, and a single 500 ms window can
 * legitimately resolve none (all four workers inside the write path — which the kill
 * itself biases, since a write to the dying leader retries and redirects while a read
 * simply fails over and is not retried). That coin flip red'd an otherwise-fully-green
 * round (abandoned=0, rawViolations=0, p99=19.7 ms) on 2026-12-03; the fix widens the
 * bar's <em>witness</em>, not the bar itself: the delta still brackets the kill
 * (pre ≤ kill ≤ post), so &gt; 0 still means reads resolved while the cluster was being
 * killed. The witness is mined from the client's live stdout via
 * {@link ProcessCluster#progressSamples}.
 *
 * <p>Hard bars per round (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-LK-r<round>.txt}):
 * <ol>
 *   <li><b>overlap</b> — resolved reads across the kill window (last heartbeat ≤ kill →
 *       first heartbeat ≥ kill + 1 s) &gt; 0 (the bar's own preconditions are the harness's:
 *       at least one heartbeat on each side of the kill);</li>
 *   <li>a new leader at a term above the killed leader's is elected (liveness — the
 *       client's retry/discovery recovery needs a serving leader to recover to);</li>
 *   <li>the bench completes — no hung client (in-flight reads either fail cleanly and
 *       retry or resolve, never hang past the hard cap);</li>
 *   <li>the run's own ledger closes: work resolved, {@code abandoned=0} (every op either
 *       ACKs with the correct value or fails loudly and retries), {@code rawViolations=0}
 *       — the "no read resolves to garbage" bar itself, enforced by the driver's
 *       read-back check for every resolved read (including every read resolved across the
 *       kill window);</li>
 *   <li>at-most-one-leader-per-term, mined over every node instance's log.</li>
 * </ol>
 *
 * <p>Mutation proof: N/A per the plan (:173–175) — the property is "no bad reads under
 * kill", observed via the existing bars plus the kill action; the overlap assertion
 * replaces the mutation proof by making the bars non-vacuous.
 *
 * <p>The kill landing time is racy by construction (a real {@code kill -9} racing a live
 * read stream), so the acceptance is <b>green ×3</b> — the same {@code -Dstress.repeat}
 * valve the in-JVM suite uses (default 3 rounds; each round is a fresh cluster on the same
 * ports with its own forensics directory).
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
class OutProcessLeaderKillReadTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessLeaderKillReadTest.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 30;
    /** Higher read density than S1 — the overlap window must be full of in-flight reads. */
    private static final int RATE_OPS_PER_S = 200;

    /** Where the kill lands on the phase timeline: 0.60·D, mid-steady (the S1 row). */
    private static final double KILL_FRACTION = 0.60;

    /** Readiness / anchor / election polling deadlines (the S1 values — same plumbing). */
    private static final long READY_DEADLINE_S = 30;
    private static final long ELECTION_DEADLINE_S = 15;
    private static final long ANCHOR_DEADLINE_MS = 30_000L;

    /** Budget to see the bounding post-kill heartbeat — the cadence is 500 ms, so this is generous. */
    private static final long OVERLAP_DEADLINE_MS = 20_000L;

    /**
     * The overlap window's post-kill margin: the "after" side of the bar is the first
     * heartbeat at least this far past the kill (class javadoc: why the immediately-next
     * 500 ms line is a coin flip at the 6:2:1:1 mix).
     */
    private static final long OVERLAP_POST_MARGIN_MS = 1_000L;

    /** Hard cap for the async bench JVM — its own duration plus bring-up/teardown slack. */
    private static final int HARD_CAP_S = (int) BENCH_SECONDS + 40;

    @Test
    @Timeout(value = 900, unit = TimeUnit.SECONDS) // 2× the 3 × ~150 s round budget
    void leaderKilledDuringInFlightReadsAndNoReadResolvesToGarbage() {
        final int rounds = repeatRounds();
        final OutProcessVerifier verifier = new OutProcessVerifier();
        for (int r = 1; r <= rounds; r++) {
            round(verifier, r, rounds);
        }
    }

    private void round(OutProcessVerifier verifier, int r, int rounds) {
        // One forensics directory per round: target/chaos-LK-r<N>/ + chaos-dump-LK-r<N>.txt,
        // so a later round's logs never overwrite an earlier round's corpse.
        final String tag = "LK-r" + r;
        final List<String> failures = new ArrayList<>();
        ProcessCluster.BenchReport report = null;
        try (ProcessCluster cluster = new ProcessCluster(tag, PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // -- Phase 1: the workload, as its own JVM (the chaos fires mid-run).
            final ProcessCluster.ClientHandle handle = cluster.startClient(tag + "-bench",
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

            long killWallMs = -1;
            if (driverStart >= 0) {
                // -- Phase 2: kill -9 the current leader mid-reads at 0.60·D (the S1 plumbing).
                final long killAt = driverStart + (long) (KILL_FRACTION * BENCH_SECONDS * 1000L);
                sleepMillis(Math.max(0L, killAt - ProcessCluster.wallMsOfDay()));
                ProcessCluster.LeaderEvent leader = null;
                try {
                    leader = cluster.awaitLeader(ELECTION_DEADLINE_S);
                } catch (AssertionError e) {
                    failures.add("no leader to kill within " + ELECTION_DEADLINE_S + " s: " + e.getMessage());
                }
                if (leader != null) {
                    final int victim = leader.port();
                    LOGGER.info("P4 r{}/{}: kill -9 node-{} (current leader, term {})", r, rounds, victim, leader.term());
                    cluster.kill9(victim);
                    killWallMs = ProcessCluster.wallMsOfDay();
                    if (!cluster.awaitDeath(victim, 10)) {
                        throw new AssertionError(tag + ": node-" + victim
                                + " still alive 10 s after kill -9 (harness fault)");
                    }

                    // -- Phase 3: THE P4 BAR — the kill window actually straddled in-flight reads.
                    //    The bracketing heartbeats (≤ kill and ≥ kill+1 s) bound the window; a
                    //    positive resolved-GET delta across it means reads resolved while the
                    //    leader was dying.
                    final long overlap = overlapReadsAroundKill(cluster, handle, killWallMs);
                    LOGGER.info("P4 r{}/{}: kill window straddled {} resolved read(s)", r, rounds, overlap);
                    if (overlap <= 0) {
                        failures.add("the kill window straddled 0 resolved reads (overlap bar — without in-flight "
                                + "reads the no-garbage bars are vacuous for reads)");
                    }

                    // -- Phase 4: a new leader at a term above the victim's (liveness — the
                    //    recovery the in-flight reads retry into must have a serving leader).
                    final Optional<ProcessCluster.LeaderEvent> newLeader =
                            awaitNewLeader(cluster, leader.term(), ELECTION_DEADLINE_S);
                    if (newLeader.isEmpty()) {
                        failures.add("no new leader elected within " + ELECTION_DEADLINE_S + " s of the kill -9 of node-"
                                + victim + " (liveness — the client's retry/discovery recovery has nowhere to go)");
                    } else {
                        LOGGER.info("P4 r{}/{}: new leader node-{} at term {} (killed term {})",
                                r, rounds, newLeader.get().port(), newLeader.get().term(), leader.term());
                    }
                }
            } else {
                failures.add("overlap bar unevaluable: the chaos never fired (no anchor) — "
                        + "the no-garbage bars ran without a kill");
            }

            // -- Phase 5: the workload completes (no hung client) and its own ledger closes:
            //    abandoned=0 (in-flight ops either ACK with the correct value or fail loudly and
            //    retry — never silently lost, never hung) and rawViolations=0 — every resolved
            //    read, including every read resolved across the kill window, read back a known value.
            final ProcessCluster.ClientInvocation inv = handle.join(HARD_CAP_S);
            if (inv.hardTimeout()) {
                failures.add("the bench hit its hard cap (hung client — a read never failed cleanly nor resolved)");
            }
            try {
                report = cluster.benchReportFrom(inv);
                LOGGER.info("P4 r{}/{}: bench finished — {}", r, rounds, report.line());
            } catch (AssertionError e) {
                // The bench not completing is itself a bar miss (the ledger is unevaluable).
                failures.add("the bench did not complete (P4 bars unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned ops=" + report.abandoned() + " (P4 bar: zero — retry/discovery recovery lost work)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (P4 bar: zero — a read resolved to garbage)");
                }
            }

            failures.addAll(cluster.leaderPerTermViolations());
            if (!failures.isEmpty()) {
                // The heartbeats bracketing the kill ride along with the dump: the next
                // overlap miss reads itself (which resolved-GET counts crossed the window, when).
                final String evidence = killWallMs >= 0
                        ? progressEvidence(cluster, handle, killWallMs)
                        : null;
                verifier.fail(tag, cluster, report, failures, evidence); // writes target/chaos-dump-LK-r<n>.txt and throws
            }
            LOGGER.info("P4 r{}/{} green (overlap bar + ledger + liveness)", r, rounds);
        }
    }

    /**
     * The resolved-GET delta across the kill: the last heartbeat at-or-before the kill vs
     * the first heartbeat at least {@link #OVERLAP_POST_MARGIN_MS} past it. The kill falls
     * inside the gap between two consecutive 500 ms heartbeats, so the delta is exactly
     * the reads resolved during the window — the margin only widens that window so the
     * 6:2:1:1 mix cannot coin-flip it empty (class javadoc), while the delta still
     * brackets the kill (pre ≤ kill ≤ post). Waits for the bounding post-kill heartbeat so
     * the window is actually bounded before deciding.
     *
     * @throws AssertionError on a harness fault — a missing heartbeat on either side means the
     *         window is not bracketed and the overlap is unevaluable (the bench is likely hung)
     */
    private static long overlapReadsAroundKill(ProcessCluster cluster, ProcessCluster.ClientHandle handle,
                                               long killWallMs) {
        final long postBound = killWallMs + OVERLAP_POST_MARGIN_MS;
        final long deadline = System.nanoTime() + OVERLAP_DEADLINE_MS * 1_000_000L;
        List<ProcessCluster.ProgressSample> samples = List.of();
        while (true) {
            samples = cluster.progressSamples(handle);
            if (samples.stream().anyMatch(s -> s.tsMs() >= postBound)) {
                break;
            }
            if (System.nanoTime() >= deadline) {
                break;
            }
            sleepMillis(200);
        }
        long pre = -1;
        long post = -1;
        for (ProcessCluster.ProgressSample s : samples) {
            if (s.tsMs() <= killWallMs) {
                pre = Math.max(pre, s.resolvedGet());
            } else if (s.tsMs() >= postBound && post < 0) {
                post = s.resolvedGet();
            }
        }
        if (post < 0) {
            throw new AssertionError("P4: no progress heartbeat at least " + OVERLAP_POST_MARGIN_MS
                    + " ms past the kill within " + OVERLAP_DEADLINE_MS
                    + " ms (overlap unevaluable — the bench is likely hung)");
        }
        if (pre < 0) {
            throw new AssertionError("P4: no progress heartbeat at-or-before the kill in the client transcript "
                    + "(harness fault — the overlap window is not bracketed)");
        }
        return post - pre;
    }

    /**
     * Evidence slotted into the failure dump (the verifier's {@code --- section ---}): the
     * client's progress heartbeats bracketing the kill — last five at-or-before it, first
     * five at-or-after the {@code +1 s} witness bound — so a red overlap bar is
     * self-diagnosing: the counts say whether any GETs resolved across the window at all.
     */
    private static String progressEvidence(ProcessCluster cluster, ProcessCluster.ClientHandle handle,
                                           long killWallMs) {
        final long postBound = killWallMs + OVERLAP_POST_MARGIN_MS;
        final List<ProcessCluster.ProgressSample> pre = new ArrayList<>();
        final List<ProcessCluster.ProgressSample> post = new ArrayList<>();
        for (final ProcessCluster.ProgressSample s : cluster.progressSamples(handle)) {
            if (s.tsMs() <= killWallMs) {
                pre.add(s);
            } else if (s.tsMs() >= postBound && post.size() < 5) {
                post.add(s);
            }
        }
        final StringBuilder sb = new StringBuilder(512);
        sb.append("--- progress heartbeats around the kill (killWallMs=").append(killWallMs)
                .append(", witness bound +").append(OVERLAP_POST_MARGIN_MS).append(" ms) ---\n");
        if (pre.isEmpty()) {
            sb.append("  (no samples at-or-before the kill)\n");
        }
        for (int i = Math.max(0, pre.size() - 5); i < pre.size(); i++) {
            sb.append("  pre  ts=").append(pre.get(i).tsMs())
                    .append(" get=").append(pre.get(i).resolvedGet()).append('\n');
        }
        if (post.isEmpty()) {
            sb.append("  (no samples at-or-after the witness bound)\n");
        }
        for (final ProcessCluster.ProgressSample s : post) {
            sb.append("  post ts=").append(s.tsMs())
                    .append(" get=").append(s.resolvedGet()).append('\n');
        }
        return sb.toString();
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

    /**
     * R rounds — the kill landing time is racy by construction, so the plan's acceptance is
     * green ×3 (the in-JVM suite's {@code -Dstress.repeat} valve; default 3).
     */
    private static int repeatRounds() {
        final String raw = System.getProperty("stress.repeat", "3");
        int r;
        try {
            r = Integer.parseInt(raw);
        } catch (NumberFormatException ex) {
            throw new IllegalStateException("-Dstress.repeat must be a positive integer, got '" + raw + "'", ex);
        }
        if (r < 1) {
            throw new IllegalStateException("-Dstress.repeat must be >= 1, got " + r);
        }
        return r;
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
