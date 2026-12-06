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
 * Out-of-process H1 of {@code STRESS-CHAOS.md} §6 (row 293) + §9 — "unclean death of 1 of 3
 * (no {@code close()}, OS-level kill), restart of the victim; rejoin from the <em>live
 * quorum</em>: the restarted node re-replicates (log, or snapshot after compaction) and the
 * fold survives — the same Raft-level durability as S1/S2, but over the real OS-process
 * boundary (orphaned sockets, port reuse), which S1/S2's in-process {@code hardStop} cannot
 * see. <b>No disk involved</b> — a survivor holds the committed log.
 *
 * <p>Sequence (a deterministic state script — H1 has no mid-workload phase, so there is no
 * phase-fraction to schedule):
 * <ol>
 *   <li>three {@link NodeMain} JVMs on 9301–9303 (the OOP matrix's reserved ports); canaries
 *       quorum-committed <em>before</em> the death — the pre-kill fold;</li>
 *   <li><b>kill -9 the current leader</b> (bypasses the JVM shutdown hook — the unclean
 *       death); the two survivors keep serving the fold and a new leader lands;</li>
 *   <li>a <b>post-kill write</b> quorum-ACKs among the survivors — it joins the fold; the
 *       rejoin must replay exactly this entry (the re-replication headline);</li>
 *   <li><b>restart the victim on its fixed port</b> (port reuse after an unclean death);
 *       it must serve the whole fold — including the post-kill entry — byte-identically;</li>
 *   <li><b>a second kill -9 of the (current) leader</b>: the restarted node is now a quorum
 *       member, and the cluster must stay live with only two of three — a rejoined node with
 *       a stale or missing log would sink the election (log-up-to-date rule) or the quorum;
 *       a post-second-kill write joins the fold again and its victim rejoins the same way;</li>
 *   <li>a <b>final bench</b> over the healed three-node cluster closes the durability face
 *       (the run's own ledger: zero abandoned, zero impossible values);</li>
 *   <li>every canary byte-identical on <em>every</em> node process; at-most-one-leader-per-term
 *       mined over <em>every</em> process instance (corpse and rebirth alike).</li>
 * </ol>
 *
 * <p>Hard bars (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-H1.txt}): survivors keep serving; a new leader exists after each
 * kill; the post-kill writes commit (quorum liveness); every restarted victim serves the full
 * fold byte-identically (re-replication/convergence); the final bench resolves work with
 * {@code abandoned=0} and {@code rawViolations=0}; the fold survives on all three nodes;
 * at-most-one-leader-per-term.
 *
 * <p>Soft (reported, never gated — {@code STRESS-CHAOS.md} §8): new leader ≤ 5 s after a kill.
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessH1Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessH1Test.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    private static final long BENCH_SECONDS = 15;
    private static final int RATE_OPS_PER_S = 100;

    /** §8 soft SLO: new leader elected ≤ 5 s after a kill — reported, never gated. */
    private static final long NEW_LEADER_SLO_MS = 5_000L;

    /** Liveness / readiness / rejoin polling deadlines (seconds) — the bar is "it converges", the deadline is the budget. */
    private static final long READY_DEADLINE_S = 30;
    private static final long ELECTION_DEADLINE_S = 15;
    private static final long LIVENESS_DEADLINE_S = 20;
    private static final long SERVE_DEADLINE_S = 30;

    /** The fold entries written while a victim is down — the rejoin must replay them. */
    private static final String POST_KILL_KEY = "oop-h1-postkill";
    private static final String POST_KILL_VALUE = "oop-h1-postkill-fold";
    private static final String POST_KILL2_KEY = "oop-h1-postkill2";
    private static final String POST_KILL2_VALUE = "oop-h1-postkill2-fold";

    @Test
    @Timeout(value = 300, unit = TimeUnit.SECONDS) // 2× the ~150 s expected budget
    void h1UncleanKillOfOneOfThreeThenRestartRejoinsFromTheLiveQuorumAndTheFoldSurvives() throws IOException {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        final List<String> failures = new ArrayList<>();
        ProcessCluster.BenchReport report = null;
        try (ProcessCluster cluster = new ProcessCluster("H1", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // The pre-kill fold: canaries quorum-committed before the unclean death.
            final Map<String, byte[]> fold = seedCanaries(cluster, "oop-h1-canary");

            // -- Phase 1: the unclean death — kill -9 the current leader (bypasses the shutdown hook).
            final ProcessCluster.LeaderEvent leader = cluster.awaitLeader(ELECTION_DEADLINE_S);
            final int victim = leader.port();
            final int victimTerm = leader.term();
            LOGGER.info("H1: kill -9 node-{} (current leader, term {})", victim, victimTerm);
            final long killWallMs = ProcessCluster.wallMsOfDay();
            cluster.kill9(victim);
            if (!cluster.awaitDeath(victim, 10)) {
                throw new AssertionError("H1: node-" + victim + " still alive 10 s after kill -9 (harness fault)");
            }

            // -- Phase 2: the live quorum keeps serving; a new leader lands (≤ 5 s is the soft SLO).
            final Optional<ProcessCluster.LeaderEvent> newLeader =
                    awaitNewLeader(cluster, victimTerm, ELECTION_DEADLINE_S);
            if (newLeader.isEmpty()) {
                failures.add("no new leader elected within " + ELECTION_DEADLINE_S + " s of the kill -9 of node-"
                        + victim + " (liveness)");
            } else {
                final long electionMs = newLeader.get().tsMs() - killWallMs;
                if (electionMs > NEW_LEADER_SLO_MS) {
                    LOGGER.warn("H1: soft SLO missed — new leader node-{} (term {}) in {} ms > {} ms (reported only)",
                            newLeader.get().port(), newLeader.get().term(), electionMs, NEW_LEADER_SLO_MS);
                } else {
                    LOGGER.info("H1: soft SLO met — new leader node-{} (term {}) in {} ms",
                            newLeader.get().port(), newLeader.get().term(), electionMs);
                }
            }

            // The two survivors keep serving the committed state…
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                if (port == victim) {
                    continue;
                }
                failures.addAll(checkNodeServesFold(cluster, port, fold, "survivor node-" + port + " after the kill"));
            }

            // …and commit new work (quorum = the two survivors). The post-kill entry joins the fold —
            // the rejoin must replay exactly it.
            final ProcessCluster.ClientInvocation postKill =
                    awaitPut(cluster, "h1-postkill-put", POST_KILL_KEY, POST_KILL_VALUE, LIVENESS_DEADLINE_S);
            if (!postKill.ok()) {
                failures.add("the two survivors could not commit a write after the kill (quorum liveness): put "
                        + POST_KILL_KEY + " rc=" + postKill.rc() + (postKill.hardTimeout() ? " (hard timeout)" : ""));
            } else {
                fold.put(POST_KILL_KEY, POST_KILL_VALUE.getBytes(StandardCharsets.UTF_8));
            }

            // -- Phase 3: restart the victim on its fixed port (port reuse after an unclean death).
            //    It must re-replicate the whole fold — including the post-kill entry — from the live quorum.
            cluster.startNode(victim);
            failures.addAll(checkNodeServesFold(cluster, victim, fold, "restarted node-" + victim + " after rejoin"));

            // -- Phase 4: the second unclean death — kill -9 the current leader again. The restarted
            //    node is now a quorum member; with only two of three the cluster must stay live and
            //    commit — a rejoined node with a stale or missing log would sink the election or the quorum.
            final ProcessCluster.LeaderEvent leader2 = cluster.awaitLeader(ELECTION_DEADLINE_S);
            final int victim2 = leader2.port();
            final int victim2Term = leader2.term();
            LOGGER.info("H1: second kill -9 node-{} (current leader, term {})", victim2, victim2Term);
            final long kill2WallMs = ProcessCluster.wallMsOfDay();
            cluster.kill9(victim2);
            if (!cluster.awaitDeath(victim2, 10)) {
                throw new AssertionError("H1: node-" + victim2 + " still alive 10 s after kill -9 (harness fault)");
            }
            final Optional<ProcessCluster.LeaderEvent> newLeader2 =
                    awaitNewLeader(cluster, victim2Term, ELECTION_DEADLINE_S);
            if (newLeader2.isEmpty()) {
                failures.add("no new leader elected within " + ELECTION_DEADLINE_S + " s of the second kill -9 (liveness)");
            } else {
                final long electionMs = newLeader2.get().tsMs() - kill2WallMs;
                LOGGER.info("H1: new leader node-{} (term {}) in {} ms after the second kill {}",
                        newLeader2.get().port(), newLeader2.get().term(), electionMs,
                        electionMs <= NEW_LEADER_SLO_MS ? "(soft SLO met)" : "(soft SLO missed — reported only)");
            }
            final ProcessCluster.ClientInvocation postKill2 =
                    awaitPut(cluster, "h1-postkill2-put", POST_KILL2_KEY, POST_KILL2_VALUE, LIVENESS_DEADLINE_S);
            if (!postKill2.ok()) {
                failures.add("the cluster could not commit a write after the second kill (the restarted node "
                        + "must be a live quorum member): put " + POST_KILL2_KEY + " rc=" + postKill2.rc()
                        + (postKill2.hardTimeout() ? " (hard timeout)" : ""));
            } else {
                fold.put(POST_KILL2_KEY, POST_KILL2_VALUE.getBytes(StandardCharsets.UTF_8));
            }

            // -- Phase 5: restart victim2 too — back to three nodes, each an unclean-death survivor.
            cluster.startNode(victim2);
            failures.addAll(checkNodeServesFold(cluster, victim2, fold, "restarted node-" + victim2 + " after rejoin"));

            // -- Phase 6: the durability face over the healed three-node cluster — the run's own ledger bars.
            try {
                report = cluster.bench(BENCH_SECONDS, "h1-final-bench",
                        "--rate", String.valueOf(RATE_OPS_PER_S), "--mix", "6:2:1:1", "--seed", "42");
                LOGGER.info("H1: final bench finished — {}", report.line());
            } catch (AssertionError e) {
                // A bench that dies is a bar miss too (the durability face is unevaluable) — funnel for forensics.
                failures.add("the final bench did not complete (durability face unevaluable): " + e.getMessage());
            }
            if (report != null) {
                if (report.resolvedTotal() == 0L) {
                    failures.add("the run resolved no work (report=" + report.line() + ")");
                }
                if (report.abandoned() != 0L) {
                    failures.add("abandoned writes=" + report.abandoned() + " (H1 bar: zero abandoned writes)");
                }
                if (report.rawViolations() != 0L) {
                    failures.add("impossible values=" + report.rawViolations() + " (H1 bar: zero)");
                }
            }

            // -- Phase 7: the fold survives — every canary byte-identical on every node process.
            for (final int port : List.of(PORT_A, PORT_B, PORT_C)) {
                failures.addAll(checkNodeServesFold(cluster, port, fold, "node-" + port + " after the final bench"));
            }

            // -- Phase 8: the safety net, mined over every process instance (corpse and rebirth alike).
            failures.addAll(cluster.leaderPerTermViolations());

            if (!failures.isEmpty()) {
                verifier.fail("H1", cluster, report, failures); // writes target/chaos-dump-H1.txt and throws
            }
        }
    }

    // -----------------------------------------------------------------------
    // Polling + fold checks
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
     * racing a re-replication apply).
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
