package com.github.jocull.raftcache;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Out-of-process evidence for the {@code design/FAILOVER.md} §7 bars — the operator-initiated
 * leader handover (Redis {@code CLUSTER FAILOVER} parity) driven through the REAL one-shot
 * {@code RedisCliMain} verb. SIGKILL the current leader, then run the CLI against the surviving
 * cluster: the <b>automatic</b> form (bare {@code FAILOVER} — the sane default, the client
 * auto-selecting the most up-to-date follower) on odd rounds, and the <b>explicit</b> form
 * ({@code FAILOVER --node <host:port>}) on even rounds. The explicit round is the sharper
 * discriminator: after the kill, the two survivors are election-equivalent, so a natural
 * timeout election could have promoted either one — only the target-directed pre-vote round can
 * deterministically land leadership on the node the operator named.
 *
 * <p>Hard bars per round (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-FO-r<round>.txt}):
 * <ol>
 *   <li>the CLI exits 0 and prints the §6 success contract — {@code (status) OK} plus
 *       {@code New leader: NodeAddress{address='127.0.0.1:<port>'}} (a miss is a clean
 *       {@code rc≠0}, not a hard-killed {@code rc=-1}: the harness's 90 s cap sits well past
 *       the client's 3×10 s failover budget);</li>
 *   <li>the new leader is a survivor of the kill, witnessed in the node logs — the newest
 *       leadership claim is at the CLI-reported port, at a term strictly above the killed
 *       leader's (the client's poll and the logs must agree on WHO leads);</li>
 *   <li>the explicit round only: the CLI-reported leader is exactly the named target — the
 *       bar for the {@code --node} form; an implementation that ignores the target passes by
 *       natural-election luck at most about half the rounds;</li>
 *   <li>the key committed before the kill reads back its exact value from the new leader's
 *       local view — no loss (the handover lost no committed data);</li>
 *   <li>at-most-one-leader-per-term, mined over every node instance's log.</li>
 * </ol>
 *
 * <p>Mutation proof: in-JVM per §7 (done — forcing the pre-vote grant to accept a behind
 * candidate makes the "behind target loses" test fail; restoring it goes green) — the OOP bars
 * pin the end-to-end contract on top of that.
 *
 * <p>The handover races a natural timeout election (150–300 ms timers on the two survivors),
 * so the acceptance is <b>green ×3</b> — the same {@code -Dstress.repeat} valve the in-JVM
 * suite uses (default 3 rounds; each round is a fresh cluster on the OOP matrix ports
 * 9301–9303, odd rounds automatic, even rounds explicit).
 *
 * <p>{@code @Timeout(2× budget)} per §7 — a hung scenario fails CI instead of freezing it.
 */
@Tag("oop")
class OutProcessFailoverTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessFailoverTest.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    // Live-leader handover matrix — a DISTINCT port range so it never collides with the
    // kill-first FO-r<round> scenarios (9301–9303) if the two tests share a surefire fork.
    private static final int LPORT_A = 9401;
    private static final int LPORT_B = 9402;
    private static final int LPORT_C = 9403;

    /** The no-loss canary: committed before the kill, must survive the handover. */
    private static final String KEY = "fo-key";
    private static final String VALUE = "committed-value";

    /** Readiness / initial-leader / post-failover-settle polling deadlines (the LK values). */
    private static final long READY_DEADLINE_S = 30;
    private static final long INITIAL_LEADER_DEADLINE_S = 15;
    /** Settle deadline for the log cross-check and the read-back after a confirmed handover. */
    private static final long SETTLE_DEADLINE_S = 10;

    /** The §6 success line: {@code New leader: NodeAddress{address='127.0.0.1:<port>'}}. */
    private static final Pattern NEW_LEADER_LINE = Pattern
            .compile("New leader: NodeAddress\\{address='127\\.0\\.0\\.1:(\\d+)'\\}");

    @Test
    @Timeout(value = 720, unit = TimeUnit.SECONDS) // 2× the 3 × ~120 s round budget
    void operatorInitiatedFailoverHandsOverToAutoPickAndToNamedTarget() {
        final int rounds = repeatRounds();
        final OutProcessVerifier verifier = new OutProcessVerifier();
        for (int r = 1; r <= rounds; r++) {
            if (r % 2 == 1) {
                roundAuto(verifier, r, rounds);
            } else {
                roundExplicit(verifier, r, rounds);
            }
        }
    }

    /**
     * LIVE-LEADER handover (the user's failing case, {@code design/FAILOVER.md} §parity): the
     * leader is STILL ALIVE when {@code FAILOVER} runs — no kill. This is the case the
     * kill-first matrix above never covers, and the one that times out in the field: the bare
     * auto form on odd rounds, the {@code --node} explicit form on even rounds. Same hard bars
     * as the kill-first rounds (the §6 success contract, the confirmed leader at a term above
     * the incumbent's, the explicit-target bar, the no-loss read-back, at-most-one-leader-per-
     * term) — but here the incumbent is not killed, so convergence is a <em>handover</em> the
     * pre-vote round must win against a live, heartbeating leader, not a natural election over
     * a dead one.
     *
     * <p>This is the discriminating test for the live-leader defect: it must FAIL while the
     * handover times out and PASS once the handover converges to the named/auto target.
     */
    @Test
    @Timeout(value = 600, unit = TimeUnit.SECONDS) // 2× the rounds × (client 10 s budget + bring-up)
    void operatorInitiatedFailoverWithLiveLeaderConvergesToTarget() {
        final int rounds = repeatRounds();
        final OutProcessVerifier verifier = new OutProcessVerifier();
        for (int r = 1; r <= rounds; r++) {
            liveRound(verifier, r, rounds, r % 2 == 0); // odd auto, even explicit
        }
    }

    /**
     * One live-leader round: bring the cluster up with a LIVE leader (no kill), commit the
     * canary, then run {@code FAILOVER} (auto or {@code --node}) and hold the full bar set.
     */
    private void liveRound(OutProcessVerifier verifier, int r, int rounds, boolean explicit) {
        final String tag = "FO-LIVE-r" + r;
        final List<String> failures = new ArrayList<>();
        try (ProcessCluster cluster = new ProcessCluster(tag, LPORT_A, LPORT_B, LPORT_C)) {
            final ProcessCluster.LeaderEvent leader = bringUpLeader(cluster, tag, r, rounds, failures);
            if (leader != null) {
                final int target = liveFollowerPort(leader.port());
                final ProcessCluster.ClientInvocation fo = explicit
                        ? cluster.runCli(tag + "-failover-node", "failover", "--node", "127.0.0.1:" + target)
                        : cluster.runCli(tag + "-failover", "failover");
                checkFailoverOutcome(cluster, tag, r, rounds, fo, leader, explicit ? target : null, failures);
                failures.addAll(cluster.leaderPerTermViolations());
            }
            if (!failures.isEmpty()) {
                verifier.fail(tag, cluster, null, failures); // writes target/chaos-dump-FO-LIVE-r<n>.txt and throws
            }
            LOGGER.info("FO-LIVE r{}/{} green ({})", r, rounds,
                    explicit ? "explicit --node handover to node-" + liveFollowerPort(leader.port())
                            : "auto-select handover");
        }
    }

    /**
     * The shared live-bring-up: bring the cluster up, await the initial leader, commit the
     * canary — but do NOT kill the leader. Returns the live leader's event (the handover's
     * baseline), or {@code null} when the round is unevaluable.
     */
    private static ProcessCluster.LeaderEvent bringUpLeader(ProcessCluster cluster, String tag,
                                                            int r, int rounds, List<String> failures) {
        try {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);
        } catch (AssertionError e) {
            failures.add(tag + ": the cluster never became ready (no write resolves) — " + firstLine(e.getMessage()));
            return null;
        }
        final ProcessCluster.LeaderEvent leader;
        try {
            leader = cluster.awaitLeader(INITIAL_LEADER_DEADLINE_S);
        } catch (AssertionError e) {
            failures.add(tag + ": no initial leader within " + INITIAL_LEADER_DEADLINE_S + " s — " + firstLine(e.getMessage()));
            return null;
        }
        LOGGER.info("FO-LIVE r{}/{}: live leader node-{} at term {} — committing the canary, then failover with the leader ALIVE",
                r, rounds, leader.port(), leader.term());
        try {
            cluster.put(tag + "-canary", KEY, VALUE);
        } catch (AssertionError e) {
            failures.add(tag + ": the canary write " + KEY + " did not resolve quorum-committed before the failover — "
                    + firstLine(e.getMessage()));
            return null;
        }
        return leader;
    }

    /**
     * The explicit round's target: the first cluster-order port that is NOT the live leader —
     * a live FOLLOWER the operator names (mirrors the kill-first round's survivor pick).
     */
    private static int liveFollowerPort(int leaderPort) {
        for (final int p : new int[]{LPORT_A, LPORT_B, LPORT_C}) {
            if (p != leaderPort) {
                return p;
            }
        }
        throw new AssertionError("no follower port to name (leaderPort=" + leaderPort + ")");
    }

    /**
     * The automatic round (the sane default): kill the leader, run bare {@code FAILOVER}, and
     * require the CLI's confirmed leader to be one of the survivors at a term above the
     * killed leader's, with the committed key intact.
     */
    private void roundAuto(OutProcessVerifier verifier, int r, int rounds) {
        final String tag = "FO-r" + r;
        final List<String> failures = new ArrayList<>();
        try (ProcessCluster cluster = new ProcessCluster(tag, PORT_A, PORT_B, PORT_C)) {
            final ProcessCluster.LeaderEvent oldLeader = bringUpAndKillLeader(cluster, tag, r, rounds, failures);
            if (oldLeader != null) {
                // THE BAR: the bare verb (auto-select) hands over leadership — the CLI's exit
                // code is the contract (0 = a leader was confirmed on the reported node).
                final ProcessCluster.ClientInvocation fo = cluster.runCli(tag + "-failover", "failover");
                checkFailoverOutcome(cluster, tag, r, rounds, fo, oldLeader, null, failures);
                failures.addAll(cluster.leaderPerTermViolations());
            }
            if (!failures.isEmpty()) {
                verifier.fail(tag, cluster, null, failures); // writes target/chaos-dump-FO-r<n>.txt and throws
            }
            LOGGER.info("FO r{}/{} green (auto-select handover)", r, rounds);
        }
    }

    /**
     * The explicit round (the sharper discriminator): name a surviving node with
     * {@code FAILOVER --node <host:port>} and require THAT node to be the confirmed leader —
     * the natural election after the kill could have picked either survivor, so only the
     * target-directed path can satisfy this bar deterministically.
     */
    private void roundExplicit(OutProcessVerifier verifier, int r, int rounds) {
        final String tag = "FO-r" + r;
        final List<String> failures = new ArrayList<>();
        try (ProcessCluster cluster = new ProcessCluster(tag, PORT_A, PORT_B, PORT_C)) {
            final ProcessCluster.LeaderEvent oldLeader = bringUpAndKillLeader(cluster, tag, r, rounds, failures);
            if (oldLeader != null) {
                final int target = survivorPort(oldLeader.port());
                final ProcessCluster.ClientInvocation fo = cluster.runCli(tag + "-failover-node",
                        "failover", "--node", "127.0.0.1:" + target);
                checkFailoverOutcome(cluster, tag, r, rounds, fo, oldLeader, target, failures);
                failures.addAll(cluster.leaderPerTermViolations());
            }
            if (!failures.isEmpty()) {
                verifier.fail(tag, cluster, null, failures); // writes target/chaos-dump-FO-r<n>.txt and throws
            }
            LOGGER.info("FO r{}/{} green (explicit --node handover to node-{})", r, rounds, survivorPort(oldLeader.port()));
        }
    }

    /**
     * The shared pre-failover phase: bring the cluster up, await the initial leader, commit
     * the canary key (the no-loss bar's precondition — the write resolves quorum-committed),
     * and SIGKILL the leader — the chaos the handover recovers from.
     *
     * @return the killed leader's event; {@code null} when the round is unevaluable (the
     *         caller funnels the accumulated failures)
     */
    private static ProcessCluster.LeaderEvent bringUpAndKillLeader(ProcessCluster cluster, String tag,
                                                                    int r, int rounds, List<String> failures) {
        try {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);
        } catch (AssertionError e) {
            failures.add(tag + ": the cluster never became ready (no write resolves) — " + firstLine(e.getMessage()));
            return null;
        }
        final ProcessCluster.LeaderEvent oldLeader;
        try {
            oldLeader = cluster.awaitLeader(INITIAL_LEADER_DEADLINE_S);
        } catch (AssertionError e) {
            failures.add(tag + ": no initial leader within " + INITIAL_LEADER_DEADLINE_S + " s — " + firstLine(e.getMessage()));
            return null;
        }
        LOGGER.info("FO r{}/{}: initial leader node-{} at term {} — committing the canary key, then killing it",
                r, rounds, oldLeader.port(), oldLeader.term());
        try {
            cluster.put(tag + "-canary", KEY, VALUE);
        } catch (AssertionError e) {
            failures.add(tag + ": the canary write " + KEY + " did not resolve quorum-committed before the kill — "
                    + firstLine(e.getMessage()));
            return null;
        }
        cluster.kill9(oldLeader.port());
        if (!cluster.awaitDeath(oldLeader.port(), 10)) {
            throw new AssertionError(tag + ": node-" + oldLeader.port()
                    + " still alive 10 s after kill -9 (harness fault)");
        }
        LOGGER.info("FO r{}/{}: node-{} killed", r, rounds, oldLeader.port());
        return oldLeader;
    }

    /**
     * The post-CLI bars over one round's outcome (both forms): the §6 success contract, the
     * survivor/term bars, the explicit-target bar when a target was named, and the no-loss
     * read-back on the new leader.
     */
    private static void checkFailoverOutcome(ProcessCluster cluster, String tag, int r, int rounds,
                                             ProcessCluster.ClientInvocation fo, ProcessCluster.LeaderEvent oldLeader,
                                             Integer expectedTarget, List<String> failures) {
        if (!fo.ok()) {
            failures.add(tag + ": FAILOVER rc=" + fo.rc()
                    + (fo.hardTimeout() ? " (hard timeout — the client's budget was exceeded)" : "")
                    + "\nstdout: " + fo.stdout() + "\nstderr: " + fo.stderr());
            return;
        }
        if (!fo.stdout().contains("(status) OK")) {
            failures.add(tag + ": FAILOVER exited 0 but the §6 success contract is missing (no '(status) OK') — stdout: "
                    + fo.stdout());
        }
        final Integer newLeaderPort = parseNewLeader(fo.stdout());
        if (newLeaderPort == null) {
            failures.add(tag + ": FAILOVER exited 0 but printed no 'New leader: …' line — stdout: " + fo.stdout());
            return;
        }
        if (expectedTarget != null && !expectedTarget.equals(newLeaderPort)) {
            failures.add(tag + ": the --node form did not land leadership on the named target — the CLI reports "
                    + "node-" + newLeaderPort + " but the operator named node-" + expectedTarget
                    + " (the discriminating bar: the election must go to the named node, not to natural-election luck)");
        }
        if (oldLeader.port() == newLeaderPort) {
            failures.add(tag + ": the CLI reports the killed node-" + newLeaderPort
                    + " as the new leader — a dead node cannot confirm leadership (harness or protocol fault)");
            return;
        }
        // Log cross-check: the newest leadership claim in the node logs is at the CLI-reported
        // port, at a term strictly above the killed leader's — the client's poll and the logs
        // must agree on who leads.
        final Optional<ProcessCluster.LeaderEvent> onLog = awaitLogCrossCheck(cluster, newLeaderPort,
                oldLeader.term(), SETTLE_DEADLINE_S);
        if (onLog.isEmpty()) {
            failures.add(tag + ": the node logs show no leadership at node-" + newLeaderPort + " above term "
                    + oldLeader.term() + " within " + SETTLE_DEADLINE_S + " s — the client confirmed a leader the logs do not back");
        } else {
            LOGGER.info("FO r{}/{}: log cross-check — node-{} leads at term {} (killed leader was term {})",
                    r, rounds, onLog.get().port(), onLog.get().term(), oldLeader.term());
        }
        // No loss: the key committed before the kill reads back its exact value from the
        // new leader's local view (a read is served locally on any node — B §4.3).
        final ProcessCluster.GetResult read = awaitReadAt(cluster, tag, newLeaderPort, SETTLE_DEADLINE_S);
        if (read == null || !read.ok()) {
            failures.add(tag + ": the pre-kill committed key " + KEY + " is not readable from the new leader "
                    + "node-" + newLeaderPort + " (loss — read=" + read + ")");
        } else if (!VALUE.equals(read.payload())) {
            failures.add(tag + ": the pre-kill committed key read back as '" + read.payload() + "' but '"
                    + VALUE + "' was committed (garbage)");
        }
    }

    /**
     * Polls the mined leadership events until the NEWEST claim is at {@code port}, at a term
     * strictly above {@code minTerm} (the kill + handover must have superseded the victim).
     * The newest-claim (not first-above) form: the natural timeout election may have claimed
     * the other survivor first at term+1, and the promoted node then superseded it — only the
     * newest claim is the current leader.
     */
    private static Optional<ProcessCluster.LeaderEvent> awaitLogCrossCheck(ProcessCluster cluster, int port,
                                                                           int minTerm, long deadlineSeconds) {
        final long deadline = System.nanoTime() + deadlineSeconds * 1_000_000_000L;
        while (true) {
            final List<ProcessCluster.LeaderEvent> events = cluster.leaderEvents();
            if (!events.isEmpty()) {
                final ProcessCluster.LeaderEvent newest = events.get(events.size() - 1);
                if (newest.term() > minTerm && newest.port() == port) {
                    return Optional.of(newest);
                }
            }
            if (System.nanoTime() >= deadline) {
                return Optional.empty();
            }
            sleepMillis(500);
        }
    }

    /**
     * Polls the new leader for the canary key until it resolves (the handover is confirmed by
     * the CLI before this runs, so this is a settle-wait, not a correctness gate) — returns
     * the last attempt when the deadline elapses absent or faulty.
     */
    private static ProcessCluster.GetResult awaitReadAt(ProcessCluster cluster, String tag, int port,
                                                        long deadlineSeconds) {
        final long deadline = System.nanoTime() + deadlineSeconds * 1_000_000_000L;
        while (true) {
            final ProcessCluster.GetResult g = cluster.getAt("127.0.0.1:" + port, tag + "-readback", KEY);
            if (g.ok() || System.nanoTime() >= deadline) {
                return g;
            }
            sleepMillis(500);
        }
    }

    /** The §6 line parser — the confirmed leader's port, or {@code null} when absent/malformed. */
    private static Integer parseNewLeader(String stdout) {
        for (final String line : stdout.split("\n", -1)) {
            final Matcher m = NEW_LEADER_LINE.matcher(line);
            if (m.find()) {
                return Integer.parseInt(m.group(1));
            }
        }
        return null;
    }

    /** The first surviving port in cluster order — the node the explicit round names. */
    private static int survivorPort(int deadPort) {
        for (final int p : new int[]{PORT_A, PORT_B, PORT_C}) {
            if (p != deadPort) {
                return p;
            }
        }
        throw new AssertionError("no survivor port to name (deadPort=" + deadPort + ")");
    }

    /** One failure line per bar, without the multi-line log tails drowning the dump summary. */
    private static String firstLine(String message) {
        if (message == null) {
            return "";
        }
        final int nl = message.indexOf('\n');
        return nl < 0 ? message : message.substring(0, nl);
    }

    /**
     * R rounds — the handover races a natural timeout election by construction, so the
     * acceptance is green ×3 (the in-JVM suite's {@code -Dstress.repeat} valve; default 3).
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
