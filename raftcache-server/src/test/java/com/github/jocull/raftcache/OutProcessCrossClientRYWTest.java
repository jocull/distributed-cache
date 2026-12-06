package com.github.jocull.raftcache;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Out-of-process twin of Phase P1 of {@code HARDENING-PLAN.md} — the cross-client
 * read-your-writes bar over the real OS-process boundary: three separate {@link NodeMain}
 * JVMs on the OOP matrix's reserved ports (9301–9303), and the two clients as one-shot
 * {@link ClientMain} JVMs:
 *
 * <ul>
 *   <li>A bootstraps on the full cluster list (leader discovery for its writes);</li>
 *   <li>B bootstraps on <b>one follower port only</b> — a read-only client never learns a
 *       leader, so every one of B's reads is served locally by that pinned node. A stale
 *       serve there is exactly the local-serving stale-read hole this bar guards;</li>
 *   <li>per round: A PUT seq r → ACK → B polls its pinned node until it serves seq r
 *       (bounded convergence, not strict immediacy — a legitimate follower lag is legal,
 *       a stuck one is not);</li>
 *   <li>a single {@code kill -9} of the current leader lands at 0.60 of the round timeline
 *       (never B's pin — when the pin holds leadership the other follower takes the bullet,
 *       which keeps B's read target alive and the two survivors in quorum). Unlike the
 *       in-JVM twin there is no restart: an unrestarted second leader kill would leave
 *       1/3 quorum and kill the cluster, and this twin's point is exactly that the
 *       survivors carry the writes and converge the lagging one.</li>
 * </ul>
 *
 * <p>Bars (a miss funnels through {@link OutProcessVerifier#fail} into
 * {@code target/chaos-dump-CrossClientRYW.txt} with the node log tails and the client
 * transcript):
 * <ol>
 *   <li>ACK continuity — A's PUT is ACKed within its per-round budget through the whole
 *       round timeline (the survivors keep serving writes after the kill);</li>
 *   <li>bounded RYW convergence — B's pinned node serves A's last-ACKed value within the
 *       per-round deadline;</li>
 *   <li>at-most-one-leader-per-term, mined over every node instance's log.</li>
 * </ol>
 *
 * <p>Mutation proof (per the plan): freezing B's pinned node ({@link ProcessCluster#stop} —
 * {@code SIGSTOP}) makes it permanently lagging — B's polls then return stale or hang to
 * the hard cap every round and bar 2 fires red. The guard stands on the read path's serve
 * choice, not on the kill.
 *
 * <p>Each client verb is its own JVM launch (the OOP boundary is the point), so the round
 * timeline is slower than the in-JVM twin's: 60 rounds, ~1–2 s per verb, the kill at round
 * 36 (0.60). The nominal run is ≈ 5 min; the timeout is the established 2× envelope.
 */
@Tag("oop")
class OutProcessCrossClientRYWTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessCrossClientRYWTest.class);

    private static final int PORT_A = 9301;
    private static final int PORT_B = 9302;
    private static final int PORT_C = 9303;

    /** The sole writer's key — one key, two clients (P1 shape). */
    private static final String KEY = "ryw-key";
    /** Fixed seed for the §4 value derivation — deterministic across runs. */
    private static final long SEED = 0x5EED_CAFE_BABE_0001L;

    /** The round timeline — the kill lands at 36/60 = 0.60, mid-steady. */
    private static final int TOTAL_ROUNDS = 60;
    private static final int PRE_KILL_ROUNDS = 36;

    /** A's per-round PUT budget (JVM launch + the client's own 3×2 s retry inside it). */
    private static final long PUT_DEADLINE_S = 20;
    /** B's per-round convergence deadline on the pinned node (each slice is a JVM launch). */
    private static final long CONVERGE_DEADLINE_S = 15;
    /** Poll slice between B's GETs. */
    private static final long POLL_SLICE_MS = 500L;

    /** Readiness / election / death polling deadlines. */
    private static final long READY_DEADLINE_S = 30;
    private static final long ELECTION_DEADLINE_S = 15;

    @Test
    @Timeout(value = 600, unit = TimeUnit.SECONDS) // 2× the ~5 min nominal round timeline
    void readsOwnWritesAcrossLeaderKill() {
        final OutProcessVerifier verifier = new OutProcessVerifier();
        final List<String> failures = new ArrayList<>();
        try (ProcessCluster cluster = new ProcessCluster("CrossClientRYW", PORT_A, PORT_B, PORT_C)) {
            cluster.startAll();
            cluster.awaitReady(READY_DEADLINE_S);

            // B's pin: a follower port (never the victim below). Prefer PORT_A, else PORT_B —
            // deterministic, and always distinct from the current leader.
            final int leaderPort = cluster.awaitLeader(ELECTION_DEADLINE_S).port();
            final int fPort = leaderPort == PORT_A ? PORT_B : PORT_A;
            LOGGER.info("CrossClientRYW(OOP): leader node-{}, B pinned to node-{}", leaderPort, fPort);

            int seq = 0;
            for (seq = 1; seq <= PRE_KILL_ROUNDS; seq++) {
                failures.addAll(rywRound(cluster, fPort, seq));
            }

            // The kill at 0.60 of the timeline: the CURRENT leader, or — when B's pin holds
            // leadership — the other follower, so B's read target stays alive throughout.
            final ProcessCluster.LeaderEvent atKill = cluster.awaitLeader(ELECTION_DEADLINE_S);
            final List<Integer> all = List.of(PORT_A, PORT_B, PORT_C);
            final int otherSlot = all.stream().filter(p -> p != atKill.port() && p != fPort).findFirst().orElseThrow();
            final int victim = atKill.port() == fPort ? otherSlot : atKill.port();
            LOGGER.info("CrossClientRYW(OOP): kill -9 node-{} (leader at term {})", victim, atKill.term());
            cluster.kill9(victim);
            if (!cluster.awaitDeath(victim, 10)) {
                throw new AssertionError("CrossClientRYW(OOP): node-" + victim + " still alive 10 s after kill -9 (harness fault)");
            }
            if (victim == atKill.port()) {
                // Liveness face: the survivors (quorum = B's pin + the other survivor) elect a
                // new leader — otherwise A's ACK continuity below is unevaluable.
                final java.util.Optional<ProcessCluster.LeaderEvent> newLeader =
                        awaitNewLeader(cluster, atKill.term(), ELECTION_DEADLINE_S);
                if (newLeader.isEmpty()) {
                    failures.add("no new leader at a term above " + atKill.term() + " within " + ELECTION_DEADLINE_S
                            + " s of the kill -9 of node-" + victim + " (liveness)");
                }
            }

            for (; seq <= TOTAL_ROUNDS; seq++) {
                failures.addAll(rywRound(cluster, fPort, seq));
            }

            failures.addAll(cluster.leaderPerTermViolations());
            if (!failures.isEmpty()) {
                verifier.fail("CrossClientRYW", cluster, null, failures); // writes target/chaos-dump-CrossClientRYW.txt and throws
            }
            LOGGER.info("CrossClientRYW(OOP): {} rounds done across the kill, 0 bar failures", TOTAL_ROUNDS);
        }
    }

    // ---------------------------------------------------------------------------
    // One RYW round
    // ---------------------------------------------------------------------------

    /**
     * One round: A PUTs {@code (KEY, seq)} (bar 1 — ACK within the budget) then B polls its
     * pinned node until it serves seq (bar 2 — bounded convergence). A is the sole writer
     * and the rounds are serial, so "B reads A's last-ACKed value" is exactly "B's payload
     * equals this round's encoded value".
     */
    private List<String> rywRound(ProcessCluster cluster, int fPort, int seq) {
        final List<String> bad = new ArrayList<>();
        final String value = encodeValue(seq);

        final ProcessCluster.ClientInvocation put = awaitPut(cluster, "a-put-" + seq, KEY, value, PUT_DEADLINE_S);
        if (!put.ok()) {
            bad.add("round " + seq + ": PUT of seq " + seq + " not ACKed within " + PUT_DEADLINE_S + " s (the cluster "
                    + "must keep ACKing through the kill timeline; rc=" + put.rc()
                    + (put.hardTimeout() ? " (hard timeout)" : "")
                    + " stderr=" + put.stderr().strip() + ")");
            return bad; // an un-ACKed PUT imposes no RYW obligation this round
        }

        final long deadline = System.nanoTime() + CONVERGE_DEADLINE_S * 1_000_000_000L;
        ProcessCluster.GetResult last = null;
        boolean served = false;
        while (true) {
            last = cluster.getAt("127.0.0.1:" + fPort, "b-get-" + seq, KEY);
            if (last.ok() && value.equals(last.payload())) {
                served = true; // B read A's last-ACKed value — RYW holds
                break;
            }
            if (System.nanoTime() >= deadline) {
                break;
            }
            sleepMillis(POLL_SLICE_MS);
        }
        if (!served) {
            bad.add("round " + seq + ": RYW violation — B (pinned to node-" + fPort + ") did not read A's ACKed "
                    + "value for seq " + seq + " within " + CONVERGE_DEADLINE_S + " s; last read: " + describe(last));
        }
        return bad;
    }

    // ---------------------------------------------------------------------------
    // Polling + value machinery
    // ---------------------------------------------------------------------------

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
            sleepMillis(POLL_SLICE_MS);
        }
    }

    /** Polls for the first leadership event strictly above {@code minTerm} (or the deadline). */
    private static java.util.Optional<ProcessCluster.LeaderEvent> awaitNewLeader(ProcessCluster cluster,
                                                                                 int minTerm, long deadlineSeconds) {
        final long deadline = System.nanoTime() + deadlineSeconds * 1_000_000_000L;
        while (true) {
            final java.util.Optional<ProcessCluster.LeaderEvent> ev = cluster.newLeaderAfterTerm(minTerm);
            if (ev.isPresent() || System.nanoTime() >= deadline) {
                return ev;
            }
            sleepMillis(POLL_SLICE_MS);
        }
    }

    /**
     * {@code value(key, seq) = hex(key) ‖ seq ‖ seed} as ASCII — the §4 derivation verbatim
     * (the driver's private {@code encodeValue} with a fixed test seed). Written as a plain
     * string and read back as the same text: ASCII is printable UTF-8, so the client's value
     * rendering round-trips it identity.
     */
    private static String encodeValue(long seq) {
        final StringBuilder sb = new StringBuilder(KEY.length() * 2 + 32);
        for (byte b : KEY.getBytes(StandardCharsets.UTF_8)) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        sb.append(String.format("%016x", seq));
        sb.append(String.format("%016x", SEED));
        return sb.toString();
    }

    private static String describe(ProcessCluster.GetResult got) {
        return got == null ? "(no read completed)"
                : "ok=" + got.ok() + " absent=" + got.absent() + " hardFailure=" + got.hardFailure()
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
