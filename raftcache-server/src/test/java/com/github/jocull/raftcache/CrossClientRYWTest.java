package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.ChaosDirector;
import com.github.jocull.raftcache.lib.cache.NoLeaderException;
import com.github.jocull.raftcache.lib.cache.RemoteCacheClient;
import com.github.jocull.raftcache.lib.cache.StressCluster;
import com.github.jocull.raftcache.lib.cache.StressVerifier;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Phase P1 of {@code HARDENING-PLAN.md} — the cross-client read-your-writes bar: after client
 * A's PUT of {@code ryw-key} is ACKed, a <em>different</em> client B must read A's value
 * (unless a newer write was ACKed — structurally excluded here, A is the sole writer and the
 * barrier serializes the rounds). It attacks the local-serving stale-read hole directly:
 *
 * <ul>
 *   <li>A bootstraps on the full cluster list (leader discovery for its writes);</li>
 *   <li>B bootstraps on <b>one follower only</b> — a read-only client never learns a leader
 *       (the client's {@code get} serves from {@code currentLeader} when known, else
 *       {@code bootstrap.get(0)}), so every one of B's reads is served locally by that
 *       pinned follower. A stale serve there is exactly the hole this bar guards;</li>
 *   <li>per round: A PUT seq r → ACK → {@link CyclicBarrier} → B polls its pinned follower
 *       until it serves seq r (bounded-convergence deadline, not strict immediacy — a
 *       legitimate follower lag is legal, a stuck one is not);</li>
 *   <li>three leader kills inside the window (each hard-stopped <em>and restarted</em> — an
 *       unrestarted 2nd leader kill leaves 1/3 quorum and kills the cluster), so A's leader
 *       discovery is stale in some rounds and B's pinned follower is behind in others; the
 *       victim is the current leader at fire time, falling back to a non-{@code f} slot when
 *       B's pin holds leadership or no leader exists yet.</li>
 * </ul>
 *
 * <p>Bars (funneled through {@link StressVerifier#fail(String, List)} into
 * {@code target/chaos-dump-CrossClientRYW.txt}):
 * <ol>
 *   <li>ACK continuity — A's PUT is ACKed within its per-round budget through the whole
 *       kill window (the cluster keeps serving writes while the leader churns);</li>
 *   <li>bounded RYW convergence — B's pinned follower serves A's last-ACKed value within
 *       the per-round deadline;</li>
 *   <li>chaos completeness — all three scheduled kills fired.</li>
 * </ol>
 *
 * <p>Mutation proof (per the plan): sealing B's pinned follower ({@code interrupt(f)}) makes
 * it permanently lagging — B's polls then miss the deadline every round and bar 2 fires
 * red. The guard stands on the read path's serve choice, not on the kill.
 *
 * <p>Budgets: the chaos window is 30 s (kills at 0.25/0.50/0.75 = 7.5/15/22.5 s); the round
 * loop runs to at least 50 rounds <em>and</em> the full window so every kill fires. A's PUT
 * budget is 10 s (retries over {@link NoLeaderException}/{@link TimeoutException}/
 * {@link IllegalStateException} — the retryable trio); B's convergence deadline is 3 s at 25 ms
 * slices; the barrier is 15 s (a dead worker cannot hang its partner into {@code @Timeout}).
 * Total nominal run ≈ 45 s; the timeout is the established 2×-ish envelope.
 */
class CrossClientRYWTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(CrossClientRYWTest.class);

    /** The sole writer's key — one key, two clients (P1 shape). */
    private static final String KEY = "ryw-key";
    /** Fixed seed for the §4 value derivation — deterministic across runs. */
    private static final long SEED = 0x5EED_CAFE_BABE_0001L;

    /** Chaos window: kills at 0.25/0.50/0.75 → 7.5/15/22.5 s; the loop outlives the last kill. */
    private static final Duration CHAOS_WINDOW = Duration.ofSeconds(30);
    private static final double[] KILL_FRACTIONS = {0.25, 0.50, 0.75};

    /** Minimum rounds the bar is measured over (the plan's "≥ 50 rounds"). */
    private static final int MIN_ROUNDS = 50;
    /** A's per-round PUT budget — transient leader-handoff failures are retryable, never a bar miss. */
    private static final Duration PUT_BUDGET = Duration.ofSeconds(10);
    /** A's per-request cap (fast failure against a dead leader, more retries inside the budget). */
    private static final Duration PUT_TIMEOUT = Duration.ofSeconds(5);
    /** B's per-round convergence deadline on the pinned follower. */
    private static final Duration CONVERGE_DEADLINE = Duration.ofSeconds(3);
    /** B's per-request cap — a slow GET must not eat the whole convergence deadline. */
    private static final Duration GET_TIMEOUT = Duration.ofSeconds(1);
    /** B's poll slice between GETs. */
    private static final long POLL_SLICE_MILLIS = 25L;
    /** Per-round barrier cap — bounds a partner's death instead of hanging to {@code @Timeout}. */
    private static final long BARRIER_TIMEOUT_MILLIS = 15_000L;
    /** Join cap per worker after the window (one stuck round + barrier + margin). */
    private static final long JOIN_SECONDS = 60L;
    /** Retry pacing between A's PUT attempts. */
    private static final long PUT_RETRY_MILLIS = 50L;

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void readsOwnWritesAcrossLeaderKills() throws Exception {
        final StressVerifier verifier = new StressVerifier();
        final List<String> failures = Collections.synchronizedList(new ArrayList<>());
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("CrossClientRYW: no leader elected before the round loop", 30, TimeUnit.SECONDS);

            // B's pin: a follower (never the victim below). Slot idiom: observe the leader,
            // then pick a non-leader slot; all slots are live here, so bootstrap order == slot order.
            final RaftNode leader = cluster.leaders().get(0);
            final int leaderSlot = cluster.indexOf(leader);
            final int fSlot = leaderSlot == 0 ? 1 : 0;

            // A: full bootstrap (writes discover the leader). B: exactly one entry — its pinned
            // follower — so its reads are always local-served by that node.
            final List<com.github.jocull.raftcache.lib.topology.NodeAddress> bootstrap = cluster.bootstrap();
            final com.github.jocull.raftcache.lib.topology.NodeAddress pinned = cluster.node(fSlot).getNodeAddress();

            final AtomicLong ackedSeq = new AtomicLong(0); // A's last ACKed write-seq (round numbers)
            final AtomicBoolean stop = new AtomicBoolean(false);
            final CyclicBarrier barrier = new CyclicBarrier(2);

            final ChaosDirector chaos = new ChaosDirector(CHAOS_WINDOW);
            for (int i = 0; i < KILL_FRACTIONS.length; i++) {
                chaos.schedule("CrossClientRYW: leader kill " + (i + 1) + " (fraction " + KILL_FRACTIONS[i] + ")",
                        KILL_FRACTIONS[i], () -> killLeaderAndRestart(cluster, fSlot));
            }

            try (RemoteCacheClient a = new RemoteCacheClient(bootstrap, PUT_TIMEOUT);
                 RemoteCacheClient b = new RemoteCacheClient(List.of(pinned), GET_TIMEOUT)) {

                final long anchorNs = System.nanoTime(); // the loop's phase anchor, immediately before start
                chaos.start(anchorNs);
                final long windowNs = CHAOS_WINDOW.toNanos();

                final Thread writer = new Thread(
                        () -> writerLoop(a, anchorNs, windowNs, barrier, ackedSeq, stop, failures),
                        "ryw-writer-A");
                final Thread reader = new Thread(
                        () -> readerLoop(b, fSlot, barrier, ackedSeq, stop, failures),
                        "ryw-reader-B");
                writer.setDaemon(true);
                reader.setDaemon(true);
                writer.start();
                reader.start();
                try (chaos) {
                    writer.join(TimeUnit.SECONDS.toMillis(JOIN_SECONDS));
                    reader.join(TimeUnit.SECONDS.toMillis(JOIN_SECONDS));
                    if (writer.isAlive()) {
                        failures.add("the writer worker was still running after the join cap");
                    }
                    if (reader.isAlive()) {
                        failures.add("the reader worker was still running after the join cap");
                    }
                    // Bar 3 — the script is the scenario: every kill must have fired (and a
                    // faulted kill rethrows here rather than degrading into a silent pass).
                    chaos.awaitFinished("CrossClientRYW: the scheduled leader kills did not fire within the window",
                            30, TimeUnit.SECONDS);
                    assertEquals(KILL_FRACTIONS.length, chaos.firedLabels().size(),
                            "CrossClientRYW: all three scheduled kills must have fired, got " + chaos.firedLabels());

                    // The window ended with the cluster still electing — the last restart converged.
                    cluster.awaitLeader("CrossClientRYW: no stable leader at the end of the window",
                            30, TimeUnit.SECONDS);
                }
            }
        }
        LOGGER.info("CrossClientRYW: rounds done (ackedSeq last recorded), {} bar failure(s)", failures.size());
        if (!failures.isEmpty()) {
            verifier.fail("CrossClientRYW", failures);
        }
    }

    // ---------------------------------------------------------------------------
    // Round workers
    // ---------------------------------------------------------------------------

    /**
     * A's round: PUT {@code (KEY, seq = round)} with retry inside the budget, then the barrier.
     * A is the loop controller: after the barrier it decides the stop (min rounds AND the full
     * window elapsed — so every kill has fired) and raises {@code stop} before breaking, so B
     * never sits at a barrier alone beyond its bounded await.
     */
    private void writerLoop(RemoteCacheClient a, long anchorNs, long windowNs, CyclicBarrier barrier,
                            AtomicLong ackedSeq, AtomicBoolean stop, List<String> failures) {
        for (int round = 1; !stop.get(); round++) {
            final long putDeadline = System.nanoTime() + PUT_BUDGET.toNanos();
            String lastError = null;
            boolean acked = false;
            while (!acked && System.nanoTime() < putDeadline && !stop.get()) {
                try {
                    a.put(KEY, Map.of(WorkloadDriver.VALUE_FIELD, encodeValue(round))).join();
                    ackedSeq.set(round);
                    acked = true;
                } catch (final CompletionException ex) {
                    lastError = String.valueOf(ex.getCause());
                    if (!(ex.getCause() instanceof NoLeaderException
                            || ex.getCause() instanceof TimeoutException
                            || ex.getCause() instanceof IllegalStateException)) {
                        break; // a non-retryable refusal — no point burning the budget
                    }
                    sleepMillis(PUT_RETRY_MILLIS);
                }
            }
            if (!acked) {
                failures.add("round " + round + ": PUT of seq " + round + " not ACKed within " + PUT_BUDGET
                        + " (the cluster must keep ACKing through the kill window; last error: " + lastError + ")");
            }
            if (!barrierTrip(barrier, "writer", round, stop, failures)) {
                break;
            }
            if (round >= MIN_ROUNDS && System.nanoTime() - anchorNs >= windowNs) {
                stop.set(true);
                LOGGER.info("CrossClientRYW: window elapsed at round {} — writer exiting", round);
            }
        }
    }

    /**
     * B's round: poll its pinned follower until it serves A's last-ACKed value (bar 2), or the
     * convergence deadline elapses. The read is legal as soon as it equals {@code ackedSeq}
     * at the moment of the read — with the barrier's lockstep that is exactly this round's
     * value when A's PUT ACKed, or the previous round's value when A's PUT did not (A's own
     * failure line is the bar then, and B records nothing — an un-ACKed PUT imposes no RYW
     * obligation).
     */
    private void readerLoop(RemoteCacheClient b, int fSlot, CyclicBarrier barrier,
                            AtomicLong ackedSeq, AtomicBoolean stop, List<String> failures) {
        for (int round = 1; !stop.get(); round++) {
            final long deadline = System.nanoTime() + CONVERGE_DEADLINE.toNanos();
            long lastObserved = -1; // -1 = the key was absent on the pinned follower
            String lastError = null;
            boolean served = false;
            while (System.nanoTime() < deadline && !stop.get()) {
                try {
                    final Optional<KeyDataOutput> out = b.get(KEY).join();
                    if (out.isPresent()) {
                        final byte[] value = out.get().getData().get(WorkloadDriver.VALUE_FIELD);
                        if (value != null) {
                            final long seq = decodeSeq(value);
                            lastObserved = seq;
                            if (seq == ackedSeq.get()) {
                                served = true; // B read A's last-ACKed value — RYW holds
                                break;
                            }
                        }
                    }
                } catch (final CompletionException ex) {
                    lastError = String.valueOf(ex.getCause());
                } catch (final RuntimeException ex) {
                    lastError = String.valueOf(ex);
                }
                sleepMillis(POLL_SLICE_MILLIS);
            }
            if (!served && ackedSeq.get() >= round) {
                failures.add("round " + round + ": RYW violation — B (pinned to follower slot " + fSlot
                        + ") did not read A's ACKed seq " + ackedSeq.get() + " within " + CONVERGE_DEADLINE
                        + "; last observed seq=" + lastObserved
                        + (lastError != null ? "; last error=" + lastError : ""));
            }
            if (!barrierTrip(barrier, "reader", round, stop, failures)) {
                break;
            }
        }
    }

    /**
     * One round barrier with a bounded await: a partner that died at the barrier (or is
     * legitimately finishing under a raised {@code stop}) must time out here, not hang this
     * worker into the test's {@code @Timeout}.
     */
    private static boolean barrierTrip(CyclicBarrier barrier, String who, int round,
                                       AtomicBoolean stop, List<String> failures) {
        try {
            barrier.await(BARRIER_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            return true;
        } catch (final TimeoutException ex) {
            if (stop.get()) {
                return false; // the controller finished the loop — this side is the laggard
            }
            failures.add("round " + round + ": the " + who + " barrier timed out — the partner worker died");
            return false;
        } catch (final BrokenBarrierException ex) {
            if (stop.get()) {
                return false;
            }
            failures.add("round " + round + ": the " + who + " barrier was broken — the partner worker died");
            return false;
        } catch (final InterruptedException ex) {
            Thread.currentThread().interrupt();
            failures.add("round " + round + ": the " + who + " was interrupted at the barrier");
            return false;
        }
    }

    // ---------------------------------------------------------------------------
    // Chaos action + value machinery
    // ---------------------------------------------------------------------------

    /**
     * One in-JVM kill, resolved at fire time: hard-stop the CURRENT leader (A's discovery
     * goes stale; B's pin is untouched) and restart it (process-restart semantics; mandatory —
     * an unrestarted second leader kill leaves 1/3 and the cluster is dead). When B's pin
     * holds leadership, or no leader exists yet (mid-election), kill the other non-{@code f}
     * slot instead — B's read target stays alive throughout.
     *
     * <p>A fault here (e.g. a failed restart join) is recorded by the {@link ChaosDirector}
     * and rethrown by {@code awaitFinished} — a failed chaos step fails the test loudly.
     */
    private static void killLeaderAndRestart(StressCluster cluster, int fSlot) {
        int leaderSlot = -1;
        final List<RaftNode> leaders = cluster.leaders();
        if (!leaders.isEmpty()) {
            leaderSlot = cluster.indexOf(leaders.get(0));
        }
        final int victim = (leaderSlot < 0 || leaderSlot == fSlot) ? (fSlot + 1) % 3 : leaderSlot;
        cluster.hardStop(victim);
        cluster.restart(victim);
    }

    /**
     * {@code value(key, seq) = hex(key) ‖ seq ‖ seed} as ASCII — the §4 derivation verbatim
     * (the driver's private {@code encodeValue} with a fixed test seed).
     */
    private static byte[] encodeValue(long seq) {
        final StringBuilder sb = new StringBuilder(KEY.length() * 2 + 32);
        for (byte b : KEY.getBytes(StandardCharsets.UTF_8)) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        sb.append(String.format("%016x", seq));
        sb.append(String.format("%016x", SEED));
        return sb.toString().getBytes(StandardCharsets.US_ASCII);
    }

    /** The seq field of an encoded value (the 16 hex digits right after the hex-of-key prefix). */
    private static long decodeSeq(byte[] value) {
        final String text = new String(value, StandardCharsets.US_ASCII);
        final int offset = KEY.getBytes(StandardCharsets.UTF_8).length * 2;
        return Long.parseUnsignedLong(text.substring(offset, offset + 16), 16);
    }

    private static void sleepMillis(long millis) {
        try {
            Thread.sleep(millis);
        } catch (final InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted inside a round worker", ex);
        }
    }
}
