package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.NoLeaderException;
import com.github.jocull.raftcache.lib.cache.RemoteCacheClient;
import com.github.jocull.raftcache.lib.cache.StressCluster;
import com.github.jocull.raftcache.lib.cache.StressVerifier;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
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
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Phase P2 of {@code HARDENING-PLAN.md} — the single-key linearizability hammer, the strict
 * form of gap 1. One key, 4 writers and 4 readers, {@link CyclicBarrier}-synchronized
 * alternating PUT/GET. After each barrier the maximum ACKed write-seq is S; <em>every</em>
 * read after the barrier must return the value written at seq S or a later-ACKed seq. That
 * position bar catches the stale serve the value-set bars (P1's bounded convergence, the
 * verifier's "impossible value") structurally cannot: a stale serve returns a value that was
 * genuinely written and ACKed — a perfectly legal value at the wrong <em>position</em>.
 *
 * <ul>
 *   <li>one key ({@code hammer-key}), values in the driver's {@code hex(key) ‖ seq ‖ seed}
 *       shape with a fixed seed (deterministic across runs);</li>
 *   <li>4 writer threads, a global write-seq counter; within a round the four PUTs are
 *       serialized <em>in seq order</em> (each writer waits its turn: every smaller seq of
 *       the round ACKed before its PUT starts). That discipline is what makes the plan's
 *       bar sound: the leader appends in arrival order and ACKs in append order
 *       (apply-then-acknowledge), so after the barrier the key's value on the leader is
 *       exactly the value of the highest-ACKed seq — "read ≥ S" is a precise
 *       linearizability statement, not a race over which concurrent write landed last.
 *       The harness asserts the order it depends on: each ACK must be the next one in seq
 *       order (a violation fails the run — the bar would be unsound, so the test must not
 *       quietly run under it);</li>
 *   <li>4 reader threads, each bootstrapped on <b>the leader alone</b> — a read-only client
 *       never learns a leader (the client's {@code get} serves from {@code currentLeader}
 *       when known, else {@code bootstrap.get(0)}), so every read is served locally by the
 *       pinned node. The strict bar is sound exactly there: the leader applies each entry
 *       before it ACKs it, applies in log order, and no leader change happens in this test
 *       (no chaos) — so after the barrier the leader's value is the max-ACKed write or a
 *       later one. On any other node the bar would be unsound: a <em>legal</em> follower
 *       lag is indistinguishable from a stale serve — which is precisely the mutation
 *       below, so a healthy follower is not a legal green target for this bar;</li>
 *   <li>per round: writers PUT (in seq order) + ACK + register → barrier → each reader
 *       reads <em>once</em> and asserts, against S = the ACKed max at the trip: the key is
 *       present, the value decodes to a seq in the claimed set (no impossible value), and
 *       that seq is ≥ S (no stale serve). A served value is judged on the first shot — a
 *       stale serve must not be polled away, or a lagging node would converge and hide the
 *       violation; only transport errors are retriable inside the per-round budget.</li>
 * </ul>
 *
 * <p>Bars (funneled through {@link StressVerifier#fail(String, List)} into
 * {@code target/chaos-dump-SingleKeyHammer.txt}):
 * <ol>
 *   <li>ACK continuity — every writer's PUT is ACKed within its per-round budget (a stable
 *       cluster keeps ACKing a stable leader); ACKs arrive in strict seq order;</li>
 *   <li>strict position — no reader ever reads a seq below the barrier's max-ACKed seq
 *       (no stale serve), an impossible value (seq never claimed), or an absent key after
 *       a write was ACKed;</li>
 *   <li>round completeness — all 240 barrier rounds complete (a worker death is recorded
 *       and breaks the barrier, never hangs into {@code @Timeout}).</li>
 * </ol>
 *
 * <p>Mutation proof (per the plan — "serve B's reads straight from a deliberately-lagging
 * follower, skip leader routing"): re-point the pin at the leader's neighbour (a live
 * follower — same appends, but its apply lags the leader's ACK front by the round's tail).
 * Under that mutation the run went red within the first rounds — dozens of
 * {@code STALE SERVE} failures of exactly the form "read seq 7 is below seq 8, which was
 * ACKed before the barrier". The bar fired on the <em>served</em> position (a value that
 * was genuinely written and ACKed, at the wrong position), not on a transport timeout —
 * which proves the guard stands on the read path's serve choice. The pin was then restored
 * to the leader and the run re-confirmed green; the guard ships in that state.
 *
 * <p>Budgets: per-round PUT budget 5 s (per-request cap 2 s, retryable-trio only); per-round
 * GET budget 5 s (per-request cap 2 s); a turn wait of 20 s (three writer budgets + margin);
 * barrier caps 10 s (one stuck round must fit inside them); the join cap is 60 s per worker;
 * the {@code @Timeout} is the established 2×-ish envelope (the nominal run is ≈ 10 s:
 * 240 rounds of serialized local-socket PUTs plus 4 concurrent one-shot GETs).
 */
class SingleKeyHammerTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(SingleKeyHammerTest.class);

    /** The one hammered key (P2 shape — single-key linearizability). */
    private static final String KEY = "hammer-key";
    /** Fixed seed for the §4 value derivation — deterministic across runs. */
    private static final long SEED = 0x5EED_CAFE_BABE_0002L;

    static final int WRITERS = 4;
    static final int READERS = 4;
    /** The plan's "≥ 200 barrier rounds". */
    static final int ROUNDS = 240;

    /** Per-round PUT budget — a stable cluster must keep ACKing; a miss is bar 1. */
    private static final Duration PUT_BUDGET = Duration.ofSeconds(5);
    /** Per-request PUT cap (fast failure, more retries inside the budget). */
    private static final Duration PUT_TIMEOUT = Duration.ofSeconds(2);
    /** Retry pacing between PUT attempts. */
    private static final long PUT_RETRY_MILLIS = 50L;
    /**
     * Turn-wait cap: a writer may have up to {@code WRITERS - 1} slower writers ahead of it,
     * each burning at most {@link #PUT_BUDGET} — three budgets plus margin.
     */
    private static final long TURN_BUDGET_MILLIS = 20_000L;
    /** Turn-wait poll slice. */
    private static final long TURN_POLL_MILLIS = 2L;
    /** Per-round GET budget — transport errors are retriable; a served value is not. */
    private static final Duration GET_BUDGET = Duration.ofSeconds(5);
    /** Per-request GET cap. */
    private static final Duration GET_TIMEOUT = Duration.ofSeconds(2);
    /** Poll slice between retriable GET errors. */
    private static final long POLL_SLICE_MILLIS = 25L;
    /** Barrier cap — a dead worker must time its partners out, not hang them into {@code @Timeout}. */
    private static final long BARRIER_TIMEOUT_MILLIS = 10_000L;
    /** Join cap per worker after the rounds (one stuck round + barrier + margin). */
    private static final long JOIN_SECONDS = 60L;

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void singleKeyHammer() throws Exception {
        final StressVerifier verifier = new StressVerifier();
        final List<String> failures = Collections.synchronizedList(new ArrayList<>());
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitSingleLeader("SingleKeyHammer: no stable leader elected before the round loop",
                    30, TimeUnit.SECONDS);

            final RaftNode leader = cluster.leaders().get(0);
            final int leaderSlot = cluster.indexOf(leader);
            // The read pin: the leader — the only node GUARANTEED to hold every ACKed entry
            // (apply-before-ACK, in-order apply, no leader change in this test). A healthy
            // follower is a deliberately-lagging node for this bar (see class javadoc) —
            // pinning it green would launder a legal lag into a pass, and the lagging
            // follower case is exactly the mutation below.
            final NodeAddress pin = cluster.node(leaderSlot).getNodeAddress();
            final List<NodeAddress> bootstrap = cluster.bootstrap();

            // Shared round state. The barriers carry the happens-before: registration
            // precedes the trip, so the trip publishes the round's ACKs to the readers.
            final AtomicLong nextSeq = new AtomicLong(1);   // global write-seq across all writers
            final AtomicLong ackedTotal = new AtomicLong(0); // ACKs so far; == max ACKed seq (bar 2's S)
            final ConcurrentSkipListSet<Long> claimed = new ConcurrentSkipListSet<>();
            final AtomicBoolean aborted = new AtomicBoolean(false);
            final CyclicBarrier writersBarrier = new CyclicBarrier(WRITERS);
            final CyclicBarrier roundBarrier = new CyclicBarrier(WRITERS + READERS);

            final List<RemoteCacheClient> writerClients = new ArrayList<>();
            final List<RemoteCacheClient> readerClients = new ArrayList<>();
            final List<Thread> threads = new ArrayList<>();
            try {
                for (int w = 1; w <= WRITERS; w++) {
                    writerClients.add(new RemoteCacheClient(bootstrap, PUT_TIMEOUT));
                    final int id = w;
                    threads.add(new Thread(
                            () -> writerLoop(writerClients.get(id - 1), id, nextSeq, ackedTotal, claimed,
                                    aborted, writersBarrier, roundBarrier, failures),
                            "hammer-writer-" + id));
                }
                for (int r = 1; r <= READERS; r++) {
                    readerClients.add(new RemoteCacheClient(List.of(pin), GET_TIMEOUT));
                    final int id = r;
                    threads.add(new Thread(
                            () -> readerLoop(readerClients.get(id - 1), id, ackedTotal, claimed,
                                    aborted, roundBarrier, failures),
                            "hammer-reader-" + id));
                }
                for (Thread thread : threads) {
                    thread.setDaemon(true);
                    thread.start();
                }
                for (Thread thread : threads) {
                    thread.join(TimeUnit.SECONDS.toMillis(JOIN_SECONDS));
                }
                for (Thread thread : threads) {
                    if (thread.isAlive()) {
                        failures.add("the " + thread.getName() + " worker was still running after the join cap");
                    }
                }
                // Bar 3 — the rounds are the scenario: every write must have ACKed.
                final long expected = ROUNDS * (long) WRITERS;
                if (ackedTotal.get() != expected) {
                    failures.add("round completeness — only " + ackedTotal.get() + " of " + expected
                            + " write-seqs were ACKed (a stable cluster keeps ACKing a stable leader)");
                }
            } finally {
                for (RemoteCacheClient client : writerClients) {
                    closeQuietly(client);
                }
                for (RemoteCacheClient client : readerClients) {
                    closeQuietly(client);
                }
            }
        }
        LOGGER.info("SingleKeyHammer: {} rounds done, {} bar failure(s)", ROUNDS, failures.size());
        if (!failures.isEmpty()) {
            verifier.fail("SingleKeyHammer", failures);
        }
    }

    // ---------------------------------------------------------------------------
    // Round workers
    // ---------------------------------------------------------------------------

    /**
     * A writer's round: the round-start barrier, claim the next global seq, wait the
     * round's seq order (every smaller seq of the round ACKed), PUT with retry inside the
     * budget, register the ACK, then the round barrier.
     *
     * <p>The turn discipline is load-bearing: it makes the round's PUTs land in seq order,
     * so the round's last-ACKed value (the leader's state after the barrier) is the value
     * at the round's max seq — the bar's reference point.
     */
    private void writerLoop(RemoteCacheClient client, int id, AtomicLong nextSeq, AtomicLong ackedTotal,
                            ConcurrentSkipListSet<Long> claimed, AtomicBoolean aborted,
                            CyclicBarrier writersBarrier, CyclicBarrier roundBarrier, List<String> failures) {
        for (int round = 1; round <= ROUNDS && !aborted.get(); round++) {
            if (!barrierTrip(writersBarrier, "writer " + id, round, aborted, failures)) {
                break;
            }
            if (aborted.get()) {
                break;
            }
            final long seq = nextSeq.getAndIncrement();
            claimed.add(seq);
            if (!awaitTurn(ackedTotal, seq, "writer " + id, round, aborted, failures)) {
                break;
            }
            boolean acked = putWithBudget(client, seq, "writer " + id, round, aborted, failures);
            if (acked) {
                // The harness's own order invariant: ACKs must arrive in strict seq order.
                // If that ever breaks, the position bar is unsound — fail loudly, do not
                // quietly judge reads against a shuffled reference.
                if (ackedTotal.incrementAndGet() != seq) {
                    failures.add("writer " + id + " round " + round + ": ACK order violated — seq " + seq
                            + " ACKed as the " + ackedTotal.get() + "nd overall; the position bar requires strict "
                            + "seq-order ACKs");
                    aborted.set(true);
                }
            } else {
                aborted.set(true);
            }
            if (!barrierTrip(roundBarrier, "writer " + id, round, aborted, failures)) {
                break;
            }
        }
    }

    /**
     * Wait until every smaller seq of this round has ACKed (its turn), bounded by
     * {@link #TURN_BUDGET_MILLIS} — a writer ahead that died or burned its budget must
     * time its successor out, not hang it into the test's {@code @Timeout}.
     */
    private static boolean awaitTurn(AtomicLong ackedTotal, long seq, String who, int round,
                                     AtomicBoolean aborted, List<String> failures) {
        final long deadline = System.currentTimeMillis() + TURN_BUDGET_MILLIS;
        while (ackedTotal.get() < seq - 1) {
            if (aborted.get()) {
                return false;
            }
            if (System.currentTimeMillis() >= deadline) {
                aborted.set(true);
                failures.add(round + ": " + who + " turn wait timed out — seq " + seq + " was still waiting for "
                        + "seq " + (seq - 1) + " to ACK after " + TURN_BUDGET_MILLIS + " ms (a writer ahead of it "
                        + "died or burned its budget)");
                return false;
            }
            sleepMillis(TURN_POLL_MILLIS);
        }
        return true;
    }

    /**
     * One PUT with retry inside the per-round budget. Only the retryable trio (no leader,
     * timeout, refused state) is retried; a non-retryable refusal ends the attempt and the
     * miss is a bar 1 failure.
     */
    private static boolean putWithBudget(RemoteCacheClient client, long seq, String who, int round,
                                         AtomicBoolean aborted, List<String> failures) {
        final long deadline = System.nanoTime() + PUT_BUDGET.toNanos();
        String lastError = null;
        while (System.nanoTime() < deadline && !aborted.get()) {
            try {
                client.put(KEY, Map.of(WorkloadDriver.VALUE_FIELD, encodeValue(seq))).join();
                return true;
            } catch (final CompletionException ex) {
                lastError = String.valueOf(ex.getCause());
                if (!(ex.getCause() instanceof NoLeaderException
                        || ex.getCause() instanceof TimeoutException
                        || ex.getCause() instanceof IllegalStateException)) {
                    break; // a non-retryable refusal — no point burning the budget
                }
            }
            sleepMillis(PUT_RETRY_MILLIS);
        }
        failures.add(round + ": " + who + " PUT of seq " + seq + " not ACKed within " + PUT_BUDGET
                + (lastError != null ? " (last error: " + lastError + ")" : ""));
        return false;
    }

    /**
     * A reader's round: the round barrier (publishing this round's ACKs), then ONE read
     * judged immediately against S = the ACKed max at the trip. A served value below S is
     * a stale serve — bar 2 fires on the spot, no re-reading (a lagging node would
     * converge and a poll loop would wash the violation away). A served value is also
     * checked for impossibility: its seq must be one the writers claimed. Only transport
     * errors are retriable, inside the per-round budget.
     */
    private void readerLoop(RemoteCacheClient client, int id, AtomicLong ackedTotal,
                            ConcurrentSkipListSet<Long> claimed, AtomicBoolean aborted,
                            CyclicBarrier roundBarrier, List<String> failures) {
        for (int round = 1; round <= ROUNDS && !aborted.get(); round++) {
            if (!barrierTrip(roundBarrier, "reader " + id, round, aborted, failures)) {
                break;
            }
            if (aborted.get()) {
                break;
            }
            final long required = ackedTotal.get(); // every writer of this round ACKed before the trip
            final long deadline = System.nanoTime() + GET_BUDGET.toNanos();
            String lastError = null;
            boolean decided = false;
            while (System.nanoTime() < deadline && !aborted.get() && !decided) {
                try {
                    final Optional<KeyDataOutput> out = client.get(KEY).join();
                    if (!out.isPresent()) {
                        failures.add(round + ": reader " + id + " EMPTY read of " + KEY + " after seq " + required
                                + " was ACKed before the barrier — the key must be present on the read target");
                    } else {
                        final byte[] value = out.get().getData().get(WorkloadDriver.VALUE_FIELD);
                        if (value == null) {
                            failures.add(round + ": reader " + id + " present entry lacks the '"
                                    + WorkloadDriver.VALUE_FIELD + "' field");
                        } else {
                            final long observed = decodeSeq(value);
                            if (!claimed.contains(observed)) {
                                failures.add(round + ": reader " + id + " IMPOSSIBLE VALUE — read seq " + observed
                                        + " was never written by any hammer writer (the value is not in the "
                                        + "claimed set)");
                            } else if (observed < required) {
                                failures.add(round + ": reader " + id + " STALE SERVE — read seq " + observed
                                        + " is below seq " + required + ", which was ACKed before the barrier "
                                        + "(the read target must serve the max-ACKed position or a later one)");
                            }
                        }
                    }
                    decided = true; // a served answer is judged once — polling would wash away a stale serve
                } catch (final CompletionException ex) {
                    lastError = String.valueOf(ex.getCause());
                    if (!(ex.getCause() instanceof NoLeaderException
                            || ex.getCause() instanceof TimeoutException
                            || ex.getCause() instanceof IllegalStateException)) {
                        break; // non-retryable — a served refusal, recorded below with the budget
                    }
                } catch (final RuntimeException ex) {
                    lastError = String.valueOf(ex);
                    break;
                }
                sleepMillis(POLL_SLICE_MILLIS);
            }
            if (!decided) {
                failures.add(round + ": reader " + id + " GET of " + KEY + " not served within " + GET_BUDGET
                        + (lastError != null ? " (last error: " + lastError + ")" : ""));
            }
        }
    }

    /**
     * One barrier trip with a bounded await: a partner that died (or is unwinding under a
     * raised {@code aborted}) must time out here, not hang this worker into the test's
     * {@code @Timeout}. The first failure raises {@code aborted} so the rest of the loop
     * unwinds instead of burning further barrier timeouts.
     */
    private static boolean barrierTrip(CyclicBarrier barrier, String who, int round,
                                       AtomicBoolean aborted, List<String> failures) {
        try {
            barrier.await(BARRIER_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            return true;
        } catch (final TimeoutException ex) {
            if (aborted.get()) {
                return false;
            }
            aborted.set(true);
            failures.add(round + ": the " + who + " barrier timed out — a partner worker died");
            return false;
        } catch (final BrokenBarrierException ex) {
            if (aborted.get()) {
                return false;
            }
            aborted.set(true);
            failures.add(round + ": the " + who + " barrier was broken — a partner worker died");
            return false;
        } catch (final InterruptedException ex) {
            Thread.currentThread().interrupt();
            aborted.set(true);
            failures.add(round + ": the " + who + " was interrupted at the barrier");
            return false;
        }
    }

    // ---------------------------------------------------------------------------
    // Value machinery
    // ---------------------------------------------------------------------------

    /**
     * {@code value(key, seq) = hex(key) ‖ seq ‖ seed} as ASCII — the driver's §4 derivation
     * verbatim, with a fixed test seed.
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

    private static void closeQuietly(RemoteCacheClient client) {
        try {
            client.close();
        } catch (Exception ex) {
            LOGGER.debug("SingleKeyHammer: closing a client failed: {}", ex.toString());
        }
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
