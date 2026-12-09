package com.github.jocull.raftcache.lib.client;

import com.github.jocull.raftcache.lib.cache.NoLeaderException;
import com.github.jocull.raftcache.lib.cache.RemoteCacheClient;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The deterministic mixed-workload engine of {@code STRESS-CHAOS.md} §4 and
 * {@code REMOTE-CLIENT-D-PROCESS-BOUNDARY.md} §2.5 — <em>main scope by necessity</em>:
 * a main-scope CLI cannot reference a test-scope class. Today's scenario tests import
 * it, and the future {@code ClientMain bench} sub-command wraps this very class; both
 * parse their flags through the one shared {@link DriverOptions#fromFlags} grammar
 * (no second parser).
 *
 * <h2>Model (§4)</h2>
 * <ul>
 *   <li><b>Clients</b> — T writer threads (default T = 4), each owning <em>its own</em>
 *       {@link RemoteCacheClient}: one client per thread by design, modelling "a
 *       collection of stress apps hitting the servers", not one connection (shared-
 *       instance thread safety is unaudited, §7). All clients close in {@code finally},
 *       even on a thread fault.</li>
 *   <li><b>Keyspace</b> — K keys named {@code k-0} .. {@code k-K-1} (default K = 4096),
 *       each op's key drawn from a per-thread {@link SecureRandom} seeded
 *       {@code seed ^ threadId-constant}: the op stream of a (seed, thread) pair is
 *       reproducible.</li>
 *   <li><b>Values</b> — derived, never random: {@code value(key, seq) = hex(key) ‖ seq ‖ seed},
 *       emitted as ASCII bytes: the hex digits of the key, then the write's sequence
 *       number and the run's seed, each as 16 zero-padded hex digits. Well under the
 *       256 B value bound for the spec'd keyspace. Every byte a client writes thus
 *       exists in the journal, so verification against the ledger (§5) can check every
 *       key, not a sample — for a key with zero abandoned ops the cluster's final value
 *       must be one the journal's resolved PUTs established, and direction holds
 *       (resolved PUT, no resolved DELETE ⇒ present).</li>
 *   <li><b>Mix</b> — the {@code --mix} tuple over (put, get, delete, expire); default
 *       {@code 6:2:1:1} = the §4 mix (60/20/10/10).</li>
 *   <li><b>TTLs</b> — every EXPIRE sets {@code duration + 60 s}: long enough that
 *       expiry never flips a key's expected state mid-scenario or during verification.
 *       The expiration <em>path</em> itself is pinned deterministically by the existing
 *       TTL tests on the {@code ClusterKit(MutableClock)} variant — a deliberate
 *       determinism choice, recorded in §4.</li>
 * </ul>
 *
 * <h2>Phase machine (§4 load shaping)</h2>
 * <ol>
 *   <li><b>ramp</b> — the first 20% of the duration, linear 0 → target rate (floored
 *       at 1/16 of target so the first ops are not an era apart);</li>
 *   <li><b>steady</b> — the target aggregate ops/s. When {@code burstPercent > 0},
 *       the run's <em>final</em> {@code burstPercent}% runs at 2× target; when 0 there
 *       is no burst.</li>
 *   <li><b>quiesce</b> — the phase clock stops; {@link #run()} returns only after every
 *       writer thread has joined, so in-flight ops complete before the report.</li>
 * </ol>
 * Pacing is slot-based per thread: each writer advances its own next-op slot by
 * {@code threads / currentRate} seconds, so the aggregate rate tracks the target
 * across phase boundaries without a shared rate limiter.
 *
 * <h2>Writes, retries, and the ledger seam</h2>
 * Every write op (PUT, DELETE, EXPIRE) receives a <em>driver-global</em> strictly
 * increasing sequence number (see {@link #nextSeq()}: per-thread counters could collide
 * across threads on the same key, and each {@code (key, seq)} identity must stay unique
 * for the per-key history fold and the position-based "no impossible value" check). A
 * write failing with a <em>retryable</em> cause —
 * {@link TimeoutException} (peer silent past the request timeout) or
 * {@link NoLeaderException} (discovery found no leader) — at <em>any level of the cause
 * chain</em> (the client types the silent-peer timeout as the terminal cause under an
 * unchecked wrapper, {@code RemoteCacheClient#unwrap}, which classification must walk
 * through) is retried with the <em>same
 * key, fresh seq</em>, up to {@code maxAttempts} times — with a short <em>linear</em>
 * backoff between attempts ({@code requestTimeout/8 × attempt}: the budget is a policy
 * with a time dimension, not just a count; a fast-failing dial at a just-killed node
 * would otherwise let the whole budget burn inside the cluster's ~200–500 ms election
 * window and abandon writes that one more probe round would have resolved, S1 2026-12-08);
 * still failing after the final
 * attempt, it is <b>abandoned</b>: counted and surfaced via the listener, and
 * deliberately <em>not</em> recorded as resolved (the journal holds only resolved ops
 * plus the bounded abandoned count, §4). Every <em>resolved</em> (ACKed) write is
 * surfaced via {@link Listener#onResolved} — the seam the test-scope harness
 * implements as its {@code DurabilityLedger}, which keeps the driver buildable for
 * {@code ClientMain} without harness code on the classpath.
 *
 * <h2>Read-your-own-write and "no impossible value" (§5)</h2>
 * After each ACKed PUT/DELETE the issuing thread reads the key back — and every plain
 * GET is checked at the same time — asserting the observed value carries a seq at or
 * below the max seq this run <em>issued</em> for that key (the driver keeps
 * {@link #maxIssuedSeq}, recorded the moment a write is issued — before its client
 * call — and visible across threads, so a concurrent legitimate writer's progress is
 * seen, not flagged). Under shared keys this is the §5 "no impossible value" check
 * (strict read-your-own-write holds only single-writer-per-key; a concurrent
 * legitimate overwrite or delete may change what the readback sees, so absence is not
 * a violation and any <em>present</em> value simply must sit at or below the run's
 * issued frontier). A value whose seq is above the frontier was never issued by this
 * run for that key — an impossible value — and an undecodable value is flagged the
 * same way.
 *
 * <p>Why the frontier is recorded at <em>issue</em> rather than at ACK: on a healthy
 * cluster every value a node can serve is committed, and every committed value was
 * issued before its client call went out — so issue-time recording makes the check
 * deterministic. Recording at ACK would race the ACK delivery itself: a read landing
 * between commit and the frontier record would see a seq the frontier has not reached
 * yet, and that value is fully legal (applied, committed — read-your-own-write). The
 * issue frontier also stays sound when an op is abandoned <em>after</em> commit
 * (kill/timeout): its value, if readable, sits at or below the frontier and is legal
 * — the property the P4 kill-window bar relies on.
 *
 * <p>Abandoned attempts are legal reads under this bar by construction: their seqs
 * were drawn at issue, before any attempt, so even a value that committed after the
 * client gave up sits at or below the frontier. S0 still asserts zero abandons
 * run-wide, which is what licenses the verifier's value-legitimacy and direction
 * bars — demanded per key, and relaxed to convergence alone for a key that saw an
 * abandoned op (S6 reports such keys without gating on them).
 *
 * <h2>Scope discipline</h2>
 * The driver <em>reports</em>, never gates: soft SLOs (S0 p99 ACK ≤ 250 ms) live in the
 * {@link RunReport}, violations and abandons are counts and listener calls. Failing the
 * run belongs to the test-scope verifier ({@code SCOPE.md} decision #4: SLOs reported,
 * correctness bars asserted by the harness).
 */
public final class WorkloadDriver {

    private static final Logger log = LoggerFactory.getLogger(WorkloadDriver.class);

    /** The data field every verb writes — {@code KeyDataInput} "value" field (client B §4). */
    public static final String VALUE_FIELD = "value";

    /** One value the verification fold may legitimately observe per key. */
    public interface ResolvedOp {
        Verb verb();

        String key();

        long seq();

        /** The exact bytes a resolved PUT wrote; {@code null} for DELETE/EXPIRE. */
        byte[] value();
    }

    /**
     * Observation seam into one run, implemented (in test scope) by the harness's
     * {@code DurabilityLedger}. All methods have safe no-op defaults and are invoked
     * concurrently from the writer threads — implementations must be thread-safe.
     * The driver never throws on a hook; a hook fault is caught, logged, and swallowed
     * so one listener bug can never crash the run. Pass {@link #NOOP} for runs that
     * only want a {@link RunReport}.
     */
    public interface Listener {
        /** The do-nothing listener (the default when no listener is supplied). */
        Listener NOOP = new Listener() {
        };
        /**
         * A write op was ACKed: committed by a majority <em>and</em> applied on the
         * leader (apply-then-acknowledge, client B). The journal's per-key history is
         * "resolved ops, ack order" — but ACK order is <em>not</em> the cluster's commit
         * order (the leader dispatches ACKs asynchronously), so the harness checks per-key
         * invariants off the journal instead: convergence on every live node, a present
         * value ∈ this key's resolved PUT values, and direction (resolved PUT with no
         * resolved DELETE ⇒ present; EXPIRE is a state no-op, TTL ≥ run + 60 s) — the last
         * two only for keys with no abandoned op.
         */
        default void onResolved(ResolvedOp op) {
        }

        /**
         * A write op failed with a retryable cause on one attempt and will be retried
         * (same key, fresh seq). Overridden for bounded counting/telemetry only.
         */
        default void onRetry(Verb verb, String key, int attempt, Throwable cause) {
        }

        /**
         * A write op failed after <em>all</em> its attempts (or with a non-retryable
         * cause): it is abandoned, counted, and NOT in the journal. S0 asserts the
         * total is zero; under chaos scenarios it is reported with a bounded sample.
         */
        default void onAbandoned(Verb verb, String key, Throwable lastCause) {
            log.warn("WorkloadDriver: abandoning {} {} after failed attempts (last cause: {})",
                    verb, key, lastCause);
        }

        /**
         * A read (RAW readback or plain GET) observed a value past this run's issued
         * frontier for that key — its seq above every seq the run issued, or the value
         * not decodable at all — i.e. a value this run never issued for that key: the
         * §5 "impossible value".
         */
        default void onRawViolation(String key, byte[] observed) {
            // The hex is forensics, not noise: a well-formed value of THIS run's format is
            // hex(ownerKey) ‖ seq ‖ seed, so the prefix directly identifies the key the value
            // was really written for — the one line discriminates cross-key delivery (prefix
            // is another k-<n>), a foreign value (prefix is a non-derivable hex string), and
            // byte corruption (no hex prefix at all). Values are small (≤ 2·len(key)+32 ASCII
            // for a same-keyspace value), so logging them whole is cheap.
            log.warn("WorkloadDriver: impossible value observed for key {} ({} bytes, hex={})",
                    key, observed.length, hexOf(observed));
        }

        /** Lowercase hex of a byte array (two digits per byte) — the {@code onRawViolation} forensic. */
        private static String hexOf(byte[] bytes) {
            final StringBuilder sb = new StringBuilder(bytes.length * 2);
            for (byte b : bytes) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        }

        /**
         * A committed write for this key has <em>disappeared</em> or regressed to a
         * pre-commit state — the §5 "committed-value safety" bar. Distinct from
         * {@link #onRawViolation} (an impossible value): here the observed state is a real
         * value this run wrote, or absence, just not the one that was last committed.
         * <ul>
         *   <li><b>PUT:</b> fired when the readback after an ACKed PUT is absent, or carries
         *       a decodable seq below the ACKed PUT's seq ({@code expectedSeq}) — the
         *       committed value vanished or rolled back to an earlier one.</li>
         *   <li><b>DELETE:</b> fired when the readback after an ACKed DELETE returns a present
         *       value ({@code observedSeq}) — the committed deletion regressed.
         *       {@code expectedSeq} is the ACKed DELETE's seq (the committed state is
         *       absence).</li>
         * </ul>
         * {@code observedSeq} is the readback's decoded seq, or {@code null} when the readback
         * returned nothing (PUT) or a value that could not be decoded (DELETE). Fired <em>only</em>
         * in the single-key/single-writer context, where ACK order is commit order so the bar is
         * sound; in the multi-writer workload it is deliberately not fired (accepted LWW-lag
         * trade, {@code STRESS-CHAOS.md} §4.5), which is what keeps the driver's
         * committed-value-loss counter at zero there and the soak verdict meaningful. Never
         * folded into {@code rawViolations} — a separate counter, per the bar's semantics.
         */
        default void onCommittedValueLoss(String key, Long observedSeq, long expectedSeq) {
            log.warn("WorkloadDriver: committed-value loss for key {} (observed seq {}, committed seq {})",
                    key, observedSeq, expectedSeq);
        }
    }

    /**
     * One run's outcome: counts (from the listener's perspective, re-echoed) and the
     * soft SLO numbers the scenario report prints. Never throws, never gates: the
     * harness verifies from the journal, this report carries the numbers.
     */
    public static final class RunReport {
        private final DriverOptions options;
        private final long elapsedNanos;
        private final long resolvedPut;
        private final long resolvedGet;
        private final long resolvedDelete;
        private final long resolvedExpire;
        private final long writesAbandoned;
        private final long rawViolations;
        private final long committedValueLoss;
        private final double p50AckMs;
        private final double p99AckMs;
        private final double aggOpsPerSec;

        RunReport(DriverOptions options, long elapsedNanos,
                  long resolvedPut, long resolvedGet, long resolvedDelete, long resolvedExpire,
                  long writesAbandoned, long rawViolations, long committedValueLoss,
                  double p50AckMs, double p99AckMs, double aggOpsPerSec) {
            this.options = options;
            this.elapsedNanos = elapsedNanos;
            this.resolvedPut = resolvedPut;
            this.resolvedGet = resolvedGet;
            this.resolvedDelete = resolvedDelete;
            this.resolvedExpire = resolvedExpire;
            this.writesAbandoned = writesAbandoned;
            this.rawViolations = rawViolations;
            this.committedValueLoss = committedValueLoss;
            this.p50AckMs = p50AckMs;
            this.p99AckMs = p99AckMs;
            this.aggOpsPerSec = aggOpsPerSec;
        }

        public DriverOptions options() {
            return options;
        }

        public Duration elapsed() {
            return Duration.ofNanos(elapsedNanos);
        }

        public long resolvedPut() {
            return resolvedPut;
        }

        public long resolvedGet() {
            return resolvedGet;
        }

        public long resolvedDelete() {
            return resolvedDelete;
        }

        public long resolvedExpire() {
            return resolvedExpire;
        }

        /** Resolved PUT + DELETE + EXPIRE ops — the writes the journal folds. */
        public long resolvedWrites() {
            return resolvedPut + resolvedDelete + resolvedExpire;
        }

        /** Resolved PUT + DELETE + EXPIRE + GET ops — every op that completed. */
        public long resolvedTotal() {
            return resolvedPut + resolvedGet + resolvedDelete + resolvedExpire;
        }

        /** Writes that failed all {@code maxAttempts}: must be 0 for S0's fold premise. */
        public long writesAbandoned() {
            return writesAbandoned;
        }

        /** "No impossible value" violations: reads returning a seq past the key's issued frontier (RAW readbacks and plain GETs). */
        public long rawViolations() {
            return rawViolations;
        }

        /**
         * "Committed-value safety" losses: an ACKed PUT that the readback no longer reflects
         * (absent or regressed to an earlier seq) or an ACKed DELETE that the readback shows
         * present. Single-key/single-writer only — 0 in the multi-writer workload by design
         * (the bar is deliberately not fired there, STRESS-CHAOS.md §4.5). Must be 0 to PASS.
         */
        public long committedValueLoss() {
            return committedValueLoss;
        }

        public double p50AckMs() {
            return p50AckMs;
        }

        public double p99AckMs() {
            return p99AckMs;
        }

        public double aggOpsPerSec() {
            return aggOpsPerSec;
        }

        /**
         * S0's soft SLO ({@code STRESS-CHAOS.md} §5): p99 write-ACK ≤ 250 ms. <b>Reported,
         * never gated</b> ({@code SCOPE.md} #4) — this builds the verdict string the
         * scenario logs; nothing here can fail a test.
         */
        public String p99AckSloVerdict() {
            final boolean met = p99AckMs <= 250.0;
            return "p99 ack " + String.format("%.1f ms", p99AckMs)
                    + " vs soft SLO ≤ 250 ms → " + (met ? "MET (soft, not gating)" : "MISSED (soft, not gating)");
        }

        @Override
        public String toString() {
            return "RunReport{options=" + options
                    + ", elapsed=" + elapsed()
                    + ", resolved=put:" + resolvedPut + " get:" + resolvedGet
                    + " delete:" + resolvedDelete + " expire:" + resolvedExpire
                    + ", abandoned=" + writesAbandoned
                    + ", rawViolations=" + rawViolations
                    + ", committedValueLoss=" + committedValueLoss
                    + ", p50=" + String.format("%.1f ms", p50AckMs)
                    + ", p99=" + String.format("%.1f ms", p99AckMs)
                    + ", agg=" + String.format("%.1f ops/s", aggOpsPerSec)
                    + ", " + p99AckSloVerdict() + '}';
        }
    }

    // ---------------------------------------------------------------------------
    // Run state (main-thread fields; the per-thread WriterResult slots carry the
    // thread-touched counters — no synchronization needed on them, joined before read)
    // ---------------------------------------------------------------------------

    private final List<NodeAddress> bootstrap;
    private final DriverOptions options;
    private final Listener listener;
    private final AtomicLong seqCounter = new AtomicLong();
    /**
     * The max seq this run issued per key — the position frontier for the "no
     * impossible value" check. Recorded the moment a write is issued (before its
     * client call — see §5 for why not at ACK), advanced only upward ({@link Map#merge}
     * with {@code Math::max}), and visible across threads (ConcurrentHashMap) so a
     * concurrent legitimate writer's progress is seen, not flagged.
     */
    private final Map<String, Long> maxIssuedSeq = new ConcurrentHashMap<>();

    public WorkloadDriver(List<NodeAddress> bootstrap, DriverOptions options, Listener listener) {
        if (bootstrap == null || bootstrap.isEmpty()) {
            throw new IllegalArgumentException("bootstrap must not be empty");
        }
        this.bootstrap = List.copyOf(bootstrap);
        this.options = Objects.requireNonNull(options, "options");
        this.listener = listener == null ? Listener.NOOP : listener;
    }

    /**
     * Runs the pre-flight probe of the keyspace ({@link #preflightKeyspaceCheck()}) and
     * then the full phase machine (ramp → steady → optional burst → quiesce), returning
     * the report. Blocks for {@code duration} plus the probe and thread bring-up/drain.
     * All T clients are closed before returning, even if a writer thread faults. Does
     * not throw for workload outcomes — those surface as counts and listener calls.
     *
     * <p>Interrupt contract (Ctrl+C): an operator interrupt <em>never</em> throws — it
     * unblocks every in-flight writer (their clients are closed, which fails each
     * in-flight request with a typed error; an interrupt alone cannot unblock a
     * {@code join()}), reaps the threads with a bounded join, and returns the PARTIAL
     * report. The caller maps its own interrupt flag to the CLI's exit code / error
     * line. A writer-client <em>construction</em> fault (before any thread starts) does
     * throw, after closing the clients already built — a startup fault, not an outcome.
     */
    public RunReport run() {
        preflightKeyspaceCheck(); // before startNs: probe time is not part of the run's clock
        final long startNs = System.nanoTime();
        final long runNanos = options.duration().toNanos();
        final long endNs = startNs + runNanos;
        // Ramp: first 20% of the duration (§4: ramp ≤ 20%), linear 0 → target.
        final long rampEndNs = startNs + Math.min(runNanos / 5L, runNanos);
        // Burst: the run's final burstPercent% at 2× target (0 → no burst).
        final long burstSpanNs = runNanos * options.burstPercent() / 100L;
        final long burstStartNs = endNs - burstSpanNs;

        final int T = options.threads();
        final WriterResult[] slots = new WriterResult[T];
        final List<Thread> writers = new ArrayList<>(T);
        final List<RemoteCacheClient> writerClients = new ArrayList<>(T);
        final CyclicBarrier go = new CyclicBarrier(T + 1);
        for (int id = 0; id < T; id++) {
            slots[id] = new WriterResult();
        }
        // One client per thread (§4): shared-instance thread safety is unaudited. Built
        // here, before any thread starts, so the interrupt-unwind ({@link #haltThreads})
        // can close them — close() is what unblocks a writer stuck in a request join.
        for (int id = 0; id < T; id++) {
            try {
                writerClients.add(new RemoteCacheClient(bootstrap, options.requestTimeout()));
            } catch (RuntimeException constructionFault) {
                for (RemoteCacheClient built : writerClients) {
                    built.close();
                }
                throw constructionFault;
            }
        }
        for (int id = 0; id < T; id++) {
            final int threadId = id;
            final WriterResult slot = slots[id];
            writers.add(new Thread(
                    () -> writerLoop(threadId, slot, startNs, endNs, rampEndNs, burstStartNs, go,
                            writerClients.get(threadId)),
                    "workload-writer-" + id));
        }
        writers.forEach(Thread::start);
        // Progress heartbeat (HARDENING-PLAN.md phase P4, §162–177): one parseable line
        // every PROGRESS_PERIOD_MS while the writers run. The P4 overlap bar counts
        // resolved GETs between the last line before the kill window and the first line
        // after it to prove the kill actually overlapped in-flight reads, and the 30-min
        // soak (§212–237) is observable through it. The counters are approximate (plain
        // long reads off the writer threads) — this is an observability seam, not a bar.
        final AtomicBoolean progressRunning = new AtomicBoolean(true);
        final Thread progress = new Thread(
                () -> heartbeatLoop(slots, startNs, progressRunning),
                "workload-progress");
        progress.setDaemon(true);
        progress.start();
        try {
            go.await(); // release the writers together (the T+1th barrier party is this thread)
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            haltThreads(writers, writerClients); // operator interrupt: unblock the writers, bounded reap
        } catch (BrokenBarrierException impossible) {
            throw new AssertionError(impossible);
        }
        try {
            for (Thread writer : writers) {
                writer.join();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            haltThreads(writers, writerClients); // operator interrupt: unblock the writers, bounded reap
        }
        progressRunning.set(false);
        try {
            progress.join(); // let an in-flight heartbeat finish before the final report line
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        final long elapsedNanos = Math.max(0L, System.nanoTime() - startNs);

        final long p = sum(slots, r -> r.resolvedPut);
        final long g = sum(slots, r -> r.resolvedGet);
        final long d = sum(slots, r -> r.resolvedDelete);
        final long e = sum(slots, r -> r.resolvedExpire);
        final long abandoned = sum(slots, r -> r.abandoned);
        final long violations = sum(slots, r -> r.rawViolations);
        final long committedLoss = sum(slots, r -> r.committedValueLoss);

        final List<Long> ackNanos = new ArrayList<>();
        for (WriterResult slot : slots) {
            ackNanos.addAll(slot.ackLatencyNanos);
        }
        Collections.sort(ackNanos);
        final double p50 = quantile(ackNanos, 0.50);
        final double p99 = quantile(ackNanos, 0.99);
        final double seconds = elapsedNanos / 1e9;
        final double agg = seconds > 0 ? (p + g + d + e) / seconds : 0.0;

        final RunReport report = new RunReport(options, elapsedNanos, p, g, d, e,
                abandoned, violations, committedLoss, p50, p99, agg);
        log.info("WorkloadDriver: {}", report);
        return report;
    }

    /**
     * Interrupt-unwind (Ctrl+C contract): stop the running worker threads and their
     * clients promptly. The order is deliberate —
     * <ol>
     *   <li>interrupt the threads, so any loop condition, pacing sleep, or barrier
     *       release exits them;</li>
     *   <li>close the clients — this is the unblock lever for a thread wedged inside
     *       a request's {@code join()}: {@code close()} completes every pending
     *       waiter with a typed {@code IllegalStateException}, and an interrupt
     *       alone cannot unblock a {@code join()};</li>
     *   <li>reap with a bounded join, so a straggler cannot hang the caller — the
     *       caller then reports the partial run and moves on.</li>
     * </ol>
     * The caller's interrupt flag is cleared for the duration (it arrives set, the
     * joins would otherwise each re-raise it and be misread as fresh interrupts) and
     * restored afterwards, so the caller still sees its own flag.
     */
    private static void haltThreads(List<Thread> threads, List<RemoteCacheClient> clients) {
        final boolean wasInterrupted = Thread.interrupted(); // clear; restore below
        try {
            for (Thread t : threads) {
                t.interrupt();
            }
            for (RemoteCacheClient client : clients) {
                try {
                    client.close(); // idempotent — the workers close their own in finally too
                } catch (RuntimeException closeFault) {
                    log.warn("WorkloadDriver: interrupt-unwind: close failed: {}", closeFault);
                }
            }
            for (Thread t : threads) {
                try {
                    t.join(2000);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return; // re-interrupted while reaping — stop, the flag is already set
                }
                if (t.isAlive()) {
                    log.warn("WorkloadDriver: interrupt-unwind: thread {} still running after 2 s "
                            + "— it will be reaped by its own loop exit", t.getName());
                }
            }
        } finally {
            if (wasInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Pre-flight keyspace probe (stale-data detection): before any work is generated, count
     * how many keys of this run's fixed keyspace already hold a value. The "no impossible
     * value" check ({@link #checkValue}) assumes a <em>fresh</em> keyspace — every value it
     * sees must be one this run issued — so a keyspace left dirty by an earlier run or
     * another client is misread as impossible values and inflates {@code rawViolations}.
     * The probe surfaces that premise violation up front as one logged verdict line.
     *
     * <p>Read-only and bounded: one GET per key, the client's request timeout per probe.
     * Never throws — a probe fault is counted, not fatal; a cluster that will not answer
     * the probes will not answer the run either, and that surfaces as abandons. Probers
     * number the run's thread count (one client each, §4: one client per thread) and pull
     * keys off a shared cursor.
     */
    private void preflightKeyspaceCheck() {
        final int K = options.keySpace();
        final int probers = Math.min(options.threads(), K);
        final AtomicLong present = new AtomicLong();
        final AtomicLong probeFaults = new AtomicLong();
        final AtomicLong cursor = new AtomicLong();
        final List<Thread> pool = new ArrayList<>(probers);
        final List<RemoteCacheClient> probeClients = new ArrayList<>(probers);
        for (int id = 0; id < probers; id++) {
            final RemoteCacheClient client = new RemoteCacheClient(bootstrap, options.requestTimeout());
            probeClients.add(client); // tracked so an operator interrupt can close them (unblock lever)
            final Thread prober = new Thread(() -> {
                try {
                    for (long i = cursor.getAndIncrement(); i < K && !Thread.currentThread().isInterrupted();
                         i = cursor.getAndIncrement()) {
                        try {
                            final KeyDataOutput view = client.get(keyOf((int) i)).join().orElse(null);
                            if (view != null && view.getData() != null && view.getData().get(VALUE_FIELD) != null) {
                                present.incrementAndGet();
                            }
                        } catch (RuntimeException probeFault) {
                            probeFaults.incrementAndGet();
                        }
                    }
                } finally {
                    client.close();
                }
            }, "workload-preflight-" + id);
            prober.start();
            pool.add(prober);
        }
        for (Thread prober : pool) {
            try {
                prober.join();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                haltThreads(pool, probeClients); // operator interrupt: unblock the probers, bounded reap
                return; // skip the verdict line — the run is being interrupted anyway
            }
        }
        final long n = present.get();
        final long f = probeFaults.get();
        if (n == 0 && f == 0) {
            log.info("WorkloadDriver: preflight: 0 of {} keys hold a value → keyspace is fresh", K);
        } else if (n > 0) {
            log.warn("WorkloadDriver: preflight: {} of {} keys ALREADY hold a value → keyspace NOT fresh{} — "
                    + "the 'no impossible value' check assumes a fresh keyspace, so stale values will "
                    + "be flagged as rawViolations",
                    n, K, f == 0 ? "" : " (" + f + " probe faults)");
        } else {
            log.warn("WorkloadDriver: preflight: all {} probes failed → cannot determine keyspace freshness", K);
        }
    }

    /** Heartbeat cadence — fine-grained enough that the P4 overlap delta (last line
     * at-or-before the kill → first line ≥ 1 s after) still brackets the kill, while the
     * widened window spans ~1.5–2 s of work so the 6:2:1:1 mix cannot coin-flip it empty. */
    private static final long PROGRESS_PERIOD_MS = 500L;

    private static void heartbeatLoop(WriterResult[] slots, long startNs, AtomicBoolean running) {
        while (running.get()) {
            try {
                TimeUnit.MILLISECONDS.sleep(PROGRESS_PERIOD_MS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
            if (!running.get()) {
                return;
            }
            // Stable, parseable format (the P4 test regexes on `get=<n>` and the log
            // timestamp); the line rides the client JVM's log channel (stdout), never the
            // `BenchReport .*` data line.
            log.info("WorkloadDriver: progress elapsedMs={} put={} get={} del={} exp={} "
                    + "abandoned={} rawViolations={}",
                    (System.nanoTime() - startNs) / 1_000_000L,
                    sum(slots, r -> r.resolvedPut),
                    sum(slots, r -> r.resolvedGet),
                    sum(slots, r -> r.resolvedDelete),
                    sum(slots, r -> r.resolvedExpire),
                    sum(slots, r -> r.abandoned),
                    sum(slots, r -> r.rawViolations));
        }
    }

    // ---------------------------------------------------------------------------
    // Per-thread writer loop
    // ---------------------------------------------------------------------------

    private void writerLoop(int id, WriterResult slot, long startNs, long endNs,
                            long rampEndNs, long burstStartNs, CyclicBarrier go, RemoteCacheClient client) {
        // The client is owned by the caller: run() builds it before this thread starts so
        // the interrupt-unwind can close it — close() is what unblocks a writer wedged in
        // a request join. The close() below stays (idempotent) so a thread exit still
        // releases its own client on the normal path.
        try {
            try {
                go.await();
            } catch (BrokenBarrierException broken) {
                // Another writer threw before the bar — every waiter breaks; the run is
                // short-circuited, so stop generating work.
                log.error("WorkloadDriver: go-barrier broken (writer {} bailing out): {}", id, broken);
                return;
            }
            final SecureRandom random = new SecureRandom(seedBytes(options.seed(), id));
            final int mixTotal = options.mixPut() + options.mixGet() + options.mixDelete() + options.mixExpire();
            final Duration ttl = options.duration().plusSeconds(60); // §4: TTL ≥ run + 60 s
            long nextSlotNs = startNs;
            while (!Thread.currentThread().isInterrupted()) {
                final long nowNs = System.nanoTime();
                if (nowNs >= endNs) {
                    return; // phase clock done; quiesce = join on the caller side
                }
                // Pacing: wait for this thread's next slot (clamped when the phase
                // boundary passed while we waited).
                final long waitNs = nextSlotNs - nowNs;
                if (waitNs > 0) {
                    TimeUnit.NANOSECONDS.sleep(waitNs);
                    nextSlotNs = System.nanoTime();
                } else {
                    nextSlotNs = nowNs;
                }
                executeOne(client, slot, random, mixTotal, ttl, nowNs);
                // Advance the slot by this thread's share of one op at the phase rate.
                final double rate = phaseRate(nowNs, startNs, rampEndNs, burstStartNs);
                final double perThread = Math.max(rate / options.threads(), 1.0);
                nextSlotNs += (long) (1_000_000_000.0 / perThread);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            client.close();
        }
    }

    private void executeOne(RemoteCacheClient client, WriterResult slot, SecureRandom random,
                            int mixTotal, Duration ttl, long nowNs) {
        final String key = keyOf(random.nextInt(options.keySpace()));
        final int pick = random.nextInt(mixTotal);
        if (pick < options.mixPut()) {
            writePut(client, slot, key);
        } else if (pick < options.mixPut() + options.mixGet()) {
            readGet(client, slot, key);
        } else if (pick < options.mixPut() + options.mixGet() + options.mixDelete()) {
            writeDelete(client, slot, key);
        } else {
            writeExpire(client, slot, key, ttl);
        }
    }

    // ---------------------------------------------------------------------------
    // Write ops (PUT/DELETE/EXPIRE) — retry ≤ maxAttempts, fresh seq per attempt
    // ---------------------------------------------------------------------------

    private void writePut(RemoteCacheClient client, WriterResult slot, String key) {
        byte[] value = null;
        long seq = Long.MIN_VALUE;
        Throwable last = null;
        for (int attempt = 1; attempt <= options.maxAttempts(); attempt++) {
            slot.writesAttempted++;
            seq = nextSeq();
            value = encodeValue(key, seq);
            recordIssuedSeq(key, seq); // at issue, before the client call (§5): the bar is deterministic
            final long t0 = System.nanoTime();
            try {
                client.put(key, Map.of(VALUE_FIELD, value)).join();
                recordAck(slot, System.nanoTime() - t0);
                slot.resolvedPut++;
                fireResolved(Verb.PUT, key, seq, value);
                rawReadback(client, key, slot);
                checkCommittedValue(client, key, Verb.PUT, seq, slot);
                return;
            } catch (RuntimeException failure) {
                last = unwrap(failure);
                if (isRetryable(last)) {
                    fireRetry(Verb.PUT, key, attempt, last);
                    if (attempt < options.maxAttempts()) {
                        backoffBeforeRetry(attempt);
                    }
                } else {
                    break; // non-retryable: stop attempting immediately
                }
            }
        }
        abandon(slot, Verb.PUT, key, last);
    }

    private void writeDelete(RemoteCacheClient client, WriterResult slot, String key) {
        long seq = Long.MIN_VALUE;
        Throwable last = null;
        for (int attempt = 1; attempt <= options.maxAttempts(); attempt++) {
            slot.writesAttempted++;
            seq = nextSeq();
            recordIssuedSeq(key, seq); // at issue, before the client call (§5)
            final long t0 = System.nanoTime();
            try {
                client.delete(key).join();
                recordAck(slot, System.nanoTime() - t0);
                slot.resolvedDelete++;
                fireResolved(Verb.DELETE, key, seq, null);
                rawReadback(client, key, slot);
                checkCommittedValue(client, key, Verb.DELETE, seq, slot);
                return;
            } catch (RuntimeException failure) {
                last = unwrap(failure);
                if (isRetryable(last)) {
                    fireRetry(Verb.DELETE, key, attempt, last);
                    if (attempt < options.maxAttempts()) {
                        backoffBeforeRetry(attempt);
                    }
                } else {
                    break;
                }
            }
        }
        abandon(slot, Verb.DELETE, key, last);
    }

    private void writeExpire(RemoteCacheClient client, WriterResult slot, String key, Duration ttl) {
        long seq = Long.MIN_VALUE;
        Throwable last = null;
        for (int attempt = 1; attempt <= options.maxAttempts(); attempt++) {
            slot.writesAttempted++;
            seq = nextSeq();
            recordIssuedSeq(key, seq); // at issue, before the client call (§5)
            final long t0 = System.nanoTime();
            try {
                client.expire(key, ttl).join();
                recordAck(slot, System.nanoTime() - t0);
                slot.resolvedExpire++;
                fireResolved(Verb.EXPIRE, key, seq, null);
                return; // no readback for EXPIRE (§5: readback after ACKed put/delete)
            } catch (RuntimeException failure) {
                last = unwrap(failure);
                if (isRetryable(last)) {
                    fireRetry(Verb.EXPIRE, key, attempt, last);
                    if (attempt < options.maxAttempts()) {
                        backoffBeforeRetry(attempt);
                    }
                } else {
                    break;
                }
            }
        }
        abandon(slot, Verb.EXPIRE, key, last);
    }

    // ---------------------------------------------------------------------------
    // Read path + the "no impossible value" check (§5)
    // ---------------------------------------------------------------------------

    private void readGet(RemoteCacheClient client, WriterResult slot, String key) {
        try {
            final KeyDataOutput view = client.get(key).join().orElse(null);
            slot.resolvedGet++;
            checkValue(key, view, slot);
        } catch (RuntimeException failure) {
            // A failed read is not a violation and not an abandoned write; the op is
            // simply not counted as resolved. S0's hard bars are on writes/values.
            log.warn("WorkloadDriver: GET {} failed: {}", key, rootMessage(failure));
        }
    }

    /**
     * RAW readback after an ACKed put/delete (§5): the observed value, if any, must
     * carry a seq at or below the key's issued frontier; <em>absence</em> is never a
     * violation (a concurrent DELETE is a legitimate overwrite of a PUT, and vice
     * versa).
     */
    private void rawReadback(RemoteCacheClient client, String key, WriterResult slot) {
        try {
            final KeyDataOutput view = client.get(key).join().orElse(null);
            checkValue(key, view, slot);
        } catch (RuntimeException failure) {
            log.warn("WorkloadDriver: RAW readback of {} failed: {}", key, rootMessage(failure));
        }
    }

    private void checkValue(String key, KeyDataOutput view, WriterResult slot) {
        if (view == null) {
            return; // absent — legitimate under shared keys
        }
        final byte[] observed = view.getData() == null ? null : view.getData().get(VALUE_FIELD);
        if (observed == null) {
            return;
        }
        final Long frontier = maxIssuedSeq.get(key);
        final Long observedSeq = decodeSeq(key, observed);
        if (observedSeq == null || (frontier != null && observedSeq > frontier)) {
            // A value this run never issued for this key (or undecodable): impossible
            // on a healthy cluster, so flag it.
            slot.rawViolations++;
            fireViolation(key, observed);
        }
    }

    /**
     * The §5 "committed-value safety" bar is only sound in the single-key/single-writer
     * context: there one thread writes one key in sequence, so ACK order is commit order and
     * an ACKed write is the key's last committed state — making "the readback must reflect
     * the last ACKed write" a valid bar. In the multi-writer workload (STRESS-CHAOS.md §4.5)
     * the leader dispatches ACKs asynchronously and concurrent writers legitimately
     * overwrite each other, so the bar is deliberately NOT fired there — which keeps the
     * driver's committed-value-loss counter at zero in the soak and its verdict meaningful.
     */
    private boolean committedValueBarEnabled() {
        return options.keySpace() == 1 && options.threads() == 1;
    }

    /**
     * The §5 "committed-value safety" bar, checked at the readback site after an ACKed
     * PUT/DELETE and fired only when {@link #committedValueBarEnabled()}:
     * <ul>
     *   <li><b>PUT:</b> the committed state is the ACKed PUT's value (seq {@code ackedSeq});
     *       a readback that is absent, or carries a decodable seq below {@code ackedSeq},
     *       means the committed value disappeared or regressed to an earlier one.</li>
     *   <li><b>DELETE:</b> the committed state is absence; a readback that returns a present
     *       value means the committed deletion regressed.</li>
     * </ul>
     * A readback that fails outright (leader killed, no answer) is not a loss — the same
     * policy as {@link #rawReadback}: a failed read is not counted. An <em>undecodable</em>
     * value is an "impossible value" and is reported through {@link #checkValue}
     * ({@code rawViolations}), never folded into this counter. A decodable seq above
     * {@code ackedSeq} is likewise an impossible value ({@link #checkValue}), not a loss.
     */
    private void checkCommittedValue(RemoteCacheClient client, String key, Verb verb, long ackedSeq, WriterResult slot) {
        if (!committedValueBarEnabled()) {
            return; // multi-writer workload: the bar is deliberately not fired (§4.5)
        }
        final KeyDataOutput view;
        try {
            view = client.get(key).join().orElse(null);
        } catch (RuntimeException failure) {
            log.warn("WorkloadDriver: committed-value readback of {} failed: {}", key, rootMessage(failure));
            return;
        }
        final byte[] observed = view == null || view.getData() == null ? null : view.getData().get(VALUE_FIELD);
        if (verb == Verb.PUT) {
            if (observed == null) {
                // The committed PUT is gone.
                slot.committedValueLoss++;
                fireCommittedValueLoss(key, null, ackedSeq);
            } else {
                final Long observedSeq = decodeSeq(key, observed);
                if (observedSeq != null && observedSeq < ackedSeq) {
                    // Regressed to an earlier committed value.
                    slot.committedValueLoss++;
                    fireCommittedValueLoss(key, observedSeq, ackedSeq);
                }
                // == ackedSeq → read-your-own-write holds (fine);
                // > ackedSeq or undecodable → impossible value → rawViolations (checkValue).
            }
        } else { // DELETE: the committed state is absence
            if (observed != null) {
                // The committed deletion regressed — a value is present again.
                final Long observedSeq = decodeSeq(key, observed);
                slot.committedValueLoss++;
                fireCommittedValueLoss(key, observedSeq, ackedSeq);
            }
            // absent → the committed deletion holds (fine).
        }
    }

    /**
     * The seq the observed value was written at ({@code hex(key) ‖ seq ‖ seed}, the §4
     * derivation), or {@code null} if the bytes are not a well-formed value of this
     * run's keyspace — an undecodable value is a violation, exactly as the old
     * membership check treated a value no resolved put established.
     */
    private static Long decodeSeq(String key, byte[] value) {
        final String keyHex = toHex(key.getBytes(StandardCharsets.UTF_8));
        // The value is the §4 <em>ASCII</em> hex string {@code hex(key) ‖ seq ‖ seed}:
        // decode it back to that string first (the bytes are hex digits, not raw data),
        // then read the seq field out of it. Hex-encoding the bytes here would
        // double-encode and never match the key prefix.
        final String ascii = new String(value, StandardCharsets.US_ASCII);
        if (ascii.length() < keyHex.length() + 16 || !ascii.startsWith(keyHex)) {
            return null;
        }
        try {
            return Long.parseUnsignedLong(ascii.substring(keyHex.length(), keyHex.length() + 16), 16);
        } catch (RuntimeException malformed) {
            return null;
        }
    }

    // ---------------------------------------------------------------------------
    // Small machinery
    // ---------------------------------------------------------------------------

    /** Driver-global strictly increasing seq (see class javadoc for why not per-thread). */
    private long nextSeq() {
        return seqCounter.incrementAndGet();
    }

    /** Per-thread secure-seed bytes: {@code seed ^ threadId-constant} as 8 big-endian bytes. */
    private static byte[] seedBytes(long seed, int threadId) {
        final long mixed = seed ^ (threadId * 0x9E3779B97F4A7C15L);
        final byte[] bytes = new byte[8];
        for (int i = 0; i < 8; i++) {
            bytes[i] = (byte) (mixed >>> (8 * i));
        }
        return bytes;
    }

    /** The {@code k-<n>} keyspace (DriverOptions javadoc: keys are {@code k-0}..{@code k-K-1}). */
    private static String keyOf(int n) {
        return "k-" + n;
    }

    /**
     * {@code value(key, seq) = hex(key) ‖ seq ‖ seed} as ASCII bytes — the §4 derivation:
     * hex of the key text, then seq and seed each as 16 zero-padded hex digits.
     */
    private byte[] encodeValue(String key, long seq) {
        final String hex = toHex(key.getBytes(StandardCharsets.UTF_8))
                + String.format("%016x", seq)
                + String.format("%016x", options.seed());
        return hex.getBytes(StandardCharsets.US_ASCII);
    }

    /** The §4 hex of a byte array (two lowercase hex digits per byte). */
    private static String toHex(byte[] bytes) {
        final StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }

    /** The aggregate rate in ops/s at {@code nowNs} (per §4 phase machine). */
    private double phaseRate(long nowNs, long startNs, long rampEndNs, long burstStartNs) {
        if (nowNs < burstStartNs) {
            if (nowNs < rampEndNs) {
                final long rampSpan = Math.max(1L, rampEndNs - startNs);
                final double frac = Math.min(1.0, (double) (nowNs - startNs) / rampSpan);
                return options.rate() * Math.max(frac, 1.0 / 16.0); // floor: no op an era apart
            }
            return options.rate();
        }
        return 2.0 * options.rate(); // burst window
    }

    /**
     * The pause BETWEEN two write attempts (not after the last): {@code requestTimeout/8 ×
     * attempt} — linear, so the later attempts wait longer, exactly when the cluster they are
     * retrying into has had the most time to finish its election. The budget is a policy with
     * a time dimension, not just a count: with a fast-failing transport (a refused dial at a
     * just-killed node — the client evicts a dead side and re-dials instead of wedging on it)
     * a tight no-backoff loop burns all of {@code maxAttempts} inside the cluster's
     * ~200–500 ms post-kill election window and abandons writes that one more probe round,
     * a few hundred milliseconds later, would have found the new leader and resolved (S1,
     * 2026-12-08). A fraction of the per-request budget scales the pause with the profile
     * (S0, 2 s timeout: 250 ms then 500 ms). A draining run stays prompt: the sleep yields
     * to interruption and re-flags the interrupt.
     */
    private void backoffBeforeRetry(int attempt) {
        final long millis = options.requestTimeout().dividedBy(8).multipliedBy(attempt).toMillis();
        if (millis <= 0) {
            return;
        }
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * A retryable cause at <em>any</em> level of the cause chain: the client types the
     * silent-peer timeout as the <em>terminal</em> cause ({@link TimeoutException}) under
     * an unchecked {@code IllegalStateException} wrapper ({@code RemoteCacheClient#unwrap}
     * cannot throw a checked cause from a completion lambda), so classifying only the
     * single frame the driver directly receives would miss it. {@link NoLeaderException}
     * (unchecked in its own right) is recognized wherever in the chain it sits. An
     * {@link IOException} in the chain is a <em>transport</em> failure — the dial or
     * handshake against a peer that is down (e.g. just SIGKILLed: the kernel answers the
     * dial with RST/ECONNREFUSED and the client wraps it as an unchecked "Could not
     * connect" / "Handshake … failed") where the peer gave no protocol answer at all:
     * exactly the condition re-discovery exists to recover from, so the op retries into a
     * fresh discovery round rather than abandoning on attempt 1. The refusals this driver
     * must NOT retry (a node's protocol-level "refused the write") are bare
     * {@code IllegalStateException}s carrying no such frame, so they stay non-retryable.
     * The walk is cycle-safe: a self-referential cause chain must not hang the run.
     */
    private static boolean isRetryable(Throwable t) {
        final Map<Throwable, Boolean> seen = new java.util.IdentityHashMap<>();
        for (Throwable cause = t;
             cause != null && seen.put(cause, Boolean.TRUE) == null;
             cause = cause.getCause()) {
            if (cause instanceof TimeoutException
                    || cause instanceof NoLeaderException
                    || cause instanceof IOException) {
                return true;
            }
        }
        return false;
    }

    private static Throwable unwrap(Throwable t) {
        Throwable root = t;
        while (root instanceof java.util.concurrent.CompletionException ce && ce.getCause() != null) {
            root = ce.getCause();
        }
        return root;
    }

    private static String rootMessage(Throwable t) {
        final Throwable root = unwrap(t);
        return root == null ? "null" : root.getClass().getSimpleName() + (root.getMessage() == null ? "" : ": " + root.getMessage());
    }

    /** Record the op's seq in the key's issued frontier (max — never lowered). */
    private void recordIssuedSeq(String key, long seq) {
        maxIssuedSeq.merge(key, seq, Math::max);
    }

    // --- listener fan-out (a hook fault must never crash the run) --------------

    private void fireResolved(Verb verb, String key, long seq, byte[] value) {
        try {
            listener.onResolved(new ResolvedOp() {
                @Override
                public Verb verb() {
                    return verb;
                }

                @Override
                public String key() {
                    return key;
                }

                @Override
                public long seq() {
                    return seq;
                }

                @Override
                public byte[] value() {
                    return value;
                }
            });
        } catch (RuntimeException hookFault) {
            log.warn("WorkloadDriver: onResolved hook fault (op {} {} seq {}): {}",
                    verb, key, seq, rootMessage(hookFault));
        }
    }

    private void fireRetry(Verb verb, String key, int attempt, Throwable cause) {
        try {
            listener.onRetry(verb, key, attempt, cause);
        } catch (RuntimeException hookFault) {
            log.warn("WorkloadDriver: onRetry hook fault (op {} {} attempt {}): {}",
                    verb, key, attempt, rootMessage(hookFault));
        }
    }

    private void abandon(WriterResult slot, Verb verb, String key, Throwable last) {
        slot.abandoned++;
        try {
            listener.onAbandoned(verb, key, last);
        } catch (RuntimeException hookFault) {
            log.warn("WorkloadDriver: onAbandoned hook fault (op {} {}): {}",
                    verb, key, rootMessage(hookFault));
        }
    }

    private void fireViolation(String key, byte[] observed) {
        try {
            listener.onRawViolation(key, observed);
        } catch (RuntimeException hookFault) {
            log.warn("WorkloadDriver: onRawViolation hook fault (key {}): {}", key, rootMessage(hookFault));
        }
    }

    /** Listener fan-out for a committed-value-safety loss; a hook fault must never crash the run. */
    private void fireCommittedValueLoss(String key, Long observedSeq, long expectedSeq) {
        try {
            listener.onCommittedValueLoss(key, observedSeq, expectedSeq);
        } catch (RuntimeException hookFault) {
            log.warn("WorkloadDriver: onCommittedValueLoss hook fault (key {}): {}", key, rootMessage(hookFault));
        }
    }

    private void recordAck(WriterResult slot, long nanos) {
        slot.ackLatencyNanos.add(nanos);
    }

    private static long sum(WriterResult[] slots, java.util.function.ToLongFunction<WriterResult> f) {
        long total = 0;
        for (WriterResult slot : slots) {
            total += f.applyAsLong(slot);
        }
        return total;
    }

    private static double quantile(List<Long> sortedNanos, double q) {
        if (sortedNanos.isEmpty()) {
            return 0.0;
        }
        final int rank = (int) Math.min(sortedNanos.size() - 1, Math.round(q * (sortedNanos.size() - 1)));
        return sortedNanos.get(rank) / 1e6;
    }

    /**
     * Per-thread counters and latency samples — owned by one writer thread, read by the
     * main thread only after {@code join()} (happens-before via thread termination).
     * No internal synchronization.
     */
    private static final class WriterResult {
        long resolvedPut;
        long resolvedGet;
        long resolvedDelete;
        long resolvedExpire;
        long writesAttempted;
        long abandoned;
        long rawViolations;
        long committedValueLoss;
        final List<Long> ackLatencyNanos = new ArrayList<>();
    }
}
