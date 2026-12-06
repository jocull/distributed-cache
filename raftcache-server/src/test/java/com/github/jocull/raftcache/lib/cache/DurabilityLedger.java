package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.Verb;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test-scope journal of one {@link WorkloadDriver} run — the {@code STRESS-CHAOS.md} §4/§5
 * "durability ledger": every <em>resolved</em> (ACKed) write in per-key ACK order, plus the
 * bounded abandons and "no impossible value" violation samples the run surfaced.
 *
 * <p>The driver keeps only the <b>journal</b> ({@code onResolved}) as its authoritative state;
 * everything else here is the harness's audit surface: the {@code DurabilityLedger} is what
 * {@link StressVerifier} checks the cluster's final state against, per key. The sound bar is
 * <em>convergence</em> (every live node agrees), <em>no impossible value</em> (a present value
 * must be one this run's resolved PUTs established), and <em>direction</em> (a resolved PUT with
 * no resolved DELETE implies presence) — the last two gated on the key having <em>no
 * abandoned</em> op ({@link #hasAbandoned(String)}), because an abandoned write may still have
 * committed. The old byte-exact last-ACK-wins fold was unsound here: the leader dispatches
 * write ACKs asynchronously (each client's {@code submit(...).whenComplete(...)} continuation
 * runs on the common pool), so the ACK order the journal records is <em>not</em> guaranteed to
 * be the cluster's commit order, and two concurrently-ACKed PUTs to one key can fold to the
 * wrong last value even with zero abandons. It is retired.
 *
 * <p>Thread safety: the driver invokes the hooks concurrently from its T writer threads, so
 * each per-key list is synchronized, the counters are atomic, and the violation/abandon
 * sample lists are capped at {@link #SAMPLE_CAP} to stay bounded no matter how bad the run is.
 */
public final class DurabilityLedger implements WorkloadDriver.Listener {

    /** One resolved (ACKed) write, recorded in the order the driver acknowledged it. */
    public record Op(Verb verb, long seq, byte[] value) {
        public Op {
            value = value == null ? null : value.clone(); // defensive: the driver may reuse buffers
        }

        /** The exact bytes a PUT established; {@code null} for DELETE/EXPIRE. */
        public byte[] value() {
            return value == null ? null : value.clone();
        }
    }

    /** Bounded samples (violations/abandons) kept for the failure dump — first N wins. */
    private static final int SAMPLE_CAP = 100;

    /** Per-key resolved writes in ACK order — the journal the verifier folds. */
    private final Map<String, List<Op>> perKey = new ConcurrentHashMap<>();
    private final List<String> violationSamples = Collections.synchronizedList(new ArrayList<>());
    private final List<String> abandonedSamples = Collections.synchronizedList(new ArrayList<>());
    private final List<String> committedValueLossSamples = Collections.synchronizedList(new ArrayList<>());
    /** Keys with at least one abandoned op — the soundness gate for the value/direction bars. */
    private final Set<String> abandonedKeys = ConcurrentHashMap.newKeySet();
    private final AtomicLong resolvedWrites = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong abandoned = new AtomicLong();
    private final AtomicLong rawViolations = new AtomicLong();
    private final AtomicLong committedValueLoss = new AtomicLong();

    // ---------------------------------------------------------------------------
    // WorkloadDriver.Listener
    // ---------------------------------------------------------------------------

    @Override
    public void onResolved(WorkloadDriver.ResolvedOp op) {
        resolvedWrites.incrementAndGet();
        perKey.computeIfAbsent(op.key(), key -> Collections.synchronizedList(new ArrayList<>()))
                .add(new Op(op.verb(), op.seq(), op.value()));
    }

    @Override
    public void onRetry(Verb verb, String key, int attempt, Throwable cause) {
        retries.incrementAndGet();
    }

    @Override
    public void onAbandoned(Verb verb, String key, Throwable lastCause) {
        abandonedKeys.add(key);
        if (abandoned.incrementAndGet() <= SAMPLE_CAP) {
            abandonedSamples.add(verb + " " + key + " last cause: "
                    + (lastCause == null ? "unknown" : lastCause.getClass().getSimpleName()
                            + (lastCause.getMessage() == null ? "" : " " + lastCause.getMessage())));
        }
    }

    @Override
    public void onRawViolation(String key, byte[] observed) {
        if (rawViolations.incrementAndGet() <= SAMPLE_CAP) {
            // Full hex: the value is short (hex(key) ‖ seq ‖ seed) and the dump must be
            // readable in 30 seconds (spec §5) — the seq field is the key diagnostic.
            final StringBuilder hex = new StringBuilder(observed.length * 2);
            for (byte b : observed) {
                hex.append(String.format("%02x", b));
            }
            violationSamples.add(key + " -> " + hex + " (" + observed.length + " bytes)");
        }
    }

    @Override
    public void onCommittedValueLoss(String key, Long observedSeq, long expectedSeq) {
        if (committedValueLoss.incrementAndGet() <= SAMPLE_CAP) {
            // The two seqs are the diagnostic: the committed (ACKed) seq the readback should
            // reflect, and what the readback actually returned (null = the committed value
            // was absent). Readable in 30 seconds for the failure dump.
            committedValueLossSamples.add(key + " committedSeq=" + expectedSeq
                    + " observedSeq=" + observedSeq);
        }
    }

    // ---------------------------------------------------------------------------
    // Audit surface
    // ---------------------------------------------------------------------------

    /** Resolved (ACKed) writes the journal holds — the fold's input. */
    public long resolvedWrites() {
        return resolvedWrites.get();
    }

    /** Write attempts that failed with a retryable cause (later attempts may still resolve). */
    public long retries() {
        return retries.get();
    }

    /**
     * Writes that failed all attempts: S0 asserts zero (the soundness invariant's premise —
     * the per-key value/direction bars of {@link StressVerifier#verify} are only demanded
     * for keys with no abandoned op), S6 reports the count without gating on it.
     */
    public long abandoned() {
        return abandoned.get();
    }

    /** "No impossible value" violations seen on RAW readbacks/plain GETs: S0 asserts zero. */
    public long rawViolations() {
        return rawViolations.get();
    }

    /**
     * "Committed-value safety" losses seen on the post-ACK readbacks (an ACKed PUT the
     * readback no longer reflects, or an ACKed DELETE the readback shows present): the
     * verifier demands zero. Fired only in the single-key/single-writer context
     * (STRESS-CHAOS.md §4.5), so it stays zero in the multi-writer workload.
     */
    public long committedValueLoss() {
        return committedValueLoss.get();
    }

    /** Bounded sample of the violation lines (for the failure dump / log). */
    public List<String> violationSamples() {
        synchronized (violationSamples) {
            return new ArrayList<>(violationSamples);
        }
    }

    /** Bounded sample of the abandoned-write lines (for the failure dump / log). */
    public List<String> abandonedSamples() {
        synchronized (abandonedSamples) {
            return new ArrayList<>(abandonedSamples);
        }
    }

    /** Bounded sample of the committed-value-loss lines (for the failure dump / log). */
    public List<String> committedValueLossSamples() {
        synchronized (committedValueLossSamples) {
            return new ArrayList<>(committedValueLossSamples);
        }
    }

    /** Distinct keys the run touched (PUT, DELETE or EXPIRE resolved on them). */
    public int distinctKeys() {
        return perKey.size();
    }

    /**
     * The values this run's <em>resolved</em> (ACKed) PUTs established for {@code key} — the
     * "no impossible value" set the verifier folds a present value against. Defensive clones;
     * empty when the key saw no resolved PUT.
     */
    public Set<ByteBuffer> resolvedPutValues(String key) {
        final List<Op> ops = perKey.get(key);
        if (ops == null) {
            return Collections.emptySet();
        }
        final Set<ByteBuffer> out = new HashSet<>();
        synchronized (ops) {
            for (Op op : ops) {
                if (op.verb() == Verb.PUT) {
                    out.add(ByteBuffer.wrap(op.value()));
                }
            }
        }
        return Collections.unmodifiableSet(out);
    }

    /** Whether any <em>resolved</em> DELETE landed on {@code key} (the direction bar's input). */
    public boolean hasResolvedDelete(String key) {
        final List<Op> ops = perKey.get(key);
        if (ops == null) {
            return false;
        }
        synchronized (ops) {
            for (Op op : ops) {
                if (op.verb() == Verb.DELETE) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether {@code key} saw at least one <em>abandoned</em> op (any verb). The soundness
     * gate: when true, the client cannot rule out that an abandoned write committed last, so
     * the value-legitimacy and direction bars are relaxed for the key.
     */
    public boolean hasAbandoned(String key) {
        return abandonedKeys.contains(key);
    }
}
