package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.Verb;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test-scope journal of one {@link WorkloadDriver} run — the {@code STRESS-CHAOS.md} §4/§5
 * "durability ledger": every <em>resolved</em> (ACKed) write in per-key ACK order, plus the
 * bounded abandons and "no impossible value" violation samples the run surfaced.
 *
 * <p>The driver keeps only the <b>journal</b> ({@code onResolved}) as its authoritative state;
 * everything else here is the harness's audit surface: the {@code DurabilityLedger} is what
 * {@link StressVerifier} folds ({@link #expectedValues()}, the last-wins per-key fold of
 * {@code initial state = absent}: PUT sets the value, DELETE removes it, EXPIRE changes
 * nothing because the driver's TTL is run + 60 s) and what the scenario test asserts
 * (zero abandons — the soundness premise of the byte-exact fold — and zero RAW violations).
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
    private final AtomicLong resolvedWrites = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong abandoned = new AtomicLong();
    private final AtomicLong rawViolations = new AtomicLong();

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
        if (abandoned.incrementAndGet() <= SAMPLE_CAP) {
            abandonedSamples.add(verb + " " + key + " last cause: "
                    + (lastCause == null ? "unknown" : lastCause.getClass().getSimpleName()
                            + (lastCause.getMessage() == null ? "" : " " + lastCause.getMessage())));
        }
    }

    @Override
    public void onRawViolation(String key, byte[] observed) {
        if (rawViolations.incrementAndGet() <= SAMPLE_CAP) {
            StringBuilder hex = new StringBuilder();
            for (int i = 0; i < observed.length && i < 24; i++) {
                hex.append(String.format("%02x", observed[i]));
            }
            if (observed.length > 24) {
                hex.append("...");
            }
            violationSamples.add(key + " -> " + hex + " (" + observed.length + " bytes)");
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

    /** Writes that failed all attempts: S0 asserts zero (the byte-exact fold's soundness premise). */
    public long abandoned() {
        return abandoned.get();
    }

    /** "No impossible value" violations seen on RAW readbacks/plain GETs: S0 asserts zero. */
    public long rawViolations() {
        return rawViolations.get();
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

    /** Distinct keys the run touched (PUT, DELETE or EXPIRE resolved on them). */
    public int distinctKeys() {
        return perKey.size();
    }

    /**
     * The last-wins fold of the journal (§5: the expected final state): for each key the
     * last applicable resolved op in ACK order — PUT sets the value, DELETE removes it,
     * EXPIRE changes nothing. Initial state is absent (the harness cluster is fresh).
     * Returned sorted; keys whose folded state is absent are simply absent from the map.
     */
    public Map<String, byte[]> expectedValues() {
        final Map<String, byte[]> fold = new TreeMap<>();
        perKey.forEach((key, ops) -> {
            final List<Op> snapshot;
            synchronized (ops) {
                snapshot = new ArrayList<>(ops);
            }
            byte[] current = null;
            for (Op op : snapshot) {
                switch (op.verb()) {
                    case PUT -> current = op.value();
                    case DELETE -> current = null;
                    case EXPIRE -> { /* no state change: TTL >= run + 60 s */ }
                }
            }
            if (current != null) {
                fold.put(key, current);
            }
        });
        return Collections.unmodifiableMap(fold);
    }
}
