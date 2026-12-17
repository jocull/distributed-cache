package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * A2 of {@code design/AUTO-RECONNECT-SPEC.md} — the re-dial policy over the existing
 * {@code connectTo} machinery: per-peer exponential backoff with jitter (spec §5.3:
 * 100 ms base → 2 s cap), full-mesh (each node re-dials its own not-live peers — the
 * recovery of any pair depends on exactly one node being up), no "is the peer down?"
 * heuristic (a killed peer and a split peer are indistinguishable from the ack signal, so
 * a down peer simply costs one dial per step — bounded and harmless), and reset on a
 * successful handshake (a usable connection to the peer clears its backoff state, so a
 * healed pair that later splits again starts at the base, not the cap).
 *
 * <p>State is in-memory and per-peer (spec §2: no persistent refusal state). The class is
 * a pure state machine — it does not dial; {@link #tick} returns the peers whose re-dial is
 * DUE and the caller enqueues {@code connectTo} for each (the dial itself — and its
 * failure — is the caller's, which is what makes "one dial per backoff step" observable and
 * testable). It is driven from the node executor (the leader's heartbeat tick, the
 * follower's election-timeout tick), so no locking is needed on {@link #peers} and no new
 * timer thread exists (spec A4: the policy checks on an existing tick, no new I/O beyond
 * the dial itself).
 *
 * <p>Threading: single-threaded by construction (the node executor). The injectable
 * {@link LongSupplier clock} and {@link Random} exist for the deterministic pins (the
 * anti-storm bound and the reset semantics) — production uses the system clock and a
 * fresh {@link Random}.
 */
final class ReconnectPolicy {
    private static final Logger LOGGER = LoggerFactory.getLogger(ReconnectPolicy.class);

    /** Per-peer backoff base (spec §5.3: 100 ms). The first due dial of an episode is
     *  immediate; the second is at most one base away, then doubles per step. Package-visible
     *  (and volatile) so same-package unit tests can shrink it to milliseconds and restore it
     *  in a try/finally — the NOT_LIVE_PERIOD / COMPACTION_TRIGGER_ENTRIES precedent. */
    static volatile long BACKOFF_BASE_MS = 100L;

    /** Per-peer backoff cap (spec §5.3: 2 s): the maximum pace a persistent split can dial
     *  (one dial per cap, plus the short exponential ramp to reach it) — the anti-storm
     *  bound of acceptance A4, in constant form. */
    static volatile long BACKOFF_CAP_MS = 2_000L;

    /**
     * Jitter fraction (spec §5.3: "exponential with jitter"): each due dial is scheduled at
     * a delay drawn uniformly from {@code [delay · (1 − JITTER_FRACTION), delay]} — so the
     * bound "a dial every ≥ base·2^k" holds up to the (1 − fraction) factor. The jitter is
     * what breaks the lockstep of the two sides of a pair (with exact delays both would
     * re-dial in perfect alternation and hit each other on every step); it never stretches
     * the schedule beyond the cap. {@code 0.0} disables it (the deterministic pins).
     */
    static volatile double JITTER_FRACTION = 0.5;

    /** One backoff slot per peer. Mutable; touched only on the node executor. */
    private static final class State {
        /** Epoch-ms after which the next dial is allowed. 0 = due immediately. */
        long nextDialAt = 0L;
        /** The delay the last scheduled dial used (0 = no dial scheduled yet: the first
         *  step runs at the base). Doubles per dial, capped at {@link #BACKOFF_CAP_MS}. */
        long delay = 0L;
    }

    private final LongSupplier clockMillis;
    private final Random random;
    private final Map<NodeAddress, State> peers = new HashMap<>();

    ReconnectPolicy() {
        this(System::currentTimeMillis, new Random());
    }

    ReconnectPolicy(LongSupplier clockMillis, Random random) {
        this.clockMillis = clockMillis;
        this.random = random;
    }

    /**
     * Advances the policy one tick for the node's peer set and returns the peers whose
     * re-dial is DUE now (the caller dials exactly those, one dial each).
     *
     * <p>For every peer a {@code hasUsableConnection} connection (bound, live, not
     * ack-stale — a completed handshake) resets the backoff slot and skips the dial: that
     * is the "reset on a successful handshake + Introduction exchange" rule, and it is
     * also the stop condition — a healed pair is never re-dialed again while its link
     * holds (spec §3: "a healed split converges in one dial round", after which the pair
     * is simply connected).
     *
     * <p>For every peer WITHOUT one, the slot's backoff gates the dial: due now → dial,
     * and schedule the next slot at {@code now + delay} with {@code delay → min(2·delay,
     * cap)}; not yet due → skip. A down peer and a split peer both take exactly this path
     * (the deliberate no-oracle rule, spec §5.3).
     */
    List<NodeAddress> tick(Collection<? extends NodeAddress> peerAddresses,
                           Predicate<? super NodeAddress> hasUsableConnection) {
        final long now = clockMillis.getAsLong();
        final List<NodeAddress> due = new ArrayList<>();
        for (final NodeAddress remote : peerAddresses) {
            final State state = peers.computeIfAbsent(remote, r -> new State());
            if (hasUsableConnection.test(remote)) {
                // Successful handshake (a usable connection exists): reset the slot, so a
                // LATER loss of this link starts the ramp at the base again. (A brand-new
                // peer's slot is already zeroed, so this is a no-op on first contact.)
                state.delay = 0L;
                state.nextDialAt = 0L;
                continue;
            }
            if (now < state.nextDialAt) {
                continue; // still inside this peer's backoff slot
            }
            final long base = state.delay == 0L ? BACKOFF_BASE_MS : state.delay;
            final long delay = jitter(base);
            state.nextDialAt = now + delay;
            state.delay = Math.min(base * 2L, BACKOFF_CAP_MS);
            LOGGER.debug("Re-dial of {} due (delay {} ms, next no earlier than {})",
                    remote.getAddress(), delay, state.nextDialAt);
            due.add(remote);
        }
        return due;
    }

    /** Uniform in {@code [delay · (1 − JITTER_FRACTION), delay]} (exact when the fraction is 0). */
    private long jitter(long delay) {
        final double fraction = JITTER_FRACTION;
        if (fraction <= 0.0D) {
            return delay;
        }
        final long floor = (long) (delay * (1.0D - fraction));
        return floor + (long) (random.nextDouble() * (delay - floor));
    }
}
