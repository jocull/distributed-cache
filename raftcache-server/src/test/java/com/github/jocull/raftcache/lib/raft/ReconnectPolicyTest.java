package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A2 of {@code design/AUTO-RECONNECT-SPEC.md} — the re-dial policy's state machine
 * ({@link ReconnectPolicy}), pinned with a deterministic clock and (unless stated) zero
 * jitter so the backoff sequence is exact:
 *
 * <ul>
 *   <li>the exponential ramp: one dial per step, doubling delay, at the 2 s cap — the
 *       "dial every ≥ base·2^k" bound of spec §5.3;</li>
 *   <li>the ANTI-STORM bound (acceptance A2): a persistent split yields a bounded dial
 *       count in a fixed window (the defect-#8 lesson: a split can last 28+ minutes —
 *       the policy must not burn CPU or log volume in that window);</li>
 *   <li>the reset + stop condition: a usable link (a completed handshake) is never
 *       re-dialed while it holds, and a LATER loss starts the ramp at the base again;</li>
 *   <li>convergence: a healed split's next dial lands within one backoff cap of the loss
 *       (spec §5.3: "≤ cap + handshake");</li>
 *   <li>full-mesh independence: each peer's slot is its own (spec §5.3);</li>
 *   <li>A4 fan-out cap: a tick dials at most one peer (the others stay due for the next
 *       tick — the cap staggers, it does not extend any peer's backoff), and the policy
 *       itself spawns no threads under heavy ticking (spec A4: "no new threads").</li>
 * </ul>
 */
class ReconnectPolicyTest {

    private static final long BASE = ReconnectPolicy.BACKOFF_BASE_MS;
    private static final long CAP = ReconnectPolicy.BACKOFF_CAP_MS;
    private static final double DEFAULT_JITTER = 0.5;

    private double savedJitter;

    @BeforeEach
    void deterministicByDefault() {
        savedJitter = ReconnectPolicy.JITTER_FRACTION;
        ReconnectPolicy.JITTER_FRACTION = 0.0; // exact delays unless a test says otherwise
    }

    @AfterEach
    void restoreJitter() {
        ReconnectPolicy.JITTER_FRACTION = savedJitter;
    }

    /** One peer, controllable clock, controllable "usable link" answer. */
    private final class Harness {
        final NodeAddress peer = new NodeAddress("peer");
        long now = 0L;
        boolean usable = false;
        final ReconnectPolicy policy;

        Harness() {
            this.policy = new ReconnectPolicy(() -> now, new Random(42));
        }

        List<NodeAddress> tick() {
            return policy.tick(List.of(peer), a -> usable);
        }
    }

    @Test
    void theFirstStepDialsImmediately_thenTheDelayDoublesToTheCap() {
        final Harness h = new Harness();
        final List<Long> dialTimes = new ArrayList<>();
        // Poll the policy at 1 ms resolution over 30 s (a node's real ticks are far coarser;
        // this just samples the schedule). A down peer stays unusable the whole time.
        for (long t = 0L; t <= 30_000L; t++) {
            h.now = t;
            if (!h.tick().isEmpty()) {
                dialTimes.add(t);
            }
        }
        // base, then base·2, base·4, ... until the cap pins the pace at one dial per cap:
        // 0, 100, 300, 700, 1500, 3100, 5100, 7100, 9100, 11100, ... (exact, jitter 0).
        assertEquals(List.of(0L, 100L, 300L, 700L, 1500L, 3100L, 5100L, 7100L, 9100L,
                11100L, 13100L, 15100L, 17100L, 19100L, 21100L, 23100L, 25100L, 27100L, 29100L),
                dialTimes,
                "the ramp doubles per step and then paces at the cap (spec §5.3)");
    }

    @Test
    void aPersistentSplit_yieldsA_BoundedDialCountInAFixedWindow_antiStorm() {
        final long window = 10_000L;
        // The WIDEST possible dial count in the window (every draw at the jitter floor)
        // and the NARROWEST (no jitter) — the actual (seeded-random jitter) must sit
        // between them: bounded both ways, computed from the constants so a retune moves
        // the pin.
        final int wide = dialCountIn(window, DEFAULT_JITTER);
        final int narrow = dialCountIn(window, 0.0);
        final Harness h = new Harness();
        int dials = 0;
        for (long t = 0L; t <= window; t++) {
            h.now = t;
            if (!h.tick().isEmpty()) {
                dials++;
            }
        }
        assertEquals(narrow, dials,
                "jitter 0: the exact ramp — dials every base·2^k, then every cap");
        ReconnectPolicy.JITTER_FRACTION = DEFAULT_JITTER;
        // A FRESH policy (and a clock that only moves forward): the bound must hold from a
        // cold start, exactly as in production after a split opens.
        final Harness jittered = new Harness();
        dials = 0;
        for (long t = 0L; t <= window; t++) {
            jittered.now = t;
            if (!jittered.tick().isEmpty()) {
                dials++;
            }
        }
        assertTrue(dials >= narrow && dials <= wide,
                "default jitter keeps the dial count bounded: " + dials + " in " + window + " ms");
    }

    @Test
    void aHealedPair_isNeverRedialed_whileTheLinkHolds_andALaterLossStartsAtTheBase() {
        final Harness h = new Harness();
        // Ramp the slot to (next due 1500, delay 1600): dials at 0, 100, 300, 700.
        for (final long t : new long[]{0L, 100L, 300L, 700L}) {
            h.now = t;
            assertFalse(h.tick().isEmpty(), "dial due at " + t);
        }
        // The split heals at 800: from now on a usable link to the peer exists.
        h.usable = true;
        h.now = 800;
        assertTrue(h.tick().isEmpty(), "STOP CONDITION: a usable link suppresses the re-dial");
        h.now = 1500;
        assertTrue(h.tick().isEmpty(),
                "no dial while the link holds — even at the moment the stale slot would be due");
        h.now = 5_000;
        assertTrue(h.tick().isEmpty(), "a healed pair is never re-dialed (spec §5.3)");
        // The link drops again at 5001: the RESET slot (delay back at the base) means the
        // next dial is at the BASE ramp — not the stale 1600 ms slot the old ramp left.
        h.usable = false;
        h.now = 5_001;
        assertFalse(h.tick().isEmpty(), "a fresh loss dials immediately, at the base (reset)");
        h.now = 5_100;
        assertTrue(h.tick().isEmpty(), "the second step is at the base pace (100 ms)");
        h.now = 5_101;
        assertFalse(h.tick().isEmpty(), "…and lands exactly at base (a stale ramp would land at 1600 ms)");
    }

    @Test
    void aHealedSplit_convergesWithinOneBackoffCapOfTheLoss() {
        // Slot at the cap: after the dial at 1500 the slot is (next due 3100, delay cap).
        final Harness h = new Harness();
        for (final long t : new long[]{0L, 100L, 300L, 700L, 1500L}) {
            h.now = t;
            assertFalse(h.tick().isEmpty());
        }
        // The link drops at 1600 (the split re-opens). The next due dial must be within
        // one backoff CAP of the loss — "≤ cap + handshake" (spec §5.3): the dial at 3100
        // is 1500 ms ≤ cap after the loss.
        assertNextDialWithin(h, 1_600, CAP);

        // And mid-ramp: dials at 0, 100, 300 leave the slot at (next due 700, delay 800);
        // a loss at 400 converges at 700 — 300 ms ≤ cap after the loss.
        final Harness mid = new Harness();
        for (final long t : new long[]{0L, 100L, 300L}) {
            mid.now = t;
            assertFalse(mid.tick().isEmpty());
        }
        assertNextDialWithin(mid, 400, CAP);
    }

    private static void assertNextDialWithin(Harness h, long loss, long cap) {
        h.usable = false;
        long due = -1L;
        for (long t = loss; t <= loss + cap; t++) {
            h.now = t;
            if (!h.tick().isEmpty()) {
                due = t;
                break;
            }
        }
        assertTrue(due >= 0,
                "a healed split must re-dial within one backoff cap (" + cap + " ms) of the loss");
    }

    @Test
    void aDownPeer_costsExactlyOneDialPerBackoffStep() {
        final Harness h = new Harness();
        h.now = 0;
        assertFalse(h.tick().isEmpty(), "step 1 dials immediately");
        assertTrue(h.tick().isEmpty(), "a second tick in the same instant costs no dial — one dial per step");
        h.now = 50;
        assertTrue(h.tick().isEmpty(), "still inside the step's backoff slot");
        h.now = 100;
        assertFalse(h.tick().isEmpty(), "the next step dials at the base pace");
        assertTrue(h.tick().isEmpty(), "…and no more in the same instant (spec §5.3: bounded, no storm)");
    }

    @Test
    void perPeerSlots_areIndependent_andTheCapStaggersPeersAcrossTicks() {
        final NodeAddress p1 = new NodeAddress("p1");
        final NodeAddress p2 = new NodeAddress("p2");
        final long[] clock = {0L};
        final ReconnectPolicy policy = new ReconnectPolicy(() -> clock[0], new Random(7));
        final List<NodeAddress> healed = new ArrayList<>();
        final Predicate<NodeAddress> usable = a -> healed.contains(a);

        // A4 FAN-OUT CAP: both peers are due at t=0, but the tick takes exactly one —
        // p1 (first in order). p2's slot is left UNTOUCHED, so it is still due next tick.
        clock[0] = 0;
        assertEquals(List.of(p1), policy.tick(List.of(p1, p2), usable),
                "one dial per tick (A4 cap); the other due peer keeps its slot");
        clock[0] = 100;
        assertEquals(List.of(p1), policy.tick(List.of(p1, p2), usable),
                "p1 due at 100 (its own slot); p2 still due but capped behind it");
        // p1's link heals at 150 (usable from now on): its slot RESETS and it is
        // suppressed; p2 — whose slot was never advanced, still due — takes the tick.
        healed.add(p1);
        clock[0] = 150;
        assertEquals(List.of(p2), policy.tick(List.of(p1, p2), usable),
                "p1 suppressed + reset by its usable link; p2 (untouched slot) dials");
        // p2 dials on its OWN schedule (slot 250 due at 300) — the peers' backoffs are
        // independent (spec §5.3): p1's ramp never advanced p2, and the cap only chose
        // WHO takes a tick, never WHEN a peer's own dial lands.
        clock[0] = 300;
        assertEquals(List.of(p2), policy.tick(List.of(p1, p2), usable),
                "p2 dials on its own slot — the peers' backoffs are independent (spec §5.3)");
        // p1's link drops again at 400: its RESET slot means an immediate base-ramp dial;
        // p2 (now inside its 500 slot) is gated.
        healed.remove(p1);
        clock[0] = 400;
        assertEquals(List.of(p1), policy.tick(List.of(p1, p2), usable),
                "a fresh loss dials immediately, at the base (reset)");
        // Both due at 700 (p1 at 500, p2 at 500): the cap gives the tick to p1 (order)
        // and p2's slot is still untouched — it remains due for the next tick.
        clock[0] = 700;
        assertEquals(List.of(p1), policy.tick(List.of(p1, p2), usable),
                "both due, but one dial per tick (A4 cap)");
        clock[0] = 750;
        assertEquals(List.of(p2), policy.tick(List.of(p1, p2), usable),
                "p1 gated by its own step; p2 — still due from before — takes this tick");
    }

    @Test
    void atMostOneDialPerTick_evenWhenEveryPeerIsDue() {
        final NodeAddress p1 = new NodeAddress("p1");
        final NodeAddress p2 = new NodeAddress("p2");
        final NodeAddress p3 = new NodeAddress("p3");
        final long[] clock = {0L};
        final ReconnectPolicy policy = new ReconnectPolicy(() -> clock[0], new Random(99));
        final List<NodeAddress> all = List.of(p1, p2, p3);

        // All three due at t=0: three consecutive ticks dial exactly one peer each, in
        // order — each loser's slot left untouched (still due), never advanced.
        assertEquals(List.of(p1), policy.tick(all, a -> false),
                "tick 1: the first due peer takes the single dial slot (A4 cap)");
        assertEquals(List.of(p2), policy.tick(all, a -> false),
                "tick 2: the next due peer (its slot was never advanced)");
        assertEquals(List.of(p3), policy.tick(all, a -> false),
                "tick 3: the last one");
        assertTrue(policy.tick(all, a -> false).isEmpty(),
                "tick 4: all three slots are now inside their backoff — no dial");
        // At t=100 all three are due again (each dialed at t=0 with a 100 ms slot):
        // the cap STILL limits the tick to one dial — the anti-storm bound per peer
        // holds, and a tick never stacks more than one blocking connect (spec A4).
        clock[0] = BASE;
        assertEquals(List.of(p1), policy.tick(all, a -> false),
                "one dial per tick, even when every peer is due (A4 fan-out cap)");
    }

    @Test
    void thePolicySpawnsNoThreads_evenUnderHeavyTicking() {
        // Spec A4: "no new threads" — the policy is a pure state machine (map + injected
        // clock + Random). Drive it hard (100k ticks over a 3-peer set, every peer
        // persistently down — the widest possible dial schedule) and pin that none of
        // the work it does creates a thread: no Timer, no executor, no scheduler. JVM
        // housekeeping (GC/compiler threads) is filtered out by the name check — the
        // pin is about the reconnection machinery, not the JDK runtime.
        final Set<String> before = threadNames();
        final NodeAddress p1 = new NodeAddress("p1");
        final NodeAddress p2 = new NodeAddress("p2");
        final NodeAddress p3 = new NodeAddress("p3");
        final long[] clock = {0L};
        final ReconnectPolicy policy = new ReconnectPolicy(() -> clock[0], new Random(3));
        for (long t = 0L; t < 100_000L; t++) {
            clock[0] = t;
            policy.tick(List.of(p1, p2, p3), a -> false);
        }
        final Set<String> added = new TreeSet<>(threadNames());
        added.removeAll(before);
        final List<String> offenders = added.stream()
                .filter(n -> n.contains("raft") || n.startsWith("socket-mw-") || n.contains("pool-")
                        || n.startsWith("Timer-") || n.toLowerCase().contains("reconnect"))
                .toList();
        assertTrue(offenders.isEmpty(),
                "100k policy ticks spawn no reconnection/raft threads (spec A4: no new threads) — offenders: " + offenders);
    }

    /** The live thread names (a stable, comparable set — names include a unique counter). */
    private static Set<String> threadNames() {
        return Thread.getAllStackTraces().keySet().stream()
                .map(Thread::getName)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    /** The dial count in {@code [0, window]} for a persistent split, at the given jitter. */
    private static int dialCountIn(long window, double jitter) {
        long t = 0L;
        long delay = BASE;
        int count = 0;
        while (t <= window) {
            count++;
            t += (long) (delay * (1.0 - jitter));
            delay = Math.min(delay * 2L, CAP);
        }
        return count;
    }
}
