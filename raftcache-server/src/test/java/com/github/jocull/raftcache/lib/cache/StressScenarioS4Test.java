package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Scenario S4 of {@code STRESS-CHAOS.md} §6 (bar row 223) — "seal the leader: the old leader
 * loses quorum, its verbs fail or redirect and <em>never ACK a minority write</em>; a new
 * leader commits throughout; on restore the old leader steps down, the cluster converges, and
 * <b>no torn value on any key</b> — the split-brain headline":
 *
 * <ul>
 *   <li>the workload runs the S0 profile (30 s steady, 300 ops/s, {@code 6:2:1:1});</li>
 *   <li>at <b>0.60</b> of the duration the {@link ChaosDirector} seals the run's leader slot
 *       two-way (its outbound drops at the door, its inbound is consumed and discarded): the
 *       old leader cannot reach a quorum (it has only itself, 1 of 3), so it can commit
 *       nothing new, and a client verb to it can never even receive an ACK — the "never ACK a
 *       minority write" property is structural (its reply frames drop at the door) and pinned
 *       observably by the run bars (zero impossible values) plus the post-restore fold;</li>
 *   <li><b>a new leader commits throughout</b> — §8 bar (row 254, the S1/S2 ≤ 5 s budget, the
 *       same election-timeout scale): a new higher-term leader within 5 s of the seal, checked
 *       on the chaos thread <em>while the workload is still flowing</em>; plus a fresh-client
 *       (survivor bootstrap, 2 s request budget) sequence inside the window: a read of the
 *       pre-converged canary (local-serving — the survivor answers; the "reads OK immediately
 *       after" bar S1 pins) and an in-window <b>write</b> of a fresh canary key, committed by
 *       the new leader's quorum (2 of 3), ACKed before the restore's scheduled instant and
 *       read back byte-exact — the old leader, sealed and quorum-less (1 of 3), can neither
 *       commit nor ACK it;</li>
 *   <li>in-flight ops: the driver's retry budget re-issues them (a verb to the sealed old
 *       leader fails retryably on the client's per-request timeout and re-discovers the new
 *       leader) — made concrete by the run bars: resolved work, zero abandoned, zero
 *       impossible values;</li>
 *   <li>at <b>0.70</b> the slot is restored: the old leader receives the higher-term state,
 *       <b>steps down to a follower</b> (pinned by {@code awaitSingleLeader} — after the
 *       step-down exactly one leader remains, at the higher term), and the hard split-brain
 *       headline — <b>no torn value on any key</b> — is the verifier's sound per-key
 *       invariant across ALL THREE live slots: whatever the two sides did during the window,
 *       the final state on every node agrees on (present, value) and that value is one the
 *       run's resolved puts established (a minority write the old leader could not have
 *       committed is impossible on any node, never half-present on one).</li>
 * </ul>
 *
 * <p>The old leader STAYS a LEADER zombie at the old term for the whole window (it receives
 * nothing, so it never hears the higher term) — {@code awaitNewLeader} and the per-term
 * invariant tolerate exactly that (at most one leader <em>per term</em>), and it steps down
 * only once the seal is lifted. Any bar failure — the in-action bars, the run bars or the §5
 * fold — is funneled through {@link StressVerifier#fail(String, DriverOptions,
 * WorkloadDriver.RunReport, DurabilityLedger, List)}, so no S4 miss degrades into a dumpless
 * harness failure: the dump is {@code target/chaos-dump-S4.txt}.
 */
class StressScenarioS4Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressScenarioS4Test.class);

    private static final long WAIT_SECONDS = 30;

    /** The §8 bar (row 254): a new authoritative leader ≤ 5 s after the seal. */
    private static final long NEW_LEADER_BAR_MS = 5_000L;

    /**
     * Mid-steady, past the ramp: the window to the 0.70 restore is ~4.5 s at this profile —
     * long enough for the canary client's discovery (one 2 s probe dropped by the seal) plus
     * the in-window canary write's commit to land INSIDE the window with margin.
     */
    private static final double SEAL_FRACTION = 0.55;

    /** The sealed window ends here (~4.5 s at this profile). */
    private static final double RESTORE_FRACTION = 0.70;

    /**
     * The "new leader serves" canary: outside the driver's key space ({@code k-0}..{@code k-K-1}),
     * so it never collides with the fold the verifier checks. Seeded and applied on every node
     * before the run, so its presence on a survivor after the seal says "reads are served",
     * not "the key raced the seal".
     */
    private static final String CANARY_KEY = "s4-canary";
    private static final byte[] CANARY_VALUE = "s4-canary-value".getBytes(StandardCharsets.UTF_8);

    /** Budget for the post-seal canary read (the bar is that the read succeeds, not its latency). */
    private static final long CANARY_READ_WAIT_SECONDS = 5;

    /**
     * The "commits throughout" canary write: a FRESH key (outside the driver's key space
     * {@code k-0}..{@code k-K-1}), committed by the new leader's quorum (2 of 3) while the
     * old leader is sealed and quorum-less — it can neither commit nor ACK it.
     */
    private static final String CANARY_WRITE_KEY = "s4-canary-w";
    private static final byte[] CANARY_WRITE_VALUE =
            "s4-canary-write-window".getBytes(StandardCharsets.UTF_8);

    /**
     * The canary client's per-request budget: matches the driver's 2 s, so discovery's probe
     * on the sealed slot fails fast instead of the client default's 10 s — keeping the whole
     * in-window sequence (election + one 2 s probe + the put's replication) inside the window.
     */
    private static final Duration CANARY_CLIENT_TIMEOUT = Duration.ofSeconds(2);

    /** Budget for the in-window canary put (the bar is that it ACKs, not its latency). */
    private static final long CANARY_PUT_WAIT_SECONDS = 5;

    /**
     * The bar outcomes latched by the chaos thread (measured while the run is still flowing).
     * {@code newLeaderSlot < 0} = no new higher-term leader within the action's budget;
     * {@code resolvedDeltaDuringWindow < 0} = the restore action could not measure;
     * {@code canaryWriteAckNs < 0} = the in-window canary write never ACKed.
     */
    private record SealBars(int newLeaderSlot, long newLeaderElapsedMs, boolean canaryServed,
                            long resolvedAtSeal, long resolvedDeltaDuringWindow,
                            long canaryWriteAckNs, long canaryWriteElapsedMs,
                            boolean canaryWriteReadbackExact, boolean canaryWriteAckedInWindow) { }

    /**
     * S4 — see the class javadoc for the bars. Budget: the 30 s run (seal and restore inside
     * it) plus bring-up, the ≤ 5 s election bar, the step-down wait and verification, inside
     * the suite's established wall-clock shape.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1SealLeaderNewLeaderCommitsAndNoTornValueAfterRestore() {
        final DriverOptions options = DriverOptions.defaults(); // S0 profile: 30 s, 300 ops/s, 6:2:1:1, K=4096, T=4
        final StressVerifier verifier = new StressVerifier();
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("S4: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            // The victim: the leader slot, the node and the term that must be superseded.
            // Read-ordering contract: observe the state, THEN the term paired with that sample.
            final RaftNode preLeader = cluster.leaders().get(0);
            preLeader.getNodeState().join();
            final int preLeaderSlot = cluster.indexOf(preLeader);
            final int preLeaderTerm = preLeader.getCurrentTermIndex().join().getTerm();
            final int survivorSlot = preLeaderSlot == 0 ? 1 : 0;

            // The canary, fully converged before everything starts (the leader leg included).
            final long canaryIndex;
            try {
                canaryIndex = cluster.cache(preLeaderSlot)
                        .put(CANARY_KEY, Map.of(WorkloadDriver.VALUE_FIELD, CANARY_VALUE))
                        .get(WAIT_SECONDS, TimeUnit.SECONDS)
                        .getTermIndex().getIndex();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("S4: interrupted while seeding the canary", ex);
            } catch (java.util.concurrent.ExecutionException ex) {
                throw new IllegalStateException("S4: the canary put did not resolve", ex);
            } catch (java.util.concurrent.TimeoutException ex) {
                throw new IllegalStateException("S4: the canary put timed out", ex);
            }
            cluster.awaitAppliedAll(canaryIndex,
                    "S4: the canary did not converge on every node before the workload",
                    WAIT_SECONDS, TimeUnit.SECONDS);

            // Both actions run on the director's ticker thread — while the workload is still
            // flowing — and record-don't-throw (the test-thread funnel dumps + fails on any
            // hard bar miss, so a bar miss never degrades into a dumpless harness crash).
            // The phase anchor is taken BEFORE the actions are scheduled: both the ticker's
            // fractions and the in-window bar's restore boundary derive from this one instant.
            final long anchorNs = System.nanoTime();
            final DurabilityLedger ledger = new DurabilityLedger();
            final AtomicReference<SealBars> bars = new AtomicReference<>();
            final ChaosDirector chaos = new ChaosDirector(options.duration());
            chaos.schedule("S4: seal leader slot " + preLeaderSlot, SEAL_FRACTION, () -> {
                final long sealNs = System.nanoTime();
                cluster.interrupt(preLeaderSlot);
                // Baseline for the "commits throughout" evidence, taken AT the seal.
                final long resolvedAtSeal = ledger.resolvedWrites();
                // The old leader cannot commit anything new (quorum = itself, 1 of 3) and its
                // reply frames drop at the door, so it cannot ACK anything either — the bar is
                // that a NEW higher-term leader takes over and commits throughout.
                RaftNode newLeader = null;
                long newLeaderElapsedMs = -1L;
                try {
                    newLeader = cluster.awaitNewLeader(preLeader, preLeaderTerm,
                            "S4: no new higher-term leader elected after the seal",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                    newLeaderElapsedMs = (System.nanoTime() - sealNs) / 1_000_000L;
                } catch (AssertionError ex) {
                    // No new leader within budget — the bar is missed (recorded below); not
                    // rethrown: the funnel writes the dump and fails with the outcome.
                }
                // "New leader commits throughout" — a fresh client, single survivor bootstrap,
                // 2 s request budget (so discovery's probe on the sealed slot fails fast):
                // (1) a read of the pre-converged canary — local-serving, the survivor answers
                // (the "reads OK immediately after" bar S1 pins); (2) an IN-WINDOW write of a
                // fresh canary key — discovery routes the put to the new leader, which
                // replicates to the other survivor and commits 2 of 3: ACKed, read back
                // byte-exact (read-your-own-write on the new leader). The old leader, sealed
                // and quorum-less, can neither commit nor ACK it — the write is structural
                // proof the new leader's quorum commits throughout the window.
                // The in-window boundary is the restore's SCHEDULED instant (same anchor the
                // ticker schedules from), not the restore action's actual start — the ticker
                // runs actions sequentially, so an overrunning seal action would make the
                // latter comparison vacuous.
                final long restoreDueNs =
                        anchorNs + (long) (RESTORE_FRACTION * options.duration().toNanos());
                boolean canaryServed = false;
                long canaryWriteAckNs = -1L;
                long canaryWriteElapsedMs = -1L;
                boolean canaryWriteReadbackExact = false;
                try (RemoteCacheClient canary = new RemoteCacheClient(
                        List.of(cluster.node(survivorSlot).getNodeAddress()), CANARY_CLIENT_TIMEOUT)) {
                    canaryServed = canary.get(CANARY_KEY)
                            .get(CANARY_READ_WAIT_SECONDS, TimeUnit.SECONDS)
                            .isPresent();
                    canary.put(CANARY_WRITE_KEY, Map.of(WorkloadDriver.VALUE_FIELD, CANARY_WRITE_VALUE))
                            .get(CANARY_PUT_WAIT_SECONDS, TimeUnit.SECONDS);
                    canaryWriteAckNs = System.nanoTime();
                    canaryWriteElapsedMs = (canaryWriteAckNs - sealNs) / 1_000_000L;
                    final Optional<KeyDataOutput> readback = canary.get(CANARY_WRITE_KEY)
                            .get(CANARY_READ_WAIT_SECONDS, TimeUnit.SECONDS);
                    final byte[] observed = readback.isEmpty() || readback.get().getData() == null
                            ? null : readback.get().getData().get(WorkloadDriver.VALUE_FIELD);
                    canaryWriteReadbackExact = observed != null && Arrays.equals(CANARY_WRITE_VALUE, observed);
                } catch (Exception ex) {
                    // A bar is missed — recorded below (canaryWriteAckNs stays -1 when the put
                    // never ACKed); the funnel writes the dump and fails with the outcome.
                }
                final boolean canaryWriteAckedInWindow =
                        canaryWriteAckNs >= 0L && canaryWriteAckNs < restoreDueNs;
                bars.set(new SealBars(newLeader == null ? -1 : cluster.indexOf(newLeader),
                        newLeaderElapsedMs, canaryServed, resolvedAtSeal, -1L,
                        canaryWriteAckNs, canaryWriteElapsedMs,
                        canaryWriteReadbackExact, canaryWriteAckedInWindow));
            });
            chaos.schedule("S4: restore leader slot " + preLeaderSlot, RESTORE_FRACTION, () -> {
                // "The new leader commits THROUGHOUT the window" — also resolved writes ACKed
                // between seal and restore (evidence, reported): the old leader cannot have
                // ACKed any of them (its outbound is sealed), so every one came from the new
                // leader's quorum.
                cluster.restore(preLeaderSlot);
                final SealBars cur = bars.get();
                if (cur != null) {
                    final long delta = cur.resolvedAtSeal() >= 0L
                            ? ledger.resolvedWrites() - cur.resolvedAtSeal() : -1L;
                    bars.set(new SealBars(cur.newLeaderSlot(), cur.newLeaderElapsedMs(),
                            cur.canaryServed(), cur.resolvedAtSeal(), delta,
                            cur.canaryWriteAckNs(), cur.canaryWriteElapsedMs(),
                            cur.canaryWriteReadbackExact(), cur.canaryWriteAckedInWindow()));
                }
            });

            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            chaos.start(anchorNs);
            WorkloadDriver.RunReport report;
            try (chaos) {
                report = driver.run();
                // The whole scenario IS the seal + restore: both scripted actions must have fired.
                chaos.awaitFinished("S4: the seal/restore script did not complete within the run window",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(2, chaos.firedLabels().size(),
                        "S4: exactly two chaos actions were scripted (seal, restore) and must have fired, got "
                                + chaos.firedLabels());

                // Funnel every S4 hard bar — the chaos-thread bars (measured mid-run) and the
                // run's own — into one dump + fail: target/chaos-dump-S4.txt on any bar failure.
                final List<String> failures = new ArrayList<>();
                final SealBars b = bars.get();
                if (b == null) {
                    failures.add("the seal action did not complete (see the chaos script log above)");
                } else {
                    if (b.newLeaderSlot() < 0) {
                        failures.add("no new higher-term leader elected within " + WAIT_SECONDS + " s of the seal"
                                + " — the §8 bar is a new leader <= " + NEW_LEADER_BAR_MS + " ms");
                    } else if (b.newLeaderElapsedMs() > NEW_LEADER_BAR_MS) {
                        failures.add("new leader (node slot " + b.newLeaderSlot() + ") elected "
                                + b.newLeaderElapsedMs() + " ms after the seal — the §8 bar is <= "
                                + NEW_LEADER_BAR_MS + " ms");
                    }
                    if (!b.canaryServed()) {
                        failures.add("reads were not served after the seal — canary '" + CANARY_KEY
                                + "' (converged before the run) was not served by survivor slot "
                                + survivorSlot);
                    }
                    if (b.canaryWriteAckNs() < 0L) {
                        failures.add("the in-window canary write '" + CANARY_WRITE_KEY + "' was never "
                                + "ACKed — the new leader's quorum committed nothing between seal "
                                + "and restore");
                    } else {
                        if (!b.canaryWriteReadbackExact()) {
                            failures.add("the in-window canary write '" + CANARY_WRITE_KEY + "' ACKed "
                                    + "but its readback was not byte-exact — a torn or lost write");
                        }
                        if (!b.canaryWriteAckedInWindow()) {
                            failures.add("the in-window canary write '" + CANARY_WRITE_KEY + "' ACKed "
                                    + "only after the restore — 'a new leader commits throughout' is "
                                    + "not observed inside the sealed window");
                        }
                    }
                }
                if (report.resolvedTotal() == 0) {
                    failures.add("the run resolved no work (report=" + report + ")");
                }
                // Zero abandoned writes — the fold is sound only when nothing is given up; the
                // driver's retry budget re-issues verbs that hit the sealed old leader.
                if (ledger.abandoned() != 0L) {
                    failures.add("abandoned writes=" + ledger.abandoned() + "; samples="
                            + ledger.abandonedSamples());
                }
                // Zero impossible values — no client ever saw a state that is not in some key's
                // operation history (the "never ACK a minority write" property, observable face).
                if (ledger.rawViolations() != 0L) {
                    failures.add("impossible values=" + ledger.rawViolations() + "; samples="
                            + ledger.violationSamples());
                }
                if (!failures.isEmpty()) {
                    verifier.fail("S4", options, report, ledger, failures);
                }

                // On restore the old leader receives the higher-term state and steps down —
                // after the step-down exactly one leader remains (at the higher term).
                cluster.awaitSingleLeader("S4: the old leader did not step down after the restore",
                        WAIT_SECONDS, TimeUnit.SECONDS);

                // The split-brain headline — no torn value on any key: the §5 bars (at-most-one-
                // leader-per-term, convergence, the sound per-key invariant) over ALL THREE
                // live slots (throws after writing target/chaos-dump-S4.txt on any failure).
                verifier.verify(cluster, ledger, options, report, "S4");
            }

            // Soft SLO — reported, never gated (SCOPE.md #4).
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("S4: soft SLO {} — reported only, not gating", verdict);
            } else {
                LOGGER.info("S4: soft SLO {}", verdict);
            }
            final SealBars b = bars.get();
            if (b != null) {
                LOGGER.info("S4: new leader (slot {}) {} ms after the seal (<= {} ms budget); canary served={}",
                        b.newLeaderSlot(), b.newLeaderElapsedMs(), NEW_LEADER_BAR_MS, b.canaryServed());
                if (b.canaryWriteAckNs() >= 0L) {
                    LOGGER.info("S4: in-window canary write '{}' committed by the new leader's quorum "
                            + "{} ms after the seal (in-window={}); readback byte-exact={}",
                            CANARY_WRITE_KEY, b.canaryWriteElapsedMs(), b.canaryWriteAckedInWindow(),
                            b.canaryWriteReadbackExact());
                }
                if (b.resolvedDeltaDuringWindow() >= 0L) {
                    LOGGER.info("S4: {} driver writes ACKed between seal and restore — all of them from "
                            + "the new leader's quorum (the old leader's outbound was sealed, so it "
                            + "could not ACK a single one)", b.resolvedDeltaDuringWindow());
                }
            }
        }
    }
}
