package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Scenario S5 of {@code STRESS-CHAOS.md} §6 (bar row 224) — "seal two nodes (quorum lost,
 * 1 of 3): zero new ACKs during the window (quorum discipline, graced); verbs fail and are
 * counted; on restore: cluster re-live within budget, then an S1-style durability pass over
 * the window boundary":
 *
 * <ul>
 *   <li>the workload runs the S0 profile (30 s steady, 300 ops/s, {@code 6:2:1:1});</li>
 *   <li>at <b>0.55</b> of the duration the {@link ChaosDirector} seals <em>two</em> slots
 *       two-way — the run's leader slot first, then one follower slot (schedule order = fire
 *       order, both due in the same tick, fired sequentially): the only live node left is a
 *       single follower, so no quorum exists any more (a write needs 2 of 3) and no election
 *       is possible either (a candidate needs 2 votes) — the old leader stays a LEADER zombie
 *       at the old term, quorum-less, and its verbs neither commit nor ACK (its reply frames
 *       drop at the door);</li>
 *   <li><b>zero new write ACKs during the window</b> — the §8 hard bar (row 256), asserted on
 *       the in-window {@code resolvedWrites} delta (first seal → restore) ≤ the in-flight
 *       grace: at seal time at most one op is in flight per writer thread, so at most
 *       {@code options.threads()} write ACKs may legitimately land inside the window —
 *       counted and asserted, exactly §5 bar 6; structurally the delta is 0 (the sealed
 *       leader cannot commit — quorum needs 2 of 3 including itself — and cannot ACK, and
 *       the follower is sealed too), so the bar pins the quorum discipline observably
 *       instead of trusting the structure;</li>
 *   <li><b>verbs fail and are counted</b>: in-window writes to the sealed leader exhaust
 *       the driver's 3-attempt budget (each attempt burns the client's 2 s request timeout
 *       on a slot that answers nothing) and are abandoned — the spec's own <em>expected</em>
 *       outcome, counted in the ledger and reported, not a failure (unlike S3/S4, where
 *       zero abandons is a bar); reads keep resolving (local-serving on the survivor) — the
 *       bar targets <em>write</em> verbs only;</li>
 *   <li><b>no ghost commits</b>: an in-window write that ends up abandoned could only
 *       surface as a ghost value if some node had committed it — impossible without a quorum —
 *       so the post-restore fold over ALL THREE live slots (byte-exact vs the ledger's
 *       last-wins fold) is the S1-style durability pass over the window boundary;</li>
 *   <li>at <b>0.70</b> both slots are restored: no new leader was ever elected in the window
 *       (one survivor cannot elect), so the old leader at the old term is still THE leader —
 *       "cluster re-live within budget" (§8 row 255, soft, reported) is the re-joined slots
 *       converging at its commit position, measured on the chaos thread right after the
 *       restore while the run is still flowing; the hard convergence bar is the verifier's
 *       fold after the run.</li>
 * </ul>
 *
 * <p>Seal discipline: the sealed slots STAY live (their objects run on; only their wire is
 * shut), so no convergence wait may run while either is sealed — the re-live wait inside the
 * restore action starts only after both {@code restore()} calls, and the verifier's fold
 * runs after the run, when all three scripted actions have fired. Any bar failure — the
 * spurious-ACK delta, the run bars or the §5 fold — is funneled through
 * {@link StressVerifier#fail(String, DriverOptions, WorkloadDriver.RunReport, DurabilityLedger,
 * List)}, so no S5 miss degrades into a dumpless harness failure: the dump is
 * {@code target/chaos-dump-S5.txt}.
 */
class StressScenarioS5Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressScenarioS5Test.class);

    private static final long WAIT_SECONDS = 30;

    /**
     * Mid-steady, past the ramp: the window to the 0.70 restore is ~4.5 s at this profile —
     * long enough that in-window writes reliably exhaust the driver's retry budget (3
     * attempts × the client's 2 s request timeout on a slot that answers nothing), so
     * "verbs fail and are counted" is observed, not a race.
     */
    private static final double SEAL_FRACTION = 0.55;

    /** The sealed window ends here (~4.5 s at this profile). */
    private static final double RESTORE_FRACTION = 0.70;

    /** §8 soft SLO (row 255) — cluster live again after restore, incl. catch-up. Reported, never gated. */
    private static final long RE_LIVE_BAR_MS = 10_000L;

    /**
     * The bar outcomes latched by the chaos thread (measured while the run is still flowing).
     * {@code resolvedAtSeal < 0} = the seal actions could not record the window start;
     * {@code resolvedDeltaDuringWindow < 0} = the restore action could not measure;
     * {@code reLiveMs < 0} = the re-live wait did not complete within budget.
     */
    private record SealBars(long resolvedAtSeal, long resolvedDeltaDuringWindow, long reLiveMs) { }

    /**
     * The shared seal latch: the first seal to fire records the window's conservative start
     * (everything resolved before it is pre-window or in-flight grace; everything resolved
     * between it and the restore is what the spurious-ACK bar bounds); the second seal keeps
     * the earlier observation.
     */
    private static void recordWindowStart(DurabilityLedger ledger, AtomicReference<SealBars> bars) {
        final SealBars cur = bars.get();
        final long resolvedAtSeal = cur == null ? ledger.resolvedWrites()
                : Math.min(cur.resolvedAtSeal(), ledger.resolvedWrites());
        bars.set(new SealBars(resolvedAtSeal, -1L, cur == null ? -1L : cur.reLiveMs()));
    }

    /**
     * S5 — see the class javadoc for the bars. Budget: the 30 s run (two seals and the
     * restore inside it) plus bring-up, the re-live wait and verification, inside the
     * suite's established wall-clock shape.
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1SealQuorumZeroSpuriousAcksVerbsFailAndDurabilityPassOnRestore() {
        final DriverOptions options = DriverOptions.defaults(); // S0 profile: 30 s, 300 ops/s, 6:2:1:1, K=4096, T=4
        // The in-flight grace (§8 row 256): at seal time at most one op is in flight per
        // writer thread and only writes count — hence at most threads() write ACKs may
        // legitimately land inside the sealed window.
        final long spuriousGrace = options.threads();
        final StressVerifier verifier = new StressVerifier();
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("S5: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            // The quorum-loss pair: the leader slot plus one follower slot; the remaining
            // follower is the survivor (the only live node during the window).
            // Read-ordering contract: observe the state, THEN the term paired with that sample.
            final RaftNode leader = cluster.leaders().get(0);
            leader.getNodeState().join();
            final int leaderSlot = cluster.indexOf(leader);
            final int victimSlot = (leaderSlot + 1) % 3;
            final int survivorSlot = (leaderSlot + 2) % 3;

            // All three actions run on the director's ticker thread — while the workload is
            // still flowing — and record-don't-throw (the test-thread funnel dumps + fails
            // on any hard bar miss, so a bar miss never degrades into a dumpless harness crash).
            // Both seals share one latch (see recordWindowStart): the first-firing seal
            // (schedule order = leader first) is the window's conservative start.
            final long anchorNs = System.nanoTime();
            final DurabilityLedger ledger = new DurabilityLedger();
            final AtomicReference<SealBars> bars = new AtomicReference<>();
            final ChaosDirector chaos = new ChaosDirector(options.duration());
            chaos.schedule("S5: seal leader slot " + leaderSlot + " (quorum lost: 1 of 3 live)",
                    SEAL_FRACTION, () -> {
                        cluster.interrupt(leaderSlot);
                        recordWindowStart(ledger, bars);
                    });
            chaos.schedule("S5: seal follower slot " + victimSlot
                            + " (survivor: slot " + survivorSlot + ")",
                    SEAL_FRACTION, () -> {
                        cluster.interrupt(victimSlot);
                        recordWindowStart(ledger, bars);
                    });
            chaos.schedule("S5: restore both sealed slots", RESTORE_FRACTION, () -> {
                final long restoreNs = System.nanoTime();
                // Window end (the spurious-ACK bar): the last in-window ledger observation,
                // taken before either slot is unsealed.
                final SealBars cur = bars.get();
                final long delta = cur != null && cur.resolvedAtSeal() >= 0L
                        ? ledger.resolvedWrites() - cur.resolvedAtSeal() : -1L;
                cluster.restore(leaderSlot);
                cluster.restore(victimSlot);
                // "Cluster re-live within budget" (§8 row 255, soft — reported, never gated):
                // no new leader was ever elected in the window (one survivor cannot elect),
                // so the old leader at the old term is still THE leader — re-live is the
                // re-joined slots converging at its commit position. Measurable only AFTER
                // both seals are lifted: a sealed slot's commit position is frozen.
                long reLiveMs = -1L;
                try {
                    cluster.awaitSingleLeader("S5: no single leader after the restore",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                    final RaftNode l = cluster.awaitLeader("S5: no stable leader after the restore",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                    final long target = l.getCommittedTermIndex().join().getIndex();
                    cluster.awaitCommittedAll(target,
                            "S5: the re-joined slots did not converge after the restore",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                    reLiveMs = (System.nanoTime() - restoreNs) / 1_000_000L;
                } catch (AssertionError ex) {
                    // Missed (reported below) — not rethrown: the funnel writes the dump and
                    // fails where a hard bar was missed; the re-live wait is soft (the hard
                    // convergence bar is the verifier's fold).
                }
                bars.set(new SealBars(cur == null ? -1L : cur.resolvedAtSeal(), delta, reLiveMs));
                if (cur == null) {
                    LOGGER.warn("S5: the restore action ran before the seal actions completed — the "
                            + "spurious-ACK window is unmeasured");
                }
            });

            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            chaos.start(anchorNs);
            WorkloadDriver.RunReport report;
            try (chaos) {
                report = driver.run();
                // The whole scenario IS the two seals + the restore: all three scripted
                // actions must have fired.
                chaos.awaitFinished("S5: the seal/restore script did not complete within the run window",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(3, chaos.firedLabels().size(),
                        "S5: exactly three chaos actions were scripted (seal leader, seal follower, restore) "
                                + "and must have fired, got " + chaos.firedLabels());

                // Funnel every S5 hard bar — the spurious-ACK delta (measured mid-run) and
                // the run's own bars — into one dump + fail: target/chaos-dump-S5.txt on any
                // bar failure.
                final List<String> failures = new ArrayList<>();
                final SealBars b = bars.get();
                if (b == null) {
                    failures.add("the seal actions left no bar record (see the chaos script log above)");
                } else {
                    if (b.resolvedDeltaDuringWindow() < 0L) {
                        failures.add("the sealed window's resolved-write delta is unmeasured (the restore "
                                + "action could not read the ledger)");
                    } else if (b.resolvedDeltaDuringWindow() > spuriousGrace) {
                        failures.add("spurious write ACKs: " + b.resolvedDeltaDuringWindow()
                                + " writes ACKed between the first seal and the restore — the §8 hard bar "
                                + "is 0 beyond the in-flight grace (" + spuriousGrace + "); the quorum was "
                                + "lost (1 of 3 live), so no node could have committed any of them");
                    }
                }
                if (report.resolvedTotal() == 0) {
                    failures.add("the run resolved no work (report=" + report + ")");
                }
                // Bar — zero impossible values on raw readbacks and plain GETs (the
                // "no client ever saw a value no quorum committed" face of quorum
                // discipline, over the window included).
                if (ledger.rawViolations() != 0L) {
                    failures.add("impossible values=" + ledger.rawViolations() + "; samples="
                            + ledger.violationSamples());
                }
                if (!failures.isEmpty()) {
                    verifier.fail("S5", options, report, ledger, failures);
                }

                // §5 bars 3–5 — at-most-one-leader-per-term, convergence (all three live
                // slots, both sealed-then-restored ones included), the 100% byte-exact
                // fold: the S1-style durability pass over the window boundary (throws
                // after writing target/chaos-dump-S5.txt on any failure). All three
                // scripted actions have fired by now, so no slot is sealed during the fold.
                verifier.verify(cluster, ledger, options, report, "S5");
            }

            // Soft SLOs and the "verbs fail and are counted" report — reported, never
            // gated (SCOPE.md #4).
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("S5: soft SLO {} — reported only, not gating", verdict);
            } else {
                LOGGER.info("S5: soft SLO {}", verdict);
            }
            final SealBars b = bars.get();
            if (b == null) {
                LOGGER.warn("S5: the seal actions left no bar record (see the chaos script log above)");
            } else {
                if (b.resolvedDeltaDuringWindow() >= 0L) {
                    LOGGER.info("S5: {} writes ACKed between the first seal and the restore — the §8 hard "
                            + "bar is <= {} (the in-flight grace); anything beyond is a spurious commit",
                            b.resolvedDeltaDuringWindow(), spuriousGrace);
                }
                if (b.reLiveMs() < 0) {
                    LOGGER.warn("S5: the cluster was not re-live (converged) within {} s of the restore "
                            + "(the hard convergence bar is the verifier's fold, reported green or failed "
                            + "above) — reported only, not gating", WAIT_SECONDS);
                } else if (b.reLiveMs() > RE_LIVE_BAR_MS) {
                    LOGGER.warn("S5: cluster re-live {} ms after the restore — the §8 soft budget is <= {} ms; "
                            + "reported only, not gating", b.reLiveMs(), RE_LIVE_BAR_MS);
                } else {
                    LOGGER.info("S5: cluster re-live {} ms after the restore (<= {} ms budget)",
                            b.reLiveMs(), RE_LIVE_BAR_MS);
                }
            }
            // "Verbs fail and are counted" — in-window writes exhaust the retry budget on
            // slots that answer nothing; the spec's own expected outcome, reported here
            // (unlike S3/S4, zero abandons is not a bar in S5).
            LOGGER.info("S5: in-window verb outcomes — abandoned writes={} (expected: the quorum was "
                    + "lost, so in-window writes cannot resolve); samples={}",
                    ledger.abandoned(), ledger.abandonedSamples());
        }
    }
}
