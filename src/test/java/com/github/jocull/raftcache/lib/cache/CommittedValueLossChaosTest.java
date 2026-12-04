package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.Verb;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The §5 "committed-value safety" bar — <em>an ACKed write never disappears or regresses</em> —
 * validated two ways: under a real leader loss the bar must hold, and against a deterministic
 * injected loss the bar must fire.
 *
 * <p>The bar is per-key committed-value safety, <b>not</b> per-read monotonicity: for a key with
 * an ACKed PUT and no resolved DELETE, a post-ACK readback that is absent, or carries a decodable
 * seq below the ACKed PUT's seq, means the committed value disappeared or rolled back to an
 * earlier one (for an ACKed DELETE, a readback that returns a present value means the deletion
 * regressed). It is a <em>separate</em> counter from the "impossible value"
 * ({@code rawViolations}) bar and is never folded into it.
 *
 * <p>The bar is only <em>sound</em> in the single-key/single-writer context, where ACK order is
 * commit order and an ACKed write is the key's last committed state (STRESS-CHAOS.md §4.5). In the
 * multi-writer workload the leader dispatches ACKs asynchronously and concurrent writers
 * legitimately overwrite each other, so the bar is deliberately not fired there — which is what
 * keeps the soak's committed-value-loss counter at zero by construction. Both tests here therefore
 * run with {@code keySpace=1, threads=1}, the only profile in which the driver fires the bar.
 *
 * <ul>
 *   <li><b>Test 1 (chaos-green):</b> the S0 workload shape on a single key, with the leader
 *       hard-stopped at 0.60 of the run. The §8 bar (a new leader within ≤ 5 s) is checked on the
 *       chaos thread <em>mid-run</em>; the run's bars (zero abandoned, zero impossible values, zero
 *       committed-value losses) and the verifier's convergence/direction bars must hold over the
 *       two survivors.</li>
 *   <li><b>Test 2 (mutation proof):</b> a deterministic committed-value loss is injected and the
 *       bar MUST fire — proving the counter is not a no-op. The exact injected mutation is
 *       documented on the test method.</li>
 * </ul>
 */
class CommittedValueLossChaosTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(CommittedValueLossChaosTest.class);

    private static final long WAIT_SECONDS = 30;

    /** The §8 bar: a new authoritative leader ≤ 5 s after the kill. */
    private static final long NEW_LEADER_BAR_MS = 5_000L;

    /** Mid-steady: past the ramp, deterministic phase position of the kill. */
    private static final double KILL_FRACTION = 0.60;

    /**
     * The bar outcomes latched by the chaos thread (measured while the run is still flowing).
     * {@code newLeaderSlot < 0} = no new higher-term leader within the action's budget.
     */
    private record KillBars(int newLeaderSlot, long newLeaderElapsedMs) { }

    /**
     * Test 1 — the committed-value-safety bar holds under a leader loss. The profile is the S0
     * workload shape (30 s, 300 ops/s, mix {@code 6:2:1:1}) but single-key/single-writer
     * ({@code keySpace=1, threads=1}) — the only context in which the §5 bar is sound, so the
     * driver's committed-value-loss counter is live for this run and a non-zero count is a real
     * failure. At 0.60 of the duration the leader is hard-stopped; the §8 "new leader ≤ 5 s" bar
     * is measured on the chaos thread mid-run, and the run's own bars plus the verifier's
     * convergence/direction bars are checked over the two survivors.
     *
     * <p>No canary key is seeded (unlike S1): a second key would break single-key purity, and the
     * run's own {@code resolvedTotal != 0} bar already covers "reads succeeded after the loss".
     */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1KillLeaderMidSteadyAndCommittedValuesStaySafe() {
        final DriverOptions options = new DriverOptions(
                Duration.ofSeconds(30), 300, 6, 2, 1, 1, 0L,
                1, 1, 3, 0, Duration.ofSeconds(2)); // keySpace=1, threads=1 → the bar is enabled
        final StressVerifier verifier = new StressVerifier();
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("CVL: no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);

            // The victim: the leader slot and the term that must be superseded.
            // Read-ordering contract: observe the state, THEN the term paired with that sample.
            final RaftNode preLeader = cluster.leaders().get(0);
            preLeader.getNodeState().join();
            final int preLeaderSlot = cluster.indexOf(preLeader);
            final int preLeaderTerm = preLeader.getCurrentTermIndex().join().getTerm();

            // The chaos action runs on the director's ticker thread — while the workload is still
            // flowing — and latches each bar's outcome (record, don't throw: the test-thread
            // funnel dumps + fails, so a bar miss never degrades into a dumpless harness crash).
            final AtomicReference<KillBars> bars = new AtomicReference<>();
            final ChaosDirector chaos = new ChaosDirector(options.duration());
            chaos.schedule("CVL: hard-stop leader slot " + preLeaderSlot + " mid-steady", KILL_FRACTION, () -> {
                final long killNs = System.nanoTime();
                cluster.hardStop(preLeaderSlot);
                // §8 bar — a new higher-term leader, measured from the kill's start.
                RaftNode newLeader = null;
                try {
                    newLeader = cluster.awaitNewLeader(preLeader, preLeaderTerm,
                            "CVL: no new higher-term leader elected after the kill",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                } catch (AssertionError ex) {
                    // No new leader within budget — the bar is missed (recorded below); not
                    // rethrown: the funnel writes the dump and fails with the outcome.
                }
                final long elapsedMs = (System.nanoTime() - killNs) / 1_000_000L;
                bars.set(new KillBars(newLeader == null ? -1 : cluster.indexOf(newLeader), elapsedMs));
            });

            final DurabilityLedger ledger = new DurabilityLedger();
            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger);
            final long anchorNs = System.nanoTime(); // the run's phase anchor, immediately before the barrier
            chaos.start(anchorNs);
            WorkloadDriver.RunReport report;
            try (chaos) {
                report = driver.run();
                // The whole scenario IS the kill: the script must have completed exactly once.
                chaos.awaitFinished("CVL: the mid-steady kill did not fire within the run window",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(1, chaos.firedLabels().size(),
                        "CVL: exactly one chaos action was scripted and must have fired, got " + chaos.firedLabels());

                // Funnel every CVL bar — the chaos-thread bars (measured mid-run) and the run's own —
                // into one dump + fail: target/chaos-dump-CVL.txt on any bar failure.
                final List<String> failures = new ArrayList<>();
                final KillBars b = bars.get();
                if (b == null) {
                    failures.add("the kill action did not complete (see the chaos script log above)");
                } else {
                    if (b.newLeaderSlot() < 0) {
                        failures.add("no new higher-term leader elected within " + WAIT_SECONDS + " s of the kill"
                                + " — the §8 bar is a new leader <= " + NEW_LEADER_BAR_MS + " ms");
                    } else if (b.newLeaderElapsedMs() > NEW_LEADER_BAR_MS) {
                        failures.add("new leader (node slot " + b.newLeaderSlot() + ") elected "
                                + b.newLeaderElapsedMs() + " ms after the kill — the §8 bar is <= "
                                + NEW_LEADER_BAR_MS + " ms");
                    }
                }
                if (report.resolvedTotal() == 0) {
                    failures.add("the run resolved no work (report=" + report + ")");
                }
                // Zero abandoned writes — the fold is sound only when nothing is given up.
                if (ledger.abandoned() != 0L) {
                    failures.add("abandoned writes=" + ledger.abandoned() + "; samples="
                            + ledger.abandonedSamples());
                }
                // Zero impossible values on raw readbacks and plain GETs.
                if (ledger.rawViolations() != 0L) {
                    failures.add("impossible values=" + ledger.rawViolations() + "; samples="
                            + ledger.violationSamples());
                }
                // Zero committed-value losses — the §5 bar: an ACKed write must not disappear or
                // regress, even across the leader loss.
                if (ledger.committedValueLoss() != 0L) {
                    failures.add("committed-value losses=" + ledger.committedValueLoss() + "; samples="
                            + ledger.committedValueLossSamples());
                }
                if (!failures.isEmpty()) {
                    verifier.fail("CVL", options, report, ledger, failures);
                }

                // Bars 1–3 — at-most-one-leader-per-term (live slots), convergence, the sound
                // per-key invariant across both survivors (throws after writing
                // target/chaos-dump-CVL.txt on any failure).
                verifier.verify(cluster, ledger, options, report, "CVL");
            }

            // Soft SLO — reported, never gated (SCOPE.md #4).
            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("CVL: soft SLO {} — reported only, not gating", verdict);
            } else {
                LOGGER.info("CVL: soft SLO {}", verdict);
            }
        }
    }

    /**
     * Test 2 — mutation proof: the committed-value-safety bar MUST fire when a committed-value
     * loss is injected, proving the counter is not a silent no-op.
     *
     * <h2>The exact injected mutation</h2>
     * On the <b>first resolved PUT</b> (a one-shot latch), the test deletes that key from the
     * <b>serving leader's local {@code PartitionMap}</b> —
     * {@code cluster.map(leaderSlot).deleteData(op.key())} — while the PUT's entry <em>remains
     * committed in the Raft log</em> on every node. This is precisely the failure the §5 bar
     * guards against: the committed value (durable in Raft) has disappeared from the serving
     * node's local view. It is deterministic and encoding-free (a pure absence, no value bytes to
     * forge), so the bar's PUT leg fires with {@code observedSeq == null}.
     *
     * <h2>Why it fires deterministically</h2>
     * <ul>
     *   <li><b>bar enabled:</b> {@code keySpace=1, threads=1} — the only profile in which the
     *       driver's {@code checkCommittedValue} runs (ACK order is commit order there);</li>
     *   <li><b>all-PUT mix</b> ({@code mixPut=1, rest 0}): every op is a PUT, so the first
     *       resolved op is the PUT the injection targets (no GET-first ordering hazard), and the
     *       PUT leg is the only leg that can fire;</li>
     *   <li><b>no chaos:</b> the leader is stable, so by the time the first PUT is ACKed the
     *       client's {@code currentLeader} is set and the post-ACK readback
     *       ({@code checkCommittedValue}) routes to that same leader slot — the one whose map was
     *       just deleted — and observes the committed value as absent;</li>
     *   <li><b>the seam:</b> the driver's {@code writePut} fires {@code onResolved} (the
     *       injection point) <em>before</em> the {@code checkCommittedValue} readback, so the
     *       corruption lands between the ACK and the readback, and the readback sees it.</li>
     * </ul>
     * Subsequent PUTs re-establish the key at higher seqs (re-applying it to the leader's map),
     * so exactly one loss event is expected; the assertion is {@code > 0} ("the bar fired").
     *
     * <h2>The swallowed-hook trap</h2>
     * {@code WorkloadDriver.fireResolved} catches and logs a hook fault rather than propagating
     * it. If the {@code deleteData} injection itself threw, the loss would never be produced and
     * the "proof" would pass for the wrong reason (the counter stays 0 <em>because the mutation
     * never landed</em>). The injection therefore records both the applied flag and any fault,
     * and the test asserts the fault is null AND the flag is set, on top of the counter being
     * non-zero.
     *
     * <p>This is an <b>intended-red</b> injection: it is NOT verified through {@code verifier
     * .verify} (the corruption would legitimately trip the convergence/direction bars). The test's
     * job is narrowly to prove the committed-value-loss counter fires.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void it2InjectingACommittedValueLossFiresTheBar() {
        final DriverOptions options = new DriverOptions(
                Duration.ofSeconds(5), 100, 1, 0, 0, 0, 0L,
                1, 1, 3, 0, Duration.ofSeconds(2)); // all-PUT, keySpace=1, threads=1 → bar enabled
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("CVL-mut: no leader elected before the mutation run", WAIT_SECONDS, TimeUnit.SECONDS);

            // The serving leader is stable (no chaos): capture its slot and corrupt ITS map, the
            // exact view the post-ACK readback routes to (currentLeader).
            final RaftNode leader = cluster.leaders().get(0);
            leader.getNodeState().join();
            final int leaderSlot = cluster.indexOf(leader);

            final DurabilityLedger ledger = new DurabilityLedger();
            final AtomicBoolean corruptionApplied = new AtomicBoolean(false);
            final AtomicReference<Throwable> corruptionFault = new AtomicReference<>();
            final AtomicBoolean firstPut = new AtomicBoolean(false);

            // The driver's listener: forwards every hook to the ledger (so the journal and the
            // audit counters stay consistent, exactly as if the ledger were the listener) and, on
            // the first resolved PUT, injects the committed-value loss into the leader's map.
            final WorkloadDriver.Listener decorator = new WorkloadDriver.Listener() {
                @Override
                public void onResolved(WorkloadDriver.ResolvedOp op) {
                    ledger.onResolved(op);
                    if (op.verb() == Verb.PUT && firstPut.compareAndSet(false, true)) {
                        try {
                            // Deterministic committed-value loss: the ACKed PUT is committed in
                            // the Raft log, but the serving node's local view of it is deleted —
                            // the "committed value disappeared from the serving view" failure the
                            // §5 bar guards against. Pure absence: no value bytes to forge.
                            cluster.map(leaderSlot).deleteData(op.key());
                            corruptionApplied.set(true);
                        } catch (RuntimeException ex) {
                            corruptionFault.set(ex);
                        }
                    }
                }

                @Override
                public void onRetry(Verb verb, String key, int attempt, Throwable cause) {
                    ledger.onRetry(verb, key, attempt, cause);
                }

                @Override
                public void onAbandoned(Verb verb, String key, Throwable lastCause) {
                    ledger.onAbandoned(verb, key, lastCause);
                }

                @Override
                public void onRawViolation(String key, byte[] observed) {
                    ledger.onRawViolation(key, observed);
                }

                @Override
                public void onCommittedValueLoss(String key, Long observedSeq, long expectedSeq) {
                    ledger.onCommittedValueLoss(key, observedSeq, expectedSeq);
                }
            };

            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, decorator);
            final WorkloadDriver.RunReport report = driver.run();

            // The injected loss must have actually landed (defeats the swallowed-hook trap).
            assertNull(corruptionFault.get(),
                    "the committed-value-loss injection itself failed: " + corruptionFault.get());
            assertTrue(corruptionApplied.get(),
                    "the committed-value-loss injection never ran (false-negative guard)");
            assertTrue(report.resolvedPut() >= 1,
                    "no PUT resolved — the mutation never had a target (report=" + report + ")");

            // The §5 bar must have fired — on the report and in the ledger's fan-out.
            assertTrue(report.committedValueLoss() > 0,
                    "the §5 committed-value-safety bar did NOT fire on the injected loss "
                            + "(report.committedValueLoss=0) — the bar is broken; samples="
                            + ledger.committedValueLossSamples());
            assertTrue(ledger.committedValueLoss() > 0,
                    "the §5 committed-value-safety loss did NOT reach the ledger "
                            + "(ledger.committedValueLoss=0) — the fan-out is broken; samples="
                            + ledger.committedValueLossSamples());
            LOGGER.info("CVL-mut: bar fired as required — committedValueLoss(report)={} "
                            + "committedValueLoss(ledger)={}; samples={}",
                    report.committedValueLoss(), ledger.committedValueLoss(),
                    ledger.committedValueLossSamples());
        }
    }
}
