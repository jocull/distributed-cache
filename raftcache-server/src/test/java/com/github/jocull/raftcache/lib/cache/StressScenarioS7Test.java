package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Scenario S7 of {@code STRESS-CHAOS.md} §6 — "slow the leader (socket latency knob,
 * ~200–400 ms/hop floor) for a window, then reset: cluster stays live and safe while the
 * leader is slow; convergence after reset" — the {@code RaftNodeFlakySlowNodeTest} slow-leader
 * claim re-pinned over real sockets, via the main-scope
 * {@code SocketChannelMiddleware#setNodeLatency} knob:
 *
 * <ul>
 *   <li>at <b>0.60</b> of the phase clock the {@link ChaosDirector} slows the run's leader slot
 *       on both sides of every hop it touches — above the 150–300 ms election timeout, so the
 *       healthy majority may elect among themselves or tolerate the slow cadence, exactly the
 *       two legal outcomes the object-level pin accepts;</li>
 *   <li>at <b>0.85</b> it clears the floor (~7.5 s hold window on the S0 profile);</li>
 *   <li><b>live during the window</b> — the hard bar is that resolved writes keep landing
 *       between slow and reset (whichever node leads, the cluster commits), with zero
 *       abandoned writes and zero impossible values;</li>
 *   <li><b>safe + convergent after reset</b> — the §5 fold over all live slots
 *       (at-most-one-leader-per-term, convergence, sound per-key invariant); cluster
 *       live again after reset is reported, never gated.</li>
 * </ul>
 *
 * <p>Variants: the headline run is the S0 profile (30 s, 300 ops/s, {@code 6:2:1:1},
 * K=4096, T=4) at 200 ms on 3 nodes. The sweep runs 300/400 ms on a reduced profile
 * (20 s, K=1024 — the fold stays exhaustive, the preflight probe stays cheap), and the
 * 5-node run checks the quorum-3 regime at 300 ms.
 *
 * <p>Both actions run on the director's ticker thread while the workload is still flowing
 * and record-don't-throw, funnelled through
 * {@link StressVerifier#fail(String, DriverOptions, WorkloadDriver.RunReport,
 * DurabilityLedger, List)} — the dump is {@code target/chaos-dump-<label>.txt}.
 */
class StressScenarioS7Test {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressScenarioS7Test.class);

    private static final long WAIT_SECONDS = 30;

    /** Mid-steady, past the ramp. */
    private static final double SLOW_FRACTION = 0.60;

    /** 25% later: the hold window is ~7.5 s on the S0 profile, ~5 s on the reduced one —
     *  long enough for slowed-leader client writes to resolve inside it. */
    private static final double RESET_FRACTION = 0.85;

    /** §8 soft SLO — cluster live again after reset. Reported, never gated. */
    private static final long RE_LIVE_BAR_MS = 10_000L;

    /** {@code resolvedDeltaDuringWindow < 0} or {@code reLiveMs < 0} = the reset action could not measure. */
    private record SlowBars(long resolvedAtSlow, long resolvedDeltaDuringWindow, long reLiveMs) { }

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it1SlowLeaderForHoldWindowClusterStaysLiveAndConvergesAfterReset() {
        runSlowLeader("S7", DriverOptions.defaults(), 3, 200L);
    }

    /** Top of the §6 range: the floor approaches the 2 s request budget. */
    @ParameterizedTest(name = "S7 sweep latency={0} ms")
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    @ValueSource(longs = {300L, 400L})
    void it2SlowLeaderLatencySweep(long latencyMillis) {
        runSlowLeader("S7-sweep", DriverOptions.fromFlags("--duration", "20s", "--keyspace", "1024"),
                3, latencyMillis);
    }

    /** Quorum 3 of 5: the healthy majority has room to elect while the leader is slow. */
    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void it3SlowLeaderFiveNodeClusterStaysLiveAndConvergesAfterReset() {
        runSlowLeader("S7-5node", DriverOptions.fromFlags("--duration", "20s", "--keyspace", "1024"),
                5, 300L);
    }

    private static void runSlowLeader(String label, DriverOptions options, int nodeCount, long latencyMillis) {
        final StressVerifier verifier = new StressVerifier();
        try (StressCluster cluster = new StressCluster(nodeCount)) {
            cluster.awaitLeader(label + ": no leader elected before the workload", WAIT_SECONDS, TimeUnit.SECONDS);
            final RaftNode preLeader = cluster.leaders().get(0);
            preLeader.getNodeState().join();
            final int leaderSlot = cluster.indexOf(preLeader);

            final AtomicReference<DurabilityLedger> ledger = new AtomicReference<>(new DurabilityLedger());
            final AtomicReference<SlowBars> bars = new AtomicReference<>();
            final ChaosDirector chaos = new ChaosDirector(options.duration());
            chaos.schedule(label + ": slow leader slot " + leaderSlot, SLOW_FRACTION, () -> {
                cluster.setNodeLatency(leaderSlot, latencyMillis);
                bars.set(new SlowBars(ledger.get().resolvedWrites(), -1L, -1L));
            });
            chaos.schedule(label + ": reset latency on slot " + leaderSlot, RESET_FRACTION, () -> {
                final long resetNs = System.nanoTime();
                cluster.clearNodeLatency(leaderSlot);
                final SlowBars cur = bars.get();
                final long delta = cur != null && cur.resolvedAtSlow() >= 0L
                        ? ledger.get().resolvedWrites() - cur.resolvedAtSlow() : -1L;
                long reLiveMs = -1L;
                try {
                    cluster.awaitSingleLeader(label + ": no single leader after reset",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                    final RaftNode l = cluster.leaders().get(0);
                    final long target = l.getCommittedTermIndex().join().getIndex();
                    cluster.awaitCommittedAll(target, label + ": nodes did not catch up after reset",
                            WAIT_SECONDS, TimeUnit.SECONDS);
                    reLiveMs = (System.nanoTime() - resetNs) / 1_000_000L;
                } catch (AssertionError ex) {
                    // Missed (recorded below) — the hard bars are the run bars and the §5 fold.
                }
                bars.set(new SlowBars(cur != null ? cur.resolvedAtSlow() : -1L, delta, reLiveMs));
            });

            final WorkloadDriver driver = new WorkloadDriver(cluster.bootstrap(), options, ledger.get());
            // Anchor the phase clock on the first resolved write, not on run(): run() first
            // spends its preflight keyspace probe (4096 GETs on the S0 profile), which precedes
            // the phase clock — anchoring on run() would fire both actions during preflight,
            // before a single write exists. The first resolved write lands ~immediately after
            // preflight, so this anchor is the phase start to within one op.
            final Thread chaosStarter = new Thread(() -> {
                while (ledger.get().resolvedWrites() == 0 && !Thread.currentThread().isInterrupted()) {
                    try {
                        Thread.sleep(50L);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                chaos.start(System.nanoTime());
            }, "s7-chaos-anchor");
            chaosStarter.setDaemon(true);
            chaosStarter.start();
            WorkloadDriver.RunReport report;
            try (chaos) {
                report = driver.run();
                chaos.awaitFinished(label + ": the slow/reset script did not complete within the run window",
                        WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals(2, chaos.firedLabels().size(),
                        label + ": exactly two chaos actions were scripted (slow, reset) and must have fired, got "
                                + chaos.firedLabels());

                final List<String> failures = new ArrayList<>();
                final SlowBars b = bars.get();
                if (b == null) {
                    failures.add("the slow action did not complete (see the chaos script log above)");
                } else if (b.resolvedDeltaDuringWindow() <= 0) {
                    failures.add("no writes resolved during the slow window (delta=" + b.resolvedDeltaDuringWindow()
                            + ") — the cluster did not stay live while the leader was slow");
                }
                if (report.resolvedTotal() == 0) {
                    failures.add("the run resolved no work (report=" + report + ")");
                }
                if (ledger.get().abandoned() != 0L) {
                    failures.add("abandoned writes=" + ledger.get().abandoned() + "; samples="
                            + ledger.get().abandonedSamples());
                }
                if (ledger.get().rawViolations() != 0L) {
                    failures.add("impossible values=" + ledger.get().rawViolations() + "; samples="
                            + ledger.get().violationSamples());
                }
                if (!failures.isEmpty()) {
                    verifier.fail(label, options, report, ledger.get(), failures);
                }
                verifier.verify(cluster, ledger.get(), options, report, label);
            }

            final String verdict = report.p99AckSloVerdict();
            if (report.p99AckMs() > 250.0) {
                LOGGER.warn("{}: soft SLO {} — reported only, not gating", label, verdict);
            } else {
                LOGGER.info("{}: soft SLO {}", label, verdict);
            }
            final SlowBars b = bars.get();
            if (b != null) {
                LOGGER.info("{}: {} writes resolved during the {} ms slow window on leader slot {}",
                        label, b.resolvedDeltaDuringWindow(), latencyMillis, leaderSlot);
                if (b.reLiveMs() < 0) {
                    LOGGER.warn("{}: cluster was not live again within {} s of the reset (the hard bar is "
                            + "the verifier's fold, reported green or failed above) — reported only, not gating",
                            label, WAIT_SECONDS);
                } else if (b.reLiveMs() > RE_LIVE_BAR_MS) {
                    LOGGER.warn("{}: cluster live again (incl. catch-up) {} ms after the reset — the §8 "
                            + "soft budget is <= {} ms; reported only, not gating", label, b.reLiveMs(), RE_LIVE_BAR_MS);
                } else {
                    LOGGER.info("{}: cluster live again (incl. catch-up) {} ms after the reset (<= {} ms budget)",
                            label, b.reLiveMs(), RE_LIVE_BAR_MS);
                }
            }
        }
    }
}
