package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.DurabilityLedger;
import com.github.jocull.raftcache.lib.cache.StressCluster;
import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A4 of {@code design/AUTO-RECONNECT-SPEC.md} — the steady-state + "no new threads" gate on
 * a production-shaped cluster (real {@code SocketChannelMiddleware} sockets, per-node
 * single-thread executors):
 *
 * <ul>
 *   <li>throughput guard (the spec §6 A4 literal gate, the F2-spec A3 analogue): on a
 *       healthy cluster the flag-ON policy adds no measurable cost — the not-live predicate
 *       runs on the EXISTING heartbeat tick, and a healthy peer never trips it, so a
 *       healthy flag-ON cluster evicts nothing, dials nobody, and opens no connection;
 *       A/B the same workload, flag OFF (the default) then flag ON, and pin ON within 90%
 *       of OFF;</li>
 *   <li>no new threads (spec §2/§6 A4): the reconnection path owns no executor, timer, or
 *       scheduler — a healthy flag-ON cluster spawns no reconnection-machinery thread
 *       across real heartbeat ticks, and a full partition→heal→re-dial episode spawns at
 *       most the replaced pair's per-connection {@code socket-mw-*} reader/writer daemons
 *       (inherent to ANY new connection — the same cost the original dial paid — spec
 *       A4's "no new I/O beyond the existing frames"), never a reconnection-specific
 *       thread.</li>
 * </ul>
 *
 * <p>Re-measure if {@code NOT_LIVE_PERIOD} or the backoff constants are ever retuned
 * (spec §6 A4): the episode's not-live horizon and dial cadence are what its windows wait
 * out.
 */
class AutoReconnectSteadyStateGuardTest {
    private static final Logger LOGGER = LoggerFactory.getLogger(AutoReconnectSteadyStateGuardTest.class);

    private static final long WAIT_SECONDS = 30;

    /**
     * The thread families a reconnection-threading regression could introduce: a node
     * executor (raft-*), a dial executor (pool-*), a {@code java.util.Timer} (Timer-*), a
     * hand-named reconnect thread (reconnect*), or a socket-middleware connection daemon
     * (socket-mw-*). JVM housekeeping (GC, JIT, Finalizer, Cleaners…) is outside all of
     * those names and is not the policy's doing — the pin is about the reconnection
     * machinery, not the JDK runtime.
     */
    private static boolean isReconnectionFamily(String name) {
        return name.contains("raft") || name.startsWith("socket-mw-") || name.contains("pool-")
                || name.startsWith("Timer-") || name.toLowerCase().contains("reconnect");
    }

    /** The live reconnection-machinery thread names (names carry a unique counter — stable, comparable set). */
    private static Set<String> reconnectionFamilyThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .map(Thread::getName)
                .filter(AutoReconnectSteadyStateGuardTest::isReconnectionFamily)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting", ex);
        }
    }

    private static void enableFlagOnEveryNode(StressCluster cluster) {
        for (int i = 0; i < cluster.nodeCount(); i++) {
            cluster.node(i).setAutoReconnect(true);
        }
    }

    private static void disableFlagOnEveryNode(StressCluster cluster) {
        for (int i = 0; i < cluster.nodeCount(); i++) {
            cluster.node(i).setAutoReconnect(false);
        }
    }

    // ---- spec A4: "no new threads" on a healthy cluster ----

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void flagOn_aHealthyCluster_spawnsNoReconnectionThreads_acrossRealHeartbeatTicks() {
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("A4: no leader elected before the steady-state pin", WAIT_SECONDS, TimeUnit.SECONDS);
            enableFlagOnEveryNode(cluster);

            // Let the flag-ON ticks run over the real 50 ms heartbeat cadence (leader send
            // pass) and 150–300 ms election-timeout cadence (followers), then sample: every
            // tick is a full not-live scan + policy pass over a healthy peer set — all
            // links live, so no eviction, no dial, no log line, and (the pin) no thread.
            sleep(3_000L);
            final Set<String> before = reconnectionFamilyThreads();
            sleep(3_000L); // ~60 more real heartbeat ticks on the leader, ~10 on each follower
            final Set<String> after = reconnectionFamilyThreads();
            final Set<String> added = new TreeSet<>(after);
            added.removeAll(before);
            assertTrue(added.isEmpty(),
                    "flag ON, healthy cluster: the reconnection tick spawns no new threads (spec A4) — new: " + added);
        }
    }

    // ---- spec A4: "no new threads" across a real re-dial episode ----

    @Test
    @Timeout(value = 120, unit = TimeUnit.SECONDS)
    void flagOn_aPartitionHealEpisode_spawnsOnlyTheRedialedPairsConnectionDaemons() {
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("A4: no leader elected before the episode pin", WAIT_SECONDS, TimeUnit.SECONDS);
            enableFlagOnEveryNode(cluster);
            sleep(500L); // let bootstrap threads settle into the baseline

            final Set<String> baseline = reconnectionFamilyThreads();

            // Open a split (node 3 sealed two-way): after NOT_LIVE_PERIOD (5 s) the
            // survivors' links to it are not-live — evicted on their ticks and re-dialed;
            // node 3's own dials drop at the door. Every dial in this window is the
            // bounded 100 ms connect + (for a peer that accepts) the 3 s handshake budget,
            // on the node executor — the flag-OFF default would simply never dial.
            cluster.interrupt(2);
            sleep(7_000L); // the not-live horizon + a few backoff steps of failed dials
            cluster.restore(2);

            // The healed split CONVERGES — a write commits and applies on EVERY node,
            // including the one the re-dial re-linked. With the flag OFF the evicted
            // limbo links are simply gone (the documented "dead channel stays dead"
            // default), so this convergence is the re-dial machinery working end to end.
            cluster.awaitSingleLeader("A4: a single leader after the heal", WAIT_SECONDS, TimeUnit.SECONDS);
            final RaftNode leader = cluster.leaders().get(0);
            final int leaderIdx = cluster.indexOf(leader);
            cluster.cache(leaderIdx).put("a4-episode", Map.of("v", new byte[]{1})).join();
            final long index = cluster.cache(leaderIdx).getLastAppliedIndex();
            cluster.awaitAppliedAll(index,
                    "A4: the healed split converged — the write applied on every node", WAIT_SECONDS, TimeUnit.SECONDS);
            sleep(500L); // let the re-dialed pair's daemons finish starting

            final Set<String> added = new TreeSet<>(reconnectionFamilyThreads());
            added.removeAll(baseline);
            assertFalse(added.isEmpty(),
                    "the converged re-link must be a NEW connection (the evicted limbo links are gone) — "
                            + "so its socket-mw daemons must be among the new threads");
            // The pin: the new threads are the re-dialed pair's per-connection daemons —
            // inherent to ANY new connection (the same two daemons the ORIGINAL dial of
            // that pair spawned at bootstrap). A reconnection-specific executor, timer, or
            // scheduler thread fails the spec §2/§6 "no new threads" hard scope.
            final Set<String> offending = new TreeSet<>();
            for (final String name : added) {
                if (!name.startsWith("socket-mw-")) {
                    offending.add(name);
                }
            }
            assertTrue(offending.isEmpty(),
                    "a re-dial episode may add only the replaced pair's socket-mw connection daemons — reconnection threads: " + offending);
            LOGGER.info("A4 episode pin: {} new thread(s), all per-connection daemons: {}", added.size(), added);
        }
    }

    // ---- spec A4: the throughput guard on a healthy run (the F2-spec A3 analogue) ----

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    void flagOn_aHealthyCluster_costsNoMeasurableThroughput() {
        // The P3 shape (ConcurrentReadFrontierTest), known to run at this cluster size:
        // the guard compares the SAME workload with the policy OFF vs ON on the SAME
        // cluster, so cluster state, election, and key space are controlled.
        final DriverOptions options = new DriverOptions(
                Duration.ofSeconds(15), // run
                200,                    // ops/s aggregate
                6, 2, 1, 1,             // mix put:get:delete:expire
                42L,                    // deterministic seed
                16,                     // key space
                4,                      // writer threads
                3,                      // write attempts
                0,                      // no burst
                Duration.ofSeconds(2)); // request timeout
        try (StressCluster cluster = new StressCluster()) {
            cluster.awaitLeader("A4: no leader elected before the throughput guard", WAIT_SECONDS, TimeUnit.SECONDS);

            // Baseline: the policy explicitly OFF (the documented "a dead channel stays dead").
            // The default is now ON (A5), so the OFF arm must be set explicitly to stay a true A/B.
            disableFlagOnEveryNode(cluster);
            final WorkloadDriver.RunReport off =
                    new WorkloadDriver(cluster.bootstrap(), options, new DurabilityLedger()).run();
            assertTrue(off.resolvedTotal() > 0, "A4: the OFF run resolved work (report=" + off + ")");

            // Treatment: the same cluster, the same workload, flag ON on every node. All
            // links are healthy, so the not-live predicate is false on every tick: zero
            // evictions, zero dials, zero new connections — the flag's only steady-state
            // cost is the O(peers) scan on the existing tick.
            enableFlagOnEveryNode(cluster);
            final WorkloadDriver.RunReport on =
                    new WorkloadDriver(cluster.bootstrap(), options, new DurabilityLedger()).run();
            assertTrue(on.resolvedTotal() > 0, "A4: the ON run resolved work (report=" + on + ")");

            LOGGER.info("A4 throughput guard: OFF={} | ON={}", off, on);
            assertTrue(on.resolvedTotal() >= off.resolvedTotal() * 0.90,
                    "flag ON must cost no measurable throughput on a healthy cluster (spec A4: zero "
                            + "steady-state cost) — ON=" + on.resolvedTotal() + " < 90% of OFF=" + off.resolvedTotal());
            // The 2 ms floor guards the degenerate case where the OFF p99 rounds to 0
            // (every ack sub-millisecond) — with real sockets the p99 is far above it, so
            // the bar is the 2× comparison, not the floor.
            assertTrue(on.p99AckMs() <= Math.max(2.0, off.p99AckMs() * 2.0),
                    "flag ON must not double a healthy cluster's p99 write-ack — ON=" + on.p99AckMs()
                            + " ms vs OFF=" + off.p99AckMs() + " ms");
        }
    }
}
