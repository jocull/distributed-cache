package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.cache.CacheMutation;
import com.github.jocull.raftcache.core.TestMutation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Randomized whole-cluster testing. The seed sweep size comes from the {@code sim.seeds} system
 * property (CI default 200; use SimRunner for sweeps of 100,000+).
 */
class SimulationTest {
    private static final int[] SIZES = {3, 5, 7};
    private static final int THREADS = Math.max(2, Runtime.getRuntime().availableProcessors());

    private static SimConfig config(long seed, EnumSet<TestMutation> mutations) {
        return SimRunner.configFor(seed, SIZES, mutations, 10_000, 10_000, false);
    }

    private static List<SimResult> runAll(List<SimConfig> configs) throws Exception {
        final ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        try {
            final List<Future<SimResult>> futures = new ArrayList<>();
            for (SimConfig c : configs) {
                futures.add(pool.submit(() -> Simulation.run(c)));
            }
            final List<SimResult> results = new ArrayList<>();
            for (Future<SimResult> f : futures) {
                results.add(f.get());
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void sameSeedReplaysIdentically() {
        for (long seed : new long[]{1, 2, 3}) {
            final SimResult a = Simulation.run(config(seed, EnumSet.noneOf(TestMutation.class)));
            final SimResult b = Simulation.run(config(seed, EnumSet.noneOf(TestMutation.class)));
            assertEquals(a.fingerprint(), b.fingerprint(), "seed " + seed + " diverged");
            assertEquals(a.summary(), b.summary());
            assertTrue(a.faultsInjected() > 0 && a.leadersElected() > 1 && a.opsOk() > 100,
                    "seed " + seed + " should exercise faults, elections and clients: " + a.summary());
        }
    }

    /** A sweep only means something if it exercised the cache's edge cases. */
    @Test
    void sweepsExerciseEveryCachePath() throws Exception {
        final List<SimResult> results = runAll(LongStream.rangeClosed(1, 60)
                .mapToObj(s -> config(s, EnumSet.noneOf(TestMutation.class))).collect(Collectors.toList()));
        final var totals = results.stream().map(SimResult::cache).reduce((a, b) -> new SimResult.CacheStats(
                a.evicted() + b.evicted(), a.expired() + b.expired(), a.retriesDeduplicated() + b.retriesDeduplicated(),
                a.sessionsExpired() + b.sessionsExpired(), a.snapshotsRestored() + b.snapshotsRestored(),
                a.overloadRejections() + b.overloadRejections(), a.staleLeaderReads() + b.staleLeaderReads(),
                a.clockJumps() + b.clockJumps(), a.limitChanges() + b.limitChanges(),
                a.chunkedSnapshots() + b.chunkedSnapshots())).orElseThrow();
        assertTrue(totals.evicted() > 100 && totals.expired() > 100 && totals.retriesDeduplicated() > 10
                && totals.sessionsExpired() > 10 && totals.snapshotsRestored() > 10 && totals.overloadRejections() > 100
                && totals.staleLeaderReads() > 10 && totals.clockJumps() > 10 && totals.limitChanges() > 10
                && totals.chunkedSnapshots() > 10,
                totals.toString());
    }

    @Test
    void seedSweepPassesEveryCheck() throws Exception {
        final long seeds = Long.getLong("sim.seeds", 200);
        final List<SimConfig> configs = LongStream.rangeClosed(1, seeds)
                .mapToObj(s -> config(s, EnumSet.noneOf(TestMutation.class)))
                .collect(Collectors.toList());
        final List<SimResult> failed = runAll(configs).stream().filter(r -> !r.passed()).collect(Collectors.toList());
        if (!failed.isEmpty()) {
            fail(failed.size() + " of " + seeds + " seeds failed; first:\n" + failed.get(0).report());
        }
    }

    /**
     * The simulator must catch deliberately re-introduced bugs within a bounded number of
     * random seeds. COMMIT_PRIOR_TERM_ENTRIES needs the precise Figure 8 interleaving, which
     * ScenarioTest scripts; together the two cover every TestMutation.
     */
    @ParameterizedTest
    @EnumSource(value = TestMutation.class, names = {"COMMIT_PRIOR_TERM_ENTRIES"},
            mode = EnumSource.Mode.EXCLUDE)
    void randomSeedsCatchInjectedBug(TestMutation mutation) throws Exception {
        final int maxSeeds = 300;
        final int batch = THREADS * 4;
        for (long start = 1; start <= maxSeeds; start += batch) {
            final List<SimConfig> configs = LongStream.range(start, Math.min(start + batch, maxSeeds + 1))
                    .mapToObj(s -> config(s, EnumSet.of(mutation)))
                    .collect(Collectors.toList());
            final Optional<SimResult> caught = runAll(configs).stream().filter(r -> !r.passed()).findFirst();
            if (caught.isPresent()) {
                return;
            }
        }
        fail(mutation + " went undetected across " + maxSeeds + " seeds");
    }

    /** The same for bugs reintroduced into the cache state machine. */
    @ParameterizedTest
    @EnumSource(CacheMutation.class)
    void randomSeedsCatchInjectedCacheBug(CacheMutation mutation) throws Exception {
        final int maxSeeds = 300;
        final int batch = THREADS * 4;
        for (long start = 1; start <= maxSeeds; start += batch) {
            final List<SimConfig> configs = LongStream.range(start, Math.min(start + batch, maxSeeds + 1))
                    .mapToObj(s -> config(s, EnumSet.noneOf(TestMutation.class)).withCacheMutations(EnumSet.of(mutation)))
                    .collect(Collectors.toList());
            final Optional<SimResult> caught = runAll(configs).stream().filter(r -> !r.passed()).findFirst();
            if (caught.isPresent()) {
                return;
            }
        }
        fail(mutation + " went undetected across " + maxSeeds + " seeds");
    }
}
