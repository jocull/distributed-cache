package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.cache.CacheMutation;
import com.github.jocull.raftcache.core.TestMutation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Runs many seeds in parallel and reports failures with replay details.
 *
 * <pre>
 * java -cp ... com.github.jocull.raftcache.sim.SimRunner --seeds 100000 --start 1 --nodes 3,5,7 --threads 16
 *   [--mutation COUNT_REJECTED_VOTES|SKIP_SESSION_DEDUP|...] [--fault-ms 10000] [--heal-ms 10000] [--replay SEED --trace]
 *   [--heavy]   10,000 keys and values up to 1 MB (SimConfig.heavy); use few threads and longer phases
 * </pre>
 * Seed s runs with nodes[s % nodes.length], so a sweep covers every cluster size evenly.
 * Exits non-zero if any seed fails.
 */
public final class SimRunner {
    private SimRunner() {
    }

    public static void main(String[] args) throws Exception {
        long seeds = 1000;
        long start = 1;
        int[] sizes = {3, 5, 7};
        int threads = Runtime.getRuntime().availableProcessors();
        EnumSet<TestMutation> mutations = EnumSet.noneOf(TestMutation.class);
        EnumSet<CacheMutation> cacheMutations = EnumSet.noneOf(CacheMutation.class);
        long faultMs = 10_000;
        long healMs = 10_000;
        Long replay = null;
        boolean fullTrace = false;
        boolean heavy = false;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--seeds" -> seeds = Long.parseLong(args[++i]);
                case "--start" -> start = Long.parseLong(args[++i]);
                case "--nodes" -> sizes = Arrays.stream(args[++i].split(",")).mapToInt(Integer::parseInt).toArray();
                case "--threads" -> threads = Integer.parseInt(args[++i]);
                case "--mutation" -> {
                    final String name = args[++i];
                    if (Arrays.stream(CacheMutation.values()).anyMatch(m -> m.name().equals(name))) {
                        cacheMutations.add(CacheMutation.valueOf(name));
                    } else {
                        mutations.add(TestMutation.valueOf(name));
                    }
                }
                case "--fault-ms" -> faultMs = Long.parseLong(args[++i]);
                case "--heal-ms" -> healMs = Long.parseLong(args[++i]);
                case "--replay" -> replay = Long.parseLong(args[++i]);
                case "--trace" -> fullTrace = true;
                case "--heavy" -> heavy = true;
                default -> throw new IllegalArgumentException("unknown argument " + args[i]);
            }
        }
        if (replay != null) {
            final SimResult r = Simulation.run(configFor(replay, sizes, mutations, faultMs, healMs, heavy)
                    .withCacheMutations(cacheMutations).withFullTrace(fullTrace));
            System.out.println(r.report());
            System.exit(r.passed() ? 0 : 1);
        }

        final int[] finalSizes = sizes;
        final EnumSet<TestMutation> finalMutations = mutations;
        final EnumSet<CacheMutation> finalCacheMutations = cacheMutations;
        final long finalFaultMs = faultMs;
        final long finalHealMs = healMs;
        final boolean finalHeavy = heavy;
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        final AtomicInteger failures = new AtomicInteger();
        final AtomicLong done = new AtomicLong();
        final AtomicLong ops = new AtomicLong();
        final long began = System.nanoTime();
        final long total = seeds;
        final List<Future<?>> futures = new ArrayList<>();
        for (long s = start; s < start + seeds; s++) {
            final long seed = s;
            futures.add(pool.submit(() -> {
                final SimResult r = Simulation.run(configFor(seed, finalSizes, finalMutations, finalFaultMs, finalHealMs,
                        finalHeavy)
                        .withCacheMutations(finalCacheMutations));
                ops.addAndGet(r.opsOk());
                if (!r.passed()) {
                    failures.incrementAndGet();
                    synchronized (SimRunner.class) {
                        System.out.println(r.report());
                    }
                }
                final long n = done.incrementAndGet();
                if (n % 1000 == 0 || n == total) {
                    synchronized (SimRunner.class) {
                        System.out.printf("progress %d/%d seeds, %d failed, %d ok ops, %.0fs%n",
                                n, total, failures.get(), ops.get(), (System.nanoTime() - began) / 1e9);
                    }
                }
            }));
        }
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();
        System.out.printf("DONE seeds %d..%d sizes %s mutations %s: %d failed, %d ok ops, %.0fs%n",
                start, start + seeds - 1, Arrays.stream(sizes).mapToObj(String::valueOf).collect(Collectors.joining(",")),
                cacheMutations.isEmpty() ? mutations : mutations + " " + cacheMutations, failures.get(), ops.get(), (System.nanoTime() - began) / 1e9);
        System.exit(failures.get() == 0 ? 0 : 1);
    }

    static SimConfig configFor(long seed, int[] sizes, EnumSet<TestMutation> mutations, long faultMs, long healMs,
                               boolean heavy) {
        final int nodes = sizes[(int) Math.floorMod(seed, (long) sizes.length)];
        final SimConfig base = heavy ? SimConfig.heavy(seed, nodes) : SimConfig.defaults(seed, nodes);
        return base.withMutations(mutations).withDurations(faultMs, healMs);
    }
}
