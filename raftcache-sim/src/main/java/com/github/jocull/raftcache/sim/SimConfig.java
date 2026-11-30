package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.core.TestMutation;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Random;
import java.util.Set;

/**
 * Everything that shapes one simulated run. Durations are virtual milliseconds.
 *
 * @param faultPhaseMs time with the nemesis active and clients running
 * @param healPhaseMs  time after faults stop, in which the cluster must recover and converge
 * @param driftSpread  with CLOCK_DRIFT, each node ticks at tickMs * (1 ± driftSpread)
 * @param raft         Raft tuning (mutations are taken from {@code mutations})
 */
public record SimConfig(long seed, int nodes, long faultPhaseMs, long healPhaseMs, int tickMs,
                        int minDelayMs, int maxDelayMs, double lossRate, double duplicateRate, double driftSpread,
                        int clients, int keys, int compactEvery, RaftConfig raft, Set<Fault> faults,
                        Set<TestMutation> mutations, boolean fullTrace) {
    public SimConfig {
        if (nodes < 1) {
            throw new IllegalArgumentException("nodes must be >= 1");
        }
        faults = faults.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(Fault.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(faults));
        mutations = mutations.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(TestMutation.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(mutations));
    }

    /**
     * Swarm testing: besides driving the run, the seed picks the Raft tuning, network
     * behavior and workload shape, so a sweep covers configurations a single fixed setup
     * would never reach (one-entry appends, no pipelining, constant compaction, no pre-vote...).
     */
    public static SimConfig defaults(long seed, int nodes) {
        final Random r = new Random(seed * 0x9E3779B97F4A7C15L + 0x632BE59BD9B4E019L);
        final int maxDelay = pick(r, 5, 20, 20, 40);
        final int tickMs = 10;
        final int heartbeatTicks = pick(r, 1, 2, 3);
        final double drift = pick(r, 0.05, 0.1, 0.3);
        // Raft's timing requirement: the shortest election timeout (fastest clock) must
        // comfortably exceed the longest heartbeat gap (slowest clock) plus a round trip, or
        // healthy leaders get deposed. Faults deliberately break this; the baseline must not.
        final double slowHeartbeatMs = heartbeatTicks * tickMs * (1 + drift);
        final int electionTicks = Math.max(10,
                (int) Math.ceil((3 * slowHeartbeatMs + 2 * maxDelay) / (tickMs * (1 - drift))));
        final boolean preVoteAndCheckQuorum = r.nextInt(4) != 0;
        final int maxEntries = pick(r, 1, 2, 4, 32);
        // One entry per message with one message in flight replicates at one entry per round trip:
        // too slow for a replacement node to ever catch up under load. Avoid that pairing.
        final int maxInflight = maxEntries == 1 ? pick(r, 2, 16) : pick(r, 1, 2, 16);
        final RaftConfig raft = new RaftConfig(electionTicks, heartbeatTicks, maxEntries, maxInflight,
                preVoteAndCheckQuorum, preVoteAndCheckQuorum, EnumSet.noneOf(TestMutation.class));
        return new SimConfig(seed, nodes, 10_000, 10_000, tickMs, 1, maxDelay,
                pick(r, 0.0, 0.02, 0.1), pick(r, 0.0, 0.02, 0.05), drift,
                pick(r, 2, 4, 8), pick(r, 2, 5, 10), pick(r, 5, 20, 40, 200), raft,
                Fault.all(), EnumSet.noneOf(TestMutation.class), false);
    }

    @SafeVarargs
    private static <T> T pick(Random r, T... options) {
        return options[r.nextInt(options.length)];
    }

    public SimConfig withFaults(Set<Fault> newFaults) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, newFaults, mutations, fullTrace);
    }

    public SimConfig withMutations(Set<TestMutation> newMutations) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, faults, newMutations, fullTrace);
    }

    public SimConfig withDurations(long faultMs, long healMs) {
        return new SimConfig(seed, nodes, faultMs, healMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, faults, mutations, fullTrace);
    }

    public SimConfig withRaft(RaftConfig newRaft) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, newRaft, faults, mutations, fullTrace);
    }

    public SimConfig withFullTrace(boolean enabled) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, faults, mutations, enabled);
    }

    public boolean has(Fault fault) {
        return faults.contains(fault);
    }

    RaftConfig raftConfig() {
        return raft.withMutations(mutations);
    }

    /** One line describing the swarm choices, for failure reports. */
    public String describe() {
        return String.format("delay=%d-%dms loss=%.2f dup=%.2f drift=±%.0f%% clients=%d keys=%d compactEvery=%d "
                        + "raft[election=%d heartbeat=%d maxEntries=%d maxInflight=%d preVote=%s checkQuorum=%s]",
                minDelayMs, maxDelayMs, lossRate, duplicateRate, driftSpread * 100, clients, keys, compactEvery,
                raft.electionTicks(), raft.heartbeatTicks(), raft.maxEntriesPerAppend(), raft.maxInflight(),
                raft.preVote(), raft.checkQuorum())
                + (raft.preVote() && raft.checkQuorum() ? "" : " (liveness not asserted)");
    }
}
