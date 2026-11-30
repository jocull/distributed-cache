package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.cache.CacheLimits;
import com.github.jocull.raftcache.cache.CacheMutation;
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
 * @param cache        the cache limits the operator sets through the log once a leader exists
 * @param cacheMutations test-only bugs reintroduced into the cache state machine and leader clock
 * @param clockSkewMs  each node's wall clock is off by up to ± this (leaders read it only to start a
 *                     new cluster's clock; see LeaderClock)
 * @param clockTickMs  a leader that has proposed nothing for this long proposes a clock tick, so
 *                     entries expire without writes; 0 disables ticks (scripted scenarios)
 * @param maxValueBytes 0 for short values; otherwise values are padded to sizes up to this, with an
 *                     occasional 1 MB one (the heavy profile)
 */
public record SimConfig(long seed, int nodes, long faultPhaseMs, long healPhaseMs, int tickMs,
                        int minDelayMs, int maxDelayMs, double lossRate, double duplicateRate, double driftSpread,
                        int clients, int keys, int compactEvery, RaftConfig raft, CacheLimits cache,
                        Set<CacheMutation> cacheMutations, int clockSkewMs, int clockTickMs, Set<Fault> faults,
                        Set<TestMutation> mutations, boolean fullTrace, int maxValueBytes) {
    public SimConfig {
        if (nodes < 1) {
            throw new IllegalArgumentException("nodes must be >= 1");
        }
        faults = faults.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(Fault.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(faults));
        mutations = mutations.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(TestMutation.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(mutations));
        cacheMutations = cacheMutations.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(CacheMutation.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(cacheMutations));
    }

    /**
     * Swarm testing: besides driving the run, the seed picks the Raft tuning, network
     * behavior and workload shape, so a sweep covers configurations a single fixed setup
     * would never reach (one-entry appends, no pipelining, constant compaction, no pre-vote,
     * constant eviction, sessions expiring mid-request...).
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
        // Byte caps small enough that appends split by size and snapshots cross the network in
        // many chunks (simulated state is a few hundred bytes to a few KB).
        final int maxAppendBytes = pick(r, 256, 4096, RaftConfig.DEFAULT_MAX_APPEND_BYTES);
        final int maxChunkBytes = pick(r, 16, 64, 256, RaftConfig.DEFAULT_MAX_SNAPSHOT_CHUNK_BYTES);
        // An entry is about 100 bytes, so the byte cap can bind before the entry count does.
        final int maxEntries = Math.min(pick(r, 1, 2, 4, 32), Math.max(1, maxAppendBytes / 100));
        // One entry per message with one message in flight replicates at one entry per round trip:
        // too slow for a replacement node to ever catch up under load. Avoid that pairing.
        final int maxInflight = maxEntries == 1 ? pick(r, 2, 16) : pick(r, 1, 2, 16);
        // Backpressure limits from tight (constant rejections) to the production defaults, but no
        // more uncommitted entries than replication drains in a few round trips: the cap bounds
        // queueing delay only relative to throughput (see RaftConfig). On a lossy link a lost
        // append drops the leader back to probing, so the deep pipeline is not counted in full.
        final int maxUncommitted = Math.min(pick(r, 16, 64, RaftConfig.DEFAULT_MAX_UNCOMMITTED_ENTRIES),
                8 * maxEntries * Math.min(maxInflight, 4));
        final RaftConfig raft = new RaftConfig(electionTicks, heartbeatTicks, maxEntries, maxInflight,
                preVoteAndCheckQuorum, preVoteAndCheckQuorum, EnumSet.noneOf(TestMutation.class))
                .withBackpressure(maxUncommitted,
                        pick(r, 4, 64, RaftConfig.DEFAULT_MAX_PENDING_READS), RaftConfig.DEFAULT_MAX_PROPOSAL_BYTES)
                .withMessageLimits(maxAppendBytes, maxChunkBytes);
        final int clients = pick(r, 2, 4, 8);
        final int keys = pick(r, 2, 5, 10);
        // An entry here is about 72 bytes, so the small budgets hold only a few keys and evict constantly.
        final long maxBytes = pick(r, Long.MAX_VALUE, Long.MAX_VALUE, 250L, 600L);
        // Short sessions expire while a client is cut off; a tight session cap makes clients'
        // registrations push each other out.
        final CacheLimits cache = CacheLimits.DEFAULTS.withMaxBytes(maxBytes)
                .withSessions(pick(r, 60_000L, 60_000L, 1_000L), pick(r, 1_000, 1_000, clients + 1));
        return new SimConfig(seed, nodes, 10_000, 10_000, tickMs, 1, maxDelay,
                pick(r, 0.0, 0.02, 0.1), pick(r, 0.0, 0.02, 0.05), drift,
                clients, keys, pick(r, 5, 20, 40, 200), raft, cache,
                EnumSet.noneOf(CacheMutation.class), pick(r, 0, 50, 2_000), pick(r, 50, 200, 1_000),
                Fault.all(), EnumSet.noneOf(TestMutation.class), false, 0);
    }

    @SafeVarargs
    private static <T> T pick(Random r, T... options) {
        return options[r.nextInt(options.length)];
    }

    public SimConfig withFaults(Set<Fault> newFaults) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, cache, cacheMutations, clockSkewMs, clockTickMs,
                newFaults, mutations, fullTrace, maxValueBytes);
    }

    public SimConfig withMutations(Set<TestMutation> newMutations) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, cache, cacheMutations, clockSkewMs, clockTickMs,
                faults, newMutations, fullTrace, maxValueBytes);
    }

    public SimConfig withCacheMutations(Set<CacheMutation> newMutations) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, cache, newMutations, clockSkewMs,
                clockTickMs, faults, mutations, fullTrace, maxValueBytes);
    }

    public SimConfig withCache(CacheLimits newCache) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, newCache, cacheMutations, clockSkewMs, clockTickMs,
                faults, mutations, fullTrace, maxValueBytes);
    }

    public SimConfig withDurations(long faultMs, long healMs) {
        return new SimConfig(seed, nodes, faultMs, healMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, cache, cacheMutations, clockSkewMs, clockTickMs,
                faults, mutations, fullTrace, maxValueBytes);
    }

    public SimConfig withRaft(RaftConfig newRaft) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, newRaft, cache, cacheMutations, clockSkewMs, clockTickMs,
                faults, mutations, fullTrace, maxValueBytes);
    }

    /**
     * The heavy profile (docs/PLAN.md H6): 10,000 keys, values from 100 bytes to 64 KB with an
     * occasional 1 MB one, a 32 MB memory budget per node, and snapshot chunks sized for that.
     * Network, faults, timing and cluster sizes vary as in {@link #defaults}, but replication uses
     * the production pipeline (64 entries per append, 32 in flight): this profile is about data
     * volume. The light swarm's starved pipelines (one entry, one append in flight) can't keep a
     * lagging follower up with a saturating heavy load at all, as in any Raft: the commit rate is
     * set by the fastest majority, and the laggard's pipeline is no faster. Run with longer phases.
     */
    public static SimConfig heavy(long seed, int nodes) {
        final SimConfig d = defaults(seed, nodes);
        final Random r = new Random(seed ^ 0x5DEECE66DL);
        final RaftConfig light = d.raft();
        final RaftConfig raft = new RaftConfig(light.electionTicks(), light.heartbeatTicks(), 64, 32, light.preVote(),
                light.checkQuorum(), light.mutations(), RaftConfig.DEFAULT_MAX_UNCOMMITTED_ENTRIES,
                light.maxPendingReads(), RaftConfig.DEFAULT_MAX_PROPOSAL_BYTES, RaftConfig.DEFAULT_MAX_APPEND_BYTES,
                pick(r, 64 * 1024, RaftConfig.DEFAULT_MAX_SNAPSHOT_CHUNK_BYTES));
        return new SimConfig(seed, nodes, d.faultPhaseMs(), d.healPhaseMs(), d.tickMs(), d.minDelayMs(), d.maxDelayMs(),
                d.lossRate(), d.duplicateRate(), d.driftSpread(), d.clients(), 10_000, Math.max(200, d.compactEvery()),
                raft, d.cache().withMaxBytes(32L * 1024 * 1024), d.cacheMutations(), d.clockSkewMs(), d.clockTickMs(),
                d.faults(), d.mutations(), d.fullTrace(), 64 * 1024);
    }

    public SimConfig withFullTrace(boolean enabled) {
        return new SimConfig(seed, nodes, faultPhaseMs, healPhaseMs, tickMs, minDelayMs, maxDelayMs, lossRate,
                duplicateRate, driftSpread, clients, keys, compactEvery, raft, cache, cacheMutations, clockSkewMs, clockTickMs,
                faults, mutations, enabled, maxValueBytes);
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
                        + "raft[election=%d heartbeat=%d maxEntries=%d maxInflight=%d preVote=%s checkQuorum=%s"
                        + " maxUncommitted=%d maxPendingReads=%d maxAppendBytes=%d chunkBytes=%d] "
                        + "cache[maxBytes=%s sessionTimeout=%d maxSessions=%d mutations=%s] skew=±%dms clockTick=%dms",
                minDelayMs, maxDelayMs, lossRate, duplicateRate, driftSpread * 100, clients, keys, compactEvery,
                raft.electionTicks(), raft.heartbeatTicks(), raft.maxEntriesPerAppend(), raft.maxInflight(),
                raft.preVote(), raft.checkQuorum(), raft.maxUncommittedEntries(), raft.maxPendingReads(),
                raft.maxAppendBytes(), raft.maxSnapshotChunkBytes(),
                cache.maxBytes() == Long.MAX_VALUE ? "unlimited" : String.valueOf(cache.maxBytes()),
                cache.sessionTimeoutMs(), cache.maxSessions(), cacheMutations, clockSkewMs, clockTickMs)
                + (maxValueBytes > 0 ? " values<=" + maxValueBytes + "B" : "")
                + (raft.preVote() && raft.checkQuorum() ? "" : " (liveness not asserted)");
    }
}
