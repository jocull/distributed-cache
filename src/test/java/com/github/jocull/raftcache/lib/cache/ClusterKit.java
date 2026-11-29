package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.MutableClock;

/**
 * Test-scope harness bringing up a production-shaped 3-node cluster over real sockets
 * (phase 3, stage C — {@code NETWORKING.md} 4/5). The N = 3 pin of {@link StressCluster}
 * ({@code STRESS-CHAOS.md} §9 stage 1): all per-node sockets, managers, state machines,
 * facades, partition knobs, hard stop / restart semantics and awaiters live there — this
 * class only fixes the node count, so phase 3's ITs keep their call sites verbatim.
 */
public final class ClusterKit extends StressCluster {
    /** This harness is always 3 nodes (the phase 3 scenario matrix is written for 3). */
    static final int NODE_COUNT = 3;

    /** No shared clock: expirations resolve against {@code Clock.systemUTC()} (unused by the CRUD ITs). */
    public ClusterKit() {
        this(null);
    }

    /**
     * Builds the cluster. When {@code sharedClock} is non-null it is the clock of all three
     * {@code PartitionMap}s, so EXPIRE deadlines are cluster-wide deterministic (the
     * in-process EXPIRE tests do the same).
     *
     * @throws IllegalStateException if any connect/start join during construction fails
     *         (all resources built up to that point are then closed before rethrowing)
     */
    public ClusterKit(MutableClock sharedClock) {
        super(NODE_COUNT, sharedClock);
    }
}
