package com.github.jocull.raftcache.core;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/**
 * Tuning for a Raft node. Time is counted in ticks; the host decides how long a tick is.
 *
 * @param electionTicks        base election timeout; each node randomizes within [n, 2n)
 * @param heartbeatTicks       leader heartbeat interval; must be well below electionTicks
 * @param maxEntriesPerAppend  cap on entries in one AppendEntries
 * @param maxInflight          appends a leader pipelines to one follower before waiting for acks
 * @param preVote              run a pre-vote round before starting a real election (thesis §9.6)
 * @param checkQuorum          leaders step down without contact from a majority for an election
 *                             timeout, and followers ignore vote requests while their leader is live
 * @param mutations            deliberate bugs for testing the tests; empty in real use
 */
public record RaftConfig(int electionTicks, int heartbeatTicks, int maxEntriesPerAppend, int maxInflight,
                         boolean preVote, boolean checkQuorum, Set<TestMutation> mutations) {
    public RaftConfig {
        if (heartbeatTicks < 1 || electionTicks <= heartbeatTicks) {
            throw new IllegalArgumentException("need 1 <= heartbeatTicks < electionTicks");
        }
        if (maxEntriesPerAppend < 1 || maxInflight < 1) {
            throw new IllegalArgumentException("maxEntriesPerAppend and maxInflight must be >= 1");
        }
        mutations = mutations.isEmpty()
                ? Collections.unmodifiableSet(EnumSet.noneOf(TestMutation.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(mutations));
    }

    public static RaftConfig defaults() {
        return new RaftConfig(10, 1, 64, 32, true, true, EnumSet.noneOf(TestMutation.class));
    }

    public RaftConfig withMutations(Set<TestMutation> newMutations) {
        return new RaftConfig(electionTicks, heartbeatTicks, maxEntriesPerAppend, maxInflight,
                preVote, checkQuorum, newMutations);
    }

    public RaftConfig withPreVoteAndCheckQuorum(boolean enabled) {
        return new RaftConfig(electionTicks, heartbeatTicks, maxEntriesPerAppend, maxInflight,
                enabled, enabled, mutations);
    }

    boolean has(TestMutation mutation) {
        return mutations.contains(mutation);
    }
}
