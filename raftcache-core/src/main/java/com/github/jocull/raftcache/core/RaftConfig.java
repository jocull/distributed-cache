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
 * @param maxUncommittedEntries backpressure: a leader refuses proposals while this many of its log
 *                             entries are uncommitted (a slow or partitioned majority otherwise lets
 *                             the log, and every client's latency, grow without bound). It bounds
 *                             queueing delay only relative to commit throughput: size it so
 *                             cap / throughput stays under the client timeout, using throughput
 *                             on a lossy link (a lost append drops the leader back to probing).
 *                             A few times maxEntriesPerAppend * min(maxInflight, 4) is a sane
 *                             ceiling (the simulator found 1024 entries on a pipeline of 2, and
 *                             256 on a lossy pipeline of 32, took ten seconds or more to drain)
 * @param maxPendingReads      backpressure: a leader refuses reads while this many await confirmation
 * @param maxProposalBytes     largest command accepted; bigger ones are rejected outright
 * @param maxAppendBytes       cap on the command bytes in one AppendEntries (one entry is always
 *                             sent, however large, so progress never stalls)
 * @param maxSnapshotChunkBytes snapshots are sent in chunks of at most this many bytes
 *
 * <p>Message size: no message carries more than
 * {@code max(maxProposalBytes, maxAppendBytes, maxSnapshotChunkBytes)} bytes of payload, so a
 * transport's frame limit must be at least that plus {@link #MESSAGE_OVERHEAD_BYTES}.
 */
public record RaftConfig(int electionTicks, int heartbeatTicks, int maxEntriesPerAppend, int maxInflight,
                         boolean preVote, boolean checkQuorum, Set<TestMutation> mutations,
                         int maxUncommittedEntries, int maxPendingReads, int maxProposalBytes,
                         int maxAppendBytes, int maxSnapshotChunkBytes) {
    public static final int DEFAULT_MAX_UNCOMMITTED_ENTRIES = 1024;
    public static final int DEFAULT_MAX_PENDING_READS = 1024;
    public static final int DEFAULT_MAX_PROPOSAL_BYTES = 8 * 1024 * 1024;
    public static final int DEFAULT_MAX_APPEND_BYTES = 1024 * 1024;
    public static final int DEFAULT_MAX_SNAPSHOT_CHUNK_BYTES = 1024 * 1024;
    /**
     * Headroom for everything in a message besides its payload bytes: ids, terms, indexes, a
     * membership list, and per-entry framing for up to maxEntriesPerAppend entries.
     */
    public static final int MESSAGE_OVERHEAD_BYTES = 256 * 1024;

    /** With the default backpressure limits. */
    public RaftConfig(int electionTicks, int heartbeatTicks, int maxEntriesPerAppend, int maxInflight,
                      boolean preVote, boolean checkQuorum, Set<TestMutation> mutations) {
        this(electionTicks, heartbeatTicks, maxEntriesPerAppend, maxInflight, preVote, checkQuorum, mutations,
                DEFAULT_MAX_UNCOMMITTED_ENTRIES, DEFAULT_MAX_PENDING_READS, DEFAULT_MAX_PROPOSAL_BYTES,
                DEFAULT_MAX_APPEND_BYTES, DEFAULT_MAX_SNAPSHOT_CHUNK_BYTES);
    }

    public RaftConfig {
        if (heartbeatTicks < 1 || electionTicks <= heartbeatTicks) {
            throw new IllegalArgumentException("need 1 <= heartbeatTicks < electionTicks");
        }
        if (maxEntriesPerAppend < 1 || maxInflight < 1) {
            throw new IllegalArgumentException("maxEntriesPerAppend and maxInflight must be >= 1");
        }
        if (maxUncommittedEntries < 1 || maxPendingReads < 1 || maxProposalBytes < 1) {
            throw new IllegalArgumentException("backpressure limits must be >= 1");
        }
        if (maxAppendBytes < 1 || maxSnapshotChunkBytes < 1) {
            throw new IllegalArgumentException("message size limits must be >= 1");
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
                preVote, checkQuorum, newMutations, maxUncommittedEntries, maxPendingReads, maxProposalBytes,
                maxAppendBytes, maxSnapshotChunkBytes);
    }

    public RaftConfig withPreVoteAndCheckQuorum(boolean enabled) {
        return new RaftConfig(electionTicks, heartbeatTicks, maxEntriesPerAppend, maxInflight,
                enabled, enabled, mutations, maxUncommittedEntries, maxPendingReads, maxProposalBytes,
                maxAppendBytes, maxSnapshotChunkBytes);
    }

    public RaftConfig withBackpressure(int newMaxUncommittedEntries, int newMaxPendingReads, int newMaxProposalBytes) {
        return new RaftConfig(electionTicks, heartbeatTicks, maxEntriesPerAppend, maxInflight,
                preVote, checkQuorum, mutations, newMaxUncommittedEntries, newMaxPendingReads, newMaxProposalBytes,
                maxAppendBytes, maxSnapshotChunkBytes);
    }

    public RaftConfig withMessageLimits(int newMaxAppendBytes, int newMaxSnapshotChunkBytes) {
        return new RaftConfig(electionTicks, heartbeatTicks, maxEntriesPerAppend, maxInflight,
                preVote, checkQuorum, mutations, maxUncommittedEntries, maxPendingReads, maxProposalBytes,
                newMaxAppendBytes, newMaxSnapshotChunkBytes);
    }

    /** The largest payload any message can carry; see the class comment. */
    public int maxPayloadBytes() {
        return Math.max(maxProposalBytes, Math.max(maxAppendBytes, maxSnapshotChunkBytes));
    }

    boolean has(TestMutation mutation) {
        return mutations.contains(mutation);
    }
}
