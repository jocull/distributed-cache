package com.github.jocull.raftcache.core;

import java.util.List;
import java.util.Objects;

/** Every message exchanged between Raft nodes. */
public sealed interface Message {
    String from();

    String to();

    long term();

    /** Vote request; with {@code preVote} it asks "would you vote?" without changing terms (thesis §9.6). */
    record RequestVote(String from, String to, long term, long lastLogIndex, long lastLogTerm,
                       boolean preVote, boolean leaderTransfer) implements Message {
    }

    record RequestVoteResponse(String from, String to, long term, boolean granted, boolean preVote)
            implements Message {
    }

    record AppendEntries(String from, String to, long term, long prevLogIndex, long prevLogTerm,
                         List<Entry> entries, long leaderCommit) implements Message {
        public AppendEntries {
            entries = List.copyOf(entries);
        }
    }

    /**
     * On success, {@code matchIndex} is the last index known to match the leader. On rejection,
     * {@code rejectedIndex} echoes the rejected prevLogIndex and the hint lets the leader skip
     * back a whole term at a time: {@code hintTerm} is the follower's term at the rejected
     * index (0 when the follower's log is too short) and {@code hintIndex} is the follower's
     * first index of that term (or its lastIndex + 1).
     */
    record AppendEntriesResponse(String from, String to, long term, boolean success, long matchIndex,
                                 long rejectedIndex, long hintIndex, long hintTerm) implements Message {
    }

    /**
     * Leader heartbeat. {@code commit} is capped at what the follower is known to have, so it is
     * always safe to apply. {@code readContext} confirms leadership for pending reads.
     */
    record Heartbeat(String from, String to, long term, long commit, long readContext) implements Message {
    }

    record HeartbeatResponse(String from, String to, long term, long readContext) implements Message {
    }

    record InstallSnapshot(String from, String to, long term, Snapshot snapshot) implements Message {
        public InstallSnapshot {
            Objects.requireNonNull(snapshot);
        }
    }

    record InstallSnapshotResponse(String from, String to, long term, long lastIndex) implements Message {
    }

    /** Leadership transfer: tells an up-to-date follower to start an election immediately. */
    record TimeoutNow(String from, String to, long term) implements Message {
    }
}
