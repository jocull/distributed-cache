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

    /**
     * One chunk of a snapshot (Raft paper Figure 13). Every chunk repeats the snapshot's identity
     * (index, term, membership, size and CRC32C checksum), so a follower can resume a transfer
     * from another leader, or after losses, from the bytes it already holds. The transfer is
     * done when {@code offset + chunk.length == totalBytes}.
     */
    record InstallSnapshot(String from, String to, long term, long index, long snapshotTerm,
                           Membership membership, long totalBytes, int checksum, long offset, byte[] chunk)
            implements Message {
        public InstallSnapshot {
            Objects.requireNonNull(membership);
            chunk = Objects.requireNonNull(chunk).clone();
            if (index < 1 || snapshotTerm < 1) {
                throw new IllegalArgumentException("snapshot index and term must be >= 1");
            }
            if (totalBytes < 0 || totalBytes > Integer.MAX_VALUE - 8 || offset < 0
                    || offset + chunk.length > totalBytes) {
                throw new IllegalArgumentException("chunk [" + offset + ", +" + chunk.length
                        + ") outside snapshot of " + totalBytes + " bytes");
            }
        }

        @Override
        public byte[] chunk() {
            return chunk.clone();
        }

        public int chunkSize() {
            return chunk.length;
        }

        public boolean isLast() {
            return offset + chunk.length == totalBytes;
        }
    }

    /**
     * Progress of a snapshot transfer. {@code receivedBytes} is how much of snapshot
     * {@code snapshotIndex} the follower holds, so the leader sends from there. A positive
     * {@code lastIndex} means the follower's log now matches the leader's through it (the
     * snapshot was installed, or wasn't needed) and the transfer is over.
     */
    record InstallSnapshotResponse(String from, String to, long term, long snapshotIndex, long receivedBytes,
                                   long lastIndex) implements Message {
    }

    /** Leadership transfer: tells an up-to-date follower to start an election immediately. */
    record TimeoutNow(String from, String to, long term) implements Message {
    }
}
