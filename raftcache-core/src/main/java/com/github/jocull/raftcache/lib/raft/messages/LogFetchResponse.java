package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;
import java.util.List;

/**
 * Leader catch-up (LEADER-CATCHUP-SPEC.md, 2026-12-21): the holder's reply —
 * the served entries in index order (empty when {@code covered} is false) plus
 * honest reporting: the holder's own committed point, so the leader verifies
 * coverage against that instead of trusting {@code covered} alone. A holder
 * that compacted past {@code from} (or whose committed point is below {@code to})
 * answers {@code covered=false} and the leader degrades to the proceed path —
 * unless the holder offers its in-memory state (LEADER-CATCHUP-SPEC.md §4
 * compaction-edge fallback, 2026-12-22): {@link #getSnapshotPayload()} the
 * holder's state-machine state (JDK-serialized, the same payload shape
 * {@code InstallSnapshot} carries) with {@link #getSnapshotAppliedIndex()} its
 * applied boundary, which the leader adopts when it reaches {@code to}.
 */
public class LogFetchResponse extends Response implements Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean covered;
    private final List<AppendEntries.RaftLog> entries;
    private final TermIndex committedTermIndex;
    private final byte[] snapshotPayload;
    private final long snapshotAppliedIndex;

    public LogFetchResponse(Request request, boolean covered,
                            List<AppendEntries.RaftLog> entries, TermIndex committedTermIndex) {
        this(request, covered, entries, committedTermIndex, null, 0L);
    }

    public LogFetchResponse(Request request, boolean covered,
                            List<AppendEntries.RaftLog> entries, TermIndex committedTermIndex,
                            byte[] snapshotPayload, long snapshotAppliedIndex) {
        super(request);
        this.covered = covered;
        this.entries = List.copyOf(entries);
        this.committedTermIndex = committedTermIndex;
        this.snapshotPayload = snapshotPayload == null ? null : snapshotPayload.clone();
        this.snapshotAppliedIndex = snapshotAppliedIndex;
    }

    public boolean isCovered() {
        return covered;
    }

    public List<AppendEntries.RaftLog> getEntries() {
        return entries;
    }

    public TermIndex getCommittedTermIndex() {
        return committedTermIndex;
    }

    /** The holder's in-memory state, or {@code null} when it offers none. */
    public byte[] getSnapshotPayload() {
        return snapshotPayload == null ? null : snapshotPayload.clone();
    }

    /** The applied boundary of {@link #getSnapshotPayload()}; 0 = absent. */
    public long getSnapshotAppliedIndex() {
        return snapshotAppliedIndex;
    }

    @Override
    public String toString() {
        return "LogFetchResponse{covered=" + covered +
                ", entries=" + entries.size() +
                ", committedTermIndex=" + committedTermIndex +
                ", snapshotAppliedIndex=" + snapshotAppliedIndex +
                "} " + super.toString();
    }
}
