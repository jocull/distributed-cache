package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;
import java.util.List;

/**
 * Leader catch-up (LEADER-CATCHUP-SPEC.md, 2026-12-21): the holder's reply —
 * the served entries in index order (empty when {@code covered} is false) plus
 * honest reporting: the holder's own committed point, so the leader verifies
 * coverage against that instead of trusting {@code covered} alone. A holder
 * that compacted past {@code from} (or whose committed point is below {@code to})
 * answers {@code covered=false} and the leader degrades to the proceed path.
 */
public class LogFetchResponse extends Response implements Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean covered;
    private final List<AppendEntries.RaftLog> entries;
    private final TermIndex committedTermIndex;

    public LogFetchResponse(Request request, boolean covered,
                            List<AppendEntries.RaftLog> entries, TermIndex committedTermIndex) {
        super(request);
        this.covered = covered;
        this.entries = List.copyOf(entries);
        this.committedTermIndex = committedTermIndex;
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

    @Override
    public String toString() {
        return "LogFetchResponse{covered=" + covered +
                ", entries=" + entries.size() +
                ", committedTermIndex=" + committedTermIndex +
                "} " + super.toString();
    }
}
