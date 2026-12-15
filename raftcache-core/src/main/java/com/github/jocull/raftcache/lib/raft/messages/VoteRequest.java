package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;

public class VoteRequest implements Serializable {
    private static final long serialVersionUID = 1L;

    private final int term;
    private final String candidateId;
    private final TermIndex lastLogTermIndex;
    // COMMITTED-INDEX VOTE RULE (ENDURANCE-EXTREME-WGL-POSTMORTEM-2026-12-14, defect #6):
    // the candidate's OWN committed point, reported so a voter holding committed data can
    // refuse a candidate that is BEHIND its own committed point — even one whose LOG TAIL
    // (e.g. a snapshot boundary) is ahead (the "hollow" node). null = a legacy frame from
    // an older sender that does not report it; a voter then applies the tail-only rule.
    private final TermIndex committedTermIndex;

    public VoteRequest(int term, String candidateId, TermIndex lastLogTermIndex) {
        this(term, candidateId, lastLogTermIndex, null);
    }

    public VoteRequest(int term, String candidateId, TermIndex lastLogTermIndex, TermIndex committedTermIndex) {
        this.term = term;
        this.candidateId = candidateId;
        this.lastLogTermIndex = lastLogTermIndex;
        this.committedTermIndex = committedTermIndex;
    }

    public int getTerm() {
        return term;
    }

    public String getCandidateId() {
        return candidateId;
    }

    public TermIndex getLastLogTermIndex() {
        return lastLogTermIndex;
    }

    public TermIndex getCommittedTermIndex() {
        return committedTermIndex;
    }

    @Override
    public String toString() {
        return "VoteRequest{" +
                "term=" + term +
                ", candidateId='" + candidateId + '\'' +
                ", lastLogTermIndex=" + lastLogTermIndex +
                ", committedTermIndex=" + committedTermIndex +
                '}';
    }
}
