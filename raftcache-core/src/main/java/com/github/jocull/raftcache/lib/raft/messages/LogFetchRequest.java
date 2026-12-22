package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;
import java.util.UUID;

/**
 * Leader catch-up (LEADER-CATCHUP-SPEC.md, 2026-12-21): the leader, on takeover,
 * requests the contiguous committed range it is missing — {@code [from, to]}
 * inclusive — from the highest-reachable holder. The holder serves read-only
 * and reports honestly (see {@link LogFetchResponse}); the term axes are
 * informational, the index axis is the wire.
 */
public class LogFetchRequest extends Request implements Serializable {
    private static final long serialVersionUID = 1L;

    private final TermIndex from;
    private final TermIndex to;

    public LogFetchRequest(TermIndex from, TermIndex to) {
        this.from = from;
        this.to = to;
    }

    // Wire-reconstruction only — see Request(UUID).
    LogFetchRequest(UUID requestId, TermIndex from, TermIndex to) {
        super(requestId);
        this.from = from;
        this.to = to;
    }

    public TermIndex getFrom() {
        return from;
    }

    public TermIndex getTo() {
        return to;
    }

    @Override
    public String toString() {
        return "LogFetchRequest{from=" + from + ", to=" + to + "} " + super.toString();
    }
}
