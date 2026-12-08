package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;
import java.util.UUID;

/**
 * Operator-initiated leader handover (design/FAILOVER.md, 2026-12-08): the node that
 * receives this request triggers its own pre-vote round. The target is the receiving
 * node — a routing decision of the client, not a field on the wire. Mirrors
 * {@link StateRequest}: a bare request base, no payload.
 */
public class FailoverRequest extends Request implements Serializable {
    private static final long serialVersionUID = 1L;

    public FailoverRequest() {
    }

    // Wire-reconstruction only — see Request(UUID).
    FailoverRequest(UUID requestId) {
        super(requestId);
    }

    @Override
    public String toString() {
        return "FailoverRequest{} " + super.toString();
    }
}
