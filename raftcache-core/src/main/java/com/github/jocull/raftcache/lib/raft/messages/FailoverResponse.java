package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;

/**
 * Reply to a {@link FailoverRequest} (design/FAILOVER.md, 2026-12-08): the immediate
 * outcome of triggering (or refusing) the pre-vote round. Modeled on
 * {@link CacheWriteResponse} (request base + status), minus the leader hint — the
 * client already knows which node it is polling.
 */
public class FailoverResponse extends Response implements Serializable {
    private static final long serialVersionUID = 1L;

    private final FailoverStatus status;

    public FailoverResponse(Request request, FailoverStatus status) {
        super(request);
        this.status = status;
    }

    public FailoverStatus getStatus() {
        return status;
    }

    @Override
    public String toString() {
        return "FailoverResponse{" +
                "status=" + status +
                "} " + super.toString();
    }
}
