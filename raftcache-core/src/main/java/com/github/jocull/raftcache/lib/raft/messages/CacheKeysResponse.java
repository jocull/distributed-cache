package com.github.jocull.raftcache.lib.raft.messages;

import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.io.Serializable;
import java.util.List;

public class CacheKeysResponse extends Response implements Serializable {
    private static final long serialVersionUID = 1L;

    private final CacheStatus status;
    private final List<String> keys;
    private final NodeAddress leaderHint;

    /**
     * Full constructor. {@code keys} carries the matching live keys when
     * {@code status} is {@link CacheStatus#OK}; it must be empty when the
     * status is {@link CacheStatus#NOT_LEADER} — the client rotates, never
     * trusts the payload.
     */
    public CacheKeysResponse(Request request, CacheStatus status, List<String> keys,
                             NodeAddress leaderHint) {
        super(request);
        this.status = status;
        this.keys = List.copyOf(keys);
        this.leaderHint = leaderHint;
    }

    public CacheStatus getStatus() {
        return status;
    }

    public boolean isNotLeader() {
        return status == CacheStatus.NOT_LEADER;
    }

    public List<String> getKeys() {
        return keys;
    }

    public NodeAddress getLeaderHint() {
        return leaderHint;
    }

    @Override
    public String toString() {
        return "CacheKeysResponse{" +
                "status=" + status +
                ", keys=" + keys +
                ", leaderHint=" + leaderHint +
                "} " + super.toString();
    }
}
