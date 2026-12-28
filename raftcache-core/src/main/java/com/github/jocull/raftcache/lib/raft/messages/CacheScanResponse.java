package com.github.jocull.raftcache.lib.raft.messages;

import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.io.Serializable;
import java.util.List;

public class CacheScanResponse extends Response implements Serializable {
    private static final long serialVersionUID = 1L;

    private final CacheStatus status;
    private final String nextCursor;
    private final List<String> keys;
    private final NodeAddress leaderHint;

    /**
     * Full constructor. {@code nextCursor} is the opaque cursor to resume
     * from, or {@code "0"} when the scan is complete; {@code keys} is this
     * page (empty when {@code status} is {@link CacheStatus#NOT_LEADER}).
     */
    public CacheScanResponse(Request request, CacheStatus status, String nextCursor,
                             List<String> keys, NodeAddress leaderHint) {
        super(request);
        this.status = status;
        this.nextCursor = nextCursor;
        this.keys = List.copyOf(keys);
        this.leaderHint = leaderHint;
    }

    public CacheStatus getStatus() {
        return status;
    }

    public boolean isNotLeader() {
        return status == CacheStatus.NOT_LEADER;
    }

    public String getNextCursor() {
        return nextCursor;
    }

    public List<String> getKeys() {
        return keys;
    }

    public NodeAddress getLeaderHint() {
        return leaderHint;
    }

    @Override
    public String toString() {
        return "CacheScanResponse{" +
                "status=" + status +
                ", nextCursor=" + nextCursor +
                ", keys=" + keys +
                ", leaderHint=" + leaderHint +
                "} " + super.toString();
    }
}
