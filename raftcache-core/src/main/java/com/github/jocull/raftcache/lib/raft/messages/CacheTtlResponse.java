package com.github.jocull.raftcache.lib.raft.messages;

import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.io.Serializable;

public class CacheTtlResponse extends Response implements Serializable {
    private static final long serialVersionUID = 1L;

    /** No such key (absent or already expired). */
    public static final long NO_KEY = -2L;
    /** The key exists and has no expiration. */
    public static final long NO_EXPIRY = -1L;

    private final CacheStatus status;
    private final long remainingMillis;
    private final NodeAddress leaderHint;

    /**
     * Full constructor. {@code remainingMillis} is the leader's server-computed
     * time-to-live at the resolved read position: {@link #NO_KEY} when the key is
     * absent/expired, {@link #NO_EXPIRY} when it has no TTL, else the remaining
     * milliseconds (&ge; 0). It carries no meaning when {@code status} is
     * {@link CacheStatus#NOT_LEADER} — the client rotates, never trusts the payload.
     */
    public CacheTtlResponse(Request request, CacheStatus status, long remainingMillis,
                            NodeAddress leaderHint) {
        super(request);
        this.status = status;
        this.remainingMillis = remainingMillis;
        this.leaderHint = leaderHint;
    }

    public CacheStatus getStatus() {
        return status;
    }

    public boolean isNotLeader() {
        return status == CacheStatus.NOT_LEADER;
    }

    public long getRemainingMillis() {
        return remainingMillis;
    }

    public NodeAddress getLeaderHint() {
        return leaderHint;
    }

    @Override
    public String toString() {
        return "CacheTtlResponse{" +
                "status=" + status +
                ", remainingMillis=" + remainingMillis +
                ", leaderHint=" + leaderHint +
                "} " + super.toString();
    }
}
