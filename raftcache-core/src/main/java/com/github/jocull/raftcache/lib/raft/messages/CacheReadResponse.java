package com.github.jocull.raftcache.lib.raft.messages;

import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.io.Serializable;

public class CacheReadResponse extends Response implements Serializable {
    private static final long serialVersionUID = 1L;

    private final CacheStatus status;
    private final boolean found;
    private final KeyDataOutput value;
    private final NodeAddress leaderHint;

    /**
     * Full constructor (JEPSEN.md §6, 2026-12-09, reads-via-Raft; read-index since the
     * 2026-12-19 closeout).
     *
     * <p>{@code status} is {@link CacheStatus#OK} when this reply resolved a read
     * (default: the read-index quorum round at the leader's committed state; with the
     * {@code readIndex} opt-out: the read entry committed + applied) — {@code found}/
     * {@code value} then carry the answer; it is
     * {@link CacheStatus#NOT_LEADER} when this node could not resolve the read (stepped
     * down mid-round, or the minority side of a partition) — in which case {@code found}
     * MUST be {@code false} and {@code value} MUST be {@code null}: the client must
     * abandon the leadership claim and retry on another candidate, never trusting the payload.
     *
     * <p>{@code leaderHint} is nullable, mirroring {@link CacheWriteResponse}.
     */
    public CacheReadResponse(Request request, CacheStatus status, boolean found,
                             KeyDataOutput value, NodeAddress leaderHint) {
        super(request);
        this.status = status;
        this.found = found;
        this.value = value;
        this.leaderHint = leaderHint;
    }

    // Legacy 3-arg form: pre-reads-via-Raft local-serving replies (legacy test doubles,
    // old peers). Status stays UNSPECIFIED, which the client treats as "trust found/value"
    // — the wire's documented legacy semantics.
    public CacheReadResponse(Request request, boolean found, KeyDataOutput value) {
        this(request, CacheStatus.UNSPECIFIED, found, value, null);
    }

    public CacheStatus getStatus() {
        return status;
    }

    /**
     * True when this node could not commit the read and the client must rotate to the next
     * candidate (abandoning the leadership claim), never trusting {@link #isFound()}.
     */
    public boolean isNotLeader() {
        return status == CacheStatus.NOT_LEADER;
    }

    public boolean isFound() {
        return found;
    }

    public KeyDataOutput getValue() {
        return value;
    }

    public NodeAddress getLeaderHint() {
        return leaderHint;
    }

    @Override
    public String toString() {
        return "CacheReadResponse{" +
                "status=" + status +
                ", found=" + found +
                ", value=" + value +
                ", leaderHint=" + leaderHint +
                "} " + super.toString();
    }
}
