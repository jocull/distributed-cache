package com.github.jocull.raftcache.proto.raft.communication;

import com.github.jocull.raftcache.lib.raft.messages.ClusterOperation;
import com.github.jocull.raftcache.lib.topology.NodeAddress;

/**
 * The client-facing join/leave verb (MEMBERSHIP Stage 1; OQ-4 = keep and extend):
 * the wire form of one membership change. It names the member ({@code nodeId},
 * and its {@code nodeAddress} for a JOIN) and carries the half it performs via
 * {@code operation} (JOIN or LEAVE). It rides as WireMessage variant 21 and, once
 * committed, as RaftLog entry variant 6 (OQ-2 = (a)).
 */
public class ClusterJoinRequest {
    private String nodeId;
    private NodeAddress nodeAddress;
    private ClusterOperation operation;

    public String nodeId() {
        return nodeId;
    }

    public ClusterJoinRequest setNodeId(String nodeId) {
        this.nodeId = nodeId;
        return this;
    }

    public NodeAddress nodeAddress() {
        return nodeAddress;
    }

    public ClusterJoinRequest setNodeAddress(NodeAddress nodeAddress) {
        this.nodeAddress = nodeAddress;
        return this;
    }

    public ClusterOperation operation() {
        return operation;
    }

    public ClusterJoinRequest setOperation(ClusterOperation operation) {
        this.operation = operation;
        return this;
    }

    @Override
    public String toString() {
        return "ClusterJoinRequest{nodeId=" + nodeId
                + ", nodeAddress=" + nodeAddress
                + ", operation=" + operation + '}';
    }
}
