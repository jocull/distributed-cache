package com.github.jocull.raftcache.lib.raft.messages;

import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.io.Serializable;

public class Introduction implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String id;
    private final NodeAddress nodeAddress;
    private final TermIndex lastReceivedTermIndex;

    public Introduction(String id, NodeAddress nodeAddress, TermIndex lastReceivedTermIndex) {
        this.id = id;
        this.nodeAddress = nodeAddress;
        this.lastReceivedTermIndex = lastReceivedTermIndex;
    }

    public String getId() {
        return id;
    }

    public NodeAddress getNodeAddress() {
        return nodeAddress;
    }

    public TermIndex getLastReceivedTermIndex() {
        return lastReceivedTermIndex;
    }
}
