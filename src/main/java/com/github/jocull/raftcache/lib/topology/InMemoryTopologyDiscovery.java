package com.github.jocull.raftcache.lib.topology;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class InMemoryTopologyDiscovery implements TopologyDiscovery {
    private final Set<NodeAddress> knownNodes = new HashSet<>();

    @Override
    public synchronized List<NodeAddress> discoverNodes() {
        return List.copyOf(knownNodes);
    }
    
    @Override
    public synchronized TopologyDiscovery addKnownNode(NodeAddress nodeAddress) {
        if (nodeAddress != null && !knownNodes.contains(nodeAddress)) {
            knownNodes.add(nodeAddress);
        }
        return this;
    }
    
    @Override
    public synchronized NodeAddress removeKnownNode(NodeAddress nodeAddress) {
        final boolean removed = knownNodes.remove(nodeAddress);
        return removed ? nodeAddress : null;
    }
    
    @Override
    public synchronized boolean isAddressKnown(NodeAddress nodeAddress) {
        return nodeAddress != null && knownNodes.contains(nodeAddress);
    }
    
    @Override
    public synchronized void clear() {
        knownNodes.clear();
    }
}
