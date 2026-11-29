package com.github.jocull.raftcache.lib.topology;

import java.util.List;
import java.util.Set;

public interface TopologyDiscovery {
    List<NodeAddress> discoverNodes();
    
    /** Add a known node address to the topology. Returns this for chaining. */
    TopologyDiscovery addKnownNode(NodeAddress nodeAddress);
    
    /** Remove a known node address from the topology and return it if present, null otherwise. */
    NodeAddress removeKnownNode(NodeAddress nodeAddress);
    
    /** Check if an address is known in this topology. */
    boolean isAddressKnown(NodeAddress nodeAddress);
    
    /** Clear all known nodes. */
    void clear();
}
