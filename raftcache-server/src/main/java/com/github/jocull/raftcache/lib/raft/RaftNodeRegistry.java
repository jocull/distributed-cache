package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.middleware.InboundDispatcher;
import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Server-side node registry backing a {@code SocketChannelMiddleware}: maps a node's wire
 * address to its {@link RaftNode}, and serves as the middleware's {@link InboundDispatcher}.
 *
 * <p>This replaces the node registry the middleware itself used to hold — which tied the core
 * transport to the raft layer. The host builds one per node, registers the node at its bound
 * address, and wires the registry in via
 * {@code middleware.setInboundDispatcher(registry.asDispatcher())}. The old facade-intake
 * discipline is preserved here: a null node is refused with a named NPE, and a duplicate
 * registration is refused with a named IAE.
 */
public class RaftNodeRegistry {
    private final ConcurrentHashMap<NodeAddress, RaftNode> nodes = new ConcurrentHashMap<>();

    /**
     * Registers a node at its wire address.
     *
     * @param raftNode the node to register (must not be null)
     * @return this registry (fluent)
     * @throws NullPointerException if {@code raftNode} is null
     * @throws IllegalArgumentException if a node is already registered at that address
     */
    public RaftNodeRegistry add(RaftNode raftNode) {
        Objects.requireNonNull(raftNode, "raftNode must not be null");
        final RaftNode existing = nodes.putIfAbsent(raftNode.getNodeAddress(), raftNode);
        if (existing != null) {
            throw new IllegalArgumentException("Node " + existing.getId() + " already registered!");
        }
        return this;
    }

    /**
     * @param raftNode the node to remove
     * @return true if a node was registered at that address and is now removed
     */
    public boolean remove(RaftNode raftNode) {
        return nodes.remove(raftNode.getNodeAddress()) != null;
    }

    /**
     * @param address the wire address to look up
     * @return the node registered at {@code address}, or null if none
     */
    public RaftNode get(NodeAddress address) {
        return nodes.get(address);
    }

    /**
     * Builds the {@link InboundDispatcher} this registry backs: a handshake for a registered
     * node is handed to {@code acceptConnection} (its outbound result is discarded — the
     * middleware only needs the completion signal), and a handshake for an unknown node is
     * rejected by closing the side (the old "unknown target" close).
     */
    public InboundDispatcher asDispatcher() {
        return (target, side) -> {
            final RaftNode node = nodes.get(target);
            if (node == null) {
                side.close();
                return CompletableFuture.completedFuture(null);
            }
            return node.acceptConnection(side).thenApply(out -> null);
        };
    }
}
