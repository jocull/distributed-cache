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
     * Builds the {@link InboundDispatcher} this registry backs: a handshake for a resolvable
     * node is handed to {@code acceptConnection} (its outbound result is discarded — the
     * middleware only needs the completion signal), and a handshake for an unresolvable
     * node is rejected by closing the side (the old "unknown target" close).
     */
    public InboundDispatcher asDispatcher() {
        return (target, side) -> {
            final RaftNode node = resolveNode(target);
            if (node == null) {
                side.close();
                return CompletableFuture.completedFuture(null);
            }
            return node.acceptConnection(side).thenApply(out -> null);
        };
    }

    /**
     * Resolves the handshake target to the registered node: an exact identity match first
     * (the fast path — the target string is one this node registered under), then a
     * <em>port</em> match. The port fallback is safe because TCP already delivered the
     * socket to this process, so the node owning that port is unambiguous: a target string
     * this node never used (a peer dialing us at a different but equivalent host, a client
     * dialing the container's published port) still reaches the right node. No match, or
     * an ambiguous port (two registered nodes on one port — a config error), resolves to
     * {@code null} so the caller closes the side instead of guessing.
     */
    private RaftNode resolveNode(NodeAddress target) {
        Objects.requireNonNull(target, "target must not be null");
        final RaftNode exact = nodes.get(target);
        if (exact != null) {
            return exact;
        }
        final Integer targetPort = portOf(target);
        if (targetPort == null) {
            return null;
        }
        RaftNode match = null;
        for (RaftNode candidate : nodes.values()) {
            final Integer candidatePort = portOf(candidate.getNodeAddress());
            if (candidatePort == null || !candidatePort.equals(targetPort)) {
                continue;
            }
            if (match != null) {
                return null; // two nodes on one port: refuse to guess
            }
            match = candidate;
        }
        return match;
    }

    /** The port of a {@code host:port} address, or null when it cannot be parsed as such. */
    private static Integer portOf(NodeAddress address) {
        final String raw = address.getAddress();
        final int sep = raw.lastIndexOf(':');
        if (sep <= 0 || sep == raw.length() - 1) {
            return null;
        }
        final String portPart = raw.substring(sep + 1).trim();
        if (portPart.isEmpty()) {
            return null;
        }
        try {
            return Integer.parseInt(portPart);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
