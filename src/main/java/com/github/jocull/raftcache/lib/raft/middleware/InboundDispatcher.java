package com.github.jocull.raftcache.lib.raft.middleware;

import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.util.concurrent.CompletableFuture;

/**
 * Routes an accepted inbound channel to the node it is addressed to.
 *
 * <p>This is the seam that lets {@link SocketChannelMiddleware} stay free of any {@code RaftNode}
 * knowledge: the middleware owns the transport and the handshake, and hands the established
 * channel to a dispatcher installed by the host. The dispatcher resolves the handshake's target
 * address to a node and installs the node's receiver (via {@code acceptConnection}) — or rejects.
 *
 * <p>Installed through {@link SocketChannelMiddleware#setInboundDispatcher(InboundDispatcher)}.
 * A middleware with no dispatcher rejects every handshake with a clean close (no ACK), which is
 * the load-bearing behavior for a client dialing an address with no node behind it.
 */
public interface InboundDispatcher {
    /**
     * Route an accepted inbound channel to its target node; complete exceptionally (or close the
     * side) to reject.
     *
     * @param target the address the handshake is addressed to (the server's own wire address)
     * @param side   the accepted {@link ChannelMiddleware.ChannelSide} to install a receiver on
     * @return a future that completes when the handoff is done (complete exceptionally, or close
     *         {@code side}, to reject — the middleware then closes the channel)
     */
    CompletableFuture<Void> dispatch(NodeAddress target, ChannelMiddleware.ChannelSide side);
}
