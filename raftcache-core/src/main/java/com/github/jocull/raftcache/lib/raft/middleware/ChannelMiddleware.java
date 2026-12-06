package com.github.jocull.raftcache.lib.raft.middleware;

import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.util.function.Consumer;

public interface ChannelMiddleware {
    /**
     * Open a channel from {@code source} (the client identity the handshake presents) to
     * {@code targetAddress} (the peer's wire address).
     */
    ChannelSide openChannel(NodeAddress source, NodeAddress targetAddress);

    // TODO: Do we really need this interface? It doesn't appear useful yet.
    interface ChannelPair {
        ChannelSide getLeft();
        ChannelSide getRight();
    }

    interface ChannelSide {
        NodeAddress getAddress();
        void send(Object message);
        void setReceiver(Consumer<Object> receiver);

        /**
         * Tears this side down: further sends/receives are dropped, and the peer side stops
         * delivering. Idempotent.
         */
        void close();

        /**
         * True once this side's transport is dead: the peer has closed the connection (reader
         * EOF), the socket is closed, or a writer failure has marked the connection down.
         * Sends after this point are dropped silently by the implementation, so callers that
         * would otherwise keep retrying through this side (e.g. a raft leader's per-tick send
         * loop) can detect the condition and route their traffic to a live connection or
         * evict this one, instead of wedging behind a channel that can never deliver.
         * Default false: in-memory channels (PassThru) and test stubs have no transport to
         * die, so they always report live.
         */
        default boolean isDead() {
            return false;
        }
    }
}
