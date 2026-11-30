package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.core.Message;

/**
 * Carries Raft messages between nodes. Delivery is best effort: messages may be lost,
 * duplicated or reordered, which Raft tolerates. A transport that cannot keep up drops
 * messages instead of queueing without bound.
 */
public interface PeerTransport extends AutoCloseable {
    /** Sends {@code m} to {@code m.to()} if possible. Never blocks; may drop. */
    void send(Message m);

    /** Where to reach {@code nodeId} (host:port). Replaces any earlier address. */
    void setPeerAddress(String nodeId, String hostPort);

    /** Stops listening and closes every connection. */
    @Override
    void close();
}
