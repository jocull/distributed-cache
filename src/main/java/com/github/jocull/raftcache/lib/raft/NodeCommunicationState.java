package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

public interface NodeCommunicationState {
    String getRemoteNodeId();

    void setRemoteNodeId(String remoteNodeId);

    NodeAddress getRemoteNodeAddress();

    TermIndex getTermIndex();

    void setTermIndex(TermIndex termIndex);

    Instant getLastEntriesSent();

    void setLastEntriesSent(Instant lastEntriesSent);

    Instant getLastEntriesAcknowledged();

    void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged);

    default boolean shouldSendNextEntries(int heartbeatMillis) {
        // must have received after last send
        if (getLastEntriesAcknowledged().isAfter(getLastEntriesSent())) {
            return true;
        }

        // ...OR last send must be < now - heartbeat millis
        final Instant heartbeatLimit = getLastEntriesSent().plus(heartbeatMillis, ChronoUnit.MILLIS);
        if (Instant.now().isAfter(heartbeatLimit)) {
            return true;
        }

        return false;
    }

    /**
     * True once this connection's underlying transport is dead (peer EOF, closed socket, or a
     * writer failure). A dead connection still appears in the node's connection list and still
     * passes the ack/heartbeat gates above -- its sends are simply dropped silently by the
     * channel implementation -- so callers iterating the list (the leader's per-tick send loop
     * in particular) must check this BEFORE acting, and evict the dead entries, or they will
     * keep spending their send budget on a channel that can never deliver.
     * Default false: interface stubs in tests (and other implementations without a transport)
     * always report live, preserving the pre-fix behavior exactly.
     */
    default boolean isDead() {
        return false;
    }
}
