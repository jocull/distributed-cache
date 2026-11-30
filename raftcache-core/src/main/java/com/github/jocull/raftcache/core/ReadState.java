package com.github.jocull.raftcache.core;

/**
 * A confirmed linearizable read (ReadIndex, thesis §6.4): once the state machine has applied
 * {@code index}, the read identified by {@code requestId} may be served from local state.
 */
public record ReadState(long requestId, long index) {
}
