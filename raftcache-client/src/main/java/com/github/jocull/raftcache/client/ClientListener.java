package com.github.jocull.raftcache.client;

/**
 * Observes the client's routing and retries ({@link ClientEvent}), for tracing and tools such
 * as {@code raftcache-cli -v}. Called on client threads: return quickly and don't block. An
 * exception thrown here is ignored.
 */
@FunctionalInterface
public interface ClientListener {
    void onEvent(ClientEvent event);
}
