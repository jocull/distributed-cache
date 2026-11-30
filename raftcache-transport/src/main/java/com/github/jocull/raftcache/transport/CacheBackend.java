package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.cache.CacheCommand;
import com.github.jocull.raftcache.cache.CacheResult;
import com.github.jocull.raftcache.cache.CacheValue;
import com.github.jocull.raftcache.proto.client.v1.TopologyResponse;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * What the client API needs from a node. Futures fail with {@link CacheUnavailableException}
 * for routing and availability problems; application outcomes are {@link CacheResult}s.
 */
public interface CacheBackend {
    /** A linearizable read of {@code key}. */
    CompletableFuture<Optional<CacheValue>> read(String key);

    /** Replicates {@code command} (a Put, Delete or RegisterSession) and returns its result. */
    CompletableFuture<CacheResult> write(CacheCommand command);

    /** This node's view of the cluster, for client discovery. */
    CompletableFuture<TopologyResponse> topology();
}
