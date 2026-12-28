package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.messages.*;

import java.util.concurrent.CompletableFuture;

public interface NodeCommunicationSender {
    void sendIntroduction(Introduction introduction);

    void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology);

    CompletableFuture<StateResponse> sendStateRequest(StateRequest stateRequest);

    void sendStateResponse(StateResponse stateResponse);

    void sendVoteRequest(VoteRequest voteRequest);

    void sendVoteResponse(VoteResponse voteResponse);

    void sendPreVoteRequest(PreVoteRequest preVoteRequest);

    void sendPreVoteResponse(PreVoteResponse preVoteResponse);

    void sendAppendEntries(AppendEntries appendEntries);

    void sendAcknowledgeEntries(AcknowledgeEntries acknowledgeEntries);

    void sendInstallSnapshot(InstallSnapshot installSnapshot);

    void sendInstallSnapshotResponse(InstallSnapshotResponse installSnapshotResponse);

    // Client B §3.3 (2026-11-25): the client verb set — correlated sends (the request
    // future is completed by the matching reply frame) plus the void reply senders.
    CompletableFuture<CacheWriteResponse> sendCachePut(CachePutRequest request);

    CompletableFuture<CacheWriteResponse> sendCacheDelete(CacheDeleteRequest request);

    CompletableFuture<CacheWriteResponse> sendCacheExpire(CacheExpireRequest request);

    // Default so test doubles that only exercise raft verbs still compile; the
    // production outbound overrides it with the correlated send.
    default CompletableFuture<CacheWriteResponse> sendCachePersist(CachePersistRequest request) {
        throw new UnsupportedOperationException("sendCachePersist is not implemented by this sender");
    }

    // FLUSHALL (2026-12-07): the replicated flush verb.
    CompletableFuture<CacheWriteResponse> sendCacheFlush(CacheFlushRequest request);

    CompletableFuture<CacheReadResponse> sendCacheRead(CacheReadRequest request);

    // Default so test doubles that only exercise raft verbs still compile; the
    // production outbound overrides it with the correlated send.
    default CompletableFuture<CacheTtlResponse> sendCacheTtl(CacheTtlRequest request) {
        throw new UnsupportedOperationException("sendCacheTtl is not implemented by this sender");
    }

    default void sendCacheTtlResponse(CacheTtlResponse response) {
        throw new UnsupportedOperationException("sendCacheTtlResponse is not implemented by this sender");
    }

    // KEYS/SCAN defaults, like the TTL pair: test doubles compile, production overrides.
    default CompletableFuture<CacheKeysResponse> sendCacheKeys(CacheKeysRequest request) {
        throw new UnsupportedOperationException("sendCacheKeys is not implemented by this sender");
    }

    default void sendCacheKeysResponse(CacheKeysResponse response) {
        throw new UnsupportedOperationException("sendCacheKeysResponse is not implemented by this sender");
    }

    default CompletableFuture<CacheScanResponse> sendCacheScan(CacheScanRequest request) {
        throw new UnsupportedOperationException("sendCacheScan is not implemented by this sender");
    }

    default void sendCacheScanResponse(CacheScanResponse response) {
        throw new UnsupportedOperationException("sendCacheScanResponse is not implemented by this sender");
    }

    void sendCacheWriteResponse(CacheWriteResponse response);

    void sendCacheReadResponse(CacheReadResponse response);

    // FAILOVER (2026-12-08, design/FAILOVER.md): operator-initiated leader handover.
    CompletableFuture<FailoverResponse> sendFailoverRequest(FailoverRequest request);

    void sendFailoverResponse(FailoverResponse response);

    // LEADER-CATCHUP (2026-12-21, LEADER-CATCHUP-SPEC.md): the takeover catch-up's
    // missing committed prefix — the leader asks, the holder serves (read-only).
    CompletableFuture<LogFetchResponse> sendLogFetchRequest(LogFetchRequest request);

    void sendLogFetchResponse(LogFetchResponse response);
}
