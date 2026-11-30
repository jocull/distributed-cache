package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.proto.admin.v1.JoinResponse;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.proto.admin.v1.RemoveResponse;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsRequest;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsResponse;
import com.github.jocull.raftcache.proto.admin.v1.SnapshotResponse;
import com.github.jocull.raftcache.proto.admin.v1.StatusResponse;
import com.github.jocull.raftcache.proto.admin.v1.TransferLeadershipResponse;

import java.util.concurrent.CompletableFuture;

/**
 * What the admin API needs from a node (raftcache.admin.v1.Admin). Futures fail with
 * {@link CacheUnavailableException} the same way {@link CacheBackend}'s do; leader-only calls
 * on a follower fail with NOT_LEADER naming the leader.
 */
public interface AdminBackend {
    /** @param stateDigest also hash the state machine */
    CompletableFuture<StatusResponse> nodeStatus(boolean stateDigest);

    CompletableFuture<MembersResponse> members();

    CompletableFuture<JoinResponse> join(String nodeId, String peerAddress, String clientAddress);

    /** Completes once this node has been removed and has stopped serving. */
    CompletableFuture<Void> leave();

    CompletableFuture<RemoveResponse> remove(String nodeId);

    /** @param target a voter, or empty for the most caught-up one */
    CompletableFuture<TransferLeadershipResponse> handOverLeadership(String target);

    CompletableFuture<SnapshotResponse> snapshot();

    CompletableFuture<SetLimitsResponse> setLimits(SetLimitsRequest request);
}
