package com.github.jocull.raftcache.lib.raft.messages;

/**
 * One half of a membership change (MEMBERSHIP Stage 1): the client verb and the
 * replicated log entry are the same frame — {@code ClusterJoinRequest} — and this
 * enum is which half it performs. {@code JOIN} adds the named member (its address
 * must ride with it); {@code LEAVE} removes it. OQ-1 = (b) keeps changes to a
 * single member at a time, so one frame always names exactly one member.
 * {@code UNSPECIFIED} mirrors the proto zero value so every wire value round-trips
 * 1:1; a well-formed frame always carries {@code JOIN} or {@code LEAVE}
 * ({@code wire.proto} {@code ClusterOperation} enum).
 */
public enum ClusterOperation {
    UNSPECIFIED,
    JOIN,
    LEAVE
}
