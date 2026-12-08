package com.github.jocull.raftcache.lib.raft.messages;

/**
 * The outcome of a failover verb (design/FAILOVER.md, 2026-12-08) — the Java mirror of
 * the proto {@code FailoverStatus} enum in {@code wire.proto}, 1:1 with it.
 * {@code INITIATED}: a follower fired its pre-vote round; the election is asynchronous
 * and the client polls for leadership. {@code ALREADY_LEADER}: the node already leads
 * (a no-op, not an error). {@code REJECTED}: a round is already in flight on that node.
 * {@code UNSPECIFIED} mirrors the proto zero value so every wire value round-trips.
 */
public enum FailoverStatus {
    UNSPECIFIED,
    INITIATED,
    ALREADY_LEADER,
    REJECTED
}
