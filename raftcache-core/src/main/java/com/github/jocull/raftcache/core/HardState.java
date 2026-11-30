package com.github.jocull.raftcache.core;

/**
 * The state Raft requires to be durable before messages that depend on it are sent. Kept in
 * memory for now (docs/PLAN.md decision D1); reported so a disk store can persist it later.
 */
public record HardState(long term, String votedFor, long commit) {
}
