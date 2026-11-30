package com.github.jocull.raftcache.core;

/**
 * Where a proposal landed. It succeeded if and only if the entry applied at {@code index} has
 * this {@code term}; any other term at that index means it was discarded.
 */
public record Proposal(long index, long term) {
}
