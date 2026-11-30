package com.github.jocull.raftcache.core;

/** Thrown when the leader cannot accept a request right now. Safe to retry later. */
public class ProposalDroppedException extends RuntimeException {
    public ProposalDroppedException(String message) {
        super(message);
    }
}
