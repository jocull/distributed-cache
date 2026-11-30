package com.github.jocull.raftcache.core;

/** Thrown when a request needs the leader. {@code leaderHint} may be null. */
public class NotLeaderException extends RuntimeException {
    private final String leaderHint;

    public NotLeaderException(String leaderHint) {
        super("not the leader; leader hint: " + leaderHint);
        this.leaderHint = leaderHint;
    }

    public String leaderHint() {
        return leaderHint;
    }
}
