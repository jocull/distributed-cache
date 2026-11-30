package com.github.jocull.raftcache.transport;

import java.util.Objects;

/** Why a node can't serve a request right now (docs/PROTOCOL.md, "Errors in the client protocol"). */
public final class CacheUnavailableException extends RuntimeException {
    public enum Code {
        /** Another node leads; {@link #leaderId()} names it when known. */
        NOT_LEADER,
        /** No leader is known right now. */
        NO_LEADER,
        /** Backpressure: too much uncommitted work. */
        OVERLOADED,
        /** The request can never succeed as sent. */
        INVALID_REQUEST,
        /** The node is stopping. */
        SHUTTING_DOWN,
        /**
         * The write was proposed but this node can no longer tell whether it applied (its entry
         * was overwritten by a new leader, or covered by an installed snapshot). Retry with the
         * same session and sequence number.
         */
        OUTCOME_UNKNOWN,
    }

    private final Code code;
    private final String leaderId;
    private final String leaderAddress;

    public CacheUnavailableException(Code code, String message) {
        this(code, message, null, null);
    }

    public CacheUnavailableException(Code code, String message, String leaderId, String leaderAddress) {
        super(message, null, false, false);
        this.code = Objects.requireNonNull(code);
        this.leaderId = leaderId;
        this.leaderAddress = leaderAddress;
    }

    public Code code() {
        return code;
    }

    /** The leader's id, or null. */
    public String leaderId() {
        return leaderId;
    }

    /** The leader's client address, or null. */
    public String leaderAddress() {
        return leaderAddress;
    }
}
