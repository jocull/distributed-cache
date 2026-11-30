package com.github.jocull.raftcache.client;

/**
 * An operation failed. The {@link Kind} says what the application can conclude
 * (docs/CLIENT.md §8); the cause, when present, is the last attempt's failure.
 */
public final class RaftCacheException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public enum Kind {
        /** The request can never succeed; it was not applied. Not retried. */
        INVALID_REQUEST,
        /** No answer within the request timeout, and the operation did not apply. */
        UNAVAILABLE,
        /** A write may or may not have applied. Read the key, or retry if that's safe for you. */
        OUTCOME_UNKNOWN,
        /** The client was closed; the operation did not apply. */
        CLOSED,
    }

    private final Kind kind;

    public RaftCacheException(Kind kind, String message, Throwable cause) {
        super(kind + ": " + message, cause);
        this.kind = kind == null ? Kind.UNAVAILABLE : kind;
    }

    public Kind kind() {
        return kind;
    }
}
