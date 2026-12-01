package com.github.jocull.raftcache.client;

/**
 * Something the client did while routing and retrying (docs/CLIENT.md §3 to §6), for a
 * {@link ClientListener}. Events describe; they never change what the client does.
 */
public sealed interface ClientEvent {
    /**
     * A round of topology queries ended.
     *
     * @param clusterId     the cluster id from the answer used, empty if none answered
     * @param leaderId      the leader that answer named, empty if none
     * @param leaderAddress that leader's client address, empty if none
     * @param term          the answer's term, 0 if none
     * @param members       how many members the answer listed
     * @param answered      how many addresses answered
     * @param asked         how many addresses were asked
     * @param background    true for a periodic refresh, false for a rediscovery an operation waits on
     */
    record Discovered(String clusterId, String leaderId, String leaderAddress, long term, int members, int answered,
                      int asked, boolean background) implements ClientEvent {
    }

    /** The leader guess was dropped after {@code address} failed in a way that says it may not lead. */
    record LeaderLost(String address, String reason) implements ClientEvent {
    }

    /**
     * One attempt of an operation ended.
     *
     * @param operation the operation, e.g. {@code Get}, {@code Put}, {@code TransferLeadership}
     * @param target    the address it went to (as advertised, before any address mapping)
     * @param outcome   {@code ok}, or the failure: status code, error code and description
     * @param micros    how long the attempt took
     */
    record Attempt(String operation, String target, String outcome, long micros) implements ClientEvent {
    }

    /** A node answered NOT_LEADER naming the leader; the next attempt goes there. */
    record Redirected(String operation, String from, String leaderId, String to) implements ClientEvent {
    }

    /** The operation waits {@code millis} before its next attempt, because of {@code reason}. */
    record BackingOff(String operation, long millis, String reason) implements ClientEvent {
    }

    /** A session was registered (docs/CLIENT.md §6). */
    record SessionOpened(long sessionId) implements ClientEvent {
    }

    /** A session was dropped: the cluster expired it, or its state became unknown. */
    record SessionDropped(long sessionId, String reason) implements ClientEvent {
    }
}
