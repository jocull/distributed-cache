package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.topology.NodeAddress;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

public interface NodeCommunicationState {
    String getRemoteNodeId();

    void setRemoteNodeId(String remoteNodeId);

    NodeAddress getRemoteNodeAddress();

    TermIndex getTermIndex();

    void setTermIndex(TermIndex termIndex);

    Instant getLastEntriesSent();

    void setLastEntriesSent(Instant lastEntriesSent);

    Instant getLastEntriesAcknowledged();

    void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged);

    default boolean shouldSendNextEntries(int heartbeatMillis) {
        // must have received after last send
        if (getLastEntriesAcknowledged().isAfter(getLastEntriesSent())) {
            return true;
        }

        // ...OR last send must be < now - heartbeat millis
        final Instant heartbeatLimit = getLastEntriesSent().plus(heartbeatMillis, ChronoUnit.MILLIS);
        if (Instant.now().isAfter(heartbeatLimit)) {
            return true;
        }

        return false;
    }

    /**
     * True once this connection's underlying transport is dead (peer EOF, closed socket, or a
     * writer failure). A dead connection still appears in the node's connection list and still
     * passes the ack/heartbeat gates above -- its sends are simply dropped silently by the
     * channel implementation -- so callers iterating the list (the leader's per-tick send loop
     * in particular) must check this BEFORE acting, and evict the dead entries, or they will
     * keep spending their send budget on a channel that can never deliver.
     * Default false: interface stubs in tests (and other implementations without a transport)
     * always report live, preserving the pre-fix behavior exactly.
     */
    default boolean isDead() {
        return false;
    }

    /**
     * True if this connection's peer is a live COMMIT WITNESS as of {@code now}: reachable and
     * acknowledging recently, so the log tail it last reported (see {@link #getTermIndex()})
     * is trustworthy evidence that the entries up to that tail are actually replicated and will
     * survive. A dead connection (peer EOF'd) and a wedged one (half-open TCP, frozen process)
     * both keep their last-reported tail in the leader's connection list; counting either
     * toward the commit quorum could commit entries held only by the leader plus a peer that
     * is gone -- the tail was real when it was reported, but it is no longer backed by a live
     * quorum. Callers pass {@code now} so the check stays deterministic and testable.
     * Default true: interface stubs in tests (and other implementations without a transport)
     * always report live, preserving the pre-fix behavior exactly (same precedent as isDead()).
     */
    default boolean isCommitWitness(Instant now) {
        return true;
    }

    /**
     * True when this connection's peer can no longer deliver — either its transport is dead
     * (see {@link #isDead()}) or it was healthy (it has acknowledged) and then went silent beyond
     * a bounded not-live period (the "limbo" shape: kernel retransmit limbo / a healed network
     * split, where writes are accepted by the kernel, never delivered, and no error is ever
     * surfaced, so {@code isDead()} stays false for the life of the channel).
     *
     * <p>This generalizes {@link #isCommitWitness(Instant)}: the witness window (200 ms) is
     * tuned for the commit-quorum role, while the not-live period (seconds-scale, see
     * {@code NodeConnectionOutboundImpl}) is tuned for the RECONNECTION role — large enough
     * that a healthy pair flapping on a GC pause is never flagged, small enough that a healed
     * split converges in a bounded time. Callers pass {@code now} so the check stays
     * deterministic and testable.
     *
     * <p>Default false: interface stubs in tests (and other implementations without a
     * transport) always report live, preserving the pre-fix behavior exactly (same precedent as
     * {@link #isDead()} and {@link #isCommitWitness(Instant)}).
     */
    default boolean notLive(Instant now) {
        return false;
    }

    /**
     * The furthest (term,index) at which the LEADER has verified this peer actually holds its
     * entries — a position the leader checked against its own log (a success ack reporting a
     * tail the leader contains, or a completed snapshot install up to the boundary). It starts
     * at the epoch and is only ever advanced forward. This — not {@link #getTermIndex()}, the
     * peer's SELF-REPORTED tail — is what the commit quorum counts: a divergent follower's
     * self-reported tail can sit at an index the leader also holds but under a CONFLICTING
     * term, and term-first ordering sorts it straight into the quorum minimum, committing an
     * entry the live quorum never held (lost on failover: the endurance-hot WGL, 2026-12-13).
     * A witness counted at a verified position holds the leader's entry at that index, because
     * it accepted it (exact (term,index) match is idempotent; a conflicting accept truncates
     * first) — the same honest-follower premise the stored-tail adoption already rests on.
     * Default epoch: interface stubs in tests (and other implementations without a transport)
     * start unverified — sorting to the bottom of the commit quorum, exactly like a fresh
     * production connection — and move only when the leader's verification path advances them
     * (same precedent as {@link #isDead()} and {@link #isCommitWitness(Instant)}).
     */
    default TermIndex getVerifiedMatchIndex() {
        return TermIndex.EPOCH;
    }

    /**
     * See {@link #getVerifiedMatchIndex()}. Default is a no-op: implementations the leader does
     * not verify (plain test stubs) simply stay at the epoch, fail-closed. Implementations that
     * model a verified peer (the production connection, and the test stubs that intentionally
     * mirror the leader's book-keeping) enforce forward-only advancement.
     */
    default void setVerifiedMatchIndex(TermIndex verifiedMatchIndex) {
    }
}
