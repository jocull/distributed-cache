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
     * Records that the LEADER is actively streaming a snapshot install to this peer as of
     * {@code now} (see {@link #isCatchingUp(Instant)}). The leader calls it when a transfer
     * starts and on every in-flight chunk reply — a reply is proof the follower is alive and
     * responsive (the follower side of the same exchange).
     * Default is a no-op: interface stubs in tests (and other implementations) simply never
     * catch up, preserving the pre-fix behavior exactly (same precedent as {@link #isDead()}
     * and {@link #isCommitWitness(Instant)}).
     */
    default void noteSnapshotInstallActivity(Instant now) {
    }

    /**
     * True while this peer is actively CATCHING UP through a snapshot install as of
     * {@code now}: the leader stamped install activity (see {@link #noteSnapshotInstallActivity(Instant)})
     * within the catch-up window, and the transport is not dead.
     *
     * <p>Why the witness gate must not misread this as dead: a follower that just reconnected
     * (or reattached after a split) is BEHIND — it is installing a snapshot and replaying,
     * acking on a chunk-reply cadence (seconds-scale pacing), not the 50 ms heartbeat cadence
     * {@link #isCommitWitness(Instant)}'s window is tuned for. The one "acked recently"
     * signal reads that slowness as "not alive" and kicks a live, progressing peer out of the
     * commit quorum — with the peer's verified position excluded, the leader can no longer
     * reach its majority and the cluster tears itself apart in elections (the 2026-12-17
     * two-kill-storm RED: "Witness node-3 is not live (last ack 213 ms ago) - excluding"
     * directly after "Follower node-3 installed to 16545 - resuming appends"). A peer the
     * leader is literally exchanging bytes with is, by construction, alive: counting it is
     * safe because the commit quorum counts its VERIFIED position (a real position of the
     * leader's own log, or the epoch, which merely caps the commit), never its self-reported
     * tail.
     *
     * <p>The stamp decays: a WEDGED peer (half-open TCP, frozen process) stops replying, its
     * last activity goes stale, and it is excluded exactly as before once the window lapses —
     * bug #2's dead/wedged-peer protection is preserved for peers that are NOT advancing.
     * Callers pass {@code now} so the check stays deterministic and testable.
     *
     * <p>Default false: interface stubs in tests always report "not catching up", preserving
     * the pre-fix behavior exactly (same precedent as {@link #isDead()} and
     * {@link #isCommitWitness(Instant)}).
     */
    default boolean isCatchingUp(Instant now) {
        return false;
    }

    /**
     * Rate-limits the "Witness … is not live — excluding from commit quorum" WARN the
     * leader's commit-quorum projection emits when it excludes this peer: {@code true} on
     * the FIRST exclusion of an episode (one warn per not-live transition, spec §8.7) and
     * again after the implementation's re-warn period (the periodic re-warn — a split can
     * last 28+ minutes and the exclusion must stay visible, not go silent), {@code false}
     * in between (the exclusion itself is applied regardless — this gates ONLY the log
     * line, never the quorum decision). The defect-#8 run's 28-minute split produced a
     * per-tick (~50 ms) WARN flood per excluded witness; this is the spec §8.7
     * "rate-limited logging, not per-tick" requirement.
     *
     * <p>The caller invokes this once per exclusion of this connection per tick, on the
     * node executor (the leader's commit path), so the stamp it maintains needs no
     * synchronization beyond the other stamps on the connection.
     *
     * <p>Default true: interface stubs in tests (and other implementations without a
     * transport) keep the pre-rate-limit per-exclusion logging exactly, preserving the
     * pre-fix behavior (same precedent as {@link #isDead()} and {@link #isCommitWitness(Instant)}).
     */
    default boolean shouldWarnWitnessExclusion(Instant now) {
        return true;
    }

    /**
     * True when this connection's peer can no longer deliver — its transport is dead
     * (see {@link #isDead()}); it was healthy (it has acknowledged) and then went silent beyond
     * a bounded not-live period (the "limbo" shape: kernel retransmit limbo / a healed network
     * split, where writes are accepted by the kernel, never delivered, and no error is ever
     * surfaced, so {@code isDead()} stays false for the life of the channel); or it is a STUCK
     * handshake (see {@link #isStuckHandshake(Instant)}) — a re-dial that landed while the peer
     * was half-open, whose Introduction/announce never completed, that the send loop skips
     * (unbound) and that would otherwise count as "usable" and block the pair's next re-dial
     * forever.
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
     * True when this connection is a STUCK handshake: the dialer sent its Introduction on it
     * but the pair never bound (the peer was half-open or partitioned — the Introduction or
     * the announce reply was dropped, so the bind ran on neither side). Such a link can never
     * deliver raft messages (the send loop skips unbound connections) yet is not dead, so
     * without this it would sit in the connection list indefinitely, count as "usable" and
     * block the pair's next re-dial — a partitioned old leader that never hears the new term
     * (the A4 half-open re-dial shape: re-dial during the seal, heal, split-brain).
     *
     * <p>In-flight handshakes are protected: a healthy bind completes in well under the
     * not-live period (one round trip), so only a handshake stalled BEYOND it is stuck —
     * the same seconds-scale window as the limbo case. Callers pass {@code now} so the
     * check stays deterministic and testable.
     *
     * <p>Default false: interface stubs in tests (and the unbound B4 wire clients, which
     * never send an Introduction) are never stuck — same precedent as {@link #notLive(Instant)}.
     */
    default boolean isStuckHandshake(Instant now) {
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
