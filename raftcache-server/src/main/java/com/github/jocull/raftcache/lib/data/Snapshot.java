package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.raft.CoordinatedSnapshot;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * An immutable state-machine snapshot: the complete key/value state captured at a
 * state-machine event, bound to the term and index of that event.
 *
 * <p>Entries carry the value's {@link DataVersion} -- version counter and absolute
 * expiration -- not a client-facing read view, so replaying a snapshot on another node
 * restores both the data and its remaining TTL, and subsequent writes continue the
 * version-counter sequence ({@link DataVersion#getVersion() versions are not the key's
 * value}; they order state-machine writes).
 *
 * <p>Stage 1 (SNAPSHOTS.md) is capture/replace only: no wire form. Stages 3-6 add the
 * {@code InstallSnapshot} message; the boundary (term, index) here is exactly what that
 * message carries (Raft §7: {@code lastIncludedIndex}/{@code lastIncludedTerm}).
 *
 * <p>The entries map is a detached copy; entries themselves ({@link DataVersion}) are
 * already immutable with a detached data map.
 *
 * <p>G8 (APPLIED-STATE CONSISTENCY, 2026-12-15) adds the ORDER records the
 * {@code (I-APPLY)} invariant needs on the adopting side: the EFFECT each applied
 * token wrote ({@link #tokenEffects()}), the version of the last mutation per key
 * ({@link #keyMutationVersions()}), and the last flush marker
 * ({@link #lastFlushVersion()}). With them, the adopter can decide for every carried
 * token whether its effect is still in the data or was superseded -- and materialize
 * a carried effect that is MISSING and NOT superseded (the run-4 wound: token present,
 * data absent) instead of suppressing its retry stale.
 *
 * @param term             term of the last log entry applied when the snapshot was taken (0 if none)
 * @param index            index of that entry, i.e. the last applied index (0 if none -- log indices start at 1)
 * @param entries          key -> value with version and expiration, at the moment of capture
 * @param appliedWriteTokens idempotency tokens of the writes already applied at the moment of
 *                           capture (BUG-2, 2026-12-10): a retried duplicate of one of these
 *                           must stay a no-op on the adopting node, so the set rides the
 *                           snapshot or post-snapshot nodes diverge on a retried write
 * @param tokenEffects     G8: token -> the EFFECT the applied write recorded (key, exact
 *                           data, stamped version) -- the carrier the (I-SUPPRESS) guard
 *                           and the adopt-time reconciliation decide against
 * @param keyMutationVersions G8: key -> the version of the last mutation (put/delete/expire)
 *                           of that key at the moment of capture -- the "a later
 *                           mutation superseded the effect" side of the guard
 * @param lastFlushVersion G8: the flush marker at the moment of capture (the version
 *                           just past the counter; a flush consumes no version) -- a flush
 *                           after an effect is a superseding mutation too
 */
public record Snapshot(long term, long index, Map<String, DataVersion> entries, Set<String> appliedWriteTokens,
                       Map<String, TokenEffect> tokenEffects, Map<String, Long> keyMutationVersions, long lastFlushVersion)
        implements Serializable, CoordinatedSnapshot {
    // 3L (was 2L): the G8 components (tokenEffects / keyMutationVersions /
    // lastFlushVersion) are new. A 2L payload is the pre-G8 shape (a token set
    // WITHOUT its effects): JDK deserialization leaves the new components at their
    // defaults and the compact constructor normalizes them to empty/0 -- a token
    // whose effect is not recorded is undecidable, and the documented safe
    // direction is the re-apply (spec §5: never suppress a write whose effect is
    // missing). Same-version clusters always carry the records (captureState
    // includes them).
    private static final long serialVersionUID = 3L;

    public Snapshot {
        if (entries == null) {
            throw new NullPointerException("entries must not be null");
        }
        if (term < 0) {
            throw new IllegalArgumentException("term must be >= 0");
        }
        if (index < 0) {
            throw new IllegalArgumentException("index must be >= 0");
        }
        if (lastFlushVersion < 0) {
            throw new IllegalArgumentException("lastFlushVersion must be >= 0");
        }
        entries = Collections.unmodifiableMap(new LinkedHashMap<>(entries));
        // JDK serialization (the InstallSnapshot payload path) bypasses this
        // constructor, so a bypassed instance can carry a null set; normalize it
        // so callers never see null from appliedWriteTokens().
        appliedWriteTokens = (appliedWriteTokens == null)
                ? Collections.emptySet()
                : Collections.unmodifiableSet(new LinkedHashSet<>(appliedWriteTokens));
        tokenEffects = (tokenEffects == null)
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(tokenEffects));
        keyMutationVersions = (keyMutationVersions == null)
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(keyMutationVersions));
    }

    /**
     * Convenience for capture/restore paths predating token tracking (BUG-2, 2026-12-10):
     * the token set is empty, so nothing is suppressed on adoption from such a payload.
     */
    public Snapshot(long term, long index, Map<String, DataVersion> entries) {
        this(term, index, entries, Set.of());
    }

    /**
     * The pre-G8 shape (BUG-2, 2026-12-10): the token set rides, the effect records
     * are absent. A token from such a payload is undecidable on the adopting side --
     * the (I-SUPPRESS) guard takes the safe direction (re-apply) for it.
     */
    public Snapshot(long term, long index, Map<String, DataVersion> entries, Set<String> appliedWriteTokens) {
        this(term, index, entries, appliedWriteTokens, Map.of(), Map.of(), 0L);
    }

    /** The value (with version and expiration) captured for {@code key}, if any. */
    public DataVersion entry(String key) {
        return entries.get(key);
    }

    /** Number of keys captured. Zero is legal (a fully-compacted state machine). */
    public int size() {
        return entries.size();
    }

    /**
     * This snapshot rebound to a different boundary -- the sender leader's
     * {@code lastIncludedTerm}/{@code lastIncludedIndex} as the adopting node's
     * install message carries it (Raft §7), keeping the payload and ALL of its
     * records (data, token set, effects, order) attached to the event's
     * authoritative coordinates.
     */
    public Snapshot rebind(long term, long index) {
        return new Snapshot(term, index, entries, appliedWriteTokens, tokenEffects, keyMutationVersions, lastFlushVersion);
    }
}
