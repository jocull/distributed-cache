package com.github.jocull.raftcache.lib.communication;

import java.io.Serializable;
import java.util.Objects;

/**
 * A replicated "read key" command for the state machine (JEPSEN.md §6, 2026-12-09 —
 * reads-via-Raft).
 *
 * <p>{@link KeyDataInput} models a PUT and {@link KeyDataDeleteInput} a DELETE; this entry
 * models a READ. The state machine mutates <em>nothing</em> for it (there is nothing to
 * apply), but it consumes a log index — which is the whole point. The leader submits it
 * through the ordinary commit path, and the client's future completes only once the entry
 * is committed by a majority AND applied (apply-then-ack).
 *
 * <p>The served value is pinned to this entry's position (KILL-LEADER-POSTMORTEM-2026-12-09):
 * the state machine captures the key's value at the instant THIS entry is applied — every
 * lower-index entry already applied, no higher-index one yet — and stashes it in
 * {@link #servedValue}. The leader's reply serves that captured value, never the live map
 * sampled at ack time (by then a write at a HIGHER index from the same committed batch may
 * already be applied, and serving it would leak a later write into an earlier read).
 * Because the entry's index is a total order every replica shares, the served value is
 * exactly the log state at the read's position, and is linearizable by construction.
 *
 * <p>On the minority side of a partition the entry can never reach a majority, so the
 * read fails the client's request budget (typed timeout / no-leader) instead of serving
 * a stale local view — a failed read is the correct outcome there, not a stale one.
 */
public class KeyDataReadInput implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String key;

    // READ-VALUE-PIN (KILL-LEADER-POSTMORTEM-2026-12-09): the value served for this
    // read, captured by the state-machine bridge at the instant this entry is applied
    // and stashed here for the leader's reply. Transient: it is a per-node apply
    // artifact, never part of the wire payload (a follower's deserialized copy captures
    // its own on its own apply). Volatile: written on the commit publisher's thread,
    // read later from the client-future callback thread.
    private transient volatile KeyDataOutput servedValue;
    // Set after servedValue so a reader that sees this flag (via the client-future
    // completion chain) has also seen the value write.
    private transient volatile boolean servedValueCaptured;

    public KeyDataReadInput(String key) {
        Objects.requireNonNull(key, "key");
        this.key = key;
    }

    public String getKey() {
        return key;
    }

    /**
     * The value the state machine captured at this entry's apply position, or
     * {@code null} if the key was absent there (a "not found" is a captured value too:
     * the state at the read's index, not the live map at ack time).
     */
    public KeyDataOutput getServedValue() {
        return servedValue;
    }

    /**
     * Whether {@link #setServedValue} ran on this node — i.e., whether this entry's
     * apply position has pinned a value at all. Distinct from {@link #getServedValue()}
     * being {@code null}, which is itself a legitimate capture ("the key was absent at
     * this index").
     */
    public boolean hasServedValue() {
        return servedValueCaptured;
    }

    /**
     * Sets the value captured at this entry's apply position. Called by the state
     * machine while applying this entry; never set across the wire.
     */
    public void setServedValue(KeyDataOutput servedValue) {
        this.servedValue = servedValue;
        this.servedValueCaptured = true;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        KeyDataReadInput payload = (KeyDataReadInput) o;
        return key.equals(payload.key);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key);
    }

    @Override
    public String toString() {
        return "KeyDataReadInput{" +
                "key='" + key + '\'' +
                '}';
    }
}
