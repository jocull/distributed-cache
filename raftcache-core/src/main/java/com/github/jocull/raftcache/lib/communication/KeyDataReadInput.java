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
 * is committed by a majority AND applied (apply-then-ack); the leader then resolves the
 * key's value in exactly the log state at this entry's index. That index is a total order
 * every replica shares, so the served value is linearizable by construction.
 *
 * <p>On the minority side of a partition the entry can never reach a majority, so the
 * read fails the client's request budget (typed timeout / no-leader) instead of serving
 * a stale local view — a failed read is the correct outcome there, not a stale one.
 */
public class KeyDataReadInput implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String key;

    public KeyDataReadInput(String key) {
        Objects.requireNonNull(key, "key");
        this.key = key;
    }

    public String getKey() {
        return key;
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
