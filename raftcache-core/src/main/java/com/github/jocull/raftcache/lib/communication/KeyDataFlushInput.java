package com.github.jocull.raftcache.lib.communication;

import java.io.Serializable;

/**
 * A replicated "flush all" command for the state machine.
 *
 * <p>{@link KeyDataInput} models a PUT, {@link KeyDataDeleteInput} a DELETE and
 * {@link KeyDataExpireInput} an EXPIRE; this entry models a FLUSHALL. It carries
 * nothing at all -- the state machine needs no key, no data, no TTL to clear
 * itself, so the payload is an empty marker (the same as an empty
 * {@code KeyDataFlushInput} on the wire; see {@code design/FLUSHALL.md}).
 *
 * <p>Flushing an already-empty state machine is a no-op in the state machine
 * ({@link com.github.jocull.raftcache.lib.data.PartitionMap#flush()} on an empty
 * map clears nothing) -- so replaying the same entry, or applying it on several
 * nodes that share a bus, is idempotent and safe under Raft.
 */
public class KeyDataFlushInput implements Serializable {
    private static final long serialVersionUID = 1L;

    // An empty marker: every instance carries nothing, so every instance is equal to
    // every other (the same value a wire round-trip produces, like the sibling entries).
    @Override
    public boolean equals(Object o) {
        return o instanceof KeyDataFlushInput;
    }

    @Override
    public int hashCode() {
        return 0;
    }

    @Override
    public String toString() {
        return "KeyDataFlushInput{}";
    }
}
