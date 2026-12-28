package com.github.jocull.raftcache.lib.communication;

import java.io.Serializable;
import java.util.Objects;

/**
 * A replicated "remove the TTL from key" command for the state machine.
 *
 * <p>{@link KeyDataExpireInput} sets an entry's expiration; this entry clears it
 * (the key becomes persistent, {@code NO_EXPIRY}). Like EXPIRE, PERSIST on a key
 * that is absent, already expired, or already without a TTL is a no-op in the
 * state machine -- it never resurrects a key, so replaying the entry is safe
 * under Raft.
 */
public class KeyDataPersistInput implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String key;

    public KeyDataPersistInput(String key) {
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
        KeyDataPersistInput that = (KeyDataPersistInput) o;
        return key.equals(that.key);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key);
    }

    @Override
    public String toString() {
        return "KeyDataPersistInput{" +
                "key='" + key + '\'' +
                '}';
    }
}
