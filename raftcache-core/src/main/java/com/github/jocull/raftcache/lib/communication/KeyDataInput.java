package com.github.jocull.raftcache.lib.communication;

import java.io.Serializable;
import java.util.Map;
import java.util.Objects;

public class KeyDataInput implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String key;
    private final Map<String, byte[]> data;
    // IDEMPOTENCY (BUG-2, 2026-12-10): a client-generated token identifying ONE
    // logical write. Null == "no token" (legacy / non-idempotent callers). A client
    // that retries the same logical write re-sends the SAME token; the state machine
    // suppresses a put whose token it has already applied, so a retry can never
    // re-order the key past an intervening write.
    private final String idempotencyToken;

    public KeyDataInput(String key, Map<String, byte[]> data) {
        this(key, data, null);
    }

    public KeyDataInput(String key, Map<String, byte[]> data, String idempotencyToken) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(data, "data");

        this.key = key;
        this.data = Map.copyOf(data); // Immutable!
        this.idempotencyToken = idempotencyToken; // null allowed
    }

    public String getKey() {
        return key;
    }

    public Map<String, byte[]> getData() {
        return data;
    }

    /**
     * The idempotency token for this logical write, or {@code null} if the caller did not
     * supply one (a non-idempotent put — retried, it is applied again).
     */
    public String getIdempotencyToken() {
        return idempotencyToken;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        KeyDataInput payload = (KeyDataInput) o;
        return key.equals(payload.key) && data.equals(payload.data)
                && Objects.equals(idempotencyToken, payload.idempotencyToken);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, data, idempotencyToken);
    }

    @Override
    public String toString() {
        return "KeyPayload{" +
                "key='" + key + '\'' +
                ", data=" + data +
                ", idempotencyToken='" + idempotencyToken + '\'' +
                '}';
    }
}
