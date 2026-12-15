package com.github.jocull.raftcache.lib.data;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * G8 (APPLIED-STATE CONSISTENCY, 2026-12-15): the recorded EFFECT of one applied
 * idempotency token — the key it writes, the exact data it wrote, and the
 * state-machine version stamped when it was applied.
 *
 * <p>The token is a property of the <em>logical</em> write; the effect is what the
 * state machine actually did (G8 spec §5: "I-SUPPRESS is about the effect"). A token
 * WITHOUT its effect record (the pre-G8 snapshot shape, or a state the record was lost
 * from) is undecidable: neither "the data reflects it" nor "a later mutation
 * superseded it" can be proven, and the documented safe direction is the re-apply —
 * a redundant, idempotent apply at worst — never suppressing a write whose effect is
 * missing (that suppression is the run-4 wound: token present, data absent).
 *
 * <p>Immutable; the data map is a detached copy — the producer may keep mutating (or
 * clear) its own map after construction, and the recorded effect is unaffected
 * (the {@link DataVersion} convention).
 */
public record TokenEffect(String key, Map<String, byte[]> data, long version) implements Serializable {
    private static final long serialVersionUID = 1L;

    public TokenEffect {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(data, "data");
        if (version < 0) {
            throw new IllegalArgumentException("version must be >= 0");
        }
        final Map<String, byte[]> copy = new LinkedHashMap<>(data.size());
        for (final Map.Entry<String, byte[]> entry : data.entrySet()) {
            if (entry.getKey() == null) {
                throw new IllegalArgumentException("field key must not be null");
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException("field data must not be null");
            }
            copy.put(entry.getKey(), entry.getValue());
        }
        data = Collections.unmodifiableMap(copy);
    }
}
