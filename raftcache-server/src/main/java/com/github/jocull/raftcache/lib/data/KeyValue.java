package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.event.events.SetDataEvent;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;

class KeyValue {
    // Fixed per-entry overhead in the hot-byte estimate (HOT-COLD-TIERING.md §10):
    // the map node and DataVersion shell, on top of key + field bytes.
    static final long PER_ENTRY_OVERHEAD_BYTES = 64L;

    private final KeyMap parent;

    private final String key;
    private DataVersion dataVersion;
    private volatile long lastAccessedMillis;
    private volatile long estimatedBytes;

    public KeyValue(String key, KeyMap parent) {
        this.key = key;
        this.parent = parent;
    }

    public synchronized Optional<DataVersion> getData() {
        return Optional.ofNullable(dataVersion);
    }

    /** Stamps a read touch (KeyMap.getEntry only — internal reads do not). */
    synchronized void touch() {
        lastAccessedMillis = parent.nowMillis();
    }

    long lastAccessedMillis() {
        return lastAccessedMillis;
    }

    long estimatedBytes() {
        return estimatedBytes;
    }

    private void stamp(DataVersion data) {
        lastAccessedMillis = parent.nowMillis();
        estimatedBytes = estimate(key, data);
    }

    static long estimate(String key, DataVersion data) {
        long bytes = PER_ENTRY_OVERHEAD_BYTES + key.getBytes(StandardCharsets.UTF_8).length;
        for (final Map.Entry<String, byte[]> field : data.getData().entrySet()) {
            bytes += field.getKey().getBytes(StandardCharsets.UTF_8).length + field.getValue().length;
        }
        return bytes;
    }

    public void setData(DataVersion data) {
        if (data == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        final SetDataEvent event;
        synchronized (this) {
            dataVersion = data;
            stamp(data);
            event = new SetDataEvent(key, data.getData(), data.getVersion());
        }
        parent.getEventBus().publish(event);
    }

    /**
     * Replaces the stored version without publishing a {@link SetDataEvent} -- the value is
     * unchanged, only its expiration moved (a replicated EXPIRE). Value-change events stay
     * reserved for {@link #setData(DataVersion)}.
     *
     * @throws IllegalArgumentException if {@code data} is null
     */
    public synchronized void updateExpiration(DataVersion data) {
        if (data == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        dataVersion = data;
        stamp(data);
    }

    /**
     * Replaces the stored version without publishing <em>any</em> event -- used when
     * adopting a {@link Snapshot}: that reinstalls already-committed state rather than
     * performing a new state-machine write, so neither a {@code SetDataEvent} nor a
     * {@code DeleteDataEvent} is expected. Unlike {@link #setData(DataVersion)} the data
     * itself changes; unlike {@link #updateExpiration(DataVersion)} no event is published.
     *
     * @throws IllegalArgumentException if {@code data} is null
     */
    public synchronized void restore(DataVersion data) {
        if (data == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        dataVersion = data;
        stamp(data);
    }
}
