package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.event.events.DeleteDataEvent;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class KeyMap {
    private final PartitionMap parent;
    private final Partition partition;

    // Guards the keyMap reference itself: a staged install swaps the whole
    // map in one assignment (see {@link #swap}), so the reference must not
    // double as the lock — a thread holding the old map's monitor would
    // keep writing into a map no longer installed. Every access below takes
    // this lock briefly, fetches the current KeyValue, and works on it
    // outside the lock.
    private final Object lock = new Object();
    private volatile Map<String, KeyValue> keyMap = new HashMap<>();

    public KeyMap(PartitionMap parent, Partition partition) {
        this.parent = parent;
        this.partition = partition;
    }

    EventBus getEventBus() {
        return parent.getEventBus();
    }

    long nowMillis() {
        return parent.getClock().millis();
    }

    public Optional<DataVersion> getEntry(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final KeyValue keyValue;
        synchronized (lock) {
            keyValue = keyMap.get(key);
        }
        if (keyValue == null) {
            return Optional.empty();
        }
        final Optional<DataVersion> data = keyValue.getData();
        // Checked read: an expired entry is served as absent (the entry stays in the map
        // until a sweep removes it -- the same lazy-expiration shape as the classic
        // delete-on-read, with removal done by sweepExpired)
        if (data.isEmpty() || data.get().isExpired(parent.getClock().millis())) {
            return Optional.empty();
        }
        keyValue.touch();
        return data;
    }

    /** Live entries as demotion candidates — background scan only, never on the hot path. */
    List<PartitionMap.HotCandidate> candidates() {
        final long now = parent.getClock().millis();
        final List<PartitionMap.HotCandidate> candidates = new ArrayList<>();
        synchronized (lock) {
            for (final Map.Entry<String, KeyValue> entry : keyMap.entrySet()) {
                final Optional<DataVersion> data = entry.getValue().getData();
                if (data.isPresent() && !data.get().isExpired(now)) {
                    candidates.add(new PartitionMap.HotCandidate(entry.getKey(), partition.getPartition(),
                            entry.getValue().estimatedBytes(), entry.getValue().lastAccessedMillis()));
                }
            }
        }
        return candidates;
    }

    /** The live (not expired) keys of this partition, in map order. */
    List<String> liveKeys() {
        final long now = parent.getClock().millis();
        final List<String> keys = new ArrayList<>();
        synchronized (lock) {
            for (final Map.Entry<String, KeyValue> entry : keyMap.entrySet()) {
                final Optional<DataVersion> data = entry.getValue().getData();
                if (data.isPresent() && !data.get().isExpired(now)) {
                    keys.add(entry.getKey());
                }
            }
        }
        return keys;
    }

    public void setEntry(String key, DataVersion dataVersion) {
        // Both intakes are refused at the head, before any map mutation: a null key
        // (a legal but unnameable HashMap slot) installs nothing and publishes nothing;
        // a null version previously left a KeyValue shell -- installed before the deep
        // throw fired -- that a later deleteEntry could then remove (publishing a
        // DeleteDataEvent for a key never written)
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (dataVersion == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        final KeyValue keyValue;
        synchronized (lock) {
            keyValue = keyMap.compute(key, (k, v) -> {
                if (v == null) {
                    return new KeyValue(key, this);
                }
                return v;
            });
        }
        keyValue.setData(dataVersion);
    }

    /**
     * Installs {@code dataVersion} for {@code key} silently — the promotion
     * path: a cold entry re-entering the hot tier is already-committed state,
     * so no {@code SetDataEvent} is published (like {@link #restore}).
     */
    public void promoteEntry(String key, DataVersion dataVersion) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (dataVersion == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        final KeyValue keyValue;
        synchronized (lock) {
            keyValue = keyMap.compute(key, (k, v) -> {
                if (v == null) {
                    return new KeyValue(key, this);
                }
                return v;
            });
        }
        keyValue.restore(dataVersion);
    }

    /**
     * Removes {@code key} silently and returns what was stored, if anything —
     * the demotion path: the entry moves to the cold tier, it is not deleted,
     * so no {@code DeleteDataEvent} is published.
     */
    public Optional<DataVersion> removeEntry(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final KeyValue removed;
        synchronized (lock) {
            removed = keyMap.remove(key);
        }
        return removed == null ? Optional.empty() : removed.getData();
    }

    public boolean deleteEntry(String key, long version) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final KeyValue removed;
        synchronized (lock) {
            removed = keyMap.remove(key);
        }
        if (removed != null) {
            getEventBus().publish(new DeleteDataEvent(key, version));
            return true;
        }
        return false;
    }

    /**
     * Sets the expiration of {@code key}'s entry to {@code nowEpochMillis + ttlMillis},
     * recording the new version.
     *
     * <p>Returns {@code false} when the key is absent or already expired at {@code
     * nowEpochMillis} -- an expired entry is never resurrected by a late EXPIRE. No
     * {@code SetDataEvent} is published: the value is unchanged (see
     * {@link KeyValue#updateExpiration(DataVersion)}).
     */
    public boolean expireEntry(String key, long version, long nowEpochMillis, long ttlMillis) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final KeyValue keyValue;
        synchronized (lock) {
            keyValue = keyMap.get(key);
        }
        if (keyValue == null) {
            return false;
        }
        final Optional<DataVersion> current = keyValue.getData();
        if (current.isEmpty() || current.get().isExpired(nowEpochMillis)) {
            return false;
        }
        keyValue.updateExpiration(new DataVersion(current.get().getData(), version, nowEpochMillis + ttlMillis));
        return true;
    }

    /**
     * Clears the expiration of {@code key}'s entry, making it persistent
     * ({@link DataVersion#NO_EXPIRY}), recording the new version.
     *
     * <p>Returns {@code false} when the key is absent, already expired, or already
     * persistent — the no-op cases. An expired entry is never resurrected by a late
     * PERSIST. No event is published: the value is unchanged (see
     * {@link KeyValue#updateExpiration(DataVersion)}).
     */
    public boolean persistEntry(String key, long version, long nowEpochMillis) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final KeyValue keyValue;
        synchronized (lock) {
            keyValue = keyMap.get(key);
        }
        if (keyValue == null) {
            return false;
        }
        final Optional<DataVersion> current = keyValue.getData();
        if (current.isEmpty() || current.get().isExpired(nowEpochMillis)
                || current.get().getExpiresAtEpochMillis() == DataVersion.NO_EXPIRY) {
            return false;
        }
        keyValue.updateExpiration(new DataVersion(current.get().getData(), version, DataVersion.NO_EXPIRY));
        return true;
    }

    /**
     * Removes every entry of this partition that is expired at {@code nowEpochMillis}.
     *
     * <p>The check-and-remove happens atomically per partition (the iteration holds the map
     * lock), so an entry that is re-written -- fresh, unexpired -- between the sweep's start
     * and its check is never removed. Each removal consumes the next global version and
     * publishes a {@link DeleteDataEvent}, the same contract as the replicated delete path.
     *
     * @return the number of entries removed
     */
    public int sweepExpired(long nowEpochMillis) {
        final List<String> expired = new ArrayList<>();
        synchronized (lock) {
            final Iterator<Map.Entry<String, KeyValue>> iterator = keyMap.entrySet().iterator();
            while (iterator.hasNext()) {
                final Map.Entry<String, KeyValue> entry = iterator.next();
                final Optional<DataVersion> data = entry.getValue().getData();
                if (data.isPresent() && data.get().isExpired(nowEpochMillis)) {
                    expired.add(entry.getKey());
                    iterator.remove();
                }
            }
        }
        for (final String key : expired) {
            getEventBus().publish(new DeleteDataEvent(key, parent.nextVersion()));
        }
        return expired.size();
    }

    /**
     * A point-in-time capture of this partition's state (SNAPSHOTS.md stage 1): for each
     * key, the full {@link DataVersion} -- data, version counter and absolute expiration.
     * Entries already expired at this map's clock are no longer part of the state and are
     * not captured.
     *
     * <p>In contrast to the client read view ({@link PartitionMap#getData(String)} serves
     * a {@link KeyDataOutput} which drops the expiration), the capture carries the
     * expiration -- the gap that made the old {@code getSnapshot()} unusable for
     * snapshots.
     */
    public Map<String, DataVersion> capture() {
        final long now = parent.getClock().millis();
        final Map<String, DataVersion> state = new HashMap<>(keyMap.size());
        synchronized (lock) {
            for (final Map.Entry<String, KeyValue> entry : keyMap.entrySet()) {
                final Optional<DataVersion> dataVersion = entry.getValue().getData();
                if (dataVersion.isPresent() && !dataVersion.get().isExpired(now)) {
                    state.put(entry.getKey(), dataVersion.get());
                }
            }
        }
        return state;
    }

    /**
     * Replaces this partition's entries with a pre-built map of restored
     * {@link KeyValue}s — the staged-install swap: the caller built every
     * {@code KeyValue} off this map's lock, so installing is one reference
     * assignment under {@link #lock}, not a per-entry clear-and-put. The
     * staged map must be freshly built for this partition and not shared.
     */
    void swap(Map<String, KeyValue> staged) {
        synchronized (lock) {
            keyMap = staged;
        }
    }

    /**
     * Replaces this partition's entries with exactly {@code state} (see {@link #capture()}).
     *
     * <p>Installs via the silent state-machine path ({@link KeyValue#restore(DataVersion)}):
     * adopting a snapshot reinstalls already-committed state, so no
     * {@code SetDataEvent}/{@code DeleteDataEvent} is published.
     */
    public synchronized void restore(Map<String, DataVersion> state) {
        // Validate every entry before the state is touched at all (the same
        // pre-validation PartitionMap.restore performs for the whole data plane):
        // a null key or value -- a shape a captured state would never carry, but a
        // HashMap would -- refuses the whole restore with zero state change (no clear,
        // no partial install) instead of the pre-fix clear-then-throw shape
        if (state == null) {
            throw new IllegalArgumentException("state must not be null");
        }
        for (final Map.Entry<String, DataVersion> entry : state.entrySet()) {
            if (entry.getKey() == null) {
                throw new IllegalArgumentException("key must not be null");
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException("state value must not be null");
            }
        }
        synchronized (lock) {
            keyMap.clear();
            for (final Map.Entry<String, DataVersion> entry : state.entrySet()) {
                final KeyValue keyValue = new KeyValue(entry.getKey(), this);
                keyValue.restore(entry.getValue());
                keyMap.put(entry.getKey(), keyValue);
            }
        }
    }
}
