package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.raft.TermIndex;

import java.time.Clock;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

public class PartitionMap {
    private final EventBus eventBus;
    private final AtomicLong globalVersion = new AtomicLong(0L);
    private final Map<Partition, KeyMap> partitionMap = new HashMap<>();
    private final Clock clock;

    // APPLIED STATE (BUG-3, 2026-12-14): the applied position (term, index) and the
    // applied-write token set are STATE of this state machine -- they live HERE, with
    // the data, not in the ephemeral adapter ({@link StateMachineBridge}): a bridge
    // dies when its facade is rebuilt (StressCluster.restart) while this map's data
    // survives the rebuild, and a rebuilt bridge reporting (0, 0) over fully-applied
    // data poisons every snapshot capture (the leader then installs payload that
    // already contains entries the follower must re-apply -- or worse, pins it to a
    // boundary the payload never reflected) and silently drops the token set (BUG-2
    // retries re-apply). The position starts at (0, 0) = nothing applied and only
    // ever moves forward; the token set is never pruned, not even on DELETE/FLUSHALL
    // (pruning would let a late retry of a pre-delete write re-apply).
    //
    // Synchronized like {@link #flush()}/{@link #restore()}: the data is read from
    // other threads ({@link #getData}), so the applied state it accompanies takes the
    // same protection.
    private TermIndex appliedPosition = new TermIndex(0, 0L);
    private final Set<String> appliedWriteTokens = new HashSet<>();

    public PartitionMap(EventBus eventBus, int size) {
        this(eventBus, size, Clock.systemUTC());
    }

    /**
     * Same as above but with an injectable {@link Clock} -- tests pin or advance an
     * expiring key's clock to exercise TTL expiry deterministically.
     */
    public PartitionMap(EventBus eventBus, int size, Clock clock) {
        Objects.requireNonNull(eventBus, "eventBus must not be null");
        if (size < 1) {
            throw new IllegalArgumentException("Size must be > 0. Provided: " + size);
        }
        Objects.requireNonNull(clock, "clock must not be null");

        this.eventBus = eventBus;
        this.clock = clock;
        for (int i = 0; i < size; i++) {
            final Partition partition = new Partition(i);
            partitionMap.put(partition, new KeyMap(this, partition));
        }
    }

    /**
     * The clock used to resolve entry expirations. Expiration is evaluated
     * independently on each node against this local clock; sub-millisecond drift
     * between nodes is acceptable for a cache.
     */
    public Clock getClock() {
        return clock;
    }

    public EventBus getEventBus() {
        return eventBus;
    }

    public int getPartitionCount() {
        return partitionMap.size();
    }

    public Partition getPartitionForKey(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return new Partition(Math.abs(key.hashCode() % partitionMap.size()));
    }

    public Optional<KeyDataOutput> getData(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return partitionMap.get(getPartitionForKey(key))
                .getEntry(key)
                .map(dataVersion -> new KeyDataOutput(key, dataVersion.getData(), dataVersion.getVersion()));
    }

    public void setData(KeyDataInput input) {
        if (input == null) {
            throw new IllegalArgumentException("input must not be null");
        }
        if (input.getKey() == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (input.getData() == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        final long version = globalVersion.incrementAndGet();
        partitionMap.get(getPartitionForKey(input.getKey())).setEntry(input.getKey(), new DataVersion(input.getData(), version));
    }

    public boolean deleteData(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final long version = globalVersion.incrementAndGet();
        return partitionMap.get(getPartitionForKey(key)).deleteEntry(key, version);
    }

    /**
     * Applies an EXPIRE to {@code input.getKey()} -- its expiration becomes "now + ttl"
     * where "now" is this map's {@link #getClock()}.
     *
     * @return whether the entry existed and was live (a key that is absent or already
     *         expired is not resurrected -- the replicated no-op case)
     */
    public boolean expireData(KeyDataExpireInput input) {
        if (input == null) {
            throw new IllegalArgumentException("input must not be null");
        }
        if (input.getKey() == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (input.getTtl() == null) {
            throw new IllegalArgumentException("ttl must not be null");
        }
        final long version = globalVersion.incrementAndGet();
        final long now = clock.millis();
        return partitionMap.get(getPartitionForKey(input.getKey()))
                .expireEntry(input.getKey(), version, now, input.getTtl().toMillis());
    }

    /**
     * Removes every entry whose expiration has passed, publishing a
     * {@link com.github.jocull.raftcache.lib.event.events.DeleteDataEvent} per removal.
     *
     * <p>Entries are served as absent as soon as they expire ({@link #getData}); this is
     * the background cleanup that actually drops them from memory.
     *
     * @return the number of entries removed
     */
    public int sweepExpired() {
        final long now = clock.millis();
        int removed = 0;
        for (final KeyMap keyMap : partitionMap.values()) {
            removed += keyMap.sweepExpired(now);
        }
        return removed;
    }

    /**
     * Advances and returns the next global version -- used by {@link KeyMap}'s sweep to
     * stamp each removal with its own monotonically increasing version.
     */
    public long nextVersion() {
        return globalVersion.incrementAndGet();
    }

    /**
     * FLUSHALL (2026-12-07, {@code design/FLUSHALL.md} §4): clears every entry in every
     * partition via the silent state-machine path (the same per-partition mechanism
     * {@link #restore} uses), leaving the shared monotonic {@code globalVersion} counter
     * in place so subsequent writes still stamp strictly newer versions.
     *
     * <p>Idempotent and replay-safe: flushing an already-empty map clears nothing, and no
     * state-machine events are published (flush is a bulk clear, not per-key removals).
     */
    public synchronized void flush() {
        for (final KeyMap keyMap : partitionMap.values()) {
            keyMap.restore(Map.of());
        }
    }

    /**
     * Captures the state machine's full data state now (SNAPSHOTS.md stage 1): for every
     * key, its data, version counter and absolute expiration. Entries already expired at
     * this map's {@link #getClock()} are no longer part of the state and are not captured.
     *
     * <p>This is the DATA half of a {@link Snapshot}; the applied position and the
     * applied-write tokens that complete it live with the data here (see
     * {@link #captureState()} for the atomic full-state capture a snapshot needs, and
     * {@link StateMachineBridge#getSnapshot()} for the bridge's public view of it).
     *
     * <p>The returned map is a detached copy: {@link DataVersion}s are immutable, and the
     * map itself is a fresh copy, so later mutations do not disturb a captured state.
     */
    public Map<String, DataVersion> capture() {
        final Map<String, DataVersion> state = new HashMap<>();
        for (final KeyMap keyMap : partitionMap.values()) {
            state.putAll(keyMap.capture());
        }
        return state;
    }

    // ==================================================================
    // APPLIED STATE: position + applied-write tokens (BUG-3 home, BUG-2 record)
    // ==================================================================

    /**
     * The index of the last entry applied to the state machine (0 while nothing has
     * been applied). The position only ever moves forward.
     */
    public synchronized long getAppliedIndex() {
        return appliedPosition.getIndex();
    }

    /**
     * The term of the entry at the last applied index (0 while nothing has been
     * applied).
     */
    public synchronized long getAppliedTerm() {
        return appliedPosition.getTerm();
    }

    /**
     * Advances the applied position to ({@code term}, {@code index}) -- forward-only:
     * an index at or below the current one is refused, which is exactly the replay
     * guard's acceptance rule (the bridge checks the same condition before applying).
     *
     * @return whether the position moved
     */
    public synchronized boolean advanceAppliedPosition(int term, long index) {
        if (index <= appliedPosition.getIndex()) {
            return false;
        }
        appliedPosition = new TermIndex(term, index);
        return true;
    }

    /**
     * Re-anchors the applied position to ({@code term}, {@code index}) after adopting
     * a snapshot -- forward-only (invariants S2/S5): an index BELOW the current one is
     * refused, an index at the current one is an idempotent re-install.
     *
     * @return whether the position was accepted (true also for a same-index re-install)
     */
    public synchronized boolean setAppliedPosition(int term, long index) {
        if (index < appliedPosition.getIndex()) {
            return false;
        }
        appliedPosition = new TermIndex(term, index);
        return true;
    }

    public synchronized boolean hasAppliedWriteToken(String token) {
        return appliedWriteTokens.contains(token);
    }

    public synchronized void addAppliedWriteToken(String token) {
        appliedWriteTokens.add(token);
    }

    /**
     * Replaces the applied-token set wholesale -- adopting a snapshot installs the
     * SENDER's set, the authoritative record of the writes its state already reflects
     * (BUG-2): a retry of one of them arriving after the install must stay a no-op.
     *
     * @throws NullPointerException if {@code tokens} is null
     */
    public synchronized void replaceAppliedWriteTokens(Set<String> tokens) {
        Objects.requireNonNull(tokens, "tokens must not be null");
        appliedWriteTokens.clear();
        appliedWriteTokens.addAll(tokens);
    }

    /**
     * A detached copy of the applied-write tokens so far (BUG-2).
     */
    public synchronized Set<String> getAppliedWriteTokens() {
        return new HashSet<>(appliedWriteTokens);
    }

    /**
     * Captures the state machine's COMPLETE state in one atomic step
     * (SNAPSHOTS.md stage 1 + BUG-3, 2026-12-14): the data ({@link #capture()}) AND
     * the applied position AND the applied-write tokens -- one consistent point in
     * time. The position IS the snapshot's boundary (Raft §5.2.2
     * {@code lastIncludedTerm}/{@code lastIncludedIndex}): the boundary is the
     * coordinate where the payload was captured, never a guess, and a consumer
     * (the leader's install/compaction paths) can trust that the payload reflects
     * exactly that state.
     *
     * <p>The returned snapshot is fully detached: {@link DataVersion}s are immutable,
     * the position a value copy, the token set a copy -- later application cannot
     * disturb a captured state.
     */
    public synchronized Snapshot captureState() {
        final Map<String, DataVersion> state = new HashMap<>();
        for (final KeyMap keyMap : partitionMap.values()) {
            state.putAll(keyMap.capture());
        }
        return new Snapshot(appliedPosition.getTerm(), appliedPosition.getIndex(), state, appliedWriteTokens);
    }

    /**
     * Replaces the full data state with {@code state} (see {@link #capture()}): keys
     * absent from it are dropped, and each captured key is reinstalled with its captured
     * data, version and absolute expiration.
     *
     * <p>Installs via the silent state-machine path -- no state-machine events are
     * published, because adopting a snapshot reinstalls already-committed state rather
     * than performing new writes.
     *
     * <p>The monotonic version counter is preserved: when the captured state carries a
     * higher version than the local counter (a snapshot of a state machine that had
     * advanced further), the counter is fast-forwarded so subsequent local writes are
     * still strictly newer.
     */
    public synchronized void restore(Map<String, DataVersion> state) {
        if (state == null) {
            throw new IllegalArgumentException("state must not be null");
        }
        // Validate every entry before the state is touched at all: a null key or
        // value -- a shape a captured state would never carry, but a HashMap would --
        // refuses the whole restore with zero state change (no partition mutation,
        // no version fast-forward).
        for (final Map.Entry<String, DataVersion> entry : state.entrySet()) {
            if (entry.getKey() == null) {
                throw new IllegalArgumentException("key must not be null");
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException("state value must not be null");
            }
        }
        long maxVersion = 0L;
        final Map<Partition, Map<String, DataVersion>> byPartition = new HashMap<>(partitionMap.size());
        for (final Map.Entry<String, DataVersion> entry : state.entrySet()) {
            byPartition.computeIfAbsent(getPartitionForKey(entry.getKey()), p -> new HashMap<>())
                    .put(entry.getKey(), entry.getValue());
            if (entry.getValue().getVersion() > maxVersion) {
                maxVersion = entry.getValue().getVersion();
            }
        }
        for (final Map.Entry<Partition, KeyMap> partitionEntry : partitionMap.entrySet()) {
            partitionEntry.getValue().restore(byPartition.getOrDefault(partitionEntry.getKey(), Map.of()));
        }
        if (maxVersion > globalVersion.get()) {
            globalVersion.set(maxVersion);
        }
    }
}
