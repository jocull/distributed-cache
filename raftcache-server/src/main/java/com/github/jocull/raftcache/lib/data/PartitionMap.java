package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.raft.TermIndex;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

public class PartitionMap {
    private final EventBus eventBus;
    private final AtomicLong globalVersion = new AtomicLong(0L);
    private final Map<Partition, KeyMap> partitionMap = new HashMap<>();
    private final Clock clock;
    // Hot/cold tiering (HOT-COLD-TIERING.md, P2): null = untiered, the
    // pre-P2 behavior exactly. When set, a hot miss fetches from the cold
    // store and promotes; writes invalidate the cold copy; capture reads
    // through both tiers. Demotion is explicit ({@link #demote(String)});
    // the byte-budget background policy is P3.
    private final ColdStore coldStore;
    // P4: keys with a flush in flight (key -> version being flushed). Any
    // mutation clears the entry, so a late flush completion can tell the
    // hot copy moved on and must not drop it. A CHM, not the map monitor:
    // beginDemote stays off the monitor so a demotion pass never queues
    // behind apply; the demote-vs-write ordering is the version guards in
    // completeDemote/setData, which hold either way.
    private final Map<String, Long> pendingFlushes = new java.util.concurrent.ConcurrentHashMap<>();
    private final AtomicLong promotions = new AtomicLong();
    private final AtomicLong lastCaptureMillis = new AtomicLong();
    private final AtomicLong maxCaptureMillis = new AtomicLong();
    // Time spent inside coldStore.entries() during capture() (cold decode
    // + disk reads) — the split that attributes a slow capture to the cold
    // tier vs. the hot tier. Reported via maxColdCaptureMillis().
    private final AtomicLong lastColdCaptureMillis = new AtomicLong();
    private final AtomicLong maxColdCaptureMillis = new AtomicLong();
    // Watermark-capture outcomes (P2): attempts are per scan, hits seal a
    // capture without the monitor, fallbacks take the locked path instead.
    private final AtomicLong watermarkCaptureAttempts = new AtomicLong();
    private final AtomicLong watermarkCaptureHits = new AtomicLong();
    private final AtomicLong watermarkCaptureFallbacks = new AtomicLong();
    private final AtomicLong lastInstallMillis = new AtomicLong();
    private final AtomicLong maxInstallMillis = new AtomicLong();
    // The brief commit section of installSnapshot (swaps + token records +
    // materialization + boundary) — the part that holds this monitor. Staging
    // (KeyValue construction, reconciliation decisions) happens off it.
    private final AtomicLong lastInstallCommitMillis = new AtomicLong();
    private final AtomicLong maxInstallCommitMillis = new AtomicLong();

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

    // G8 (APPLIED-STATE CONSISTENCY, 2026-12-15): the ORDER records the (I-SUPPRESS)
    // guard needs (G8 spec §5: "I-SUPPRESS is about the effect", and the guard must be
    // false-positive-impossible). The token is the property of the logical write;
    // these records are its EFFECT and its place in the mutation order:
    //   - tokenEffects: token -> the effect the applied write recorded (key, exact
    //     data, stamped version). A token WITHOUT its effect (the pre-G8 payload
    //     shape) is undecidable -- the guard takes the safe direction (re-apply).
    //   - keyMutationVersions: key -> the version of the last mutation (put/delete/
    //     expire) of that key. A mutation LATER than an effect supersedes it, and a
    //     superseded effect's retry must stay suppressed (BUG-2: never revert the key
    //     past a later committed effect -- the 23:34 RED shape).
    //   - lastFlushVersion: the flush marker (a flush is a superseding mutation of
    //     EVERY key; it consumes no version -- the no-op-flush version pin).
    // All three are map-owned like the token set itself, ride the snapshot
    // ({@link #captureState()}/{@link #installSnapshot(Snapshot)}), and live under the
    // same monitor as the data they accompany.
    private final Map<String, TokenEffect> tokenEffects = new HashMap<>();
    private final Map<String, Long> keyMutationVersions = new HashMap<>();
    private long lastFlushVersion = 0L;
    // Bumped on every whole-state replacement (restore, flush). A watermark
    // capture re-checks it because a replacement can move neither the
    // applied position nor globalVersion when the installed state is no
    // newer than the local counter.
    private long captureEpoch = 0L;

    public PartitionMap(EventBus eventBus, int size) {
        this(eventBus, size, Clock.systemUTC());
    }

    /**
     * Same as above but with an injectable {@link Clock} -- tests pin or advance an
     * expiring key's clock to exercise TTL expiry deterministically.
     */
    public PartitionMap(EventBus eventBus, int size, Clock clock) {
        this(eventBus, size, clock, null);
    }

    /**
     * Same as above, with a {@link ColdStore} as the cold tier
     * (HOT-COLD-TIERING.md, P2). {@code null} disables tiering. The caller
     * owns the store (construction and close); this map only reads/writes
     * through it, and a failed cold write never drops a hot copy.
     */
    public PartitionMap(EventBus eventBus, int size, Clock clock, ColdStore coldStore) {
        Objects.requireNonNull(eventBus, "eventBus must not be null");
        if (size < 1) {
            throw new IllegalArgumentException("Size must be > 0. Provided: " + size);
        }
        Objects.requireNonNull(clock, "clock must not be null");

        this.eventBus = eventBus;
        this.clock = clock;
        this.coldStore = coldStore;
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

    /**
     * Every live key matching {@code pattern} (Redis glob: {@code *}, {@code ?},
     * {@code [...]}, backslash escapes), sorted ascending. Expired entries are
     * excluded by the checked-read rule, like {@link #getData}.
     */
    public List<String> keys(String pattern) {
        if (pattern == null) {
            throw new IllegalArgumentException("pattern must not be null");
        }
        final Pattern compiled = GlobMatcher.compile(pattern);
        final Set<String> matches = new HashSet<>();
        for (final Map.Entry<Partition, KeyMap> partitionEntry : partitionMap.entrySet()) {
            for (final String key : partitionEntry.getValue().liveKeys()) {
                if (GlobMatcher.matches(compiled, key)) {
                    matches.add(key);
                }
            }
            if (coldStore != null) {
                // Cold entries are live keys too; enumeration must not promote them.
                for (final String key : coldStore.entries(partitionEntry.getKey().getPartition()).keySet()) {
                    if (GlobMatcher.matches(compiled, key)) {
                        matches.add(key);
                    }
                }
            }
        }
        final List<String> sorted = new ArrayList<>(matches);
        sorted.sort(String::compareTo);
        return sorted;
    }

    /**
     * One SCAN page over the sorted {@link #keys(String)} match set: the cursor
     * is the offset into that set, and {@code nextCursor} is {@code "0"} once the
     * page reaches the end. A cursor past the end yields an empty page and
     * {@code "0"}. Pages are over a point-in-time match set; keys written
     * between pages may appear or shift.
     */
    public KeyScanPage scan(KeyScanQuery query) {
        Objects.requireNonNull(query, "query must not be null");
        final long offset;
        try {
            offset = Long.parseLong(query.cursor());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("cursor must be a non-negative integer. Provided: " + query.cursor());
        }
        if (offset < 0) {
            throw new IllegalArgumentException("cursor must be a non-negative integer. Provided: " + query.cursor());
        }
        final List<String> matches = keys(query.pattern());
        if (offset >= matches.size()) {
            return new KeyScanPage(List.of(), "0");
        }
        final int from = (int) offset;
        final int to = Math.min(matches.size(), from + query.count());
        final String nextCursor = to >= matches.size() ? "0" : String.valueOf(to);
        return new KeyScanPage(matches.subList(from, to), nextCursor);
    }

    public Optional<KeyDataOutput> getData(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final Optional<DataVersion> hot = partitionMap.get(getPartitionForKey(key)).getEntry(key);
        if (hot.isPresent() || coldStore == null) {
            return hot.map(dataVersion -> new KeyDataOutput(key, dataVersion.getData(), dataVersion.getVersion()));
        }
        // Hot miss on a tiered map: fetch from cold OFF the monitor (disk
        // read, cold store's own lock), then install under it.
        return fetchCold(key)
                .flatMap(fetched -> installCold(key, fetched))
                .map(dataVersion -> new KeyDataOutput(key, dataVersion.getData(), dataVersion.getVersion()));
    }

    /**
     * Reads {@code key} from the cold tier (no map monitor held). Expiry is
     * checked against this map's clock; an expired fetch is invalidated
     * and reported absent.
     */
    private Optional<DataVersion> fetchCold(String key) {
        if (coldStore == null) {
            return Optional.empty();
        }
        final Partition partition = getPartitionForKey(key);
        final Optional<DataVersion> cold = coldStore.get(partition.getPartition(), key);
        if (cold.isEmpty() || cold.get().isExpired(clock.millis())) {
            if (cold.isPresent()) {
                coldStore.invalidate(partition.getPartition(), key);
            }
            return Optional.empty();
        }
        return cold;
    }

    /**
     * Installs a fetched cold entry hot, silently — but only if the hot
     * tier still misses and the cold index still holds exactly the fetched
     * version (a write, delete, or invalidation in between shows up in
     * either check). Caller must have fetched via {@link #fetchCold}.
     * The cold copy stays indexed as a flushable shadow.
     */
    private synchronized Optional<DataVersion> installCold(String key, DataVersion fetched) {
        final Partition partition = getPartitionForKey(key);
        final Optional<DataVersion> hot = partitionMap.get(partition).getEntry(key);
        if (hot.isPresent()) {
            return hot;
        }
        if (fetched.isExpired(clock.millis())
                || !coldStore.isIndexed(partition.getPartition(), key, fetched.getVersion())) {
            return Optional.empty();
        }
        partitionMap.get(partition).promoteEntry(key, fetched);
        promotions.incrementAndGet();
        return Optional.of(fetched);
    }

    /**
     * Fetches {@code key} from the cold tier and installs it hot, silently.
     * Caller holds this map's monitor (the mutator paths); the fetch still
     * goes through {@link #fetchCold} so the same revalidation applies.
     */
    private Optional<DataVersion> promoteCold(String key) {
        return fetchCold(key).flatMap(fetched -> installCold(key, fetched));
    }

    /**
     * Demotes {@code key} to the cold tier: flushes the current hot version
     * (forced, via {@link ColdStore#put}) and only then drops the hot copy.
     * A failed flush leaves the hot copy untouched. No state-machine event
     * is published — the entry is not deleted.
     *
     * @return whether a live hot entry was demoted ({@code false} when the
     *         map is untiered, the key is absent, or it is already expired)
     */
    public boolean demote(String key) {
        if (coldStore == null) {
            return false;
        }
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        // Through the P4 two-phase path, so a synchronous demote cannot race
        // an async flush of the same key: beginDemote refuses while a flush
        // is pending, and completeDemote drops the hot copy only if it still
        // holds the flushed version.
        final Optional<DataVersion> snapshot = beginDemote(key);
        if (snapshot.isEmpty()) {
            return false;
        }
        flushCold(key, snapshot.get());
        return completeDemote(key, snapshot.get());
    }

    /**
     * P4 async demotion, phase 1: snapshots the live hot entry and registers
     * it as pending-flush. The caller flushes the snapshot via
     * {@link #flushCold} (off this monitor) and finishes with
     * {@link #completeDemote}. Empty when untiered, absent, expired, or a
     * flush for the key is already in flight.
     *
     * <p>Deliberately NOT on the map monitor: the pending registration is a
     * CHM {@code putIfAbsent}, so a demotion pass never queues behind apply
     * (and apply never behind the pass). The demote-vs-write ordering lives
     * in the version guards of {@link #completeDemote} and {@link #setData},
     * which hold with or without this monitor.
     */
    public Optional<DataVersion> beginDemote(String key) {
        if (coldStore == null) {
            return Optional.empty();
        }
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final Optional<DataVersion> hot = partitionMap.get(getPartitionForKey(key)).getEntry(key);
        if (hot.isEmpty()) {
            return Optional.empty();
        }
        if (pendingFlushes.putIfAbsent(key, hot.get().getVersion()) != null) {
            return Optional.empty();
        }
        return hot;
    }

    /**
     * P4 async demotion, phase 2: flushes {@code flushed} to the cold tier
     * (forced). Called off the monitor, so a slow disk never stalls apply.
     */
    public void flushCold(String key, DataVersion flushed) {
        if (coldStore == null) {
            throw new IllegalStateException("map is untiered: no cold store to flush to");
        }
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (flushed == null) {
            throw new IllegalArgumentException("flushed must not be null");
        }
        coldStore.put(getPartitionForKey(key).getPartition(), key, flushed);
    }

    /**
     * P4 async demotion, phase 3: drops the hot copy only if it still holds
     * exactly the flushed version. A changed/deleted hot copy (a write
     * cleared the pending registration, or the hot entry moved on) stays,
     * and the just-landed cold copy is invalidated so it cannot resurrect
     * a superseded version on the next read.
     */
    public boolean completeDemote(String key, DataVersion flushed) {
        // Decide under the monitor, invalidate after releasing it: the cold
        // invalidate takes a partition lock, and a rotation can hold that
        // lock for seconds — blocking here with the map monitor held would
        // stall every write, read, and capture behind one flush completion.
        boolean invalidateCold = false;
        boolean removed = false;
        synchronized (this) {
            final Long pending = pendingFlushes.remove(key);
            if (pending == null || flushed == null || !pending.equals(flushed.getVersion())) {
                invalidateCold = coldStore != null;
            } else {
                final Optional<DataVersion> current = partitionMap.get(getPartitionForKey(key)).getEntry(key);
                if (current.isPresent() && current.get().getVersion() == flushed.getVersion()) {
                    partitionMap.get(getPartitionForKey(key)).removeEntry(key);
                    removed = true;
                } else {
                    invalidateCold = coldStore != null;
                }
            }
        }
        if (invalidateCold && coldStore != null) {
            // Conditional: a later flush may already have landed a newer cold
            // copy for this key; only reap the flushed (stale) version.
            if (flushed == null) {
                coldStore.invalidate(getPartitionForKey(key).getPartition(), key);
            } else {
                coldStore.invalidateIfVersion(getPartitionForKey(key).getPartition(), key, flushed.getVersion());
            }
        }
        return removed;
    }

    /** Drops a pending-flush registration (flush failed; entry stays hot). */
    public synchronized void failDemote(String key, DataVersion flushed) {
        if (key != null && flushed != null) {
            pendingFlushes.remove(key, flushed.getVersion());
        }
    }

    /** How many cold entries have been promoted into the hot tier. */
    public long promotions() {
        return promotions.get();
    }

    /** Indexed cold entries, across all partitions (0 when untiered). */
    public int coldEntryCount() {
        return coldStore == null ? 0 : coldStore.entryCount();
    }

    /** A live hot entry as a demotion candidate: key, partition, byte estimate, last touch. */
    public record HotCandidate(String key, int partition, long estimatedBytes, long lastAccessedMillis) {
    }

    /**
     * Every live hot entry, as demotion candidates. A scan of the hot tier:
     * background demotion only, never the read path. The estimate is key +
     * field bytes plus a fixed per-entry overhead (see {@link KeyValue}).
     */
    public List<HotCandidate> hotCandidates() {
        final List<HotCandidate> candidates = new ArrayList<>();
        for (final KeyMap keyMap : partitionMap.values()) {
            candidates.addAll(keyMap.candidates());
        }
        return candidates;
    }

    /** Estimated hot-tier bytes, summed from the live entries (background use). */
    public long hotBytes() {
        long total = 0L;
        for (final HotCandidate candidate : hotCandidates()) {
            total += candidate.estimatedBytes();
        }
        return total;
    }

    /** Live hot entries (background use). */
    public int hotEntryCount() {
        return hotCandidates().size();
    }

    /**
     * G8 (I-APPLY): the data, the key's mutation version, and the entry's token
     * effect land in ONE critical section (the same monitor that protects the token
     * records). No interleaving can record a token -- or its effect -- without its
     * data: the torn-capture window the BUG-3 data-first/token-second ordering closed
     * is closed the same way, and the H1 apply↔adopt interleaving sees either the
     * complete pre-write state or the complete write, never a token without data.
     */
    public synchronized void setData(KeyDataInput input) {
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
        pendingFlushes.remove(input.getKey());
        if (coldStore != null) {
            coldStore.invalidate(getPartitionForKey(input.getKey()).getPartition(), input.getKey());
        }
        keyMutationVersions.put(input.getKey(), version);
        final String token = input.getIdempotencyToken();
        if (token != null) {
            appliedWriteTokens.add(token);
            tokenEffects.put(token, new TokenEffect(input.getKey(), input.getData(), version));
        }
    }

    /** A delete is a mutation of the key: it supersedes every earlier effect on it (BUG-2's no-pruning decision, recorded as order). */
    public synchronized boolean deleteData(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final long version = globalVersion.incrementAndGet();
        final boolean deleted = partitionMap.get(getPartitionForKey(key)).deleteEntry(key, version);
        pendingFlushes.remove(key);
        boolean coldDeleted = false;
        if (coldStore != null && coldStore.get(getPartitionForKey(key).getPartition(), key).isPresent()) {
            coldStore.invalidate(getPartitionForKey(key).getPartition(), key);
            coldDeleted = true;
        }
        keyMutationVersions.put(key, version);
        return deleted || coldDeleted;
    }

    /**
     * Applies an EXPIRE to {@code input.getKey()} -- its expiration becomes "now + ttl"
     * where "now" is this map's {@link #getClock()}. An EXPIRE is a mutation of the
     * key: it supersedes every earlier effect on it (a retry of a pre-expire write must
     * stay a no-op).
     *
     * @return whether the entry existed and was live (a key that is absent or already
     *         expired is not resurrected -- the replicated no-op case)
     */
    public synchronized boolean expireData(KeyDataExpireInput input) {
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
        promoteCold(input.getKey());
        pendingFlushes.remove(input.getKey());
        final boolean updated = partitionMap.get(getPartitionForKey(input.getKey()))
                .expireEntry(input.getKey(), version, now, input.getTtl().toMillis());
        if (updated && coldStore != null) {
            coldStore.invalidate(getPartitionForKey(input.getKey()).getPartition(), input.getKey());
        }
        keyMutationVersions.put(input.getKey(), version);
        return updated;
    }

    /**
     * The remaining time-to-live of {@code key} against this map's clock: {@code -2}
     * when the key is absent or already expired, {@code -1} when it has no expiration,
     * else the remaining milliseconds (&ge; 0). Computed at call time, so a caller
     * serving a read answers with the deadline as of the serve, not of the write.
     */
    public long ttlMillis(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        Optional<DataVersion> entry = partitionMap.get(getPartitionForKey(key)).getEntry(key);
        if (entry.isEmpty() && coldStore != null) {
            entry = fetchCold(key).flatMap(fetched -> installCold(key, fetched));
            if (entry.isEmpty()) {
                // A concurrent write may have landed during the fetch.
                entry = partitionMap.get(getPartitionForKey(key)).getEntry(key);
            }
        }
        if (entry.isEmpty()) {
            return -2L;
        }
        final long expiresAt = entry.get().getExpiresAtEpochMillis();
        if (expiresAt == DataVersion.NO_EXPIRY) {
            return -1L;
        }
        return Math.max(0L, expiresAt - clock.millis());
    }

    /**
     * Applies a PERSIST to {@code input.getKey()} -- its expiration is cleared, so the
     * entry no longer expires. A PERSIST is a mutation of the key: it supersedes every
     * earlier effect on it (a retry of a pre-persist write must stay a no-op).
     *
     * @return whether the entry existed, was live, and had a TTL to clear (absent,
     *         expired, or already-persistent keys are no-ops, never resurrected)
     */
    public synchronized boolean persistData(KeyDataPersistInput input) {
        if (input == null) {
            throw new IllegalArgumentException("input must not be null");
        }
        if (input.getKey() == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final long version = globalVersion.incrementAndGet();
        final long now = clock.millis();
        promoteCold(input.getKey());
        pendingFlushes.remove(input.getKey());
        final boolean cleared = partitionMap.get(getPartitionForKey(input.getKey()))
                .persistEntry(input.getKey(), version, now);
        if (cleared && coldStore != null) {
            coldStore.invalidate(getPartitionForKey(input.getKey()).getPartition(), input.getKey());
        }
        keyMutationVersions.put(input.getKey(), version);
        return cleared;
    }

    /**
     * Removes every hot entry whose expiration has passed, publishing a
     * {@link com.github.jocull.raftcache.lib.event.events.DeleteDataEvent} per removal.
     *
     * <p>Entries are served as absent as soon as they expire ({@link #getData}); this is
     * the background cleanup that actually drops them from memory. Cold entries are
     * reaped separately ({@link #reapExpiredCold()}) on a much slower cadence:
     * correctness never depends on it — cold reads re-check expiry — only the
     * cold index's size does.
     *
     * @return the number of hot entries removed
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
     * Drops every cold index entry expired at this map's clock, silently and
     * without touching disk (records are reclaimed by the next rotation).
     * Background-only hygiene, not correctness: {@link #getData} already
     * serves expired cold entries as absent. Returns 0 when untiered.
     */
    public int reapExpiredCold() {
        if (coldStore == null) {
            return 0;
        }
        return coldStore.sweepExpired(clock.millis());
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
        captureEpoch++;
        // G8: a flush is a superseding mutation of EVERY key -- record its order. It
        // consumes NO version (the no-op-flush version pin, PartitionMapTest: a flush
        // must not advance the counter), so the marker sits just past the current
        // counter: every effect written before the flush is strictly below it, every
        // effect written after it is at or above it.
        lastFlushVersion = globalVersion.get() + 1;
        pendingFlushes.clear();
        for (final KeyMap keyMap : partitionMap.values()) {
            keyMap.restore(Map.of());
        }
        if (coldStore != null) {
            coldStore.invalidateAll();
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
        long coldMillis = 0L;
        for (final Map.Entry<Partition, KeyMap> partitionEntry : partitionMap.entrySet()) {
            state.putAll(partitionEntry.getValue().capture());
            if (coldStore != null) {
                // Through both tiers; hot wins when both hold the key.
                final long coldStarted = System.nanoTime();
                final Map<String, DataVersion> coldEntries =
                        coldStore.entries(partitionEntry.getKey().getPartition());
                coldMillis += (System.nanoTime() - coldStarted) / 1_000_000L;
                for (final Map.Entry<String, DataVersion> coldEntry : coldEntries.entrySet()) {
                    if (!coldEntry.getValue().isExpired(clock.millis())) {
                        state.putIfAbsent(coldEntry.getKey(), coldEntry.getValue());
                    }
                }
            }
        }
        lastColdCaptureMillis.set(coldMillis);
        maxColdCaptureMillis.accumulateAndGet(coldMillis, Math::max);
        return state;
    }

    // APPLIED STATE: position + applied-write tokens (BUG-3 home, BUG-2 record)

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
     * G8 (I-SUPPRESS, spec §5): may a write with idempotency token {@code token} be
     * suppressed as an already-applied retry?
     *
     * <p><b>Sound suppression (the BUG-2 guarantee, kept):</b> the token is applied
     * here AND either its recorded effect is still in the data, or a LATER mutation
     * (a newer write, a delete, an expire, a flush -- the order record) superseded
     * it. In both cases re-applying would revert the key past a committed effect
     * (the 23:34 RED shape) -- suppress.
     *
     * <p><b>Wound heal (the G8 fix, the run-4 shape):</b> the token is recorded but
     * its effect is NOT in the data and NOTHING superseded it -- token present, data
     * absent. Here suppression is the failure mode (it serves the stale value and
     * blocks the only heal): the guard returns "apply", and re-applying the write is
     * the safe direction (spec §5: a false negative degrades to a redundant,
     * idempotent apply; a false positive -- suppressing a write whose effect is
     * missing -- is impossible, because every suppression above is proven by the
     * recorded effect or the order record).
     *
     * <p><b>Undecidable (a token without an effect record -- the pre-G8 payload
     * shape):</b> neither "reflected" nor "superseded" can be proven, so the guard
     * takes the documented safe direction -- "apply" -- never a stale serve.
     *
     * @param token    the entry's idempotency token ({@code null} = a non-idempotent
     *                 write: always apply)
     * @param entryKey the entry's key (a token reused for a DIFFERENT key is not a
     *                 retry of the recorded write -- keep suppressing it, the pre-G8
     *                 behavior, rather than re-applying against the wrong key)
     */
    public synchronized boolean shouldSuppressWrite(String token, String entryKey) {
        if (token == null || !appliedWriteTokens.contains(token)) {
            return false;
        }
        final TokenEffect effect = tokenEffects.get(token);
        if (effect == null) {
            return false; // undecidable -> apply (the safe direction)
        }
        if (!effect.key().equals(entryKey)) {
            return true;  // not a retry of the recorded write -> keep suppressing
        }
        if (dataEquals(currentData(entryKey).orElse(null), effect.data())) {
            return true;  // the effect is reflected in the data
        }
        final long lastMutation = Math.max(keyMutationVersions.getOrDefault(entryKey, 0L), lastFlushVersion);
        return lastMutation > effect.version(); // a later mutation superseded the effect
    }

    private static boolean dataEquals(Map<String, byte[]> current, Map<String, byte[]> wanted) {
        if (current == null || wanted == null) {
            return (current == null) == (wanted == null);
        }
        if (current.size() != wanted.size()) {
            return false;
        }
        for (final Map.Entry<String, byte[]> entry : wanted.entrySet()) {
            final byte[] stored = current.get(entry.getKey());
            if (stored == null || !Arrays.equals(stored, entry.getValue())) {
                return false;
            }
        }
        return true;
    }

    private Optional<Map<String, byte[]>> currentData(String key) {
        return getData(key).map(KeyDataOutput::getData);
    }

    /**
     * G8 (options B + A, spec §4): installs a snapshot mutually exclusively with
     * an in-flight apply (the H1 apply↔adopt interleaving is closed at the map, not
     * assumed away by the adopt's "no in-flight applications" expectation), and RECONCILES the
     * installed state against (I-APPLY) BEFORE the boundary advances: every carried
     * token whose effect is missing from the payload AND not superseded by the
     * payload's own order record has its recorded effect MATERIALIZED (re-applied,
     * oldest-first, so the newest effect for a key wins). No wound state is ever
     * published: immediately after the install, the data reflects the effect of every
     * carried token that is not superseded -- so a later retry is a sound suppression
     * (or a no-op), and a read pinned after the install serves the healed value.
     *
     * <p>The reconciliation is decided PER KEY, on the highest-version carried effect
     * for that key: versions are the sender's strictly-increasing application order, so
     * for one key the newest effect is the settled one and every older effect is
     * superseded by it — materializing the newest (when missing and un-superseded)
     * settles the key correctly, and an older effect's re-apply would only be a
     * redundant overwrite of what the newest one just wrote. The decisions are made
     * against the SENDER's state (the payload's data + order record) before any local
     * mutation lands: a materialized effect must not count as the supersession of a
     * NEWER one.
     *
     * <p>Staged (P4): the per-partition {@code KeyValue} maps and the reconciliation
     * decisions are built off this monitor — the O(entries) work — and the commit
     * under it is only partition swaps, token-record replacement, materialization,
     * and the boundary, last. The forward-only check runs before staging (fast
     * refuse) and again under the monitor before any swap (authoritative).
     *
     * <p>Forward-only (S2/S5), checked BEFORE any state change: a snapshot below the
     * last applied index is refused with zero state change; at the boundary the
     * install is an idempotent re-install of the same (reconciled) state.
     *
     * @throws NullPointerException if {@code snapshot} is null
     * @return whether the snapshot was installed ({@code false} = refused as behind)
     */
    public boolean installSnapshot(Snapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        final long started = System.nanoTime();
        try {
            return installSnapshotStaged(snapshot);
        } finally {
            final long durationMillis = (System.nanoTime() - started) / 1_000_000L;
            lastInstallMillis.set(durationMillis);
            maxInstallMillis.accumulateAndGet(durationMillis, Math::max);
        }
    }

    private boolean installSnapshotStaged(Snapshot snapshot) {
        synchronized (this) {
            if (snapshot.index() < appliedPosition.getIndex()) {
                return false;
            }
        }
        // STAGE off the monitor: validate, build the per-partition KeyValue maps,
        // and decide reconciliation against the sender's state. A malformed
        // snapshot throws here, before any local state has moved.
        final Map<String, DataVersion> entries = snapshot.entries();
        if (entries == null) {
            throw new IllegalArgumentException("state must not be null");
        }
        final Set<String> tokens = snapshot.appliedWriteTokens() == null ? Set.of() : snapshot.appliedWriteTokens();
        final Map<String, TokenEffect> effects = snapshot.tokenEffects() == null ? Map.of() : snapshot.tokenEffects();
        final Map<String, Long> mutations = snapshot.keyMutationVersions() == null ? Map.of() : snapshot.keyMutationVersions();
        // One fresh mutable map per partition, even when empty: KeyMap.swap
        // installs the reference itself, so a shared empty map would be
        // mutated through two partitions at once.
        final Map<Partition, Map<String, KeyValue>> staged = new HashMap<>(partitionMap.size());
        for (final Partition partition : partitionMap.keySet()) {
            staged.put(partition, new HashMap<>());
        }
        long maxVersion = 0L;
        for (final Map.Entry<String, DataVersion> entry : entries.entrySet()) {
            if (entry.getKey() == null) {
                throw new IllegalArgumentException("key must not be null");
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException("state value must not be null");
            }
            final Partition partition = getPartitionForKey(entry.getKey());
            final KeyValue keyValue = new KeyValue(entry.getKey(), partitionMap.get(partition));
            keyValue.restore(entry.getValue());
            staged.get(partition).put(entry.getKey(), keyValue);
            if (entry.getValue().getVersion() > maxVersion) {
                maxVersion = entry.getValue().getVersion();
            }
        }
        final List<TokenEffect> toMaterialize = reconcileDecisions(effects, snapshot);
        // COMMIT under the monitor: swaps are O(partitions), not O(entries).
        synchronized (this) {
            final long commitStarted = System.nanoTime();
            try {
                if (snapshot.index() < appliedPosition.getIndex()) {
                    return false;
                }
                captureEpoch++;
                for (final Map.Entry<Partition, KeyMap> partitionEntry : partitionMap.entrySet()) {
                    partitionEntry.getValue().swap(staged.get(partitionEntry.getKey()));
                }
                // A full replacement: any cold copy is either in the installed
                // state (now hot) or superseded by its absence.
                pendingFlushes.clear();
                if (coldStore != null) {
                    coldStore.invalidateAll();
                }
                // The token records -- the sender's set + effects + order, authoritative.
                appliedWriteTokens.clear();
                appliedWriteTokens.addAll(tokens);
                tokenEffects.clear();
                tokenEffects.putAll(effects);
                keyMutationVersions.clear();
                keyMutationVersions.putAll(mutations);
                lastFlushVersion = snapshot.lastFlushVersion();
                if (maxVersion > globalVersion.get()) {
                    globalVersion.set(maxVersion);
                }
                for (final TokenEffect effect : toMaterialize) {
                    final long version = globalVersion.incrementAndGet();
                    partitionMap.get(getPartitionForKey(effect.key()))
                            .setEntry(effect.key(), new DataVersion(effect.data(), version));
                    keyMutationVersions.put(effect.key(), version);
                }
                // The boundary LAST (the BUG-3 torn-capture ordering): the position
                // is the coordinate where the (now reconciled) payload was installed.
                appliedPosition = new TermIndex((int) snapshot.term(), snapshot.index());
                return true;
            } finally {
                final long commitMillis = (System.nanoTime() - commitStarted) / 1_000_000L;
                lastInstallCommitMillis.set(commitMillis);
                maxInstallCommitMillis.accumulateAndGet(commitMillis, Math::max);
            }
        }
    }

    // Reconciliation decisions (I-APPLY) as a pure function of the sender's
    // snapshot: per key the highest-version carried effect is the settled one;
    // materialize it iff the sender's data does not reflect it and the
    // sender's order record does not supersede it. Oldest-first across keys,
    // purely for determinism.
    private static List<TokenEffect> reconcileDecisions(Map<String, TokenEffect> effects, Snapshot snapshot) {
        final Map<String, TokenEffect> settledByKey = new HashMap<>();
        for (final TokenEffect effect : effects.values()) {
            final TokenEffect current = settledByKey.get(effect.key());
            if (current == null || effect.version() > current.version()) {
                settledByKey.put(effect.key(), effect);
            }
        }
        final List<TokenEffect> toMaterialize = new ArrayList<>();
        for (final TokenEffect effect : settledByKey.values()) {
            if (!senderStateReflectsOrSupersedes(effect, snapshot)) {
                toMaterialize.add(effect);
            }
        }
        toMaterialize.sort(Comparator.comparingLong(TokenEffect::version));
        return toMaterialize;
    }

    /** Duration of the most recent {@link #installSnapshot(Snapshot)}, in milliseconds (0 if none). */
    public long lastInstallMillis() {
        return lastInstallMillis.get();
    }

    /** Longest {@link #installSnapshot(Snapshot)} observed, in milliseconds. */
    public long maxInstallMillis() {
        return maxInstallMillis.get();
    }

    /** Duration of the most recent install commit section (the monitor hold), in milliseconds. */
    public long lastInstallCommitMillis() {
        return lastInstallCommitMillis.get();
    }

    /** Longest install commit section observed, in milliseconds. */
    public long maxInstallCommitMillis() {
        return maxInstallCommitMillis.get();
    }

    private static boolean senderStateReflectsOrSupersedes(TokenEffect effect, Snapshot snapshot) {
        final DataVersion current = snapshot.entry(effect.key());
        if (current != null && dataEquals(current.getData(), effect.data())) {
            return true; // the sender's data reflects the effect
        }
        final long lastMutation = Math.max(snapshot.keyMutationVersions().getOrDefault(effect.key(), 0L),
                snapshot.lastFlushVersion());
        return lastMutation > effect.version(); // the sender's order record superseded it
    }

    /**
     * A detached copy of the applied-write tokens so far (BUG-2).
     */
    public synchronized Set<String> getAppliedWriteTokens() {
        return new HashSet<>(appliedWriteTokens);
    }

    private static final int WATERMARK_CAPTURE_ATTEMPTS = 3;

    // Position + token records + the counters that witness every mutator
    // (globalVersion for writes/deletes/expires/persists, lastFlushVersion
    // for flush, captureEpoch for whole-state replacement), copied under
    // one brief monitor hold. A scan whose re-check still sees these is
    // the same point in time as the locked capture; any change discards it.
    private record Watermark(TermIndex position, long globalVersion, long lastFlushVersion, long captureEpoch,
                             Set<String> appliedWriteTokens, Map<String, TokenEffect> tokenEffects,
                             Map<String, Long> keyMutationVersions) {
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
     * <p>Tries a watermark capture first: brief monitor hold for the position
     * and token records, partition scans unlocked, brief re-check that the
     * watermark still holds. Bounded retries, then the locked capture --
     * still the fallback and the deterministic path under contention.
     *
     * <p>The returned snapshot is fully detached: {@link DataVersion}s are immutable,
     * the position a value copy, the token set a copy -- later application cannot
     * disturb a captured state.
     */
    public Snapshot captureState() {
        final long started = System.nanoTime();
        final Optional<Snapshot> watermarked = tryCaptureWatermark();
        final Snapshot snapshot;
        if (watermarked.isPresent()) {
            snapshot = watermarked.get();
        } else {
            watermarkCaptureFallbacks.incrementAndGet();
            snapshot = captureStateLocked();
        }
        final long durationMillis = (System.nanoTime() - started) / 1_000_000L;
        lastCaptureMillis.set(durationMillis);
        maxCaptureMillis.accumulateAndGet(durationMillis, Math::max);
        return snapshot;
    }

    private Optional<Snapshot> tryCaptureWatermark() {
        for (int attempt = 0; attempt < WATERMARK_CAPTURE_ATTEMPTS; attempt++) {
            watermarkCaptureAttempts.incrementAndGet();
            final Watermark watermark;
            synchronized (this) {
                watermark = new Watermark(appliedPosition, globalVersion.get(), lastFlushVersion, captureEpoch,
                        new HashSet<>(appliedWriteTokens), new HashMap<>(tokenEffects),
                        new HashMap<>(keyMutationVersions));
            }
            final Map<String, DataVersion> state = capture();
            synchronized (this) {
                if (watermark.position().equals(appliedPosition)
                        && watermark.globalVersion() == globalVersion.get()
                        && watermark.lastFlushVersion() == lastFlushVersion
                        && watermark.captureEpoch() == captureEpoch) {
                    watermarkCaptureHits.incrementAndGet();
                    return Optional.of(new Snapshot(watermark.position().getTerm(), watermark.position().getIndex(),
                            state, watermark.appliedWriteTokens(), watermark.tokenEffects(),
                            watermark.keyMutationVersions(), watermark.lastFlushVersion()));
                }
            }
        }
        return Optional.empty();
    }

    private synchronized Snapshot captureStateLocked() {
        final Map<String, DataVersion> state = capture();
        // G8: the token's EFFECTS and the mutation ORDER ride the payload with the
        // token set -- the adopting side needs them to decide (I-SUPPRESS) for every
        // carried token and to materialize a missing, un-superseded effect.
        return new Snapshot(appliedPosition.getTerm(), appliedPosition.getIndex(), state,
                appliedWriteTokens, tokenEffects, keyMutationVersions, lastFlushVersion);
    }

    /** Duration of the most recent {@link #captureState()}, in milliseconds (0 if none). */
    public long lastCaptureMillis() {
        return lastCaptureMillis.get();
    }

    /** Longest {@link #captureState()} observed, in milliseconds. */
    public long maxCaptureMillis() {
        return maxCaptureMillis.get();
    }

    /** Cold-tier share of the most recent capture, in milliseconds (0 if untiered). */
    public long lastColdCaptureMillis() {
        return lastColdCaptureMillis.get();
    }

    /** Longest cold-tier share of any capture, in milliseconds. */
    public long maxColdCaptureMillis() {
        return maxColdCaptureMillis.get();
    }

    /** Watermark-capture scans attempted (per attempt, not per {@link #captureState()}). */
    public long watermarkCaptureAttempts() {
        return watermarkCaptureAttempts.get();
    }

    /** Watermark-capture scans that sealed without holding the monitor. */
    public long watermarkCaptureHits() {
        return watermarkCaptureHits.get();
    }

    /** {@link #captureState()} calls that exhausted the watermark retries and took the locked path. */
    public long watermarkCaptureFallbacks() {
        return watermarkCaptureFallbacks.get();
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
        captureEpoch++;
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
        // A full replacement: any cold copy is either in the installed state
        // (now hot) or superseded by its absence.
        pendingFlushes.clear();
        if (coldStore != null) {
            coldStore.invalidateAll();
        }
        if (maxVersion > globalVersion.get()) {
            globalVersion.set(maxVersion);
        }
    }
}
