package com.github.jocull.raftcache.lib.data;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.util.Objects;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;

/**
 * A {@link ColdStore} over per-partition append-only segment files
 * (design/HOT-COLD-TIERING-P1.md): {@code cold-<partition>-<generation>.seg}
 * under a caller-supplied directory.
 *
 * <p>Each record is a length-prefixed, CRC-32-checked payload carrying the
 * key, the version stamp and the absolute expiry — the {@link DataVersion}
 * shape, node-local only. The cold index is in-memory and built solely by
 * {@link #put}; the constructor discards any pre-existing segment files
 * and starts with an empty index, because the cold tier is per-node local
 * storage a terminated node loses wholesale (HOT-COLD-TIERING.md §5).
 *
 * <p>Locking is per partition: one monitor per partition, held for append,
 * rotation, and compaction on that partition only, so a flush on one partition
 * never blocks another. The index maps are concurrent, so cold reads
 * ({@link #get}), invalidation ({@link #invalidate},
 * {@link #invalidateIfVersion}), and the index-only probe ({@link #isIndexed})
 * take no monitor at all; a read that races a segment retirement re-resolves
 * from the current index. Multi-partition operations (sweep, invalidateAll,
 * close) take the locks one partition at a time. Callers never hold the
 * {@link PartitionMap} monitor across a disk read here: promotion fetches
 * first, then installs under its own lock. {@link #entries} snapshots the
 * index under the lock and decodes outside it (positioned {@link FileChannel}
 * reads are thread-safe), revalidating each record afterwards, so a capture
 * never holds a partition lock for disk I/O.
 *
 * <p>Rotation is two-phase so its disk I/O never holds a partition lock:
 * the triggering put rolls to a fresh active segment and seals the filled
 * one under a brief hold, then rewrites the sealed generation's live
 * records off the lock, then repoints the index under another brief hold.
 * The sealed generation stays readable until the repoint lands, so a read
 * or capture concurrent with a rotation sees either the old or the new
 * record — never a miss for live data.
 */
public class FileColdStore implements ColdStore {

    private static final Logger LOGGER = LoggerFactory.getLogger(FileColdStore.class);

    private static final byte[] MAGIC = "RAFTCLD1".getBytes(StandardCharsets.US_ASCII);
    private static final byte VERSION = 1;
    private static final int HEADER_LENGTH = MAGIC.length + 1;
    private static final long DEFAULT_MAX_SEGMENT_BYTES = 16L * 1024 * 1024;
    private static final String DECODED_CACHE_MAX_BYTES_PROPERTY = "cache.coldDecodedCacheMaxBytes";
    private static final long DEFAULT_DECODED_CACHE_MAX_BYTES = 64L * 1024 * 1024;
    // Rough per-entry charge on top of the payload bytes: the CacheKey/CachedValue
    // records, the map node, and the DataVersion shell. The payload dominates, so
    // an estimate is enough to bound the cache.
    private static final int CACHE_ENTRY_OVERHEAD_BYTES = 128;
    // Bound on get's re-resolve loop: a closed-channel read means the segment
    // was retired mid-read, and the current index resolves to an open one —
    // the loop converges in a couple of iterations on a live store.
    private static final int MAX_GET_RETRIES = 64;

    private final Path directory;
    private final long maxSegmentBytes;
    private final Clock clock;

    // partition -> generation -> segment. A partition can hold several live
    // generations at once (rotation compacts one segment, not the partition);
    // `active` names the generation appends go to.
    // Outer maps are concurrent: different partitions touch them under
    // different locks. Inner per-partition maps are plain HashMaps, guarded
    // by that partition's lock only.
    private final Map<Integer, Map<Integer, SegmentState>> generations = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<Integer, SegmentState> active = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<Integer, Integer> nextGeneration = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<Integer, Map<String, IndexEntry>> index = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<Integer, Object> partitionLocks = new java.util.concurrent.ConcurrentHashMap<>();
    private volatile boolean closed = false;
    // partition -> sealed generations awaiting off-lock compaction, in seal
    // order. Guarded by the partition monitor; drained by the put that seals
    // (and retried by later puts after a failed compaction).
    private final Map<Integer, List<SegmentState>> pendingCompaction = new java.util.concurrent.ConcurrentHashMap<>();
    private final AtomicLong rotations = new AtomicLong();
    private final AtomicLong lastRotationMillis = new AtomicLong();
    private final AtomicLong maxRotationMillis = new AtomicLong();
    private final AtomicLong maxRotationLockMillis = new AtomicLong();

    private Object lockFor(int partition) {
        return partitionLocks.computeIfAbsent(partition, k -> new Object());
    }

    // Memoized validated reads. An IndexEntry is an immutable record, so while
    // the index maps key -> that same entry the on-disk record cannot have
    // changed, and the decoded value is identical to what a re-read would
    // produce: hand out the cached DataVersion instead of re-reading and
    // re-decoding. Capture sweeps the whole cold store every snapshot interval
    // (3 payload copies per record read), which is the largest allocator under
    // saturation; the cache turns those into hits. Bounded by bytes so a
    // memory-tight device can cap it (0 disables = uncached reads). A tag
    // mismatch (write, rotation, invalidation) is a miss, so the cache can
    // never serve a value the index no longer points at. DataVersion is treated
    // as immutable everywhere (PartitionMap#capture relies on the same), so a
    // cached value is safe to share.
    private final long decodedCacheMaxBytes;
    private final LinkedHashMap<CacheKey, CachedValue> decodedCache =
            new LinkedHashMap<>(16, 0.75f, true);
    private final Object decodedCacheLock = new Object();
    private long decodedCacheBytes;
    private final AtomicLong decodedCacheHits = new AtomicLong();
    private final AtomicLong decodedCacheMisses = new AtomicLong();
    private final AtomicLong decodedCacheEvictions = new AtomicLong();

    public FileColdStore(Path directory) {
        this(directory, DEFAULT_MAX_SEGMENT_BYTES, Clock.systemUTC());
    }

    public FileColdStore(String directory) {
        this(Paths.get(directory));
    }

    public FileColdStore(Path directory, long maxSegmentBytes) {
        this(directory, maxSegmentBytes, Clock.systemUTC());
    }

    public FileColdStore(String directory, long maxSegmentBytes) {
        this(Paths.get(directory), maxSegmentBytes);
    }

    public FileColdStore(Path directory, Clock clock) {
        this(directory, DEFAULT_MAX_SEGMENT_BYTES, clock);
    }

    /**
     * Same as the two-argument constructor, but expiry is evaluated against
     * {@code clock} instead of the system clock — a tiered {@link PartitionMap}
     * and its cold store share one injectable clock in tests.
     */
    public FileColdStore(Path directory, long maxSegmentBytes, Clock clock) {
        this(directory, maxSegmentBytes, clock, decodedCacheMaxBytesFromProperty());
    }

    /**
     * Same as the three-argument constructor, but the decoded-value cache bound
     * is explicit instead of read from {@code cache.coldDecodedCacheMaxBytes}.
     */
    FileColdStore(Path directory, long maxSegmentBytes, Clock clock, long decodedCacheMaxBytes) {
        if (directory == null) {
            throw new IllegalArgumentException("directory must not be null");
        }
        if (maxSegmentBytes <= HEADER_LENGTH) {
            throw new IllegalArgumentException("maxSegmentBytes must exceed the segment header length: " + maxSegmentBytes);
        }
        Objects.requireNonNull(clock, "clock must not be null");
        this.decodedCacheMaxBytes = Math.max(0L, decodedCacheMaxBytes);
        this.directory = directory.toAbsolutePath().normalize();
        this.maxSegmentBytes = maxSegmentBytes;
        this.clock = clock;
        try {
            Files.createDirectories(this.directory);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to create cold-store directory " + this.directory, e);
        }
        discardExistingSegments();
    }

    @Override
    public void put(int partition, String key, DataVersion value) {
        synchronized (lockFor(partition)) {
            putLocked(partition, key, value);
        }
        // A rotation may have sealed a generation; compact it off the
        // partition lock so readers and writers are never blocked by the
        // rewrite I/O. Also retries anything a previous put left pending.
        compactPending(partition);
    }

    private void putLocked(int partition, String key, DataVersion value) {
        ensureOpen();
        validatePartition(partition);
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }
        if (value.getVersion() < 0) {
            throw new IllegalArgumentException("version must not be negative: " + value.getVersion());
        }
        final byte[] record = encodeRecord(key, value);
        SegmentState state = segmentFor(partition);
        if (state.size > HEADER_LENGTH && state.size + record.length > maxSegmentBytes) {
            state = rotate(partition, state);
        }
        final long offset = state.writeOffset;
        try {
            // No force() per record: the cold tier is not a durability
            // mechanism (HOT-COLD-TIERING.md §5 — discarded on open, rebuilt
            // from the Raft log), so syncing every append only throttled the
            // flush path. The write lands in the OS page cache; a process
            // kill keeps it, and a torn tail after an OS crash reads back
            // as a CRC/length miss, never as data.
            writeFully(state.channel, ByteBuffer.wrap(record), offset);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to flush cold entry '" + key + "' (partition " + partition + ")", e);
        }
        state.writeOffset += record.length;
        state.size += record.length;
        index.computeIfAbsent(partition, p -> new java.util.concurrent.ConcurrentHashMap<>()).put(key,
                new IndexEntry(state.generation, offset, value.getVersion(), record.length, value.getExpiresAtEpochMillis()));
    }

    @Override
    public Optional<DataVersion> get(int partition, String key) {
        ensureOpen();
        validatePartition(partition);
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        // Lock-free read: resolve the index entry, positioned-read outside
        // the partition monitor, re-resolving if a read races a segment
        // retirement — the same shape entries() uses. A value is only ever
        // returned for the entry resolved for that read.
        for (int attempt = 0; ; attempt++) {
            final Map<String, IndexEntry> partitionIndex = index.get(partition);
            final IndexEntry entry = partitionIndex == null ? null : partitionIndex.get(key);
            if (entry == null) {
                return Optional.empty();
            }
            final Map<Integer, SegmentState> partitionGenerations = generations.get(partition);
            final SegmentState state =
                    partitionGenerations == null ? null : partitionGenerations.get(entry.generation());
            if (state == null) {
                removeIfIndexedAt(partition, key, entry);
                return Optional.empty();
            }
            // Memoized read: the index still points at this exact record, so a
            // cached value for it is identical to what the disk holds.
            final DataVersion cached = cacheGet(partition, key, entry);
            if (cached != null) {
                if (cached.isExpired(clock.millis())) {
                    removeIfIndexedAt(partition, key, entry);
                    return Optional.empty();
                }
                return Optional.of(cached);
            }
            final Optional<DataVersion> decoded;
            try {
                decoded = readRecordChecked(state.channel, key, entry);
            } catch (IOException e) {
                if (e instanceof ClosedChannelException) {
                    // The generation was retired mid-read (compaction, reap,
                    // or close); re-resolve from the current index.
                    if (attempt >= MAX_GET_RETRIES) {
                        return Optional.empty();
                    }
                    continue;
                }
                reapFailedValidation(partition, key, entry);
                return Optional.empty();
            }
            if (decoded.isEmpty()) {
                reapFailedValidation(partition, key, entry);
                return Optional.empty();
            }
            if (decoded.get().isExpired(clock.millis())) {
                removeIfIndexedAt(partition, key, entry);
                return Optional.empty();
            }
            cachePut(partition, key, entry, decoded.get());
            return decoded;
        }
    }

    /** Drops a failed-validation record's index entry, if it still is exactly {@code entry}. */
    private void reapFailedValidation(int partition, String key, IndexEntry entry) {
        if (removeIfIndexedAt(partition, key, entry)) {
            LOGGER.warn("Cold record for '{}' (partition {}, generation {}) failed validation "
                            + "(CRC, length, key/version/expiry, or truncated); dropping the index entry",
                    key, partition, entry.generation());
        }
    }

    private static long decodedCacheMaxBytesFromProperty() {
        final String raw = System.getProperty(DECODED_CACHE_MAX_BYTES_PROPERTY, "")
                .trim();
        if (raw.isEmpty()) {
            return DEFAULT_DECODED_CACHE_MAX_BYTES;
        }
        try {
            return Math.max(0L, Long.parseLong(raw));
        } catch (NumberFormatException e) {
            LOGGER.warn("Invalid {} '{}'; using the default of {} bytes",
                    DECODED_CACHE_MAX_BYTES_PROPERTY, raw, DEFAULT_DECODED_CACHE_MAX_BYTES);
            return DEFAULT_DECODED_CACHE_MAX_BYTES;
        }
    }

    private record CacheKey(int partition, String key) {
    }

    private record CachedValue(IndexEntry tag, DataVersion value, long bytes) {
    }

    /**
     * The cached value for {@code key} iff the index still maps it to exactly
     * {@code tag}; otherwise null (and any stale entry is dropped). A hit means
     * the on-disk record is unchanged since it was validated, so the value is
     * identical to a fresh read.
     */
    private DataVersion cacheGet(int partition, String key, IndexEntry tag) {
        if (decodedCacheMaxBytes <= 0L) {
            return null;
        }
        synchronized (decodedCacheLock) {
            final CachedValue cached = decodedCache.get(new CacheKey(partition, key));
            if (cached == null) {
                decodedCacheMisses.incrementAndGet();
                return null;
            }
            if (!cached.tag().equals(tag)) {
                decodedCacheBytes -= cached.bytes();
                decodedCache.remove(new CacheKey(partition, key));
                decodedCacheMisses.incrementAndGet();
                return null;
            }
            decodedCacheHits.incrementAndGet();
            return cached.value();
        }
    }

    private void cachePut(int partition, String key, IndexEntry tag, DataVersion value) {
        if (decodedCacheMaxBytes <= 0L) {
            return;
        }
        synchronized (decodedCacheLock) {
            final CacheKey cacheKey = new CacheKey(partition, key);
            final CachedValue previous = decodedCache.get(cacheKey);
            final long bytes = decodedValueBytes(value);
            if (previous != null) {
                decodedCacheBytes -= previous.bytes();
            }
            decodedCache.put(cacheKey, new CachedValue(tag, value, bytes));
            decodedCacheBytes += bytes;
            while (decodedCacheBytes > decodedCacheMaxBytes && !decodedCache.isEmpty()) {
                // accessOrder iteration: eldest first
                final CacheKey victim = decodedCache.keySet().iterator().next();
                final CachedValue evicted = decodedCache.remove(victim);
                if (evicted != null) {
                    decodedCacheBytes -= evicted.bytes();
                    decodedCacheEvictions.incrementAndGet();
                }
            }
        }
    }

    /** Drops the cached value for {@code key}, if any (index-change hygiene). */
    private void cacheRemove(int partition, String key) {
        if (decodedCacheMaxBytes <= 0L) {
            return;
        }
        synchronized (decodedCacheLock) {
            final CachedValue removed = decodedCache.remove(new CacheKey(partition, key));
            if (removed != null) {
                decodedCacheBytes -= removed.bytes();
            }
        }
    }

    /** Drops every cached value for {@code partition} (flush hygiene). */
    private void cacheRemovePartition(int partition) {
        if (decodedCacheMaxBytes <= 0L) {
            return;
        }
        synchronized (decodedCacheLock) {
            final var iterator = decodedCache.entrySet().iterator();
            while (iterator.hasNext()) {
                final Map.Entry<CacheKey, CachedValue> entry = iterator.next();
                if (entry.getKey().partition() == partition) {
                    decodedCacheBytes -= entry.getValue().bytes();
                    iterator.remove();
                }
            }
        }
    }

    private static long decodedValueBytes(DataVersion value) {
        long bytes = CACHE_ENTRY_OVERHEAD_BYTES;
        for (final byte[] field : value.getData().values()) {
            bytes += field.length;
        }
        return bytes;
    }

    /** Cache hits (a validated read served without disk I/O). */
    public long decodedCacheHits() {
        return decodedCacheHits.get();
    }

    /** Cache misses, including stale-tag drops. */
    public long decodedCacheMisses() {
        return decodedCacheMisses.get();
    }

    /** Entries evicted to stay within the byte bound. */
    public long decodedCacheEvictions() {
        return decodedCacheEvictions.get();
    }

    /** Bytes currently charged to the decoded-value cache. */
    public long decodedCacheBytes() {
        synchronized (decodedCacheLock) {
            return decodedCacheBytes;
        }
    }

    /** The configured cache bound in bytes (0 = caching disabled). */
    public long decodedCacheMaxBytes() {
        return decodedCacheMaxBytes;
    }

    @Override
    public void invalidate(int partition, String key) {
        ensureOpen();
        validatePartition(partition);
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        if (partitionIndex != null) {
            partitionIndex.remove(key);
            cacheRemove(partition, key);
        }
    }

    @Override
    public boolean invalidateIfVersion(int partition, String key, long version) {
        ensureOpen();
        validatePartition(partition);
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        if (partitionIndex == null) {
            return false;
        }
        final IndexEntry current = partitionIndex.get(key);
        if (current == null || current.version() != version) {
            return false;
        }
        // remove(key, value) fails if a concurrent put repointed the entry, so
        // a flush completion can never reap a newer cold copy.
        final boolean removed = partitionIndex.remove(key, current);
        if (removed) {
            cacheRemove(partition, key);
        }
        return removed;
    }

    @Override
    public boolean isIndexed(int partition, String key, long version) {
        ensureOpen();
        validatePartition(partition);
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        final IndexEntry entry = partitionIndex == null ? null : partitionIndex.get(key);
        return entry != null && entry.version() == version;
    }

    @Override
    public void invalidateAll() {
        ensureOpen();
        for (final Integer partition : new ArrayList<>(index.keySet())) {
            synchronized (lockFor(partition)) {
                ensureOpen();
                index.remove(partition);
                cacheRemovePartition(partition);
            }
        }
    }

    @Override
    public Map<String, DataVersion> entries(int partition) {
        // Brief lock: copy the index (IndexEntry is immutable) together with
        // each record's SegmentState, whose channel positioned reads can use
        // thread-safely. Decode outside the lock, then revalidate: a record
        // moved by a write, invalidation, or rotation is re-fetched once.
        final List<IndexedRecord> snapshot;
        synchronized (lockFor(partition)) {
            ensureOpen();
            validatePartition(partition);
            final Map<String, IndexEntry> partitionIndex = index.get(partition);
            if (partitionIndex == null || partitionIndex.isEmpty()) {
                return Map.of();
            }
            final Map<Integer, SegmentState> partitionGenerations = generations.get(partition);
            final List<IndexedRecord> copied = new ArrayList<>(partitionIndex.size());
            for (final Map.Entry<String, IndexEntry> entry : new ArrayList<>(partitionIndex.entrySet())) {
                final SegmentState state = partitionGenerations == null
                        ? null : partitionGenerations.get(entry.getValue().generation());
                if (state == null) {
                    partitionIndex.remove(entry.getKey());
                } else {
                    copied.add(new IndexedRecord(entry.getKey(), entry.getValue(), state));
                }
            }
            snapshot = copied;
        }
        final Map<String, DataVersion> live = new LinkedHashMap<>();
        for (final IndexedRecord record : snapshot) {
            final Optional<DataVersion> decoded;
            // Memoized read: skip the positioned read + CRC validation when the
            // index still points at the exact record that was validated before.
            final DataVersion cached = cacheGet(partition, record.key(), record.entry());
            if (cached != null) {
                decoded = Optional.of(cached);
            } else {
                try {
                    decoded = readRecordChecked(record.state().channel, record.key(), record.entry());
                } catch (IOException e) {
                    // Segment rotated away (or truncated) mid-decode: the new
                    // index, if any, is the only source of truth left.
                    get(partition, record.key()).ifPresent(value -> live.put(record.key(), value));
                    continue;
                }
            }
            if (decoded.isEmpty()) {
                // Corrupt record: reap it only if the index still points at
                // exactly this record; a moved entry is re-fetched instead.
                if (removeIfIndexedAt(partition, record.key(), record.entry())) {
                    LOGGER.warn("Cold record for '{}' (partition {}, generation {}) failed validation "
                                    + "(CRC, length, key/version/expiry, or truncated); dropping the index entry",
                            record.key(), partition, record.entry().generation());
                } else {
                    get(partition, record.key()).ifPresent(value -> live.put(record.key(), value));
                }
                continue;
            }
            if (decoded.get().isExpired(clock.millis())) {
                if (!removeIfIndexedAt(partition, record.key(), record.entry())) {
                    get(partition, record.key()).ifPresent(value -> live.put(record.key(), value));
                }
                continue;
            }
            if (isIndexed(partition, record.key(), decoded.get().getVersion())) {
                cachePut(partition, record.key(), record.entry(), decoded.get());
                live.put(record.key(), decoded.get());
            } else {
                get(partition, record.key()).ifPresent(value -> live.put(record.key(), value));
            }
        }
        return live;
    }

    /** Drops the index entry only if it still is exactly {@code entry}. */
    private boolean removeIfIndexedAt(int partition, String key, IndexEntry entry) {
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        final boolean removed = partitionIndex != null && partitionIndex.remove(key, entry);
        if (removed) {
            cacheRemove(partition, key);
        }
        return removed;
    }

    private record IndexedRecord(String key, IndexEntry entry, SegmentState state) {
    }

    @Override
    public int sweepExpired(long nowEpochMillis) {
        ensureOpen();
        int removed = 0;
        for (final Integer partition : new ArrayList<>(index.keySet())) {
            synchronized (lockFor(partition)) {
                ensureOpen();
                final Map<String, IndexEntry> partitionIndex = index.get(partition);
                if (partitionIndex == null) {
                    continue;
                }
                final Iterator<Map.Entry<String, IndexEntry>> iterator = partitionIndex.entrySet().iterator();
                while (iterator.hasNext()) {
                    final Map.Entry<String, IndexEntry> entry = iterator.next();
                    if (entry.getValue().expiresAt() <= nowEpochMillis) {
                        iterator.remove();
                        cacheRemove(partition, entry.getKey());
                        removed++;
                    }
                }
            }
        }
        return removed;
    }

    @Override
    public int entryCount() {
        ensureOpen();
        int total = 0;
        for (final Integer partition : new ArrayList<>(index.keySet())) {
            synchronized (lockFor(partition)) {
                ensureOpen();
                final Map<String, IndexEntry> partitionIndex = index.get(partition);
                if (partitionIndex != null) {
                    total += partitionIndex.size();
                }
            }
        }
        return total;
    }

    /** Number of segment rotations performed. */
    public long rotations() {
        return rotations.get();
    }

    /** Duration of the most recent rotation, in milliseconds (0 if none). */
    public long lastRotationMillis() {
        return lastRotationMillis.get();
    }

    /** Longest rotation observed, in milliseconds. */
    public long maxRotationMillis() {
        return maxRotationMillis.get();
    }

    /**
     * Longest partition-lock hold a rotation took — phase 1 (swap + seal) or
     * phase 3 (index repoint) — in milliseconds. The phase-2 rewrite runs
     * off the lock, so this is what rotation costs other readers and writers.
     */
    public long maxRotationLockMillis() {
        return maxRotationLockMillis.get();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        final java.util.Set<Integer> partitions = new java.util.TreeSet<>();
        partitions.addAll(generations.keySet());
        partitions.addAll(active.keySet());
        partitions.addAll(index.keySet());
        partitions.addAll(pendingCompaction.keySet());
        for (final Integer partition : partitions) {
            synchronized (lockFor(partition)) {
                final Map<Integer, SegmentState> partitionGenerations = generations.remove(partition);
                if (partitionGenerations != null) {
                    for (final SegmentState state : partitionGenerations.values()) {
                        try {
                            // No force(): the tier is not durable; close
                            // just releases the file handle.
                            state.channel.close();
                        } catch (IOException e) {
                            LOGGER.warn("Failed to close cold segment {}", state.file, e);
                        }
                    }
                }
                active.remove(partition);
                nextGeneration.remove(partition);
                index.remove(partition);
                pendingCompaction.remove(partition);
            }
        }
        synchronized (decodedCacheLock) {
            decodedCache.clear();
            decodedCacheBytes = 0L;
        }
    }

    // Segments and rotation

    private SegmentState segmentFor(int partition) {
        final SegmentState existing = active.get(partition);
        if (existing != null) {
            return existing;
        }
        final SegmentState state = createSegment(partition, 0);
        active.put(partition, state);
        nextGeneration.put(partition, 1);
        return state;
    }

    private SegmentState createSegment(int partition, int generation) {
        final Path file = segmentFile(partition, generation);
        try {
            final FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            channel.truncate(0L);
            // No force(): OS defaults suffice — the index is in-memory and
            // the constructor discards pre-existing segments on open.
            writeFully(channel, ByteBuffer.wrap(headerBytes()), 0L);
            final SegmentState state = new SegmentState(file, generation, channel, HEADER_LENGTH);
            generations.computeIfAbsent(partition, p -> new java.util.concurrent.ConcurrentHashMap<>()).put(generation, state);
            return state;
        } catch (IOException e) {
            throw new IllegalStateException("Failed to open cold segment " + file, e);
        }
    }

    /**
     * Rotation phase 1, under the partition lock: roll to a fresh active
     * segment and seal the filled one. Compaction is per segment, not per
     * partition: live records indexed to {@code old}'s generation are
     * rewritten into fresh generations off the lock ({@link #compactPending}),
     * then {@code old} is retired; other generations are untouched. The live
     * set is packed across as many generations as needed to stay under
     * {@code maxSegmentBytes} each (one oversized record alone), so a
     * partition whose live set exceeds the cap still only rotates the
     * segment that filled — rewriting the whole live set on every append
     * was the rotation storm the 256 MB stress run exposed. A segment whose
     * bytes are all still live just rolls to a fresh generation.
     */
    private SegmentState rotate(int partition, SegmentState old) {
        final long started = System.nanoTime();
        try {
            final SegmentState fresh = createSegment(partition, allocateGeneration(partition));
            active.put(partition, fresh);
            if (!allLive(partition, old)) {
                // Seal `old`: appends move to `fresh`, so no new index entry
                // can point at `old`; off-lock compaction reclaims it. Until
                // the repoint lands, `old` stays readable through its index
                // entries, so concurrent reads never miss live data.
                pendingCompaction.computeIfAbsent(partition, p -> new ArrayList<>()).add(old);
            }
            return fresh;
        } finally {
            final long durationMillis = (System.nanoTime() - started) / 1_000_000L;
            rotations.incrementAndGet();
            lastRotationMillis.set(durationMillis);
            maxRotationMillis.accumulateAndGet(durationMillis, Math::max);
            maxRotationLockMillis.accumulateAndGet(durationMillis, Math::max);
        }
    }

    /** Whether every byte past the header of {@code old} is still indexed. */
    private boolean allLive(int partition, SegmentState old) {
        long liveBytes = 0L;
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        if (partitionIndex != null) {
            for (final IndexEntry entry : partitionIndex.values()) {
                if (entry.generation() == old.generation) {
                    liveBytes += entry.size();
                }
            }
        }
        return liveBytes + HEADER_LENGTH >= old.size;
    }

    /**
     * Drains the sealed generations awaiting compaction: each one's live
     * records are rewritten off the partition lock, then the index is
     * repointed under a brief hold. A generation that fails to rewrite stays
     * pending for a later put to retry — its records remain readable through
     * the sealed generation until then, so no acknowledged read is lost.
     */
    private void compactPending(int partition) {
        while (true) {
            final List<SegmentState> batch;
            synchronized (lockFor(partition)) {
                if (closed) {
                    return;
                }
                final List<SegmentState> pending = pendingCompaction.get(partition);
                if (pending == null || pending.isEmpty()) {
                    return;
                }
                batch = new ArrayList<>(pending);
                pending.clear();
            }
            int i = 0;
            for (; i < batch.size(); i++) {
                try {
                    compactSealedGeneration(partition, batch.get(i));
                } catch (RuntimeException failure) {
                    LOGGER.warn("Cold compaction failed for a sealed segment of partition {}; "
                            + "a later put will retry", partition, failure);
                    break;
                }
            }
            if (i == batch.size()) {
                continue; // drained; re-check in case another put sealed more
            }
            synchronized (lockFor(partition)) {
                final List<SegmentState> pending =
                        pendingCompaction.computeIfAbsent(partition, p -> new ArrayList<>());
                for (; i < batch.size(); i++) {
                    pending.add(batch.get(i));
                }
            }
            return;
        }
    }

    /**
     * Compacts one sealed generation: phase 2 rewrites its live records into
     * fresh generations off the partition lock; phase 3 repoints the index
     * and retires the sealed generation under a brief hold.
     */
    private void compactSealedGeneration(int partition, SegmentState sealed) {
        // Phase 2a, brief lock: snapshot the index entries pointing at the
        // sealed generation. Phase 1 stopped appends to it, so this set only
        // shrinks (invalidations, expiry sweeps) — stable enough to decode
        // off the lock.
        final List<Map.Entry<String, IndexEntry>> snapshot = new ArrayList<>();
        synchronized (lockFor(partition)) {
            final Map<String, IndexEntry> partitionIndex = index.get(partition);
            if (partitionIndex != null) {
                for (final Map.Entry<String, IndexEntry> entry : new ArrayList<>(partitionIndex.entrySet())) {
                    if (entry.getValue().generation() == sealed.generation) {
                        snapshot.add(entry);
                    }
                }
            }
        }
        // Phase 2b, off the lock: decode, drop expired, re-encode, and pack
        // the live records into fresh generations. Positioned reads on the
        // sealed channel are thread-safe; nothing here holds the lock.
        final List<Encoded> live = new ArrayList<>();
        for (final Map.Entry<String, IndexEntry> entry : snapshot) {
            readRecord(sealed.channel, entry.getKey(), entry.getValue())
                    .filter(value -> !value.isExpired(clock.millis()))
                    .ifPresent(value -> live.add(new Encoded(entry.getKey(), value,
                            encodeRecord(entry.getKey(), value))));
        }
        final List<SegmentState> written = new ArrayList<>();
        final Map<String, IndexEntry> rebuilt = new HashMap<>();
        if (!live.isEmpty()) {
            final List<List<Encoded>> packs = new ArrayList<>();
            List<Encoded> current = new ArrayList<>();
            long currentSize = HEADER_LENGTH;
            for (final Encoded encoded : live) {
                if (!current.isEmpty() && currentSize + encoded.record().length > maxSegmentBytes) {
                    packs.add(current);
                    current = new ArrayList<>();
                    currentSize = HEADER_LENGTH;
                }
                current.add(encoded);
                currentSize += encoded.record().length;
            }
            if (!current.isEmpty() || packs.isEmpty()) {
                packs.add(current);
            }
            try {
                for (final List<Encoded> pack : packs) {
                    final int generation = allocateGeneration(partition);
                    final Map<String, IndexEntry> packIndex = new HashMap<>();
                    final SegmentState state = writeGeneration(partition, generation, pack, packIndex);
                    written.add(state);
                    rebuilt.putAll(packIndex);
                }
            } catch (RuntimeException failure) {
                for (final SegmentState state : written) {
                    try {
                        state.channel.close();
                    } catch (IOException ignore) {
                        // Best-effort cleanup of a half-written set; the
                        // sealed generation stays live and pending.
                    }
                    deleteQuietly(state.file);
                }
                throw failure;
            }
        }
        // Phase 3, brief lock: repoint the index, then retire the sealed
        // generation. A key overwritten while compaction was off the lock now
        // indexes the fresh active generation — the repoint skips it, so the
        // newer value always wins.
        final long started = System.nanoTime();
        try {
            synchronized (lockFor(partition)) {
                if (closed) {
                    for (final SegmentState state : written) {
                        try {
                            state.channel.close();
                        } catch (IOException ignore) {
                            // The store is closing; its files are discarded on next open.
                        }
                        deleteQuietly(state.file);
                    }
                    return;
                }
                final Map<String, IndexEntry> partitionIndex = index.get(partition);
                if (partitionIndex != null) {
                    for (final Map.Entry<String, IndexEntry> entry : rebuilt.entrySet()) {
                        final IndexEntry current = partitionIndex.get(entry.getKey());
                        if (current != null && current.generation() == sealed.generation) {
                            partitionIndex.put(entry.getKey(), entry.getValue());
                        }
                    }
                    // Live records of `sealed` that expired or failed to decode
                    // drop out with the generation.
                    partitionIndex.values().removeIf(entry -> entry.generation() == sealed.generation);
                }
                final Map<Integer, SegmentState> partitionGenerations = generations.get(partition);
                if (partitionGenerations != null) {
                    partitionGenerations.remove(sealed.generation);
                    for (final SegmentState state : written) {
                        partitionGenerations.put(state.generation, state);
                    }
                }
                if (sealed.channel.isOpen()) {
                    try {
                        sealed.channel.close();
                    } catch (IOException e) {
                        LOGGER.warn("Failed to close compacted cold segment {}", sealed.file, e);
                    }
                }
                deleteQuietly(sealed.file);
                reapUnreferencedGenerations(partition);
            }
        } finally {
            maxRotationLockMillis.accumulateAndGet((System.nanoTime() - started) / 1_000_000L, Math::max);
        }
    }

    /**
     * Drops generations no index entry references any more — under overwrite
     * churn a pack is orphaned the rotation after it is written, and without
     * this the cold directory would grow with total appends instead of the
     * live set. The active generation stays even when empty: a failed append
     * can leave it unreferenced, and retiring it would break the write path.
     * Caller holds the partition lock.
     */
    private void reapUnreferencedGenerations(int partition) {
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        final java.util.Set<Integer> referenced = new java.util.HashSet<>();
        if (partitionIndex != null) {
            for (final IndexEntry entry : partitionIndex.values()) {
                referenced.add(entry.generation());
            }
        }
        final Map<Integer, SegmentState> partitionGenerations = generations.get(partition);
        if (partitionGenerations == null) {
            return;
        }
        final SegmentState currentActive = active.get(partition);
        final int activeGeneration = currentActive == null ? -1 : currentActive.generation;
        final Iterator<Map.Entry<Integer, SegmentState>> iterator = partitionGenerations.entrySet().iterator();
        while (iterator.hasNext()) {
            final Map.Entry<Integer, SegmentState> candidate = iterator.next();
            if (candidate.getKey() == activeGeneration || referenced.contains(candidate.getKey())) {
                continue;
            }
            final SegmentState state = candidate.getValue();
            if (state.channel.isOpen()) {
                try {
                    state.channel.close();
                } catch (IOException e) {
                    LOGGER.warn("Failed to close unreferenced cold segment {}", state.file, e);
                }
            }
            deleteQuietly(state.file);
            iterator.remove();
            final List<SegmentState> pending = pendingCompaction.get(partition);
            if (pending != null) {
                pending.removeIf(segment -> segment.generation == state.generation);
            }
        }
    }

    private int allocateGeneration(int partition) {
        return nextGeneration.merge(partition, 1, Integer::sum) - 1;
    }

    private record Encoded(String key, DataVersion value, byte[] record) {
    }

    private SegmentState writeGeneration(int partition, int generation, List<Encoded> records,
                                         Map<String, IndexEntry> packIndex) {
        final Path temp = directory.resolve(segmentFile(partition, generation) + ".tmp");
        final Path target = segmentFile(partition, generation);
        long writeOffset = HEADER_LENGTH;
        try (FileChannel out = FileChannel.open(temp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            writeFully(out, ByteBuffer.wrap(headerBytes()), 0L);
            for (final Encoded encoded : records) {
                writeFully(out, ByteBuffer.wrap(encoded.record()), writeOffset);
                packIndex.put(encoded.key(), new IndexEntry(generation, writeOffset,
                        encoded.value().getVersion(), encoded.record().length,
                        encoded.value().getExpiresAtEpochMillis()));
                writeOffset += encoded.record().length;
            }
            // No force() before the move: the cold tier is not durable
            // (discarded on open), and the atomic move is what protects
            // readers — a crash mid-rotation leaves a .tmp file the next
            // open discards, with the old segment and index untouched.
            // Forcing here held the partition lock for seconds on slow
            // storage, stalling every writer and reader of the partition.
        } catch (IOException e) {
            deleteQuietly(temp);
            throw new IllegalStateException("Cold segment rotation for partition " + partition + " failed; old segment kept", e);
        }
        try {
            moveOver(target, temp);
            final FileChannel channel = FileChannel.open(target, StandardOpenOption.READ, StandardOpenOption.WRITE);
            return new SegmentState(target, generation, channel, writeOffset);
        } catch (IOException e) {
            deleteQuietly(temp);
            throw new IllegalStateException("Cold segment rotation for partition " + partition + " failed; old segment kept", e);
        }
    }

    // Encoding / decoding

    private static byte[] encodeRecord(String key, DataVersion value) {
        try {
            final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            final DataOutputStream out = new DataOutputStream(buffer);
            final byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            out.writeInt(keyBytes.length);
            out.write(keyBytes);
            out.writeLong(value.getVersion());
            out.writeLong(value.getExpiresAtEpochMillis());
            out.writeInt(value.getData().size());
            for (final Map.Entry<String, byte[]> field : value.getData().entrySet()) {
                final byte[] nameBytes = field.getKey().getBytes(StandardCharsets.UTF_8);
                out.writeInt(nameBytes.length);
                out.write(nameBytes);
                out.writeInt(field.getValue().length);
                out.write(field.getValue());
            }
            out.flush();
            final byte[] payload = buffer.toByteArray();
            final CRC32 crc = new CRC32();
            crc.update(payload);
            final ByteBuffer record = ByteBuffer.allocate(4 + payload.length + 4);
            record.putInt(payload.length);
            record.put(payload);
            record.putInt((int) crc.getValue());
            record.flip();
            return record.array();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to encode cold record for key '" + key + "'", e);
        }
    }

    private Optional<DataVersion> readRecord(FileChannel channel, String key, IndexEntry entry) {
        try {
            return readRecordChecked(channel, key, entry);
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    // Like readRecord, but an unreadable segment (closed by rotation,
    // truncated) throws instead of masquerading as a corrupt record: the
    // caller must re-fetch from the current index, not reap this entry.
    private Optional<DataVersion> readRecordChecked(FileChannel channel, String key, IndexEntry entry)
            throws IOException {
        final byte[] raw = readExactly(channel, entry.offset(), entry.size());
        if (raw.length < 8) {
            return Optional.empty();
        }
        final DataInputStream in = new DataInputStream(new ByteArrayInputStream(raw));
        final int payloadLength = in.readInt();
        if (payloadLength < 0 || 4L + payloadLength + 4L != entry.size()) {
            return Optional.empty();
        }
        final byte[] payload = new byte[payloadLength];
        in.readFully(payload);
        final int storedCrc = in.readInt();
        final CRC32 crc = new CRC32();
        crc.update(payload);
        if ((int) crc.getValue() != storedCrc) {
            return Optional.empty();
        }
        final Decoded decoded;
        try {
            decoded = decodePayload(payload);
        } catch (IOException e) {
            return Optional.empty();
        }
        if (!decoded.key().equals(key) || decoded.value().getVersion() != entry.version()
                || decoded.value().getExpiresAtEpochMillis() != entry.expiresAt()) {
            return Optional.empty();
        }
        return Optional.of(decoded.value());
    }

    private record Decoded(String key, DataVersion value) {
    }

    private static Decoded decodePayload(byte[] payload) throws IOException {
        final DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        final int keyLength = in.readInt();
        if (keyLength < 0) {
            throw new IOException("Malformed cold record payload");
        }
        final byte[] keyBytes = new byte[keyLength];
        in.readFully(keyBytes);
        final long version = in.readLong();
        final long expiresAt = in.readLong();
        final int fieldCount = in.readInt();
        if (fieldCount < 0) {
            throw new IOException("Malformed cold record payload");
        }
        final Map<String, byte[]> data = new LinkedHashMap<>();
        for (int i = 0; i < fieldCount; i++) {
            final int nameLength = in.readInt();
            if (nameLength < 0) {
                throw new IOException("Malformed cold record payload");
            }
            final byte[] nameBytes = new byte[nameLength];
            in.readFully(nameBytes);
            final int valueLength = in.readInt();
            if (valueLength < 0) {
                throw new IOException("Malformed cold record payload");
            }
            final byte[] valueBytes = new byte[valueLength];
            in.readFully(valueBytes);
            data.put(new String(nameBytes, StandardCharsets.UTF_8), valueBytes);
        }
        if (in.available() != 0) {
            throw new IOException("Trailing bytes in cold record payload");
        }
        return new Decoded(new String(keyBytes, StandardCharsets.UTF_8), new DataVersion(data, version, expiresAt));
    }

    // Helpers

    private static byte[] headerBytes() {
        final ByteBuffer header = ByteBuffer.allocate(HEADER_LENGTH);
        header.put(MAGIC);
        header.put(VERSION);
        return header.array();
    }

    private Path segmentFile(int partition, int generation) {
        return directory.resolve("cold-" + partition + "-" + generation + ".seg");
    }

    private void discardExistingSegments() {
        try (var files = Files.list(directory)) {
            files.filter(Files::isRegularFile)
                    .filter(p -> {
                        final String name = p.getFileName().toString();
                        return name.startsWith("cold-") && (name.endsWith(".seg") || name.endsWith(".seg.tmp"));
                    })
                    .forEach(FileColdStore::deleteQuietly);
        } catch (IOException e) {
            LOGGER.warn("Could not scan cold-store directory {} on open; starting with an empty index", directory, e);
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("Cold store is closed");
        }
    }

    private static void validatePartition(int partition) {
        if (partition < 0) {
            throw new IllegalArgumentException("partition must not be negative: " + partition);
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer, long position) throws IOException {
        long at = position;
        while (buffer.hasRemaining()) {
            final int written = channel.write(buffer, at);
            if (written < 0) {
                throw new IOException("Write to cold segment reached end of channel at " + at);
            }
            at += written;
        }
    }

    private static byte[] readExactly(FileChannel channel, long position, long length) throws IOException {
        final ByteBuffer buffer = ByteBuffer.allocate((int) length);
        long at = position;
        while (buffer.hasRemaining()) {
            final int read = channel.read(buffer, at);
            if (read < 0) {
                throw new IOException("Cold segment truncated at " + at);
            }
            at += read;
        }
        buffer.flip();
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    private void moveOver(Path target, Path source) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException e) {
            LOGGER.warn("Failed to delete {}", path, e);
        }
    }

    private record IndexEntry(int generation, long offset, long version, long size, long expiresAt) {
    }

    private static final class SegmentState {
        final Path file;
        final int generation;
        final FileChannel channel;
        long writeOffset;
        long size;

        SegmentState(Path file, int generation, FileChannel channel, long size) {
            this.file = file;
            this.generation = generation;
            this.channel = channel;
            this.writeOffset = size;
            this.size = size;
        }
    }
}
