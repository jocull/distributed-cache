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
 * <p>Methods are {@code synchronized}: the demotion thread and the read
 * path will share this one monitor when wiring lands; correctness first.
 */
public class FileColdStore implements ColdStore {

    private static final Logger LOGGER = LoggerFactory.getLogger(FileColdStore.class);

    private static final byte[] MAGIC = "RAFTCLD1".getBytes(StandardCharsets.US_ASCII);
    private static final byte VERSION = 1;
    private static final int HEADER_LENGTH = MAGIC.length + 1;
    private static final long DEFAULT_MAX_SEGMENT_BYTES = 16L * 1024 * 1024;

    private final Path directory;
    private final long maxSegmentBytes;
    private final Clock clock;

    private final Map<Integer, SegmentState> segments = new HashMap<>();
    private final Map<Integer, Map<String, IndexEntry>> index = new HashMap<>();
    private boolean closed = false;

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
        if (directory == null) {
            throw new IllegalArgumentException("directory must not be null");
        }
        if (maxSegmentBytes <= HEADER_LENGTH) {
            throw new IllegalArgumentException("maxSegmentBytes must exceed the segment header length: " + maxSegmentBytes);
        }
        Objects.requireNonNull(clock, "clock must not be null");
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
    public synchronized void put(int partition, String key, DataVersion value) {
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
            writeFully(state.channel, ByteBuffer.wrap(record), offset);
            state.channel.force(false);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to flush cold entry '" + key + "' (partition " + partition + ")", e);
        }
        state.writeOffset += record.length;
        state.size += record.length;
        index.computeIfAbsent(partition, p -> new HashMap<>()).put(key,
                new IndexEntry(state.generation, offset, value.getVersion(), record.length, value.getExpiresAtEpochMillis()));
    }

    @Override
    public synchronized Optional<DataVersion> get(int partition, String key) {
        ensureOpen();
        validatePartition(partition);
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        final IndexEntry entry = partitionIndex == null ? null : partitionIndex.get(key);
        if (entry == null) {
            return Optional.empty();
        }
        final SegmentState state = segments.get(partition);
        if (state == null || state.generation != entry.generation()) {
            partitionIndex.remove(key);
            return Optional.empty();
        }
        final Optional<DataVersion> decoded = readRecord(state.channel, key, entry);
        if (decoded.isEmpty()) {
            partitionIndex.remove(key);
            return Optional.empty();
        }
        if (!decoded.get().isExpired(clock.millis())) {
            return decoded;
        }
        partitionIndex.remove(key);
        return Optional.empty();
    }

    @Override
    public synchronized void invalidate(int partition, String key) {
        ensureOpen();
        validatePartition(partition);
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        if (partitionIndex != null) {
            partitionIndex.remove(key);
        }
    }

    @Override
    public synchronized void invalidateAll() {
        ensureOpen();
        index.clear();
    }

    @Override
    public synchronized Map<String, DataVersion> entries(int partition) {
        ensureOpen();
        validatePartition(partition);
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        if (partitionIndex == null || partitionIndex.isEmpty()) {
            return Map.of();
        }
        final Map<String, DataVersion> live = new LinkedHashMap<>();
        for (final String key : new ArrayList<>(partitionIndex.keySet())) {
            get(partition, key).ifPresent(value -> live.put(key, value));
        }
        return live;
    }

    @Override
    public synchronized int sweepExpired(long nowEpochMillis) {
        ensureOpen();
        int removed = 0;
        for (final Map<String, IndexEntry> partitionIndex : index.values()) {
            final Iterator<Map.Entry<String, IndexEntry>> iterator = partitionIndex.entrySet().iterator();
            while (iterator.hasNext()) {
                if (iterator.next().getValue().expiresAt() <= nowEpochMillis) {
                    iterator.remove();
                    removed++;
                }
            }
        }
        return removed;
    }

    @Override
    public synchronized int entryCount() {
        ensureOpen();
        int total = 0;
        for (final Map<String, IndexEntry> partitionIndex : index.values()) {
            total += partitionIndex.size();
        }
        return total;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (final SegmentState state : segments.values()) {
            try {
                state.channel.force(false);
                state.channel.close();
            } catch (IOException e) {
                LOGGER.warn("Failed to close cold segment {}", state.file, e);
            }
        }
        segments.clear();
        index.clear();
    }

    // Segments and rotation

    private SegmentState segmentFor(int partition) {
        final SegmentState existing = segments.get(partition);
        if (existing != null) {
            return existing;
        }
        final Path file = segmentFile(partition, 0);
        try {
            final FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            channel.truncate(0L);
            writeFully(channel, ByteBuffer.wrap(headerBytes()), 0L);
            channel.force(false);
            final SegmentState state = new SegmentState(file, 0, channel, HEADER_LENGTH);
            segments.put(partition, state);
            return state;
        } catch (IOException e) {
            throw new IllegalStateException("Failed to open cold segment " + file, e);
        }
    }

    private SegmentState rotate(int partition, SegmentState old) {
        final int nextGeneration = old.generation + 1;
        final Path temp = directory.resolve(segmentFile(partition, nextGeneration) + ".tmp");
        final Path target = segmentFile(partition, nextGeneration);
        final Map<String, IndexEntry> partitionIndex = index.get(partition);
        final List<Map.Entry<String, IndexEntry>> live = partitionIndex == null
                ? List.of() : new ArrayList<>(partitionIndex.entrySet());
        final Map<String, DataVersion> liveValues = new LinkedHashMap<>();
        for (final Map.Entry<String, IndexEntry> entry : live) {
            readRecord(old.channel, entry.getKey(), entry.getValue())
                    .filter(value -> !value.isExpired(clock.millis()))
                    .ifPresent(value -> liveValues.put(entry.getKey(), value));
        }
        final Map<String, IndexEntry> rebuilt = new HashMap<>();
        long writeOffset = HEADER_LENGTH;
        try (FileChannel out = FileChannel.open(temp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            writeFully(out, ByteBuffer.wrap(headerBytes()), 0L);
            for (final Map.Entry<String, DataVersion> entry : liveValues.entrySet()) {
                final byte[] record = encodeRecord(entry.getKey(), entry.getValue());
                writeFully(out, ByteBuffer.wrap(record), writeOffset);
                rebuilt.put(entry.getKey(), new IndexEntry(nextGeneration, writeOffset,
                        entry.getValue().getVersion(), record.length, entry.getValue().getExpiresAtEpochMillis()));
                writeOffset += record.length;
            }
            out.force(false);
        } catch (IOException e) {
            deleteQuietly(temp);
            throw new IllegalStateException("Cold segment rotation for partition " + partition + " failed; old segment kept", e);
        }
        FileChannel replacement = null;
        try {
            moveOver(target, temp);
            replacement = FileChannel.open(target, StandardOpenOption.READ, StandardOpenOption.WRITE);
        } catch (IOException e) {
            deleteQuietly(temp);
            throw new IllegalStateException("Cold segment rotation for partition " + partition + " failed; old segment kept", e);
        }
        try {
            old.channel.close();
        } catch (IOException e) {
            LOGGER.warn("Failed to close rotated-out cold segment {}", old.file, e);
        }
        deleteQuietly(old.file);
        fsyncDirectory();
        final SegmentState next = new SegmentState(target, nextGeneration, replacement, writeOffset);
        segments.put(partition, next);
        index.put(partition, rebuilt);
        return next;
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
            final Decoded decoded = decodePayload(payload);
            if (!decoded.key().equals(key) || decoded.value().getVersion() != entry.version()
                    || decoded.value().getExpiresAtEpochMillis() != entry.expiresAt()) {
                return Optional.empty();
            }
            return Optional.of(decoded.value());
        } catch (IOException e) {
            return Optional.empty();
        }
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

    private void fsyncDirectory() {
        try {
            final FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ);
            try {
                channel.force(false);
            } finally {
                channel.close();
            }
        } catch (IOException ignore) {
            // Best-effort, like FileSnapshotStore: some filesystems expose no directory sync.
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
