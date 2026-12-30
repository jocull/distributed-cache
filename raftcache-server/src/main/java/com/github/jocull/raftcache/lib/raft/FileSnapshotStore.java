package com.github.jocull.raftcache.lib.raft;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * A {@link FileSnapshotStore} (SNAPSHOTS.md stage 6b): one file per snapshot boundary,
 * held under a caller-supplied directory, with atomic writes (write-to-temp + move).
 *
 * <p>Each snapshot is one file named for its boundary — {@code raft-snapshot-<term>-<index>.snap} —
 * so the boundary is recovered from the file's identity, without ever having to decode
 * the payload (which is the {@code lib.data} state machine's job, not the log layer's).
 * Only the latest is retained: {@link #save(TermIndex, byte[])} writes the new file
 * atomically and then unlinks every earlier one, leaving a single file in the directory.
 *
 * <p>Atomicity: bytes go to a same-directory temp file, are flushed, then moved over the
 * snapshot file via {@link StandardCopyOption#ATOMIC_MOVE} (falling back to a plain
 * {@code REPLACE_EXISTING} move where the filesystem cannot guarantee atomic rename).
 * A crash mid-save therefore leaves either the previous file or the new one intact — never
 * a torn snapshot.
 *
 * <p>The write is fully durable before {@code save} returns: {@link Files#move}
 * {@code ATOMIC_MOVE} plus the directory entry update make the new file visible only once
 * complete, and we fsync the directory after unlinking superseded files so the "latest"
 * designation itself does not vanish on power loss.
 */
public class FileSnapshotStore implements SnapshotStore {

    private static final Logger LOGGER = LoggerFactory.getLogger(FileSnapshotStore.class);
    private static final String PREFIX = "raft-snapshot-";
    private static final String SUFFIX = ".snap";
    private static final String TMP_SUFFIX = ".tmp";

    private final Path directory;

    public FileSnapshotStore(Path directory) {
        if (directory == null) {
            throw new IllegalArgumentException("directory must not be null");
        }
        this.directory = directory.toAbsolutePath().normalize();
        try {
            Files.createDirectories(this.directory);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to create snapshot directory " + this.directory, e);
        }
    }

    public FileSnapshotStore(String directory) {
        this(Paths.get(directory));
    }

    public Path getDirectory() {
        return directory;
    }

    @Override
    public void save(TermIndex boundary, byte[] payload) {
        validateBoundary(boundary);
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        if (payload.length == 0) {
            throw new IllegalArgumentException("payload must not be empty");
        }
        storeAtomically(boundary, temp -> Files.write(temp, payload));
        LOGGER.debug("Persisted snapshot {} ({} bytes) to {}", boundary, payload.length, directory.resolve(snapshotFile(boundary)));
    }

    @Override
    public void saveFrom(Path spool, TermIndex boundary) {
        validateBoundary(boundary);
        if (spool == null) {
            throw new IllegalArgumentException("spool must not be null");
        }
        if (!Files.isRegularFile(spool)) {
            throw new IllegalArgumentException("spool must be a regular file: " + spool);
        }
        try {
            if (Files.size(spool) == 0L) {
                throw new IllegalArgumentException("spool must not be empty");
            }
        } catch (IOException e) {
            throw new IllegalStateException("Failed to stat snapshot spool " + spool, e);
        }
        // Copy file->file into the temp: the spool stays put for its caller
        // (transfer resume, discard), and the publish below is the same
        // atomic move + supersede pass as save().
        storeAtomically(boundary, temp -> Files.copy(spool, temp, StandardCopyOption.REPLACE_EXISTING));
    }

    // The TermIndex constructor rejects both negative axes, which makes a negative term
    // look unreachable — but a deserialized or otherwise construction-bypassed boundary
    // reaches this guard with one (stage 6p). A negative term is not merely invalid, it is
    // UNRECOVERABLE: snapshotFile() would name it raft-snapshot--N-K.snap, a name parseBoundary()
    // can never read back, so this write would be the one loadLatest silently skips — while
    // deleteSuperseded() has already torn out every valid snapshot. Refuse BEFORE any
    // temp file, any write, any delete, in the shape of the sibling index guard.
    private static void validateBoundary(TermIndex boundary) {
        if (boundary == null) {
            throw new IllegalArgumentException("boundary must not be null");
        }
        if (boundary.getTerm() < 0) {
            throw new IllegalArgumentException("boundary term must not be negative: " + boundary);
        }
        if (boundary.getIndex() < 0) {
            throw new IllegalArgumentException("boundary index must not be negative: " + boundary);
        }
    }

    // Fill a same-directory temp file, move it over the snapshot file, drop
    // every earlier snapshot, and fsync the directory — the atomicity shape
    // both save() and saveFrom() publish through. A failed fill or move
    // leaves the previous snapshot intact and no temp behind.
    private void storeAtomically(TermIndex boundary, TempFill fill) {
        // Anchor the target in the store's directory: snapshotFile() returns only the file NAME
        // (its identity), so resolving it against here is what keeps the write -- and the
        // "delete every earlier snapshot" pass -- confined to this store's directory rather than
        // the process working directory.
        final Path target = directory.resolve(snapshotFile(boundary));
        final Path temp;
        try {
            temp = Files.createTempFile(directory, PREFIX, TMP_SUFFIX);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to create temp snapshot file under " + directory, e);
        }
        boolean moved = false;
        try {
            fill.fill(temp);
            moveOver(target, temp);
            moved = true;
            // Drop every earlier snapshot: only the latest is retained.
            deleteSuperseded(target);
            fsyncDirectory();
        } catch (IOException e) {
            throw new IllegalStateException("Failed to persist snapshot " + boundary + " to " + directory, e);
        } finally {
            if (!moved) {
                try {
                    Files.deleteIfExists(temp);
                } catch (IOException ignore) {
                    LOGGER.warn("Failed to delete abandoned temp snapshot file {}", temp);
                }
            }
        }
    }

    @FunctionalInterface
    private interface TempFill {
        void fill(Path temp) throws IOException;
    }

    @Override
    public Optional<Stored> loadLatest() {
        try (Stream<Path> files = Files.list(directory)) {
            // A file that LOOKS like a snapshot (name shape) but is not one -- e.g.
            // raft-snapshot-foo.snap from a crashed writer or a foreign tool (stage 6d), or a
            // valid name with a ZERO-BYTE body (stage 6o) -- is ignored with a warning rather
            // than allowed to blow up an otherwise clean load: every VALID snapshot in the
            // directory must still be recoverable. A hollow body cannot be the product of a
            // save (an empty payload is a caller error it rejects), so it is a no-snapshot,
            // exactly like an unparseable name.
            final List<Path> snapshots = new ArrayList<>();
            files.filter(this::isSnapshotFile).forEach(p -> {
                // The TYPE axis of the same family (stage 6q): the 6(d) gate is on the NAME
                // and the 6(o) gate is on the BODY — hasPayload is a stat, and a directory's
                // stat legitimately reports a positive size, so neither can express "am I a
                // regular file?", which is the only question a directory answers with "no".
                // A save() only ever writes regular files, so a non-regular entry that
                // carries a snapshot name is a foreign object: selecting it masks or blows
                // up the load (readAllBytes on it throws), and it is left in place. A
                // vanished or unstat'able entry lands here too (isRegularFile is false for
                // both): skipped, never masquerading as hollow-but-present.
                if (!Files.isRegularFile(p)) {
                    LOGGER.warn("Ignoring snapshot entry {} in {}: it is not a regular file, so it cannot carry a readable payload (a save writes only regular files)",
                            p.getFileName(), directory);
                    return;
                }
                try {
                    parseBoundary(p);
                } catch (RuntimeException e) {
                    LOGGER.warn("Ignoring snapshot file {} in {}: its name does not name a valid boundary ({})",
                            p.getFileName(), directory, e.getMessage());
                    return;
                }
                if (!hasPayload(p)) {
                    LOGGER.warn("Ignoring snapshot file {} in {}: it carries no payload (a save would never write a zero-byte snapshot)",
                            p.getFileName(), directory);
                    return;
                }
                snapshots.add(p);
            });
            if (snapshots.isEmpty()) {
                return Optional.empty();
            }
            final Path file = snapshots.stream()
                    .max(Comparator.comparing(FileSnapshotStore::parseBoundary, Comparator.naturalOrder()))
                    .get();
            final byte[] payload = Files.readAllBytes(file);
            return Optional.of(new Stored(parseBoundary(file), payload));
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load latest snapshot from " + directory, e);
        }
    }

    /**
     * The stable snapshot file name for a boundary: {@code raft-snapshot-<term>-<index>.snap}.
     * Term and index are both non-negative integers (enforced by {@link TermIndex}), so the
     * name is unambiguous and round-trips exactly.
     */
    static Path snapshotFile(TermIndex boundary) {
        return Paths.get(PREFIX + boundary.getTerm() + "-" + boundary.getIndex() + SUFFIX);
    }

    /**
     * Parse a boundary back out of a snapshot file's name. The caller guarantees the name
     * matches the {@code PREFIX<term>-<index>SUFFIX} shape (see {@link #snapshotFile}).
     */
    static TermIndex parseBoundary(Path file) {
        final String name = file.getFileName().toString();
        final int start = PREFIX.length();
        final int end = name.length() - SUFFIX.length();
        final String body = name.substring(start, end);
        final int dash = body.indexOf('-');
        if (dash < 0) {
            throw new IllegalArgumentException("Unparseable snapshot file name: " + name);
        }
        final int term = Integer.parseInt(body.substring(0, dash));
        final long index = Long.parseLong(body.substring(dash + 1));
        return new TermIndex(term, index);
    }

    private boolean isSnapshotFile(Path file) {
        final String name = file.getFileName().toString();
        return name.startsWith(PREFIX) && name.endsWith(SUFFIX) && !name.endsWith(TMP_SUFFIX);
    }

    /**
     * Whether a snapshot file actually carries a payload. A {@link #save} always writes
     * non-empty bytes (an empty payload is a caller error it rejects), so a file whose name
     * parses to a boundary but whose body is zero bytes could never have been produced by
     * this store: it is a crashed or foreign writer in a shared directory, the threat class
     * 6(d) established on the name axis. It is skipped on load, not handed back as a
     * snapshot the state machine cannot decode. A file that has vanished or cannot be
     * stat'ed is treated as hollow (skip) — never allowed to masquerade as a valid one.
     */
    private boolean hasPayload(Path file) {
        try {
            return Files.size(file) > 0L;
        } catch (IOException e) {
            LOGGER.warn("Skipping snapshot file {} in {}: it cannot be stat'ed ({})",
                    file.getFileName(), directory, e.toString());
            return false;
        }
    }

    /**
     * Move {@code source} onto {@code target}, preferring an atomic rename so readers never
     * observe a half-written snapshot; where the OS cannot guarantee that, a plain
     * {@code REPLACE_EXISTING} move is the best available (still leaves either full file).
     */
    private void moveOver(Path target, Path source) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private void deleteSuperseded(Path keep) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            files.filter(this::isSnapshotFile)
                    // The TYPE axis on the write path (stage 6q): a save() writes regular
                    // files and nothing else, so a NON-REGULAR entry with a snapshot-shaped
                    // name (a foreign directory) is not a superseded snapshot — deleting it
                    // would throw on a non-empty one (DirectoryNotEmptyException, escaping
                    // save as a RuntimeException AFTER the new file is already in place), or
                    // silently tear down a foreign object on an empty one. loadLatest skips
                    // the same shape, so sparing it here keeps the pair consistent: an
                    // entry that is not a regular file is inert under our naming scheme —
                    // never read, never torn out.
                    .filter(Files::isRegularFile)
                    .filter(p -> !p.equals(keep))
                    .forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException e) {
                            throw new RuntimeException("Failed to delete superseded snapshot " + p, e);
                        }
                    });
        }
    }

    /**
     * Best-effort sync of the directory entry so a rename/unlink does not vanish on power
     * loss. Not thrown on failure: some filesystems do not expose this.
     */
    private void fsyncDirectory() {
        try {
            final java.nio.channels.FileChannel channel =
                    java.nio.channels.FileChannel.open(directory, java.nio.file.StandardOpenOption.READ);
            try {
                channel.force(false);
            } finally {
                channel.close();
            }
        } catch (IOException ignore) {
            // Intentionally non-fatal: a directory sync the kernel may not support must
            // not be allowed to turn a successful save into a failure.
        }
    }
}
