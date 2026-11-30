package com.github.jocull.raftcache.cache;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The replicated cache: a key/value store applied, in log order, to committed commands.
 *
 * <p>Every replica must reach identical state from the same log, so nothing here depends on
 * anything but the log:
 * <ul>
 *     <li><b>Versions</b> are the log index of the write that stored a value.</li>
 *     <li><b>Time</b> is a replicated clock: the largest leader timestamp seen in any command
 *         ({@link CacheCodec.Envelope#stampMs()}), advancing at most
 *         {@link CacheLimits#maxClockStepMs()} per command. It never moves backwards, even when a
 *         new leader's clock is behind. Leaders stamp with {@link LeaderClock}, which does not
 *         trust wall clocks. Entries expire, and are removed, when an applied command advances
 *         the clock past their expiry; the leader proposes {@link CacheCommand.Tick} when idle
 *         so this happens without client writes. Expiry precision is therefore the tick
 *         interval.</li>
 *     <li><b>Limits</b> ({@link CacheLimits}) are replicated state, set through the log: a
 *         replica never takes them from local configuration, which could differ.</li>
 *     <li><b>Eviction</b>: when a write exceeds the memory budget, the least recently
 *         <em>written</em> entries are removed, in version order. Because the order comes from
 *         the log, every replica evicts the same entries at the same index with no extra log
 *         entries. (Least recently <em>read</em> would need reads, which are not replicated,
 *         so the leader would have to propose evictions; see docs/PLAN.md, Phase 3.)</li>
 *     <li><b>Sessions</b> (Raft thesis §6.3): each client registers a session and numbers its
 *         writes. The last response per session is remembered, so a retried request returns
 *         that response instead of applying twice. Sessions expire after a period of
 *         inactivity in replicated time, or when there are too many.</li>
 * </ul>
 * Reads ({@link #get}) are local; the caller provides linearizability (Raft ReadIndex).
 * Not thread-safe: one thread applies and reads.
 */
public final class CacheStateMachine {
    /** Bookkeeping cost charged per entry on top of its key, value and metadata bytes. */
    public static final int ENTRY_OVERHEAD_BYTES = 64;
    private static final byte SNAPSHOT_FORMAT = 2;

    private final Set<CacheMutation> mutations;

    private CacheLimits limits;
    private long appliedIndex;
    private long clockMs;
    private boolean clockStarted;
    private long usedBytes;
    private TreeMap<String, Item> items = new TreeMap<>();
    private TreeMap<Long, String> writeOrder = new TreeMap<>(); // version -> key, oldest first
    private TreeSet<Deadline> expiries = new TreeSet<>(); // (expiresAt, key)
    private TreeMap<Long, Session> sessions = new TreeMap<>();
    private TreeSet<SessionActivity> sessionActivity = new TreeSet<>(); // (lastActive, id)

    private static final class Item {
        final byte[] value;
        final SortedMap<String, String> metadata;
        final long version;
        final long expiresAtMs;
        final long size;

        Item(byte[] value, SortedMap<String, String> metadata, long version, long expiresAtMs, long size) {
            this.value = value;
            this.metadata = metadata;
            this.version = version;
            this.expiresAtMs = expiresAtMs;
            this.size = size;
        }
    }

    private static final class Session {
        final long id;
        long lastSeq;
        CacheResult lastResult;
        long lastActiveMs;

        Session(long id, long lastSeq, CacheResult lastResult, long lastActiveMs) {
            this.id = id;
            this.lastSeq = lastSeq;
            this.lastResult = lastResult;
            this.lastActiveMs = lastActiveMs;
        }
    }

    private record Deadline(long atMs, String key) implements Comparable<Deadline> {
        @Override
        public int compareTo(Deadline o) {
            final int c = Long.compare(atMs, o.atMs);
            return c != 0 ? c : key.compareTo(o.key);
        }
    }

    private record SessionActivity(long atMs, long id) implements Comparable<SessionActivity> {
        @Override
        public int compareTo(SessionActivity o) {
            final int c = Long.compare(atMs, o.atMs);
            return c != 0 ? c : Long.compare(id, o.id);
        }
    }

    /** A replica with {@link CacheLimits#DEFAULTS}; change them with {@link CacheCommand.SetLimits}. */
    public CacheStateMachine() {
        this(EnumSet.noneOf(CacheMutation.class));
    }

    /** With test-only reintroduced bugs. */
    public CacheStateMachine(Set<CacheMutation> mutations) {
        this(CacheLimits.DEFAULTS, mutations);
    }

    /**
     * Tests only: as if {@code SetLimits(initial)} had been applied before the first index. A
     * real replica must not start from local limits; that is what this class guards against.
     */
    CacheStateMachine(CacheLimits initial, Set<CacheMutation> mutations) {
        this.limits = initial;
        this.mutations = mutations.isEmpty() ? Collections.unmodifiableSet(EnumSet.noneOf(CacheMutation.class))
                : Collections.unmodifiableSet(EnumSet.copyOf(mutations));
    }

    private boolean has(CacheMutation m) {
        return mutations.contains(m);
    }

    // region Apply

    /**
     * Applies the command committed at {@code index}. Indexes must increase (Raft entries that
     * are not commands, such as no-ops and configuration changes, are simply skipped).
     */
    public Applied apply(long index, byte[] data) {
        if (index <= appliedIndex) {
            throw new IllegalStateException("apply " + index + " after " + appliedIndex);
        }
        appliedIndex = index;
        final CacheCodec.Envelope env;
        try {
            env = CacheCodec.decode(data);
        } catch (CacheCodec.MalformedException e) {
            return new Applied(new CacheResult.Invalid(e.getMessage()), false, List.of());
        }
        final List<Applied.Removal> removals = new ArrayList<>();
        advanceClock(env.stampMs(), removals);

        final CacheCommand cmd = env.command();
        final long sessionId = cmd.sessionId();
        if (sessionId == CacheCommand.NO_SESSION) {
            return new Applied(execute(index, cmd, removals), false, removals);
        }
        final Session s = sessions.get(sessionId);
        if (s == null) {
            return new Applied(new CacheResult.SessionExpired(), false, removals);
        }
        touch(s);
        final long seq = cmd.sequence();
        if (seq == s.lastSeq && !has(CacheMutation.SKIP_SESSION_DEDUP)) {
            return new Applied(s.lastResult, true, removals);
        }
        if (seq < s.lastSeq) {
            return new Applied(new CacheResult.StaleRequest(s.lastSeq), false, removals);
        }
        final CacheResult result = execute(index, cmd, removals);
        s.lastSeq = seq;
        s.lastResult = result;
        return new Applied(result, false, removals);
    }

    private CacheResult execute(long index, CacheCommand cmd, List<Applied.Removal> removals) {
        if (cmd instanceof CacheCommand.RegisterSession) {
            final Session s = new Session(index, 0, null, clockMs);
            sessions.put(s.id, s);
            sessionActivity.add(new SessionActivity(s.lastActiveMs, s.id));
            enforceSessionCap();
            return new CacheResult.SessionRegistered(index);
        }
        if (cmd instanceof CacheCommand.Tick) {
            return new CacheResult.Ticked();
        }
        if (cmd instanceof CacheCommand.SetLimits sl) {
            limits = sl.limits();
            evictToBudget(removals);
            enforceSessionCap();
            return new CacheResult.LimitsSet();
        }
        if (cmd instanceof CacheCommand.Put p) {
            final long current = versionOf(p.key());
            if (!conditionHolds(p.ifVersion(), current)) {
                return new CacheResult.ConditionFailed(current);
            }
            final long size = entrySize(p.key(), p.valueLength(), p.metadata());
            if (size > limits.maxBytes()) {
                return new CacheResult.TooLarge(size, limits.maxBytes());
            }
            removeItem(p.key());
            final long expiresAt = p.ttlMs() == 0 ? 0 : saturatedAdd(clockMs, p.ttlMs());
            final Item item = new Item(p.valueUnsafe().clone(), p.metadata(), index, expiresAt, size);
            items.put(p.key(), item);
            writeOrder.put(index, p.key());
            if (expiresAt > 0) {
                expiries.add(new Deadline(expiresAt, p.key()));
            }
            usedBytes += size;
            // The new entry is the most recent write and fits on its own, so it is never evicted here.
            evictToBudget(removals);
            return new CacheResult.Written(index);
        }
        if (cmd instanceof CacheCommand.Delete d) {
            final long current = versionOf(d.key());
            if (!conditionHolds(d.ifVersion(), current)) {
                return new CacheResult.ConditionFailed(current);
            }
            return new CacheResult.Deleted(removeItem(d.key()) != null);
        }
        throw new IllegalArgumentException("unknown command " + cmd);
    }

    private void evictToBudget(List<Applied.Removal> removals) {
        while (usedBytes > limits.maxBytes()) {
            final String victim = writeOrder.firstEntry().getValue();
            final Item removed = removeItem(victim);
            removals.add(new Applied.Removal(victim, removed.version, Applied.Reason.EVICTED));
        }
    }

    private void enforceSessionCap() {
        while (sessions.size() > limits.maxSessions()) {
            expireSession(sessionActivity.first().id());
        }
    }

    private boolean conditionHolds(long ifVersion, long current) {
        return ifVersion == CacheCommand.ANY_VERSION || ifVersion == current
                || has(CacheMutation.IGNORE_VERSION_CHECK);
    }

    private long versionOf(String key) {
        final Item item = items.get(key);
        return item == null ? CacheCommand.ABSENT : item.version;
    }

    private void advanceClock(long stampMs, List<Applied.Removal> removals) {
        if (!clockStarted) {
            clockStarted = true; // the first stamp sets the starting point
            clockMs = Math.max(0, stampMs);
        } else if (stampMs > clockMs) {
            clockMs = Math.min(stampMs, saturatedAdd(clockMs, limits.maxClockStepMs()));
        }
        while (!expiries.isEmpty() && expiries.first().atMs() <= clockMs) {
            final String key = expiries.first().key();
            final Item removed = removeItem(key);
            removals.add(new Applied.Removal(key, removed.version, Applied.Reason.EXPIRED));
        }
        while (!sessionActivity.isEmpty()
                && saturatedAdd(sessionActivity.first().atMs(), limits.sessionTimeoutMs()) <= clockMs) {
            expireSession(sessionActivity.first().id());
        }
    }

    private void touch(Session s) {
        sessionActivity.remove(new SessionActivity(s.lastActiveMs, s.id));
        s.lastActiveMs = clockMs;
        sessionActivity.add(new SessionActivity(s.lastActiveMs, s.id));
    }

    private void expireSession(long id) {
        final Session s = sessions.remove(id);
        sessionActivity.remove(new SessionActivity(s.lastActiveMs, s.id));
    }

    private Item removeItem(String key) {
        final Item item = items.remove(key);
        if (item != null) {
            writeOrder.remove(item.version);
            if (item.expiresAtMs > 0) {
                expiries.remove(new Deadline(item.expiresAtMs, key));
            }
            usedBytes -= item.size;
        }
        return item;
    }

    private static long saturatedAdd(long a, long b) {
        final long r = a + b;
        return ((a ^ r) & (b ^ r)) < 0 ? Long.MAX_VALUE : r;
    }

    /** What an entry counts against {@link CacheLimits#maxBytes()}. */
    public static long entrySize(String key, int valueLength, SortedMap<String, String> metadata) {
        long size = ENTRY_OVERHEAD_BYTES + utf8Length(key) + valueLength;
        for (var e : metadata.entrySet()) {
            size += utf8Length(e.getKey()) + utf8Length(e.getValue());
        }
        return size;
    }

    private static int utf8Length(String s) {
        return s.getBytes(StandardCharsets.UTF_8).length;
    }

    // endregion

    // region Reads and introspection

    /** The current value of {@code key}, as of the last applied index. */
    public Optional<CacheValue> get(String key) {
        final Item item = items.get(key);
        if (item == null || (item.expiresAtMs > 0 && item.expiresAtMs <= clockMs)) {
            return Optional.empty();
        }
        return Optional.of(new CacheValue(item.value, item.metadata, item.version, item.expiresAtMs));
    }

    /** The limits in effect, as last set through the log. */
    public CacheLimits limits() {
        return limits;
    }

    public long appliedIndex() {
        return appliedIndex;
    }

    /** The replicated clock: the largest leader timestamp applied so far. */
    public long clockMs() {
        return clockMs;
    }

    public long usedBytes() {
        return usedBytes;
    }

    public int size() {
        return items.size();
    }

    public int sessionCount() {
        return sessions.size();
    }

    public boolean hasSession(long id) {
        return sessions.containsKey(id);
    }

    /** Every key with its version, in key order. */
    public SortedMap<String, Long> versions() {
        final TreeMap<String, Long> result = new TreeMap<>();
        items.forEach((k, v) -> result.put(k, v.version));
        return result;
    }

    // endregion

    // region Snapshots

    /** The complete state; restoring it on any replica reproduces this one exactly. */
    public byte[] snapshot() {
        return freeze().write();
    }

    /**
     * The state as of now, frozen so that {@link Frozen#write()} can serialize it on another
     * thread while this replica keeps applying. Costs one reference copy per key and session,
     * not a copy of the values: entries are immutable, and sessions (which change in place)
     * are copied.
     */
    public Frozen freeze() {
        final List<FrozenSession> frozenSessions = new ArrayList<>(sessions.size());
        if (!has(CacheMutation.SNAPSHOT_OMITS_SESSIONS)) {
            for (Session s : sessions.values()) {
                frozenSessions.add(new FrozenSession(s.id, s.lastSeq, s.lastActiveMs, s.lastResult));
            }
        }
        // Keys and values, not the map's entries: TreeMap entries change when the map does.
        final String[] keys = new String[items.size()];
        final Item[] values = new Item[items.size()];
        int i = 0;
        for (var e : items.entrySet()) {
            keys[i] = e.getKey();
            values[i++] = e.getValue();
        }
        return new Frozen(appliedIndex, clockMs, clockStarted,
                has(CacheMutation.SNAPSHOT_OMITS_LIMITS) ? CacheLimits.DEFAULTS : limits, keys, values, frozenSessions);
    }

    private record FrozenSession(long id, long lastSeq, long lastActiveMs, CacheResult lastResult) {
    }

    /** A replica's state at one applied index; serializes to what {@link #snapshot()} returned then. */
    public static final class Frozen {
        private final long appliedIndex;
        private final long clockMs;
        private final boolean clockStarted;
        private final CacheLimits limits;
        private final String[] keys;
        private final Item[] items;
        private final List<FrozenSession> sessions;

        private Frozen(long appliedIndex, long clockMs, boolean clockStarted, CacheLimits limits, String[] keys,
                       Item[] items, List<FrozenSession> sessions) {
            this.appliedIndex = appliedIndex;
            this.clockMs = clockMs;
            this.clockStarted = clockStarted;
            this.limits = limits;
            this.keys = keys;
            this.items = items;
            this.sessions = sessions;
        }

        public long appliedIndex() {
            return appliedIndex;
        }

        /** The snapshot bytes. Safe on any thread, any number of times. */
        public byte[] write() {
            final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeByte(SNAPSHOT_FORMAT);
                out.writeLong(appliedIndex);
                out.writeLong(clockMs);
                out.writeBoolean(clockStarted);
                CacheCodec.writeLimits(out, limits);
                out.writeInt(items.length);
                for (int i = 0; i < items.length; i++) {
                    final Item item = items[i];
                    CacheCodec.writeString(out, keys[i]);
                    CacheCodec.writeBytes(out, item.value);
                    CacheCodec.writeMetadata(out, item.metadata);
                    out.writeLong(item.version);
                    out.writeLong(item.expiresAtMs);
                }
                out.writeInt(sessions.size());
                for (FrozenSession s : sessions) {
                    out.writeLong(s.id());
                    out.writeLong(s.lastSeq());
                    out.writeLong(s.lastActiveMs());
                    out.writeBoolean(s.lastResult() != null);
                    if (s.lastResult() != null) {
                        CacheCodec.writeResult(out, s.lastResult());
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return bytes.toByteArray();
        }
    }

    /**
     * Replaces all state with a snapshot. On malformed input, throws and leaves state unchanged.
     * Accepts exactly what {@link #snapshot()} writes (keys and session ids in increasing order,
     * no repeats, unique versions, canonical booleans), so restoring is one-to-one: two replicas
     * can't read the same bytes into different states, and a damaged snapshot can't slip in
     * half-sensible accounting (a repeated key once counted its bytes twice; fuzzing found the
     * looser reader).
     */
    public void restore(byte[] snapshot) {
        final TreeMap<String, Item> newItems = new TreeMap<>();
        final TreeMap<Long, String> newWriteOrder = new TreeMap<>();
        final TreeSet<Deadline> newExpiries = new TreeSet<>();
        final TreeMap<Long, Session> newSessions = new TreeMap<>();
        final TreeSet<SessionActivity> newActivity = new TreeSet<>();
        long newUsed = 0;
        final long newApplied;
        final long newClock;
        final boolean newClockStarted;
        final CacheLimits newLimits;
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(snapshot))) {
            final byte format = in.readByte();
            if (format != SNAPSHOT_FORMAT) {
                throw new IllegalArgumentException("unknown snapshot format " + format);
            }
            newApplied = in.readLong();
            newClock = in.readLong();
            newClockStarted = CacheCodec.readBoolean(in);
            newLimits = CacheCodec.readLimits(in);
            final int itemCount = in.readInt();
            if (itemCount < 0 || newApplied < 0 || newClock < 0) {
                throw new IllegalArgumentException("negative count, index or clock");
            }
            for (int i = 0; i < itemCount; i++) {
                final String key = CacheCodec.readString(in);
                CacheCommand.validateKey(key);
                if (!newItems.isEmpty() && key.compareTo(newItems.lastKey()) <= 0) {
                    throw new IllegalArgumentException("keys out of order or repeated");
                }
                final byte[] value = CacheCodec.readBytes(in);
                final SortedMap<String, String> metadata = CacheCodec.readMetadata(in);
                final long version = in.readLong();
                final long expiresAt = in.readLong();
                if (version < 1 || version > newApplied || newWriteOrder.containsKey(version) || expiresAt < 0) {
                    throw new IllegalArgumentException("bad version " + version + " or expiry " + expiresAt);
                }
                final long size = entrySize(key, value.length, metadata);
                newItems.put(key, new Item(value, metadata, version, expiresAt, size));
                newWriteOrder.put(version, key);
                if (expiresAt > 0) {
                    newExpiries.add(new Deadline(expiresAt, key));
                }
                newUsed += size;
            }
            final int sessionCount = in.readInt();
            if (sessionCount < 0) {
                throw new IllegalArgumentException("negative session count");
            }
            for (int i = 0; i < sessionCount; i++) {
                final long id = in.readLong();
                final long lastSeq = in.readLong();
                final long lastActive = in.readLong();
                if (id < 1 || (!newSessions.isEmpty() && id <= newSessions.lastKey()) || lastSeq < 0 || lastActive < 0) {
                    throw new IllegalArgumentException("bad session " + id);
                }
                final CacheResult lastResult = CacheCodec.readBoolean(in) ? CacheCodec.readResult(in) : null;
                newSessions.put(id, new Session(id, lastSeq, lastResult, lastActive));
                newActivity.add(new SessionActivity(lastActive, id));
            }
            if (in.available() != 0) {
                throw new IllegalArgumentException("trailing bytes in snapshot");
            }
        } catch (EOFException e) {
            throw new IllegalArgumentException("truncated snapshot", e);
        } catch (IOException | CacheCodec.MalformedException e) {
            throw new IllegalArgumentException("malformed snapshot: " + e.getMessage(), e);
        }
        appliedIndex = newApplied;
        clockMs = newClock;
        clockStarted = newClockStarted;
        limits = newLimits;
        usedBytes = newUsed;
        items = newItems;
        writeOrder = newWriteOrder;
        expiries = newExpiries;
        sessions = newSessions;
        sessionActivity = newActivity;
    }

    // endregion

    @Override
    public String toString() {
        return "CacheStateMachine[applied=" + appliedIndex + " clock=" + clockMs + " " + limits + " entries=" + items.size()
                + " bytes=" + usedBytes + " sessions=" + sessions.size() + "]";
    }
}
