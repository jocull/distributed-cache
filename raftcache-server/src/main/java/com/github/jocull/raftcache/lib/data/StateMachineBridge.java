package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.communication.KeyDataDeleteInput;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataFlushInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataReadInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.event.EventSubscriber;
import com.github.jocull.raftcache.lib.raft.RaftLog;
import com.github.jocull.raftcache.lib.raft.TermIndex;
import com.github.jocull.raftcache.lib.raft.events.LogsCommitted;
import com.github.jocull.raftcache.lib.raft.events.SnapshotInstalled;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Applies committed Raft logs to a state machine ({@link PartitionMap}).
 *
 * <p>Raft nodes publish {@link LogsCommitted} on the node event bus whenever their commit
 * index moves forward -- both leaders and followers do this for the same committed entries.
 * This bridge subscribes to that bus and replays each newly committed log entry into the
 * state machine, tracking the highest index it has already applied. Entries at or below the
 * highest applied index are skipped, which makes delivery idempotent: in an in-process cluster
 * the same entry is committed (and published) by several nodes sharing one bus, and that is
 * applied exactly once.
 *
 * <p>{@link com.github.jocull.raftcache.lib.event.EventBus#publish(Object)} is synchronous,
 * so log entries are applied on the publisher's own thread -- the single-threaded-per-node
 * mailbox model is preserved and no additional executors are introduced.
 *
 * <p>Entries of type {@link KeyDataInput} (SET), {@link KeyDataDeleteInput} (DELETE),
 * {@link KeyDataExpireInput} (EXPIRE) and {@link KeyDataFlushInput} (FLUSHALL) have
 * state-machine semantics; any other entry type (e.g. plain strings used by the
 * replication tests) is acknowledged and skipped.
 *
 * <p>Snapshot support (SNAPSHOTS.md stage 1, capture/replace): {@link #getSnapshot()}
 * captures the current state bound to the last applied log position (Raft §5.2.2's
 * {@code lastIncludedTerm}/{@code lastIncludedIndex}), and {@link #adopt(Snapshot)}
 * reinstalls that state on this node, re-anchoring the applied position so the replay
 * guard then skips exactly the entries the snapshot's state already reflects.
 */
public class StateMachineBridge extends EventSubscriber implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(StateMachineBridge.class);

    // Log indices start at 1 (TermIndex.EPOCH is term 0, index 0), so (0, 0) means
    // "nothing applied". Term and index are held as one pair so the snapshot boundary
    // ({@link #getSnapshot()}) always reports the term of the entry at the applied index.
    private static final TermIndex NO_POSITION_APPLIED = new TermIndex(0, 0L);

    private final EventBus eventBus;
    private final PartitionMap partitionMap;
    private final AtomicReference<TermIndex> lastApplied = new AtomicReference<>(NO_POSITION_APPLIED);

    // IDEMPOTENCY (BUG-2, 2026-12-10): the set of idempotency tokens of writes this
    // node has already applied. A put carrying a token already in the set is a retried
    // duplicate of an applied write -- it is applied as a NO-OP (no partitionMap
    // mutation) but still advances the applied index. The set is never pruned, not
    // even on DELETE/FLUSHALL: pruning would let a late-arriving retry of a pre-delete
    // write re-apply its value onto the removed key. Deliberate unbounded-growth
    // tradeoff, documented in JEPSEN.md / the bug #2 postmortem.
    //
    // A plain set suffices: the bridge is driven exclusively by the synchronous event
    // bus on the node's mailbox thread (single-threaded-per-node model), the same
    // thread that serves getSnapshot()/adopt() calls.
    private final Set<String> appliedWriteTokens = new HashSet<>();

    public StateMachineBridge(EventBus eventBus, PartitionMap partitionMap) {
        this.eventBus = Objects.requireNonNull(eventBus, "eventBus");
        this.partitionMap = Objects.requireNonNull(partitionMap, "partitionMap");
        eventBus.subscribe(this);
    }

    @Override
    public void onEvent(Object event) {
        if (event == null) {
            throw new IllegalArgumentException("event must not be null");
        }
        if (event instanceof LogsCommitted) {
            final LogsCommitted logsCommitted = (LogsCommitted) event;
            // Validate the whole batch before applying anything (the 6(t)
            // notifyCommitted precedent): a forged log anywhere in the list -- a shape
            // the RaftLog constructor would never produce but a deserialized or
            // reflection-bypassed carrier can carry -- refuses the entire batch with
            // zero state change, so a mixed [good, forged] list is never half-applied.
            for (RaftLog<?> raftLog : logsCommitted.getLogs()) {
                if (raftLog == null) {
                    throw new IllegalArgumentException("log must not be null");
                }
                if (raftLog.getTermIndex() == null) {
                    throw new IllegalArgumentException("term index must not be null");
                }
                if (raftLog.getEntry() == null) {
                    throw new IllegalArgumentException("entry must not be null");
                }
            }
            for (RaftLog<?> raftLog : logsCommitted.getLogs()) {
                applyLog(raftLog);
            }
            LOGGER.trace("Applied logs up to index {}", lastApplied.get().getIndex());
            return;
        }
        if (event instanceof SnapshotInstalled) {
            onSnapshotInstalled((SnapshotInstalled) event);
            return;
        }
        // Unknown event type: ignore (the bus is shared with other publishers).
    }

    private void onSnapshotInstalled(SnapshotInstalled snapshotInstalled) {
        final Object payload = snapshotInstalled.getPayload();
        if (!(payload instanceof Snapshot)) {
            // We only install snapshots we know how to adopt; a foreign payload is
            // logged, not fatal (another bridge/state machine may own it).
            LOGGER.warn("SnapshotInstalled payload of type {} at ({}, {}) is not a {} this bridge adopts - ignoring",
                    payload == null ? "null" : payload.getClass().getName(),
                    snapshotInstalled.getTerm(), snapshotInstalled.getIndex(),
                    Snapshot.class.getSimpleName());
            return;
        }
        // The event's boundary is the authoritative one: it is the sender leader's
        // lastIncludedTerm/lastIncludedIndex (Raft §7) -- the exact start point our own log
        // was re-anchored on when the follower accepted the install. Rebind the payload's
        // data to it before adopting, so a payload carrying a stale *internal* boundary
        // (e.g. captured after a restart by a state machine whose applied position did not
        // survive) cannot leave this node's applied position stranded at (0, 0); the data
        // is whatever the sender's state machine held at that boundary.
        final Snapshot source = (Snapshot) payload;
        // IDEMPOTENCY (BUG-2, 2026-12-10): carry the sender's applied-token set with the
        // rebound boundary -- without it, this node would re-apply a retried duplicate
        // of a write the sender already folded into its snapshot state.
        adopt(new Snapshot(snapshotInstalled.getTerm(), snapshotInstalled.getIndex(), source.entries(), source.appliedWriteTokens()));
    }

    private void applyLog(RaftLog<?> raftLog) {
        final TermIndex termIndex = raftLog.getTermIndex();
        final long index = termIndex.getIndex();
        if (index <= lastApplied.get().getIndex()) {
            LOGGER.debug("Skipping log @ index {}: already applied (last applied is {})", index, lastApplied.get());
            return;
        }

        final Object entry = raftLog.getEntry();
        if (entry instanceof KeyDataInput) {
            final KeyDataInput input = (KeyDataInput) entry;
            final String token = input.getIdempotencyToken();
            if (token != null && appliedWriteTokens.contains(token)) {
                // IDEMPOTENCY (BUG-2, 2026-12-10): this entry is a retry of a write this
                // node already applied -- the leader appended a SECOND log entry for the
                // same logical write after losing the first attempt's ack. Skip the
                // mutation (even if the key was rewritten, deleted or flushed in the
                // meantime -- the token set, not the current value, decides) but let the
                // applied index advance below: the entry is committed, so it must be
                // acknowledged as applied.
                LOGGER.debug("Applied log @ index {} (key={}) as idempotent no-op -- token {} already applied", index, input.getKey(), token);
            } else {
                if (token != null) {
                    appliedWriteTokens.add(token);
                }
                partitionMap.setData(input);
                LOGGER.debug("Applied log @ index {} (key={}) to the state machine", index, input.getKey());
            }
        } else if (entry instanceof KeyDataDeleteInput) {
            final KeyDataDeleteInput input = (KeyDataDeleteInput) entry;
            partitionMap.deleteData(input.getKey());
            LOGGER.debug("Applied delete log @ index {} (key={}) to the state machine", index, input.getKey());
        } else if (entry instanceof KeyDataExpireInput) {
            final KeyDataExpireInput input = (KeyDataExpireInput) entry;
            final boolean updated = partitionMap.expireData(input);
            LOGGER.debug("Applied expire log @ index {} (key={}, ttl={}, live entry={})", index, input.getKey(), input.getTtl(), updated);
        } else if (entry instanceof KeyDataFlushInput) {
            // FLUSHALL (2026-12-07): the replicated clear-all — the empty marker entry
            // needs no payload to apply. Idempotent: reapplying (or applying on a
            // several-node shared bus) is safe under the replay guard above.
            partitionMap.flush();
            LOGGER.debug("Applied flush log @ index {} to the state machine", index);
        } else if (entry instanceof KeyDataReadInput) {
            // READS-VIA-RAFT (JEPSEN.md §6): the read entry mutates nothing — what it
            // pins is its position. Capture the key's value HERE, on this apply thread,
            // at exactly this index: every lower-index entry is already applied and no
            // higher-index one yet, so this is the state at the read's log position. The
            // leader's reply serves THIS captured value (KILL-LEADER-POSTMORTEM-2026-12-09:
            // the whole batch is applied before the client futures are notified, so
            // sampling the live map at ack time can reflect higher-index writes from this
            // same batch — exactly how a read at index i served a write committed at
            // j > i and broke linearizability).
            final KeyDataReadInput input = (KeyDataReadInput) entry;
            input.setServedValue(partitionMap.getData(input.getKey()).orElse(null));
            LOGGER.debug("Applied read log @ index {} (key={}) — pinned served value", index, input.getKey());
        } else {
            // No state-machine handling for this entry type; acknowledge it by
            // advancing the applied index so later entries are not blocked behind it
            LOGGER.debug("No state-machine handling for entry type {} @ index {}", raftLog.getLogClass().getName(), index);
        }

        TermIndex current = lastApplied.get();
        while (current.getIndex() < index && !lastApplied.compareAndSet(current, termIndex)) {
            current = lastApplied.get();
        }
    }

    /**
     * The highest log index applied to the state machine so far (0 if none).
     */
    public long getLastAppliedIndex() {
        return lastApplied.get().getIndex();
    }

    /**
     * The term of the entry at the last applied index (0 if nothing has been applied).
     */
    public long getLastAppliedTerm() {
        return lastApplied.get().getTerm();
    }

    /**
     * Captures a point-in-time {@link Snapshot} (SNAPSHOTS.md stage 1): the full data
     * state ({@link PartitionMap#capture()}) bound to the last applied log position --
     * the {@code lastIncludedTerm}/{@code lastIncludedIndex} a future
     * {@code InstallSnapshot} message (stages 3-6) will carry (Raft §5.2.2).
     *
     * <p>The capture is a pure function of the state (invariant S4): the data and the
     * version counters it already carries, plus absolute expirations -- no local clock
     * reading is embedded, so the snapshot restores identically on any node.
     */
    public Snapshot getSnapshot() {
        final TermIndex position = lastApplied.get();
        // IDEMPOTENCY (BUG-2, 2026-12-10): capture the applied-token set with the data
        // -- the compact constructor copies it, so later application cannot mutate the
        // snapshot already handed to the wire path.
        return new Snapshot(position.getTerm(), position.getIndex(), partitionMap.capture(), appliedWriteTokens);
    }

    /**
     * Installs a {@link Snapshot} onto this state machine (SNAPSHOTS.md stage 1,
     * capture/replace -- the receiver half of stages 4-6): the state is replaced by
     * {@code snapshot}'s entries, and the applied position is re-anchored to the
     * snapshot's boundary, so the replay guard then skips exactly the entries the
     * snapshot's state already reflects (no re-application of what it contains).
     *
     * <p>Progress-only and forward-only: a snapshot whose index is below the last applied
     * index is refused (invariants S2/S5 -- the applied position only ever moves
     * forward), and at the boundary the install is simply an idempotent re-install of
     * the same state.
     *
     * <p>Expected to be called on the adopting node's mailbox thread with no in-flight
     * applications (the same single-threaded-per-node model the event bus preserves);
     * concurrent applications of indices at or below the boundary are idempotently
     * skipped by the applied-index guard either way.
     *
     * @throws NullPointerException if {@code snapshot} is null
     */
    public void adopt(Snapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        final TermIndex position = lastApplied.get();
        if (snapshot.index() < position.getIndex()) {
            LOGGER.info("Refusing to adopt a snapshot (term={}, index={}, entries={}) behind the last applied position {} -- the applied position only moves forward",
                    snapshot.term(), snapshot.index(), snapshot.size(), position);
            return;
        }
        partitionMap.restore(snapshot.entries());
        // IDEMPOTENCY (BUG-2, 2026-12-10): adopt the sender's applied-token set -- it is
        // the authoritative record of which writes the snapshot's state already reflects;
        // a retry of one of them arriving after the install must stay a no-op here too.
        appliedWriteTokens.clear();
        appliedWriteTokens.addAll(snapshot.appliedWriteTokens());
        lastApplied.set(new TermIndex((int) snapshot.term(), snapshot.index()));
        LOGGER.info("Installed snapshot (term={}, index={}, entries={}, appliedTokens={}) on the state machine",
                snapshot.term(), snapshot.index(), snapshot.size(), snapshot.appliedWriteTokens().size());
    }

    /**
     * A defensive copy of the idempotency tokens applied so far (BUG-2, 2026-12-10).
     * Exposed for tests and for the snapshot-carry assertions in the bug #2 postmortem.
     */
    public Set<String> appliedWriteTokens() {
        return new HashSet<>(appliedWriteTokens);
    }

    @Override
    public void close() {
        eventBus.unsubscribe(this);
    }
}
