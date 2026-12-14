package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.raft.events.AppendLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ForkJoinPool;
import java.util.function.Function;

/**
 * A node's Raft log: an index-ordered deque of (term, index) -> entry records,
 * seeded by a start record.
 *
 * <p>The start record is a position marker, never content: the epoch for a fresh
 * log, or -- after {@link #compact} -- the snapshot boundary (SNAPSHOTS.md stage 2).
 * It is deliberately excluded from {@link #commit} and {@link #getLogRange} results:
 * the boundary's state is already reflected in the state machine (adopted via the
 * payload), so returning it for re-application would be a double-apply.
 */
class RaftLogs {
    private static final Logger LOGGER = LoggerFactory.getLogger(RaftLogs.class);
    private static final CompletableRaftLog<?> EPOCH_LOG = new CompletableRaftLog<>(TermIndex.EPOCH, RaftLogs.class);

    private final EventBus eventBus;
    // Index-ordered, strictly increasing on the index axis (the seed is always the minimum,
    // at position 0). An ArrayList (not a Deque) so the hot reads -- commit, getLogRange,
    // containsStartPoint -- can binary-search by index instead of streaming the whole log.
    // The seed is position 0 and is never content; every other position holds one entry at a
    // unique index, so a binary search on the index axis is well-defined (see the bound
    // helpers below). Appends stay O(1) at the tail; the rare mid-log conflict walk is
    // O(log n) via lowerBoundIndex instead of the old full scan.
    private final List<CompletableRaftLog<?>> logs = new ArrayList<>();

    private TermIndex currentTermIndex = TermIndex.EPOCH;
    private TermIndex committedTermIndex = TermIndex.EPOCH;

    // Snapshot boundary (SNAPSHOTS.md stage 2): the last-included (term, index) the log
    // was compacted to, held by the current start seed. Nullable == no snapshot yet: the
    // start point is the epoch and the payload is absent. The payload is the portable
    // state the boundary reflects (a com.github.jocull.raftcache.lib.data.Snapshot in
    // practice); a future InstallSnapshot message (stage 3) will carry it across the wire.
    private TermIndex snapshotBoundary = null;
    private Object snapshotPayload = null;
    private CompletableRaftLog<?> startSeed = EPOCH_LOG;

    public RaftLogs(EventBus eventBus) {
        this.eventBus = eventBus;

        // Adding the epoch log as a start point simplifies operations checking indexes against a start point
        logs.add(EPOCH_LOG);
    }

    public synchronized TermIndex getCurrentTermIndex() {
        return currentTail();
    }

    public synchronized TermIndex getCommittedTermIndex() {
        return committedTermIndex;
    }

    /**
     * The log's true tail (SNAPSHOTS.md S3): whichever is further <em>by index</em>,
     * the last recorded entry or the snapshot boundary. After a follower installs a
     * snapshot (stage 4) the recorded tail can sit behind the boundary, and everything
     * downstream (vote reporting, the nextIndex a leader computes, computed appends)
     * must treat the boundary as the last known entry.
     */
    private TermIndex currentTail() {
        if (snapshotBoundary != null && snapshotBoundary.getIndex() > currentTermIndex.getIndex()) {
            return snapshotBoundary;
        }
        return currentTermIndex;
    }

    // ------------------------------------------------------------------
    // Index-axis bounds (the log is strictly increasing on the index axis)
    // ------------------------------------------------------------------

    /**
     * First position whose index is {@code >= target}, or {@code size()} if none. The index
     * axis is strictly increasing (unique per position), so a binary search is well-defined.
     * Callers hold the monitor (every public entry point is {@code synchronized}).
     */
    private int lowerBoundIndex(long index) {
        int lo = 0;
        int hi = logs.size();
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (logs.get(mid).getTermIndex().getIndex() < index) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    /**
     * First position whose index is {@code > target}, or {@code size()} if none.
     */
    private int upperBoundIndex(long index) {
        int lo = 0;
        int hi = logs.size();
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (logs.get(mid).getTermIndex().getIndex() <= index) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    public synchronized boolean containsStartPoint(TermIndex index) {
        // (6t) Same hostile-carrier guard family as the 6r compact/commit and the 6s
        // append guards, now on the read surface: a null pointer derefs to NPE at the
        // first startSeed equality check (the wrong family for a contract refusal), and
        // a construction-bypassed carrier (the 6(n)/6(p) shape) with a forged negative
        // term or index is silently answered "not contained" instead of being refused.
        if (index == null) {
            throw new IllegalArgumentException("containsStartPoint termIndex must not be null");
        }
        if (index.getTerm() < 0 || index.getIndex() < 0) {
            throw new IllegalArgumentException("containsStartPoint termIndex must not be negative: " + index);
        }
        // O(log n): indices are unique and strictly increasing, so at most one record can
        // carry this index; the start point itself is the minimum (position 0) and falls
        // out of the same lookup, as does anything compacted below it.
        final int pos = lowerBoundIndex(index.getIndex());
        return pos < logs.size() && logs.get(pos).getTermIndex().equals(index);
    }

    /**
     * The record's own (term, index) at exactly {@code index}, or {@code null} when the
     * log does not carry that index (never appended, or compacted below the start point).
     * O(log n) like {@link #containsStartPoint} (the index axis is unique and strictly
     * increasing). The start seed counts: after {@link #compact} it IS the boundary
     * record, so a lookup at the boundary index answers with the boundary's real term --
     * the Log-Matching ground truth the leader's install-completion adoption needs
     * (endurance-hot WGL, 2026-12-13).
     */
    public synchronized TermIndex termAtIndex(long index) {
        if (index < 0) {
            throw new IllegalArgumentException("termAtIndex index must not be negative: " + index);
        }
        final int pos = lowerBoundIndex(index);
        if (pos < logs.size() && logs.get(pos).getTermIndex().getIndex() == index) {
            return logs.get(pos).getTermIndex();
        }
        return null;
    }

    public synchronized <T> CompletableFuture<RaftLog<T>> appendFutureLog(int currentTerm, T entry) {
        return appendLogInternal(currentTerm, entry).getFuture();
    }

    public synchronized <T> CompletableFuture<RaftLog<T>> appendFutureLog(TermIndex termIndex, T entry) {
        return appendLogInternal(termIndex, entry).getFuture();
    }

    public synchronized <T> RaftLog<T> appendLog(int term, T rawLog) {
        return appendLogInternal(term, rawLog);
    }

    public synchronized <T> RaftLog<T> appendLog(TermIndex termIndex, T rawLog) {
        return appendLogInternal(termIndex, rawLog);
    }

    private <T> CompletableRaftLog<T> appendLogInternal(int term, T rawLog) {
        // Computed appends continue past the true tail: when the recorded tail lags
        // behind the snapshot boundary (post-install), appending off the raw field would
        // land inside the compacted region and break the append conflict walk.
        return appendLogInternal(new TermIndex(term, currentTail().getIndex() + 1), rawLog);
    }

    private <T> CompletableRaftLog<T> appendLogInternal(TermIndex termIndex, T rawLog) {
        // (6s) Same hostile-carrier guard family as the 6r compact/commit guards, at the
        // one append intake that is not construction-guarded: the int overloads route
        // through the TermIndex constructor (which refuses both negative axes), but this
        // overload takes the pointer raw, so a construction-bypassed carrier (the
        // 6(n)/6(p) shape) or a null arrives unguarded. A null pointer derefs to NPE in
        // the conflict walk (the log is never empty -- it is seeded with the epoch); a
        // forged negative term falls out as an ISE "log gap" (a negative term replaces
        // nothing and is never "before" an entry under the term-first compareTo); a
        // forged negative index is the worst shape -- it trips isReplacementOf against
        // the epoch seed (e.g. 1 > 0 and -1 <= 0) and the sweep destroys the ENTIRE log
        // before the forged record lodges below the true tail -- with a completed future
        // for the caller. A null entry, meanwhile, NPEs out of the record construction
        // at a new index and silently no-ops at an existing one. The gate refuses all of
        // them as contract violations, before the deque is touched.
        if (termIndex == null) {
            throw new IllegalArgumentException("append termIndex must not be null");
        }
        if (termIndex.getTerm() < 0 || termIndex.getIndex() < 0) {
            throw new IllegalArgumentException("append termIndex must not be negative: " + termIndex);
        }
        if (rawLog == null) {
            throw new IllegalArgumentException("append entry must not be null (pointer " + termIndex + ")");
        }
        // Closes the profiling TODO that was above: the old append walked the WHOLE log
        // from the seed for every entry, O(log length) per append. The deque is index
        // ordered and, by construction, its terms are non-decreasing along it: a
        // successful append only lodges a term at least as high as the record it
        // replaced or extended (the walk below ISE'd otherwise), and compact and rollback
        // both keep the survivors in order. The 6s guards above refuse all the forged
        // carriers that could break either property before the deque is touched.
        //
        // So the common case -- a new index beyond the last record (every leader write,
        // every accepted follower AppendEntries continuation) -- settles on the LAST
        // record alone, O(1): no earlier record can be a replacement (isReplacementOf
        // needs the new index at or below its own, and none is), and "some earlier record
        // outranks the append in term" reduces to "the last does" under non-decreasing
        // terms. Everything is appended at the tail, exactly as before.
        final CompletableRaftLog<?> last = logs.get(logs.size() - 1);
        if (termIndex.getIndex() > last.getTermIndex().getIndex()) {
            if (last.getTermIndex().getTerm() > termIndex.getTerm()) {
                throw new IllegalStateException("Unexpected log gap! " + last.getTermIndex() + " vs " + termIndex);
            }
            LOGGER.trace("Added new log @ {}", termIndex);
            final CompletableRaftLog<T> raftLog = new CompletableRaftLog<>(termIndex, rawLog);
            logs.add(raftLog);
            if (termIndex.compareTo(currentTermIndex) > 0) {
                currentTermIndex = termIndex;
            }
            eventBus.publish(new AppendLog(raftLog));
            return raftLog;
        }
        // Mid-log append (idempotent re-append, a §5.3 conflict replacement, or a gap):
        // rare. The log is index-ordered with unique indices, so the single record that
        // decides the outcome is the first at-or-beyond the append index -- a record at a
        // LOWER index can never be a replacement target (isReplacementOf needs the new
        // index at or below the existing one), which is why the old full scan could stop
        // at the first "at-or-beyond" record. So we locate that anchor in O(log n):
        //   - same index, same term          -> idempotent re-append, return it;
        //   - new term higher than the anchor -> a §5.3 conflict (or a gap fill): the
        //     anchor and every record after it are torn out, then the append lodges
        //     at the tail below;
        //   - otherwise                       -> a gap the old walk refused the same way.
        final int anchorPos = lowerBoundIndex(termIndex.getIndex());
        final CompletableRaftLog<?> anchor = logs.get(anchorPos);
        final TermIndex anchorIndex = anchor.getTermIndex();
        if (anchorIndex.equals(termIndex)) {
            LOGGER.trace("Existing log found from @ {}", anchorIndex);
            //noinspection unchecked
            return (CompletableRaftLog<T>) anchor;
        }
        if (termIndex.getTerm() > anchorIndex.getTerm()) {
            final int removed = logs.size() - anchorPos;
            logs.subList(anchorPos, logs.size()).clear();
            LOGGER.debug("Removed {} logs from term {} (instead of {})", removed, anchorIndex.getTerm(), termIndex);
        } else {
            // Shouldn't ever happen?
            throw new IllegalStateException("Unexpected log gap! " + anchorIndex + " vs " + termIndex);
        }

        LOGGER.trace("Added new log @ {}", termIndex);
        final CompletableRaftLog<T> raftLog = new CompletableRaftLog<>(termIndex, rawLog);
        logs.add(raftLog);
        if (termIndex.compareTo(currentTermIndex) > 0) {
            currentTermIndex = termIndex;
        }
        eventBus.publish(new AppendLog(raftLog));
        return raftLog;
    }

    public synchronized List<RaftLog<?>> getLogRange(TermIndex startTermIndex, int limit) {
        return getLogRange(startTermIndex, limit, Function.identity());
    }

    public synchronized <TOut> List<TOut> getLogRange(TermIndex startTermIndex, int limit, Function<RaftLog<?>, TOut> fnTransform) {
        // (6t) Same hostile-carrier guard family, at the range-serving intake. The
        // two-arg overload funnels in with Function.identity(), so this single gate
        // holds both: a null pointer would deref inside the bounds lookup
        // (startTermIndex.getIndex()); a forged negative index serves a silent, wider
        // range than requested (everything at index above it); a null transform NPEs
        // at the map step.
        if (startTermIndex == null) {
            throw new IllegalArgumentException("getLogRange startTermIndex must not be null");
        }
        if (startTermIndex.getTerm() < 0 || startTermIndex.getIndex() < 0) {
            throw new IllegalArgumentException("getLogRange startTermIndex must not be negative: " + startTermIndex);
        }
        if (fnTransform == null) {
            throw new IllegalArgumentException("getLogRange transform must not be null (start " + startTermIndex + ")");
        }
        // O(log n + limit) instead of the old O(n) stream: batch by the index axis from the
        // first record past the requested index, capped at limit. The start record (epoch,
        // or the snapshot boundary after compact) is never served as content: its state is
        // already in the state machine and re-applying it would be a double-apply. (It is
        // the minimum index, so it only falls in the window when the request starts below
        // the boundary; the explicit skip keeps it out of the count, as before.)
        final int from = upperBoundIndex(startTermIndex.getIndex());
        final List<TOut> result = new ArrayList<>(Math.min(limit, logs.size() - from));
        for (int i = from; i < logs.size() && result.size() < limit; i++) {
            final CompletableRaftLog<?> record = logs.get(i);
            if (record == startSeed) {
                continue;
            }
            result.add(fnTransform.apply(record));
        }
        return result;
    }

    // ------------------------------------------------------------------
    // Snapshot boundary (SNAPSHOTS.md stage 2)
    // ------------------------------------------------------------------

    /**
     * The start point of the log: the epoch for a fresh log, or the last-included
     * (term, index) the log was compacted to.
     */
    public synchronized TermIndex getStartTermIndex() {
        return snapshotBoundary == null ? TermIndex.EPOCH : snapshotBoundary;
    }

    public synchronized boolean hasStartPointSnapshot() {
        return snapshotBoundary != null;
    }

    /**
     * The portable state the snapshot boundary reflects (a
     * {@code com.github.jocull.raftcache.lib.data.Snapshot} in practice), or {@code null}
     * on a fresh log. A stage-3 {@code InstallSnapshot} message will carry it across the wire.
     */
    public synchronized Object getSnapshotPayload() {
        return snapshotPayload;
    }

    /**
     * Compact the log to the boundary: drop every record at or below it, reseeding the
     * list with the boundary record (exactly like {@link #EPOCH_LOG} but a real term/index).
     *
     * <p>Records above the boundary are kept, so the recorded tail and commit pointer are
     * left untouched (S1 in practice keeps the boundary at or below the committed index).
     * If <em>nothing</em> survives, this is a full install (SNAPSHOTS.md S2: the snapshot
     * sits beyond the local tail) and the boundary <em>becomes</em> the recorded tail.
     *
     * <p>S5: the start point only moves forward, so compacting backwards is refused;
     * compacting past a locally-committed index would drop adopted state and is refused
     * too.
     */
    public synchronized void compact(TermIndex boundary, Object payload) {
        if (boundary == null) {
            throw new IllegalArgumentException("compact boundary must not be null");
        }
        if (boundary.getTerm() < 0 || boundary.getIndex() < 0) {
            // (6r) The index half was guarded and the term half was not: a negative term is
            // one the TermIndex constructor forbids, reachable only through a
            // construction-bypassed carrier (a deserialized or reflected one -- the 6(n)/6(p)
            // mechanism). Accepted, the boundary would reseed the list and, full-install,
            // become the recorded tail and the start point: a term no TermIndex may legally
            // hold, served back through getStartTermIndex() onto the wire (the 6(g)-guarded
            // install path refuses it forever) and into the term-first compareTo ordering
            // commit and rollback depend on.
            throw new IllegalArgumentException("compact boundary must not be negative: " + boundary);
        }
        if (boundary.getIndex() < startSeed.getTermIndex().getIndex()) {
            throw new IllegalStateException("Cannot compact to " + boundary
                    + "; the start point is already at " + startSeed.getTermIndex());
        }
        if (committedTermIndex.getIndex() > boundary.getIndex()) {
            throw new IllegalStateException("Cannot compact to " + boundary
                    + "; committed is already at " + committedTermIndex);
        }

        final CompletableRaftLog<?> boundarySeed = new CompletableRaftLog<>(boundary, RaftLogs.class);
        // O(1) slice instead of the old rebuild-everything: the index axis is strictly
        // increasing, so the survivors are exactly the suffix past the boundary index and
        // the dropped records the prefix before it (minus the old start seed, which was
        // never content and never counted as dropped, as before).
        final int from = upperBoundIndex(boundary.getIndex());
        final int kept = logs.size() - from;
        logs.subList(0, from).clear();
        logs.add(0, boundarySeed);
        startSeed = boundarySeed;
        snapshotBoundary = boundary;
        snapshotPayload = payload;
        if (kept == 0) {
            // Full install: everything the log held was replaced by the boundary, so the
            // boundary is now the last known entry (the recorded tail may have lagged or
            // pointed at uncommitted garbage that the snapshot supersedes).
            currentTermIndex = boundary;
        }
        LOGGER.debug("Compacted log to boundary {} (dropped {} record(s), {} kept)", boundary, from - 1, kept);
    }

    /**
     * Discard any uncommitted logs and return them back to the caller.
     *
     * <p>The predicate is the exact old one (term-first {@code compareTo} against the
     * committed point, start seed exempted), applied in a single pass over the whole log:
     * this is the rare path (step-down / conflict rollback), so exactness wins over
     * cleverness and no monotonicity assumption is needed to justify it.
     */
    public synchronized List<RaftLog<?>> rollback() {
        // Reset the current index back to the committed point
        currentTermIndex = committedTermIndex;

        final List<RaftLog<?>> removed = new ArrayList<>();
        final List<CompletableRaftLog<?>> kept = new ArrayList<>(logs.size());
        for (CompletableRaftLog<?> log : logs) {
            if (log == startSeed) {
                // The start record (epoch or snapshot boundary) is a position marker, not
                // rollbackable content: S5 -- the start point only ever moves forward.
                kept.add(log);
                continue;
            }
            if (log.getTermIndex().compareTo(committedTermIndex) > 0) {
                removed.add(log);
                log.rollback();
            } else {
                kept.add(log);
            }
        }
        logs.clear();
        logs.addAll(kept);
        return removed;
    }

    /**
     * Fail every uncommitted log with the given cause, removing nothing and moving no pointer.
     *
     * <p>The third client-completion path for client futures ({@link #notifyCommitted} completes
     * them normally, {@link #rollback} cancels them): a leader that exits <em>without</em> a
     * rollback (the leader-to-follower step-down for a higher-term vote,
     * {@code RaftNodeImpl.convertToFollowerForVote}, omits the rollback on purpose per
     * §5.4.1) would otherwise strand them — the records stay in the log awaiting a commit this
     * node will no longer make, and no other node can commit them (an uncommitted entry is not
     * at quorum, so the new leader has no copy to propose). The client's only sensible
     * outcome is a fast, typed failure it can retry against whoever wins.
     *
     * <p>Same "beyond the committed point" predicate as {@link #rollback()}, and the apply-to-ack
     * window (already committed, not yet notified) is left alone: those futures still complete
     * through the normal path. Idempotent with both of those — a {@link CompletableFuture}
     * completes exactly once, so whichever of fail/commit/rollback lands first wins.
     */
    public synchronized void failUncommitted(Throwable reason) {
        for (CompletableRaftLog<?> log : logs) {
            if (log == startSeed) {
                // Position marker, never client content — the same exemption as rollback().
                continue;
            }
            if (log.getTermIndex().compareTo(committedTermIndex) > 0) {
                log.fail(reason);
            }
        }
    }

    /**
     * Move the commit index forward and return the newly-committed logs.
     *
     * <p>This deliberately does <em>not</em> acknowledge waiting clients: the caller must
     * apply the entries to the state machine first (i.e. publish {@code LogsCommitted})
     * and only then call {@link #notifyCommitted(List)}. That ordering is what guarantees
     * a client cannot observe its own write as acknowledged before it has taken effect.
     */
    public synchronized List<RaftLog<?>> commit(TermIndex termIndex) {
        // (6r) Same hostile-carrier guard family as compact below: the pointer must be
        // present and both axes non-negative. The index half was only implicitly closed by
        // the committed-lower-bound check further down, and the term half (and the null,
        // which NPE'd out of the first index bound) were wide open: a forged negative term
        // passes both index comparisons, sticks into committedTermIndex, and inverts the
        // term-first compareTo the committed filter and rollback rely on -- re-serving
        // committed entries (double-apply) or dropping pending ones (an ack that never
        // comes), breaking the apply-then-acknowledge ordering this method protects.
        if (termIndex == null) {
            throw new IllegalArgumentException("commit termIndex must not be null");
        }
        if (termIndex.getTerm() < 0 || termIndex.getIndex() < 0) {
            throw new IllegalArgumentException("commit termIndex must not be negative: " + termIndex);
        }
        // The commit index moves along the index axis and cannot outrun the true tail --
        // which, post-install (stage 4), is the boundary even when the recorded tail lags.
        final TermIndex tail = currentTail();
        if (termIndex.getIndex() > tail.getIndex()) {
            throw new IllegalArgumentException("Cannot commit " + termIndex + " when current is " + tail);
        }
        if (termIndex.getIndex() < committedTermIndex.getIndex()) {
            throw new IllegalArgumentException("Cannot commit " + termIndex + " when committed is " + committedTermIndex);
        }

        // Move the commit index forwards and return the committed logs, skipping the start
        // record: its state was already adopted and re-applying it would be a double-apply.
        //
        // O(log n + batch) instead of the old O(n) stream: the index axis is strictly
        // increasing, so the newly-committed records live in the index window
        // (prev.index, new.index] -- nothing outside it can pass the exact old predicate
        // (term-first compareTo, non-negative indices), which we still apply on the window
        // to keep the semantics verbatim. This is the hottest read in the system (called
        // on every quorum ack), which is why the old full-log scan saturated the node.
        final TermIndex previousCommitIndex = committedTermIndex;
        committedTermIndex = termIndex;
        final int from = upperBoundIndex(previousCommitIndex.getIndex());
        final int to = upperBoundIndex(termIndex.getIndex());
        final List<RaftLog<?>> committed = new ArrayList<>(to - from);
        for (int i = from; i < to; i++) {
            final CompletableRaftLog<?> record = logs.get(i);
            if (record == startSeed) {
                continue;
            }
            if (record.getTermIndex().compareTo(previousCommitIndex) > 0
                    && record.getTermIndex().compareTo(termIndex) <= 0) {
                committed.add(record);
            }
        }
        return committed;
    }

    /**
     * Acknowledge the clients that have been waiting on the given committed logs: complete
     * their futures (on the common pool, as before).
     *
     * <p>Must be called <em>after</em> the entries have been applied to the state machine
     * (after {@code LogsCommitted} has been published), never at the same time as
     * {@link #commit(TermIndex)}. Logs that have no waiting client (follower-replicated
     * entries, rollback-cancelled ones) are passed through with no effect.
     */
    public synchronized void notifyCommitted(List<RaftLog<?>> committedLogs) {
        // (6t) Same hostile-carrier guard family, at the acknowledgement notifier: a
        // null list NPEs in the for-each; a null element is silently skipped (the
        // instanceof test is simply false), so the caller cannot distinguish a refusal
        // from a skipped acknowledgement, and the good neighbours are completed before
        // the bad one is reached. The gate runs before any completion, so the refusal
        // is zero-state-change even for a mixed list.
        if (committedLogs == null) {
            throw new IllegalArgumentException("notifyCommitted list must not be null");
        }
        for (RaftLog<?> committedLog : committedLogs) {
            if (committedLog == null) {
                throw new IllegalArgumentException("notifyCommitted list must not contain null elements");
            }
        }
        for (RaftLog<?> committedLog : committedLogs) {
            if (committedLog instanceof CompletableRaftLog) {
                ((CompletableRaftLog<?>) committedLog).commit();
            }
        }
    }

    private static class CompletableRaftLog<T> extends RaftLog<T> {
        // Not final on purpose: once the future has been handed to its completion path
        // (commit / rollback / fail) the field is nulled so the ~200-byte per-entry
        // CompletableFuture can be reclaimed instead of being retained for the life of the
        // log (in the failed soak run the unbound retention grew ~160-220 B/op of RSS).
        // All access is under the RaftLogs monitor (the append overloads that read it and
        // the commit/rollback/fail paths that clear it are all synchronized), and volatile
        // keeps the field itself safely published.
        private volatile CompletableFuture<RaftLog<T>> future;

        public CompletableRaftLog(TermIndex termIndex, T entry) {
            super(termIndex, entry);
            this.future = new CompletableFuture<>();
        }

        public CompletableFuture<RaftLog<T>> getFuture() {
            return future;
        }

        public void rollback() {
            final CompletableFuture<RaftLog<T>> f = this.future;
            if (f != null) {
                this.future = null;
                ForkJoinPool.commonPool().execute(() -> f.cancel(false));
            }
        }

        public void commit() {
            final CompletableFuture<RaftLog<T>> f = this.future;
            if (f != null) {
                this.future = null;
                f.completeAsync(() -> this, ForkJoinPool.commonPool());
            }
        }

        public void fail(Throwable reason) {
            // If the future already completed (committed, or rollback-cancelled) it was
            // released with it, so this is a no-op: the future completes exactly once.
            final CompletableFuture<RaftLog<T>> f = this.future;
            if (f != null) {
                this.future = null;
                ForkJoinPool.commonPool().execute(() -> f.completeExceptionally(reason));
            }
        }
    }
}
