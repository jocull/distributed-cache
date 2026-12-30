package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.communication.KeyDataDeleteInput;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;
import com.github.jocull.raftcache.lib.communication.KeyDataFlushInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.communication.KeyDataReadInput;
import com.github.jocull.raftcache.lib.event.EventSubscriber;
import com.github.jocull.raftcache.lib.raft.events.AppendLog;
import com.github.jocull.raftcache.lib.raft.events.LogsCommitted;
import com.github.jocull.raftcache.lib.raft.messages.AcknowledgeEntries;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.CacheDeleteRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheExpireRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePersistRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheFlushRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheKeysRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheKeysResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheScanRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheScanResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheTtlRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheTtlResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheStatus;
import com.github.jocull.raftcache.lib.raft.messages.CacheWriteResponse;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshot;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshotResponse;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteResponse;
import com.github.jocull.raftcache.lib.raft.messages.VoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.VoteResponse;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

class RaftNodeBehaviorLeader extends RaftNodeBehavior {
    private final int heartbeatTimeoutMillis = 50;

    /**
     * KEYS/SCAN enumeration runs here, never on the node executor: a full-keyspace
     * scan takes hundreds of ms at 100k keys, and the executor is the single thread
     * driving heartbeats, replication and commit — serving inline stalls all of it
     * behind one scan (measured: write throughput fell ~15x under a scan storm).
     * Confirmation still runs on the executor; only the enumeration and the reply
     * send move off it. Daemon, JVM-shared, small: scans are throughput-tolerant,
     * and queueing beats spawning a thread per request.
     */
    private static final ExecutorService SCAN_EXECUTOR = Executors.newFixedThreadPool(2,
            new ThreadFactory() {
                private final AtomicInteger counter = new AtomicInteger();

                @Override
                public Thread newThread(Runnable runnable) {
                    final Thread thread = new Thread(runnable, "raft-scan-" + counter.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                }
            });

    /**
     * "Branch (b)" laggard trigger (SNAPSHOTS.md stage 5): a follower this far below the
     * committed point, whose entries are STILL in the leader's log, is switched to
     * {@link InstallSnapshot} instead of appends -- the gap is large enough that replay is
     * the slow path. A follower strictly below the start point (branch (a)) always takes the
     * snapshot regardless, since its entries are gone and there is nothing to append.
     * <p>Set to the compaction retention window ({@link #COMPACTION_TRIGGER_ENTRIES}):
     * the start point only ever advances past a live, acking follower once it is at the
     * committed point (the compaction all-followers-at-committed gate), so a follower
     * within the window is at or above the start point and its missing entries are still
     * in the log -- appendable, and the fast path. A follower beyond it snapshots (a
     * replay that large is the slow path the snapshot exists for), as does any follower
     * the start point has overtaken -- which only happens to one excluded from the
     * witness set, the designed branch-(a) recovery on its return. The old value (5)
     * was a test-reachability choice that snapshot-transferred a handful of appendable
     * entries -- a 10 MB, non-converging transfer under leadership rotation that
     * livelocked a 5-node cluster (design/ELECTION-STORM-NONCONVERGENCE-2026-12-22).
     * <p>Package-visible (and volatile) so the cross-package
     * {@code RaftNodeSnapshotRecoveryTest} can shrink it via reflection to exercise the
     * snapshot path with a small gap (same precedent as {@link #COMPACTION_TRIGGER_ENTRIES}).
     */
    static volatile int SNAPSHOT_TRIGGER_ENTRIES = 512;

    /**
     * Bytes per {@link InstallSnapshot} chunk (SNAPSHOTS.md stage 6a). The snapshot
     * payload is JDK-serialized ONCE to a spool file — pinned to a single capture —
     * and then streamed to the laggard in slices of this size, with the byte cursor
     * exchanged through the request's {@code offset} and the response's {@code offset}.
     * No whole-state {@code byte[]} is ever held: the spool bounds memory to one
     * chunk. Large enough that a snapshot normally needs a handful of round-trips,
     * small enough to stay well inside a friendly per-frame size on the wire.
     * <p>Package-visible (and volatile) so same-package unit tests can shrink it to
     * a few bytes to exercise multi-chunk progress, and restore it in a
     * try/finally.
     */
    static volatile long SNAPSHOT_CHUNK_BYTES = 64 * 1024L;

    /**
     * Minimum spacing between re-sends of the SAME in-flight snapshot chunk to a laggard
     * that has not replied yet. {@code sentOffset} only ever moves on a follower reply,
     * so a chunk re-sent without a reply since is byte-for-byte what the wire already
     * holds: re-sending it at every pacing tick burns bandwidth and fills the outbound
     * queue for nothing. A NEW chunk (sentOffset advanced by a reply) and the first send
     * of a transfer are never paced. Generous on purpose: the follower only needs ONE copy
     * of a chunk to land, and its offset reply re-anchors the cursor.
     */
    static volatile long SNAPSHOT_RESEND_PACE_MS = 500;

    /**
     * READ-INDEX confirmation-round deadline (design/READ-INDEX-SPEC.md §5.1, §8.1). A read
     * that has not confirmed a fresh-acked quorum within this window fails (NOT_LEADER,
     * the client rotates) instead of serving: a read that cannot confirm is a read that is
     * not served. Deliberately &gt;&gt; the 50 ms heartbeat cadence (a healthy follower acks
     * every 50 ms, so a few ticks of grace is all the round needs) and &lt;&lt; the client's
     * per-request budget, so a failed round still leaves the client time to rotate to the
     * next candidate. Package-visible (and volatile) so same-package unit tests can shrink
     * it to a few milliseconds and restore it in a try/finally (the same precedent as
     * {@link #SNAPSHOT_RESEND_PACE_MS} and {@link #COMPACTION_TRIGGER_ENTRIES} above).
     */
    static volatile long READ_CONFIRM_TIMEOUT_MS = 500L;

    /**
     * Committed entries that may accumulate behind the start point before a
     * compaction/snapshot fires (SNAPSHOTS.md stage 6b; the fix is RC8 in
     * design/SOAK-POSTMORTEM-2026-12-03.md). The old guard ("committed point is strictly
     * past the start point") is re-true the moment the NEXT entry commits, so every
     * commit re-ran the whole snapshot/serialize/save/compact cycle on the single raft
     * executor, starving heartbeat pacing and pushing followers into spurious elections.
     * <p>Compacting once per {@code COMPACTION_TRIGGER_ENTRIES} newly-committed entries
     * bounds the log between snapshots to a few seconds of history at this workload
     * (512 entries ≈ 2.5 s at 200 ops/s) while leaving laggard catch-up to the replay /
     * {@link InstallSnapshot} paths, which are already there.
     * <p>{@code public} (and volatile) so unit tests can shrink it to 1 in a try/finally
     * and restore it afterwards: same-package tests assign it directly; the cross-package
     * {@code RaftNodeSnapshotRecoveryTest} (lib.cache) sets it by reflection, since this
     * class itself is package-private.
     */
    public static volatile int COMPACTION_TRIGGER_ENTRIES = 512;

    /**
     * Max log entries a single {@link AppendEntries} carries to one follower. A laggard
     * more than this behind is served in several passes (each reply re-anchors the next
     * batch at the follower's advanced tail) rather than one oversized RPC. Kept well under
     * the per-frame wire budget so a batch of entries stays a friendly size.
     */
    static volatile int MAX_APPEND_ENTRIES = 200;

    /**
     * In-flight snapshot transfer per laggard, keyed by remote node id. The capture is
     * pinned to a single {@code snapshotSupplier} acquisition at pin time (see the send
     * path): re-running the supplier on every laggard pass would let a changing
     * state machine re-capture between chunks, making the byte cursor meaningless and
     * re-serializing a potentially large payload for every pacing retry.
     */
    private final Map<String, SnapshotTransfer> snapshotsInFlight = new HashMap<>();

    /**
     * One pinned snapshot transfer (leader side, SNAPSHOTS.md stage 6a).
     * <ul>
     *   <li>{@link #spool} / {@link #length} — the supplier payload, JDK-serialized
     *       exactly once to a temp file; chunks are read from it on demand, so the
     *       transfer never holds the whole state in memory;</li>
     *   <li>{@link #boundaryIndex} / {@link #boundaryTerm} — the snapshot's
     *       last-included log coordinate, constant for every chunk of the transfer;</li>
     *   <li>{@link #sentOffset} — the next byte offset to send; it is only ever
     *       changed BY A FOLLOWER REPLY (the follower's reported next-expected offset
     *       is authoritative), never by us optimistically;</li>
     *   <li>{@link #inFlightEnd} — the end of the chunk most recently handed to the
     *       wire, for which we are still awaiting its offset reply.</li>
     * </ul>
     */
    private static final class SnapshotTransfer {
        final Path spool;
        final long length;
        final long boundaryIndex;
        final int boundaryTerm;
        long sentOffset;
        long inFlightEnd;
        /** Offset the most recently handed-to-wire chunk STARTed at (-1 before the first send). */
        long lastChunkOffset = -1;
        /** When that chunk was handed to the wire (null before the first send). */
        Instant lastChunkSentAt;

        SnapshotTransfer(Path spool, long length, long boundaryIndex, int boundaryTerm) {
            this.spool = spool;
            this.length = length;
            this.boundaryIndex = boundaryIndex;
            this.boundaryTerm = boundaryTerm;
        }

        byte[] readChunk(long start, long end) throws IOException {
            final ByteBuffer buffer = ByteBuffer.allocate((int) (end - start));
            try (FileChannel channel = FileChannel.open(spool, StandardOpenOption.READ)) {
                while (buffer.hasRemaining()) {
                    final int read = channel.read(buffer, start + buffer.position());
                    if (read < 0) {
                        throw new IOException("Snapshot spool " + spool + " ended at "
                                + (start + buffer.position()) + " before offset " + end);
                    }
                }
            }
            return buffer.array();
        }

        void discard() {
            try {
                Files.deleteIfExists(spool);
            } catch (IOException ignore) {
                // A leaked temp file is reaped by the OS; the transfer is over either way.
            }
        }
    }

    /** A JDK-serialized snapshot spooled to disk: the file and its byte length. */
    static final class SerializedSnapshot {
        final Path file;
        final long length;

        SerializedSnapshot(Path file, long length) {
            this.file = file;
            this.length = length;
        }
    }

    // Package-visible for tests. Serializes to a temp spool file so no
    // whole-state byte[] is ever held (the large-endurance run OOM'd the
    // 320 MB nodes on the in-memory serialization). No try-with-resources
    // on the stream either: when writeObject fails with an Error (an OOM
    // under snapshot pressure), close() can rethrow the same instance
    // and try-with-resources masks the failure with
    // IllegalArgumentException (self-suppression) — the caller only
    // catches RuntimeException, so the OOM would never be visible. Wrap
    // every failure instead and delete the partial spool.
    static SerializedSnapshot serializeSnapshotPayload(Object payload) {
        Path spool = null;
        ObjectOutputStream oos = null;
        try {
            spool = Files.createTempFile("raftcache-snapshot-", ".snap");
            oos = new ObjectOutputStream(new FileOutputStream(spool.toFile()));
            oos.writeObject(payload);
            oos.close();
            oos = null;
            return new SerializedSnapshot(spool, Files.size(spool));
        } catch (Throwable failure) {
            if (spool != null) {
                try {
                    Files.deleteIfExists(spool);
                } catch (Throwable ignore) {
                    // The failure above is the one that matters.
                }
            }
            throw new IllegalStateException("Failed to serialize snapshot payload " + payload, failure);
        } finally {
            if (oos != null) {
                try {
                    oos.close();
                } catch (Throwable ignore) {
                    // The failure above is already propagating; a close
                    // failure adds nothing.
                }
            }
        }
    }

    // Written from the node executor (the onHeartbeatTimeout null-erase, the reschedule below)
    // and read from whatever thread drives appendEntries / closeInternal. Every use must
    // capture the reference in a LOCAL before any check-then-deref: a concurrent null write
    // can land between a field read and the use and would NPE (see the local-snapshot sites).
    private volatile CompletableFuture<?> heartbeatTimeout;

    private final EventSubscriber entriesSubscriber;

    // LEADER-CATCHUP (2026-12-21, LEADER-CATCHUP-SPEC.md §4/§11.3): the takeover window —
    // a settled future means the catch-up is done (or the flag is OFF). Writes arriving
    // while it is pending are refused retryable; reads chain behind it.
    // Package-visible (not private) so same-package unit tests can await the window.
    final CompletableFuture<Void> catchUp;

    // Package-visible (not private) so same-package unit tests can drive the send path
    // deterministically without waiting on the node executor.
    enum AppendEntriesTrigger {
        INITIAL,
        TIMEOUT,
        CONTINUATION,
        NEW_LOG,
        ;
    }

    public RaftNodeBehaviorLeader(RaftNodeImpl self, int term) {
        this(self, term, CompletableFuture.completedFuture(null));
    }

    public RaftNodeBehaviorLeader(RaftNodeImpl self, int term, CompletableFuture<Void> catchUp) {
        super(self, NodeStates.LEADER, term);
        this.catchUp = catchUp;

        entriesSubscriber = new EventSubscriber() {
            @Override
            public void onEvent(Object event) {
                if (event instanceof AppendLog) {
                    onAppendLog((AppendLog) event);
                }
            }
        };
        self.eventBus.subscribe(entriesSubscriber);

        // Send the initial append first thing to declare self as leader
        appendEntries(AppendEntriesTrigger.INITIAL);
    }

    @Override
    void closeInternal() {
        // Stepping down abandons in-flight transfers; their spool files
        // must not leak for the life of the JVM.
        for (final SnapshotTransfer transfer : snapshotsInFlight.values()) {
            transfer.discard();
        }
        snapshotsInFlight.clear();
        self.eventBus.unsubscribe(entriesSubscriber);
        // Snapshot the reference once: onHeartbeatTimeout's null-erase can race this close, and
        // a second field read after a passing null check would NPE on null.cancel (the user's
        // » NullPointer red at appendEntries:318 — same shared field, same defect).
        final CompletableFuture<?> scheduledHeartbeat = heartbeatTimeout;
        if (scheduledHeartbeat != null) {
            scheduledHeartbeat.cancel(false);
            heartbeatTimeout = null;
        }
        // Liveness: fail the client futures still waiting on entries this node will no longer
        // commit. The rollback paths (convertToFollower, convertToFollowerForNewLeader) already
        // settle them via cancel, but the step-down for a higher-term vote (RaftNodeImpl
        // L331) closes WITHOUT rolling back -- leaving every pending submit neither committed
        // nor cancelled, a hang for the client. A typed IllegalStateException is the same
        // family RaftNode#submit already refuses with when the node is not the leader, which
        // is the marker a client's retry loop keys on. Idempotent: a future completes once.
        self.logs.failUncommitted(new IllegalStateException("Stepped down from leader before entry was committed"));
    }

    private AppendEntries.RaftLog transformLog(RaftLog<?> r) {
        return new AppendEntries.RaftLog(
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(r.getTermIndex().getTerm(), r.getTermIndex().getIndex()),
                r.getEntry());
    }

    private void onAppendLog(AppendLog appendLog) {
        if (isTerminated()) {
            return;
        }
        CompletableFuture.runAsync(() -> appendEntries(AppendEntriesTrigger.NEW_LOG), self.nodeExecutor);
    }

    private void onHeartbeatTimeout() {
        if (isTerminated()) {
            return;
        }

        LOGGER.debug("{} Heartbeat interval fired", self.getId());
        heartbeatTimeout = null; // Erase now to avoid cancelling self on reschedule
        appendEntries(AppendEntriesTrigger.TIMEOUT);
    }

    // Package-visible so same-package unit tests can drive the send path directly
    // (otherwise appendEntries is only reachable through the event bus / executor).
    void appendEntries(AppendEntriesTrigger trigger) {
        final TermIndex committedTermIndex = self.logs.getCommittedTermIndex();
        final com.github.jocull.raftcache.lib.raft.messages.TermIndex committedTermIndexMessage =
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(committedTermIndex.getTerm(), committedTermIndex.getIndex());

        self.activeConnections.forEach(c -> {
            // A connection that has not yet completed its Introduction/Announce handshake
            // has remoteNodeId == null: the peer's identity is not established. Replicate
            // NOTHING to it (neither appends nor a snapshot) until it introduces itself.
            // A fresh accepted connection reports termIndex 0, so the laggard check below
            // would otherwise classify it as "below the start point" and stream a snapshot
            // into it. That write races the acceptor's sendLocked(Acknowledgement) (which
            // deliberately takes no send lock during the handshake) on the SAME socket, so
            // the peer can read the InstallSnapshot before the handshake Acknowledgement
            // and fail the dial protocol ("Expected Acknowledgement, got InstallSnapshot").
            // Skipping the unbound connection lets the handshake + Introduction complete;
            // once bound, the follower is still a laggard and this same branch sends it on
            // the next tick.
            if (c.getRemoteNodeId() == null) {
                return;
            }
            // A DEAD connection (peer closed it, or a writer failure marked it down) never
            // delivers: its sends are dropped silently by the channel implementation, yet it
            // still passes every gate below (they only look at lastSent/lastAck) and it still
            // holds the shared per-nodeId snapshot transfer and its pace budget. This is the
            // S6 wedge: the leader's boot dial to 9301 went EOF at 16 s, but its position in
            // the list kept winning every 500 ms pace slot -- each "Sending snapshot chunk"
            // logged, each chunk silently dropped into the dead channel -- starving the live
            // accepted re-dials until the run's end and leaving the reborn 9301 with no
            // snapshot at all. Skip it this pass; the eviction after the forEach removes it.
            if (c.isDead()) {
                return;
            }
            if (!c.shouldSendNextEntries(heartbeatTimeoutMillis)) {
                LOGGER.debug("{} Still waiting for ack before send entries to {} - last send {}, receive {}", self.id, c.getRemoteNodeId(), c.getLastEntriesSent(), c.getLastEntriesAcknowledged());
                return;
            }

            // PROBE FIRST: a connection that has never acknowledged (freshly bound, or a
            // re-dial) is at UNKNOWN position -- our c.getTermIndex() view of it is the
            // handshake default (0,0). The laggard gate below would classify that as "below
            // the start point" and stream a full snapshot at a follower that may in fact be
            // right at the tail (the stage-5 baseline did exactly this: a 383 KB snapshot at
            // a follower 4 entries behind, refused under the S2 guard). Instead, ask: send
            // an empty-entries append (a heartbeat) whose prev points at the only position
            // we hold. Every non-compacted follower accepts it -- the acceptance gate only
            // requires containsStartPoint(prev), and the epoch seed is always present --
            // no-ops the append, and answers with its REAL tail, which onAcknowledgeEntries
            // adopts. A follower that already compacted below that boundary refuses; its
            // refusal carries its tail too, and the adopted tail then routes this connection
            // into the snapshot branch below on the very next pass. The pacing gate above
            // re-sends this probe every heartbeat until an ack lands, so a lost probe is
            // not fatal.
            if (!c.getLastEntriesAcknowledged().isAfter(Instant.EPOCH)) {
                LOGGER.info("{} Follower {} has not acknowledged yet - probing its position before replicating", self.getId(), c.getRemoteNodeId());
                c.sendAppendEntries(new AppendEntries(
                        term,
                        new com.github.jocull.raftcache.lib.raft.messages.TermIndex(c.getTermIndex().getTerm(), c.getTermIndex().getIndex()),
                        committedTermIndexMessage,
                        List.of()));
                c.setLastEntriesSent(Instant.now());
                return;
            }

            // Laggard switch (SNAPSHOTS.md stage 5, Raft §7): appends alone can no longer
            // catch this follower up -- install a snapshot instead, then resume appends
            // ahead of its boundary. Only when a snapshot source is available (a plain
            // raft cluster with no state machine keeps the old behavior: appends, forever).
            //
            // Two triggers; either of them sends the install:
            //   (a) BELOW THE START POINT -- the follower's index is strictly below the
            //       log's compacted boundary, so it needs at least one entry the leader
            //       has already dropped. getLogRange never serves records at or below the
            //       seed, so no append sequence can bridge the gap: the snapshot is the
            //       ONLY catch-up path (Raft §7.2 -- the leader "sends the snapshot if
            //       the follower is missing entries"). No threshold applies here. Strictly
            //       below, because the boundary record itself survives and a follower AT
            //       the boundary replays the entries behind it normally.
            //   (b) BEYOND A THRESHOLD GAP -- the committed gap is large enough that
            //       replay is the slow path; the snapshot is the fast path.
            //
            // The send above is gated by the same pacing/ack rule as appends, which makes
            // this a natural RETRANSMIT: if the InstallSnapshot or its reply is lost, the
            // follower's nextIndex never advances, the laggard condition still holds on the
            // next tick, and this branch sends the install again instead of stalling. That
            // is safe because delivery is idempotent -- a follower refuses (or no-ops) a
            // snapshot that makes no progress beyond its tail (S2) and answers with its own
            // term + tail either way (RaftNodeBehaviorFollower#onInstallSnapshot), so the
            // leader's nextIndex converges to the truth on the first reply that lands.
            final Supplier<Object> snapshotSupplier = self.snapshotSupplier();
            final long followerIndex = c.getTermIndex().getIndex();
            final TermIndex startPoint = self.logs.getStartTermIndex();
            if (snapshotSupplier != null
                    && (followerIndex < startPoint.getIndex()
                        || committedTermIndex.getIndex() - followerIndex >= SNAPSHOT_TRIGGER_ENTRIES)) {
                // Pin the capture to ONE byte stream and stream it in chunks (SNAPSHOTS.md
                // stage 6a). The transfer state survives pacing-gated retries: the
                // follower's offset reply is authoritative for where we resume from
                // (onInstallSnapshotResponse), and we never re-run the supplier for a
                // transfer already in flight.
                final String nodeId = c.getRemoteNodeId();
                SnapshotTransfer transfer = snapshotsInFlight.get(nodeId);
                if (transfer == null && !tryPinSealedSnapshot(c, nodeId, followerIndex, committedTermIndex, startPoint)) {
                    try {
                        final Object payload = snapshotSupplier.get();
                        if (payload instanceof CoordinatedSnapshot coordinated && coordinated.index() > 0) {
                            // The boundary MUST be the coordinates the payload was captured at
                            // (BUG-3, 2026-12-14). The payload is a true image of the state
                            // machine only through its own (term, index); pinning it to the
                            // committed point (the previous behavior) advertised entries the
                            // payload never contained: the follower saved those wire bytes
                            // under the committed boundary and compacted to it, so every entry
                            // in between was lost -- the follower could never re-apply them
                            // (the replay guard blocks indices at or below its applied
                            // position), and its state machine was missing the writes they
                            // carried. With the boundary at the capture coordinates instead,
                            // both follower shapes converge: one behind the capture installs
                            // it, anchors its applied position to the capture index, and
                            // re-applies the gap ahead of it (idempotent -- the applied-write
                            // tokens ride the snapshot); one at or past the capture index
                            // simply refuses the no-progress install (S2), replies with its
                            // tail, and the leader resumes appends from there.
                            final long boundaryIndex = coordinated.index();
                            final int boundaryTerm = (int) coordinated.term();
                            final SerializedSnapshot serialized = serializeSnapshotPayload(payload);
                            transfer = new SnapshotTransfer(
                                    serialized.file, serialized.length,
                                    boundaryIndex,
                                    boundaryTerm);
                            snapshotsInFlight.put(nodeId, transfer);
                            // CATCH-UP STAMP (2026-12-17): the install is starting — from this
                            // moment the peer is, by construction, the one we are actively
                            // streaming bytes to. The stamp keeps it in the commit quorum
                            // through the reply gaps (isCatchingUp) until completion stamps it
                            // one last time.
                            c.noteSnapshotInstallActivity(Instant.now());
                            LOGGER.info("{} Follower {} is {} below committed {} (start point {}) - transferring {} bytes of snapshot in {}-byte chunks (boundary ({}, {}))",
                                    self.id, nodeId,
                                    committedTermIndex.getIndex() - followerIndex, committedTermIndex, startPoint,
                                    transfer.length, SNAPSHOT_CHUNK_BYTES, boundaryTerm, boundaryIndex);
                        } else {
                            // The state machine refused to capture (null), offered an empty
                            // capture (index 0 -- nothing applied yet), or handed out a payload
                            // that carries no capture coordinates at all: the only boundary we
                            // could advertise in those cases is a guess, and a guessed boundary
                            // is exactly how entries get stranded (BUG-3). Fall back to the
                            // slow replay path rather than stall this follower -- a null or
                            // empty capture only happens while nothing has been applied, which
                            // is transient as soon as entries exist.
                            LOGGER.warn("{} Follower {} is {} behind committed {} but the snapshot source offered no usable capture (payload={}) - falling back to appends",
                                    self.id, nodeId, committedTermIndex.getIndex() - followerIndex, committedTermIndex,
                                    payload == null ? "null" : payload.getClass().getSimpleName());
                        }
                    } catch (RuntimeException e) {
                        // A capture that THROWS (a flaky state machine, a payload that is not
                        // Serializable) must fail exactly the way a declined capture does: this
                        // follower falls back to the append path and the supplier is simply
                        // re-run on a later pass. Left uncaught, the exception would abandon the
                        // rest of this pass -- appendEntries iterates every live connection in one
                        // lambda, so the connections queued after this laggard would lose this
                        // tick's send -- and on reply-driven passes it would escape straight out
                        // of the message handler (stage 6d). No transfer state is touched, so
                        // nothing lingers for the next pass to trip over.
                        LOGGER.warn("{} Follower {} is {} behind committed {} but the snapshot capture failed ({}: {}) - falling back to appends",
                                self.id, nodeId, committedTermIndex.getIndex() - followerIndex, committedTermIndex,
                                e.getClass().getSimpleName(), e.getMessage(), e);
                    }
                }
                // tryPinSealedSnapshot registers the transfer directly; re-read it.
                transfer = snapshotsInFlight.get(nodeId);
                if (transfer != null) {
                    final long chunkStart = transfer.sentOffset;
                    // PACE CAP on re-sends of the SAME in-flight chunk (SNAPSHOT_RESEND_PACE_MS):
                    // sentOffset only moves on a follower reply, so if the chunk we would send
                    // is the one we already handed to the wire less than the pace ago, the wire
                    // already holds it — skip. The follower's reply re-anchors the cursor, and
                    // the next pass (this connection's lastEntriesSent was NOT advanced, so the
                    // reschedule still lands ~heartbeatTimeoutMillis out) re-tries. A new chunk
                    // or the first send of a transfer is never held.
                    final boolean sameChunkPaced = chunkStart == transfer.lastChunkOffset
                            && transfer.lastChunkSentAt != null
                            && Duration.between(transfer.lastChunkSentAt, Instant.now()).toMillis()
                                    < SNAPSHOT_RESEND_PACE_MS;
                    if (sameChunkPaced) {
                        LOGGER.debug("{} Holding re-send of snapshot chunk [{}..{}) to {} (within {} ms pace)",
                                self.id, chunkStart, transfer.inFlightEnd, nodeId, SNAPSHOT_RESEND_PACE_MS);
                        return; // inside the forEach lambda: same "continue" as the chunk send below
                    }
                    final long end = Math.min(chunkStart + SNAPSHOT_CHUNK_BYTES, transfer.length);
                    final boolean done = end >= transfer.length;
                    final byte[] chunk;
                    try {
                        chunk = end == chunkStart ? new byte[0] : transfer.readChunk(chunkStart, end);
                    } catch (IOException failure) {
                        LOGGER.warn("{} Snapshot spool read failed for {} (chunk [{}..{}) - dropping the transfer; the next pass re-pins it",
                                self.id, nodeId, chunkStart, end, failure);
                        snapshotsInFlight.remove(nodeId);
                        transfer.discard();
                        return;
                    }
                    LOGGER.debug("{} Sending snapshot chunk [{}..{}) of {} bytes to {} (done={})",
                            self.id, chunkStart, end, transfer.length, nodeId, done);
                    c.sendInstallSnapshot(new InstallSnapshot(
                            term,
                            self.getId(),
                            transfer.boundaryIndex,
                            transfer.boundaryTerm,
                            chunkStart,
                            chunk,
                            done));
                    transfer.inFlightEnd = end;
                    transfer.lastChunkOffset = chunkStart;
                    transfer.lastChunkSentAt = Instant.now();
                    c.setLastEntriesSent(Instant.now());
                    return; // inside the forEach lambda: this is the "continue" for this connection
                }
            }

            final List<AppendEntries.RaftLog> entries = self.logs.getLogRange(c.getTermIndex(), MAX_APPEND_ENTRIES, this::transformLog);
            if (entries.isEmpty() && trigger == AppendEntriesTrigger.CONTINUATION) {
                // Continuations only send them if there's entries to send, otherwise they stay quiet
                LOGGER.debug("{} No logs remaining to send on continuation to {}", self.getId(), c.getRemoteNodeId());
                return;
            }

            if (!entries.isEmpty()) {
                final com.github.jocull.raftcache.lib.raft.messages.TermIndex newEndTermIndex = entries.get(entries.size() - 1).getTermIndex();
                LOGGER.debug("{} Appending entries to {} setting index {} -> {} with {} entries @ term {}", self.getId(), c.getRemoteNodeId(), c.getTermIndex(), newEndTermIndex, entries.size(), term);
            } else {
                LOGGER.debug("{} Sending heartbeat to {}", self.getId(), c.getRemoteNodeId());
            }

            c.sendAppendEntries(new AppendEntries(
                    term,
                    new com.github.jocull.raftcache.lib.raft.messages.TermIndex(c.getTermIndex().getTerm(), c.getTermIndex().getIndex()),
                    committedTermIndexMessage,
                    entries));
            c.setLastEntriesSent(Instant.now());
        });

        // Evict the connections that can no longer deliver: the DEAD ones (always — this pass,
        // not just this send: a lingering dead entry keeps the node "already connected" forever
        // so newConnection throws "Node ... already has a connection" the moment the node
        // re-dials (S6: the leader could never re-dial 9301 once its boot dial went dead), and
        // its stale (term, index) view poisons a NEW snapshot transfer captured while the
        // laggard gate still sees it — S6: transfer B was captured with the zombie's index=0
        // view and advertised a 1332-entry gap to the live re-dial that never got a chunk), and
        // — only when the auto-reconnect policy is ON — the LIMBO ones (dead OR ack-stale beyond
        // the not-live period; the defect-#8 shape, where isDead() is false but the channel
        // never delivers). The shared node method carries the removal discipline (drop under the
        // list monitor, close outside it, the instanceof guard for channel-less stubs) and the
        // flag-OFF zero-behavior-change guarantee (it evicts dead-only here, exactly as before).
        self.evictUnusableConnections(true);
        // A2 (spec §5.3): the re-dial policy tick, on this same heartbeat tick — flag-OFF
        // this is a no-op, so the send pass's behavior is unchanged by default.
        self.reconnectPeers();

        // A connection with no replica identity (remoteNodeId == null) is NOT a replica:
        // the B4 wire client's first frame is a cache verb — no Introduction — so its
        // connection never binds, every send pass above skips it (the null-id guard), it
        // can never acknowledge, and its lastEntriesSent stays Instant.EPOCH. It must
        // therefore be excluded from BOTH the commit shortcut and the heartbeat delay
        // below. Counting it in the raw connection list (the old isEmpty() gate) breaks
        // any world where the leader's only live connections are clients:
        // (a) the shortcut never fires, so on a single-node cluster with a client attached
        //     nothing ever drives updateCommittedIndex and the write hangs until shutdown
        //     fails it with NOT_LEADER; and
        // (b) the delay min below lands on the client's EPOCH lastEntriesSent -> 0 ms
        //     reschedule -> a heartbeat spin on the single node executor; on a
        //     multi-node cluster the same EPOCH pins the pacing of the REAL replicas.
        // updateCommittedIndex() itself is safe with client witnesses in the list: the
        // leader's own tail is always added and the majority is taken over the TOPOLOGY's
        // count, so a client's (term 0, index 0) witness can only LOWER, never raise, the
        // selected minimum — it can never turn a sub-quorum witness set into a commit
        // (the 2-node variant is pinned by testDisconnectOnlyPeerQuorumUnavailable).
        final List<NodeConnectionOutbound> replicas = self.activeConnections.stream()
                .filter(c -> c.getRemoteNodeId() != null)
                .collect(Collectors.toList());
        if (replicas.isEmpty()) {
            // No replicas to sync with: nothing would ever acknowledge the entries to
            // drive updateCommittedIndex. Its entries are already replicated to the whole
            // reachable cluster (itself), so commit them directly.
            updateCommittedIndex();
            if (this.self.autoReconnect()) {
                // A5 policy fix (the partition-heal liveness, design/AUTO-RECONNECT-SPEC.md
                // §6 A5 record): the timer used to be SKIPPED here, and with the
                // auto-reconnect policy ON the eviction of the not-live (limbo) links is
                // exactly what empties this list mid-reconnect — leaving only an UNBOUND
                // in-flight re-dial. The shortcut then returned without rescheduling and
                // the leader FROZE: no tick, no eviction, no re-dial, no election — a
                // partitioned term-1 leader that never saw the heal
                // (AutoReconnectSteadyStateGuardTest RED: node3 silent for the full
                // 30 s after the partition lifted, the two-leader deadlock). The loop
                // must stay alive: one pass per FULL heartbeat period (the same
                // all-stale fallback the non-empty path below uses, "never 0" — NOT
                // the 0 ms reschedule that spun the executor in the REMOTE-CLIENT-D
                // incident) keeps the evict + re-dial ticks running until a re-dial
                // binds, and a pure single-node cluster still takes the commit
                // shortcut above on every pass. Flag OFF: the legacy loop-stop is
                // preserved exactly (zero behavior change, spec §5.4).
                final CompletableFuture<?> scheduledHeartbeat = heartbeatTimeout;
                if (scheduledHeartbeat != null && !scheduledHeartbeat.isDone()) {
                    scheduledHeartbeat.cancel(false);
                }
                heartbeatTimeout = CompletableFuture.runAsync(this::onHeartbeatTimeout,
                        CompletableFuture.delayedExecutor(heartbeatTimeoutMillis, TimeUnit.MILLISECONDS, this.self.nodeExecutor));
                LOGGER.trace("{} Scheduled next heartbeat ({} ms) - no bound replicas; the loop stays alive for the evict + re-dial ticks",
                        this.self.getId(), heartbeatTimeoutMillis);
            }
            return;
        }

        // After appending, reset the next heartbeat. Snapshot the reference ONCE: a racing
        // drive's onHeartbeatTimeout can null the field between a passing null check and the
        // dereference, which NPEs. The captured local keeps the check and the cancel acting
        // on one reference; a stale or null read now just skips the cancel.
        final CompletableFuture<?> scheduledHeartbeat = heartbeatTimeout;
        if (scheduledHeartbeat != null && !scheduledHeartbeat.isDone()) {
            scheduledHeartbeat.cancel(false);
        }

        // What should the next timeout be anyway? Find the lowest common denominator.
        // Needs to target the time that is (lastSent + timeout) from now. Over REPLICA
        // connections only (replicas is non-empty here): an unbound client connection's
        // lastEntriesSent is never advanced by the send pass, so including it would pin
        // the min to Instant.EPOCH and the reschedule to 0 ms.
        //
        // Only replicas whose retry is still PENDING (lastSent + timeout in the future)
        // may set the target. A bound-but-dead or wedged replica (SIGKILLed but still
        // sitting in activeConnections, lastEntriesSent frozen far in the past) must not
        // pin the min and collapse the reschedule to 0 ms: with a 0 ms delay the single
        // node executor then runs onHeartbeatTimeout -> appendEntries back-to-back,
        // ~100k iterations/s, each logging the wait/pace lines and re-scheduling at 0 ms
        // again, starving disk I/O and the harness' own log scans. This floor costs
        // nothing: the pass above ALREADY retried every stale replica this cycle (or held
        // it behind the 500 ms snapshot-pace cap), and the next pass —
        // one full heartbeat period later — retries it again, exactly the heartbeat
        // cadence the 50 ms timeout was chosen for. A healthy acking replica always has
        // a future retry target, so prompt sub-50 ms rescheduling for live replicas is
        // unchanged.
        final Instant now = Instant.now();
        final int targetTimeoutMillis = replicas.stream()
                .map(NodeCommunicationState::getLastEntriesSent)
                .filter(sent -> sent.plus(heartbeatTimeoutMillis, ChronoUnit.MILLIS).isAfter(now))
                .min(Instant::compareTo)
                .map(minTime -> {
                    final long targetMillis = Duration.between(now, minTime.plus(heartbeatTimeoutMillis, ChronoUnit.MILLIS)).toMillis();
                    if (targetMillis < 0) {
                        return 0;
                    }
                    if (targetMillis > heartbeatTimeoutMillis) {
                        return heartbeatTimeoutMillis;
                    }
                    return (int) targetMillis;
                })
                .orElse(heartbeatTimeoutMillis); // every replica stale: one full heartbeat period, never 0

        final Executor delayedExecutor = CompletableFuture.delayedExecutor(targetTimeoutMillis, TimeUnit.MILLISECONDS, this.self.nodeExecutor);
        heartbeatTimeout = CompletableFuture.runAsync(this::onHeartbeatTimeout, delayedExecutor);
        LOGGER.trace("{} Scheduled next heartbeat ({} ms)", this.self.getId(), targetTimeoutMillis);
    }

    // P3 laggard pin from a sealed background pair: take the latest pair
    // (once) and stream its spool as the transfer, without capturing on
    // the raft executor. On a miss, ask the capture thread for a fresh
    // pair and let the caller fall back to a synchronous capture.
    private boolean tryPinSealedSnapshot(NodeConnectionOutbound c, String nodeId, long followerIndex,
                                         TermIndex committedTermIndex, TermIndex startPoint) {
        final BackgroundSnapshotCapture capture = self.backgroundSnapshotCapture();
        if (capture == null) {
            return false;
        }
        final var sealed = capture.takeLatest();
        if (sealed.isEmpty() || !(sealed.get().payload instanceof CoordinatedSnapshot coordinated)
                || coordinated.index() <= 0) {
            capture.triggerCapture();
            return false;
        }
        final BackgroundSnapshotCapture.SealedSnapshotPair pair = sealed.get();
        final SnapshotTransfer transfer = new SnapshotTransfer(pair.spool, pair.length,
                coordinated.index(), (int) coordinated.term());
        snapshotsInFlight.put(nodeId, transfer);
        c.noteSnapshotInstallActivity(Instant.now());
        LOGGER.info("{} Follower {} is {} below committed {} (start point {}) - transferring {} bytes of sealed background snapshot in {}-byte chunks (boundary ({}, {}))",
                self.id, nodeId, committedTermIndex.getIndex() - followerIndex, committedTermIndex, startPoint,
                transfer.length, SNAPSHOT_CHUNK_BYTES, transfer.boundaryTerm, transfer.boundaryIndex);
        return true;
    }

    // P3 compaction from a sealed background pair: the store is saved from
    // the spool (no second serialization), the log compacts to the
    // committed boundary the pair covers, and the spool is discarded.
    // Compaction consumes the pair, so trigger a fresh seal immediately:
    // otherwise the next laggard pin finds no pair and falls back to a
    // synchronous capture.
    private void compactFromSealedPair(BackgroundSnapshotCapture.SealedSnapshotPair pair, TermIndex boundary,
                                       BackgroundSnapshotCapture capture) {
        try {
            if (self.snapshotStore() != null) {
                try {
                    self.snapshotStore().save(boundary, Files.readAllBytes(pair.spool));
                } catch (IOException e) {
                    throw new IllegalStateException("Failed to read spooled snapshot for store save", e);
                }
            }
            LOGGER.info("{} All live followers at committed {} - compacting log to the snapshot boundary",
                    self.getId(), boundary);
            self.logs.compact(boundary, pair.payload);
        } finally {
            pair.discard();
            capture.triggerCapture();
        }
    }

    private void updateCommittedIndex() {
        final Instant witnessNow = Instant.now();
        final List<TermIndex> currentIndices;
        synchronized (self.getActiveConnections()) {
            // MEMBERSHIP.md stage 3 gate (b): a not-yet-admitted joiner must not count
            // toward the pre-change config's quorum (OQ-3): its join entry is appended
            // but uncommitted, so it is not a member yet, and one premature replica
            // witness is exactly the margin that could let it commit its own
            // admission. Excluded BEFORE the term/index projection, so the list is one
            // witness per connection. The exclusion reuses gate (a)'s scope rule
            // verbatim -- unregistered id AND a pending join in the uncommitted tail --
            // so legitimate unregistered peers (stub links, pre-admission links) keep
            // counting, exactly as before stage 3.
            //
            // LIVENESS WITNESS GATE (Jepsen double-kill 2026-12-09, bug #2): a dead
            // connection (peer killed, socket EOF'd) or a wedged one (half-open TCP,
            // frozen process) still sits in this list carrying its last-verified position.
            // Counting that retained position could commit entries held only by the leader
            // plus the gone peer -- the position was real when it was verified, but it is no
            // longer backed by a live quorum, and if the leader then dies the "committed"
            // entries are lost from the new leader: non-linearizable. Exclude any
            // connection that is not a live commit witness (see
            // NodeCommunicationState#isCommitWitness); test stubs inherit the default
            // (always live) and are unaffected. ONE CARVE-OUT (enforced at the filter
            // below, see CATCH-UP EXEMPTION): a peer mid snapshot-install is provably
            // alive and is not excluded even when its ack stamp is outside the window —
            // the 2026-12-17 two-kill-storm RED is the gate misreading "slow because
            // catching up" as "slow because dead".
            //
            // VERIFIED MATCH INDEX PROJECTION (endurance-hot WGL, 2026-12-13): project each
            // witness onto its VERIFIED match index (NodeCommunicationState#getVerifiedMatchIndex)
            // -- a position the leader checked against its own log (success-ack containment
            // or the snapshot-install boundary) -- NOT its self-reported tail
            // (getTermIndex()). A divergent follower's self-reported tail can sit at an index
            // this leader also holds but under a CONFLICTING term; the term-first ordering
            // below then sorts it into the quorum minimum and commits an entry the witness
            // never truly held (applied + acked, then lost on failover: the key-6/key-11/
            // key-44 read-reversals). Every verified position is a position of the leader's
            // own log, so ordering among them is exactly log order, and every witness at one
            // holds the leader's entry there (it accepted it: an exact (term,index) match
            // re-applies idempotently, a conflicting accept truncates first). Unverified
            // connections sit at the epoch and sort to the bottom of the projection: with the
            // leader's own tail included they can never be the quorum minimum -- fail-closed.
            currentIndices = self.getActiveConnections().stream()
                    .filter(c -> {
                        final String witnessId = c.getRemoteNodeId();
                        // Unbound client links (null id, termIndex (0,0), never ack) are
                        // not cluster members: they always sit at the bottom of the
                        // quorum projection, so counting them was always harmless and the
                        // witness gate must not touch them. They can never satisfy the
                        // gate (a client link never acks, so its liveness stamp stays at
                        // Instant.EPOCH for the life of the session) and logging their
                        // exclusion once per heartbeat tick floods the log (seen live in
                        // CrossClientRYWTest, 2026-12-10). Count them exactly as
                        // pre-witness-gate stage 3 did: unregistered, admitted.
                        if (witnessId == null) {
                            return true;
                        }
                        // CATCH-UP EXEMPTION (2026-12-17, two-kill-storm A3 staging): a peer the
                        // leader is actively streaming a snapshot to is, by construction, alive —
                        // the 200 ms ack-recency test above misreads its chunk-cadence acks as
                        // death in the reply gaps and would drop a live, progressing peer from
                        // the quorum (commit stall → election storm). isCatchingUp stamps
                        // decaying install activity (NodeConnectionOutboundImpl#CATCH_UP_WINDOW,
                        // same five-second horizon as the not-live eviction), so a WEDGED peer
                        // that stops replying is excluded exactly as before — bug #2's
                        // protection is intact for peers that are NOT advancing. The peer still
                        // counts only at its VERIFIED position (below, the WGL projection):
                        // a mid-install peer at the epoch merely caps the commit (correct —
                        // the live quorum genuinely doesn't hold past it), never a tail.
                        if (!c.isCommitWitness(witnessNow) && !c.isCatchingUp(witnessNow)) {
                            // The exclusion is applied unconditionally (the quorum decision is
                            // unchanged); only the WARN is rate-limited (spec §8.7, A4): one
                            // per not-live transition + a periodic re-warn, not per-tick —
                            // before this, the 28-minute defect-#8 split emitted this line
                            // every ~50 ms heartbeat tick per excluded witness.
                            if (c.shouldWarnWitnessExclusion(witnessNow)) {
                                LOGGER.warn("{} Witness {} is not live (last ack {}, dead={}) - excluding from commit quorum",
                                        self.getId(), witnessId, c.getLastEntriesAcknowledged(), c.isDead());
                            }
                            return false;
                        }
                        if (!isPendingJoinNotAdmitted(witnessId)) {
                            return true;
                        }
                        LOGGER.warn("{} Witness {} is a joiner awaiting admission (join uncommitted) - excluding from quorum",
                                self.getId(), witnessId);
                        return false;
                    })
                    .map(NodeConnectionOutbound::getVerifiedMatchIndex)
                    .sorted(Comparator.reverseOrder())
                    .collect(Collectors.toList());
        }

        // The leader's own log counts as one of the replicas in the quorum: the majority
        // is n/2+1 over the whole cluster, leader included. Without counting it, a
        // single-node cluster could never commit (nothing to acknowledge), and neither
        // could a two-node cluster, or a three-node cluster left with only the leader
        // and one follower alive.
        currentIndices.add(self.logs.getCurrentTermIndex());
        currentIndices.sort(Comparator.reverseOrder());

        final int majorityCount = self.clusterTopology.getMajorityCount();
        if (currentIndices.size() >= majorityCount) {
            final TermIndex majorityMinimumIndex = currentIndices.get(majorityCount - 1);
            // Safe: a follower's acknowledged index only advances to entries THIS leader
            // sent it, so the majority minimum can never outrun the leader's own tail.
            if (majorityMinimumIndex.compareTo(self.logs.getCommittedTermIndex()) > 0) {
                LOGGER.debug("{} Has minimum majority index {} to commit", self.getId(), majorityMinimumIndex);
                final List<RaftLog<?>> committedLogs = self.logs.commit(majorityMinimumIndex);
                // Apply-then-acknowledge: publish is synchronous (EventBus#publish), so by the
                // time we acknowledge the clients below, every state machine subscriber has
                // already applied these entries. A client therefore never sees its own write
                // as committed before it has taken effect.
                self.eventBus.publish(new LogsCommitted(committedLogs));
                self.logs.notifyCommitted(committedLogs);
            }
        } else {
            LOGGER.debug("{} Not a majority to commit with {} (need {})", self.getId(), currentIndices, majorityCount);
        }

        // SNAPSHOT: evaluate compaction on EVERY update, not only on the commit-advancing
        // call. The commit point only ever grows, but "every live follower is at or past it"
        // is a property we ACQUIRE over time: a lagging follower converges on the point as
        // it installs the snapshot (install-response path) or acks the replay (ack path),
        // and both are exactly updateCommittedIndex calls. Checking only the commit-advancing
        // call would test the condition the moment the commit passes the laggard's stale
        // index (the check fails, as it must, while the follower lags) and never re-evaluate
        // once the follower converges -- leaving the log uncompacted forever.
        // The invariants are otherwise unchanged: compact only when every live replica
        // already holds the committed point (S1: the new start point must not outrun any
        // live follower), a snapshot is actually available (S4: a pure function of the
        // applied state), and only when there is something behind the start point to drop
        // (compact() itself still re-enforces the forward-only / committed-bound guards, S5).
        // RC8 (2026-12-03 soak): "something to drop" is a THRESHOLD (>=
        // COMPACTION_TRIGGER_ENTRIES newly committed), not a strict positive gap -- the
        // strict "committed > start" test was re-true on the very next commit and drove a
        // full supplier/serialize/save/compact cycle per commit, saturating the raft
        // executor and starving heartbeat pacing.
        //
        // Over REPLICAS ONLY (bound connections), the same filter the commit/heartbeat
        // paths above use: an unbound client connection (a wire client that never
        // introduced itself) sits at termIndex (0,0) and never acks, so it would fail the
        // allMatch below forever and block compaction for the life of the session — the
        // log then grows unbounded and the O(n) commit/range reads saturate the node
        // (RC2 in design/SOAK-POSTMORTEM-2026-12-03.md).
        // LIVENESS WITNESS GATE (bug #2, 2026-12-09): the same live-witness filter the
        // commit quorum above uses. A wedged-but-not-EOF'd laggard (half-open TCP, frozen
        // process) otherwise fails the allMatch below forever and blocks compaction for the
        // life of the session -- the log grows unbounded and the O(n) commit/range reads
        // saturate the node (the RC8 soak failure mode, a second cause). Excluding it lets
        // compaction proceed; when the peer recovers it is below the start point and takes
        // the designed InstallSnapshot recovery path (S2 keeps its install progress-only).
        final Instant compactionNow = Instant.now();
        final List<NodeConnectionOutbound> replicas = self.activeConnections.stream()
                .filter(c -> c.getRemoteNodeId() != null)
                .filter(c -> c.isCommitWitness(compactionNow))
                .collect(Collectors.toList());
        if (!replicas.isEmpty() && self.snapshotSupplier() != null
                && self.logs.getCommittedTermIndex().getIndex() - self.logs.getStartTermIndex().getIndex()
                        >= COMPACTION_TRIGGER_ENTRIES
                && replicas.stream().allMatch(
                        c -> c.getTermIndex().getIndex() >= self.logs.getCommittedTermIndex().getIndex())) {
            final BackgroundSnapshotCapture backgroundCapture = self.backgroundSnapshotCapture();
            if (backgroundCapture != null) {
                // P3: poll the sealed pair instead of capturing on the raft
                // executor. A pair covering the committed point compacts
                // exactly like a synchronous capture; a behind-committed
                // (or absent) pair keeps the log intact and asks the capture
                // thread for a fresher one — the pair itself stays for a
                // laggard pin, which accepts any capture coordinate.
                final var peeked = backgroundCapture.peekLatest();
                if (peeked.isPresent() && peeked.get().boundaryIndex >= self.logs.getCommittedTermIndex().getIndex()) {
                    final var pair = backgroundCapture.takeLatest();
                    if (pair.isPresent()) {
                        compactFromSealedPair(pair.get(), self.logs.getCommittedTermIndex(), backgroundCapture);
                        return;
                    }
                }
                backgroundCapture.triggerCapture();
                LOGGER.warn("{} All live followers at committed {} but no sealed background capture covers it yet - skipping compaction, log intact",
                        self.getId(), self.logs.getCommittedTermIndex());
                return;
            }
            final Object snapshotPayload = self.snapshotSupplier().get();
            if (snapshotPayload instanceof CoordinatedSnapshot coordinated
                    && coordinated.index() > 0
                    && coordinated.index() >= self.logs.getCommittedTermIndex().getIndex()) {
                // The boundary is the committed point -- but ONLY because the gate above
                // proved the payload COVERS it (BUG-3, 2026-12-14). The payload is a true
                // image of the state machine only through its own capture coordinates;
                // compacting to a point BEYOND the capture advertised entries the payload
                // never contained: a fresh node installing those bytes under the committed
                // boundary then replay-guarded every entry in between (its applied
                // position re-anchored past them) and the state they carried was gone for
                // good -- the endurance-extreme WGL on key 69. The gate makes every
                // dropped entry state the payload reflects (a capture AHEAD of committed
                // is the redundant direction: entries between the two are dropped from
                // the log but already folded into the payload -- idempotent re-apply at
                // worst). A capture BEHIND committed has no safe boundary here (RaftLogs
                // refuses to compact below committed, and compacting to committed would
                // strand the gap), so it takes the skip path below.
                final TermIndex boundary = self.logs.getCommittedTermIndex();
                // SNAPSHOT STORE (stage 6b): persist the exact wire bytes this boundary
                // reflects BEFORE compacting the log. A save failure must never drop log
                // entries (the log still holds them), so a failed save aborts before the
                // trim -- it propagates out of this call and the log stays intact.
                if (self.snapshotStore() != null) {
                    // The store interface takes bytes; materialize them from
                    // the spool only here (store wiring is test-only).
                    final SerializedSnapshot serialized = serializeSnapshotPayload(snapshotPayload);
                    try {
                        self.snapshotStore().save(boundary, Files.readAllBytes(serialized.file));
                    } catch (IOException e) {
                        throw new IllegalStateException("Failed to read spooled snapshot for store save", e);
                    } finally {
                        try {
                            Files.deleteIfExists(serialized.file);
                        } catch (IOException ignore) {
                            // A leaked temp file is reaped by the OS.
                        }
                    }
                }
                LOGGER.info("{} All live followers at committed {} - compacting log to the snapshot boundary",
                        self.getId(), boundary);
                self.logs.compact(boundary, snapshotPayload);
            } else {
                // A null or coordinate-free payload (index 0 -- nothing applied yet), or
                // a capture BEHIND the committed point (the payload lacks the state of
                // the entries in between -- compacting to committed would strand them:
                // BUG-3). Skip the compaction and keep the log INTACT -- the condition
                // is re-checked on every update, and a usable capture exists as soon as
                // the applied position has caught up (coordinate-free: as soon as
                // anything has been applied). Fresh followers meanwhile converge through
                // the laggard branch, which transfers at the capture's OWN coordinates
                // and lets the follower replay the gap ahead of it.
                LOGGER.warn("{} All live followers at committed {} but the snapshot source offered no usable capture (payload={}) - skipping compaction, log intact",
                        self.getId(), self.logs.getCommittedTermIndex(),
                        snapshotPayload == null ? "null" : snapshotPayload.getClass().getSimpleName());
            }
        }
    }

    @Override
    public void onVoteRequest(NodeConnectionOutbound sender, VoteRequest voteRequest) {
        // Stage 6(l) (SNAPSHOTS.md stage 6(l)): unbound sender is malformed by construction
        // (the transport layer throws on the live path); guarding is defense-in-depth for the
        // direct-handler surface. Refuse BEFORE the higher-term branch so the null sender does
        // not even advance our term via convertToFollowerForVote. Identity-family shape: warn,
        // zero state change, no reply.
        if (sender.getRemoteNodeId() == null) {
            LOGGER.warn("{} VoteRequest from {} is unbound (null remoteNodeId) - refusing",
                    self.getId(), sender.getRemoteNodeAddress());
            return;
        }
        if (voteRequest.getTerm() > term) {
            LOGGER.info("{} Received a vote request from {} for term {} and granted vote as new follower", self.getId(), sender.getRemoteNodeId(), voteRequest.getTerm());
            // Voting advances the term but must NOT roll back the log: the up-to-date rule
            // (Raft §5.4.1) compares the candidate's last entry against our CURRENT log,
            // unmutated. See RaftNodeImpl.convertToFollowerForVote.
            self.convertToFollowerForVote(voteRequest.getTerm(), f -> {
                f.onVoteRequest(sender, voteRequest);
                return null;
            });
            return;
        }

        LOGGER.info("{} Received a vote request from {} for term {} but won't vote as leader of term {}", self.getId(), sender.getRemoteNodeId(), voteRequest.getTerm(), term);
    }

    @Override
    public void onVoteResponse(NodeConnectionOutbound sender, VoteResponse voteResponse) {
        // Stage 6(l) (SNAPSHOTS.md stage 6(l)): unbound sender is malformed by construction
        // (the transport layer throws on the live path); guarding is defense-in-depth for the
        // direct-handler surface. Refuse BEFORE the higher-term branch so the null sender
        // cannot step this leader down via convertToFollower. Identity-family shape: warn,
        // zero state change, no reply.
        if (sender.getRemoteNodeId() == null) {
            LOGGER.warn("{} VoteResponse from {} is unbound (null remoteNodeId) - refusing",
                    self.getId(), sender.getRemoteNodeAddress());
            return;
        }
        if (voteResponse.getTerm() > term) {
            LOGGER.info("{} Received a vote request from {} for term {} will move from term {} as follower", self.getId(), sender.getRemoteNodeId(), voteResponse.getTerm(), term);
            self.convertToFollower(voteResponse.getTerm(), Function.identity());
            return;
        }

        LOGGER.info("{} Received a vote request from {} for term {} but already leader of term {}", self.getId(), sender.getRemoteNodeId(), voteResponse.getTerm(), term);
    }

    @Override
    public void onPreVoteRequest(NodeConnectionOutbound sender, PreVoteRequest preVoteRequest) {
        // A pre-vote request is a hypothetical vote: it must NOT make this leader step
        // down, advance term, or mutate anything. Answer only whether we WOULD grant in a
        // real election for that term: a leader's real vote path grants only on a
        // strictly higher term (same-term requests are refused), plus the up-to-date rule.
        final boolean grant = preVoteRequest.getTerm() > term && isUpToDate(preVoteRequest);
        LOGGER.info("{} Pre-vote request from {} for term {} vs own term {} - grant={}",
                self.getId(), sender.getRemoteNodeId(), preVoteRequest.getTerm(), term, grant);
        sender.sendPreVoteResponse(new PreVoteResponse(preVoteRequest.getTerm(), grant));
    }

    @Override
    public void onPreVoteResponse(NodeConnectionOutbound sender, PreVoteResponse preVoteResponse) {
        // Pre-vote responses are fire-and-forget: per pre-vote semantics they must never
        // advance our term or change our state, even if a higher term is mentioned.
        LOGGER.warn("{} Received pre-vote response from {} for term {} - ignoring (pre-vote responses do not advance term)",
                self.getId(), sender.getRemoteNodeId(), preVoteResponse.getTerm());
    }

    @Override
    public void onAppendEntries(NodeConnectionOutbound sender, AppendEntries appendEntries) {
        // Stage 6(m) (SNAPSHOTS.md stage 6(m)): unbound sender is malformed by construction
        // (the transport layer throws on the live path); guarding is defense-in-depth for the
        // direct-handler surface. Without this, a higher-term append steps a LEADER down to
        // follower with a null leader (the conversion — term advance, rollback, behavior
        // replacement — happens before the re-dispatch reaches the guarded follower handler)
        // and the null-leader follower then appends and acks to the unauthenticated carrier.
        // Refuse before any comparison or conversion. Identity-family shape: warn, zero
        // state change, no reply.
        if (sender.getRemoteNodeId() == null) {
            LOGGER.warn("{} AppendEntries from {} is unbound (null remoteNodeId) - refusing",
                    self.getId(), sender.getRemoteNodeAddress());
            return;
        }
        if (appendEntries.getTerm() > term) {
            LOGGER.info("{} Received append entries from {} for term {} will move from term {} as follower", self.getId(), sender.getRemoteNodeId(), appendEntries.getTerm(), term);
            self.convertToFollowerForNewLeader(sender.getRemoteNodeId(), appendEntries)
                    .onAppendEntries(sender, appendEntries);
            return;
        }

        LOGGER.info("{} Received append entries from {} for term {} but won't succeed as leader of term {}", self.getId(), sender.getRemoteNodeId(), appendEntries.getTerm(), term);
        final TermIndex currentTermIndex = self.logs.getCurrentTermIndex();
        final AcknowledgeEntries response = new AcknowledgeEntries(term, false, new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                currentTermIndex.getTerm(),
                currentTermIndex.getIndex()));

        sender.sendAcknowledgeEntries(response);
    }

    @Override
    public void onAcknowledgeEntries(NodeConnectionOutbound sender, AcknowledgeEntries acknowledgeEntries) {
        if (acknowledgeEntries.getTerm() > term) {
            LOGGER.info("{} Received acknowledge entries from {} for term {} will move from term {} as follower", self.getId(), sender.getRemoteNodeId(), acknowledgeEntries.getTerm(), term);
            self.convertToFollower(acknowledgeEntries.getTerm(), Function.identity());
            return;
        }
        // (6h) Fail-closed structural guard (SNAPSHOTS.md stage 6h): both branches below
        // feed the ack's reported tail straight into new TermIndex(...) (the stage 6(g)
        // root mechanism, this time on the ack path). A null or negative term or index
        // there would NPE/IAE out mid-handler, leaving the follower's ack unacted on and
        // the commit reconciliation never run. A missing field is hostile for the same
        // reason. The reported tail is book-keeping adopted by setTermIndex and (on the
        // success branch) drives updateCommittedIndex, so an ack carrying such a tail is
        // simply not acted on: not adopted, no commit, nothing sent. There is no reply to
        // send on the ack path (the follower has already spoken), so the refusal is a
        // warn + ignore -- the next legitimate ack or heartbeat moves on.
        final com.github.jocull.raftcache.lib.raft.messages.TermIndex ackedTail =
                acknowledgeEntries.getCurrentTermIndex();
        if (ackedTail == null || ackedTail.getTerm() < 0 || ackedTail.getIndex() < 0) {
            LOGGER.warn("{} Received AcknowledgeEntries from {} reporting a negative tail ({} @ term {}) - refusing",
                    self.getId(), sender.getRemoteNodeId(), ackedTail, term);
            return;
        }
        if (!acknowledgeEntries.isSuccess()) {
            LOGGER.warn("{} Received AcknowledgeEntries without success from {}: {}, {} @ term {}", self.getId(), sender.getRemoteNodeId(), acknowledgeEntries.getTerm(), acknowledgeEntries.getCurrentTermIndex(), acknowledgeEntries.getTerm());
            // NO-REWIND (bug #2, 2026-12-09): the tail already stored on this connection was
            // reported by this peer on an EARLIER ack, and a follower's tail never moves
            // backwards while we remain leader of this term (truncation requires a
            // higher-term election, and a higher term in the message steps us down in the
            // first guard above). A refusal reporting a LOWER tail is therefore a stale
            // answer -- out-of-order delivery across a reconnection, or computed before the
            // peer processed newer entries. Adopting it would corrupt this peer's witness
            // position (and pair the corruption with a FRESH liveness stamp below, the worst
            // combination for the commit quorum), so keep the higher tail.
            adoptIfNotLower(sender, acknowledgeEntries.getCurrentTermIndex());
            // The refusal REPORTED this peer's real tail, so its position is no longer
            // unknown: treat the refusal as an acknowledgement of position. Without this,
            // a peer that refuses a position probe (e.g. one already compacted below our
            // start point) would keep lastEntriesAcknowledged at EPOCH, and the probe-first
            // gate would re-probe it every heartbeat forever -- the snapshot branch below
            // in appendEntries, the only catch-up path for a below-start-point follower,
            // would never be reached. The adopted tail plus this flag routes the next pass
            // straight into the laggard gate.
            sender.setLastEntriesAcknowledged(Instant.now());
            return;
        }

        LOGGER.debug("{} received AcknowledgeEntries from {} moving index {} -> {} @ term {}", self.getId(), sender.getRemoteNodeId(), sender.getTermIndex(), acknowledgeEntries.getCurrentTermIndex(), acknowledgeEntries.getTerm());
        // NO-REWIND (bug #2, 2026-12-09): the same stale-answer guard as the refusal branch
        // above -- a success ack reporting a tail lower than the one this peer already
        // reported is out-of-order delivery, not progress; adopt forward-only.
        adoptIfNotLower(sender, acknowledgeEntries.getCurrentTermIndex());

        // VERIFIED MATCH INDEX (endurance-hot WGL, 2026-12-13): a SUCCESS ack is the peer's
        // affirmative ACCEPT of our entries — after acceptance its log at the reported tail
        // matches ours (an exact (term,index) hit re-applies idempotently; a conflicting tail
        // at a higher term forces the §5.3 truncate-then-append), so the peer TRULY holds
        // our entries up to that position. Advance the connection's verified match index to
        // the reported tail — but ONLY if our own log actually contains that exact
        // (term,index): a self-reported position outside our log is the divergent-tail case
        // this fix targets, where the old code's stored-tail adoption counted the peer at a
        // coordinate under a conflicting term and dragged the quorum minimum into a commit
        // the live quorum never held (applied + acked, then lost on failover). The refusal
        // branch above deliberately never reaches here: a refusal is a position REPORT, not
        // an acceptance, so it verifies nothing. The setter is forward-only, so a stale
        // success ack (the NO-REWIND shape above) can only be a no-op.
        final TermIndex verifiedCandidate = new TermIndex(ackedTail.getTerm(), ackedTail.getIndex());
        if (self.logs.containsStartPoint(verifiedCandidate)) {
            sender.setVerifiedMatchIndex(verifiedCandidate);
        }

        updateCommittedIndex();
        sender.setLastEntriesAcknowledged(Instant.now());

        // Are there more entries to send? Go ahead and send them!
        appendEntries(AppendEntriesTrigger.CONTINUATION);
    }

    /**
     * NO-REWIND guard used by both {@link #onAcknowledgeEntries} branches (bug #2,
     * 2026-12-09): adopt the tail reported by the ack on the connection only if it is
     * NOT lower than the one already stored there, comparing on the INDEX axis. While we
     * remain leader of this term, this peer's real tail index is monotonically non-
     * decreasing (truncation requires a higher-term election, and a higher term in the
     * message steps us down in the first guard of the handler), so a lower reported
     * index is a stale answer — out-of-order delivery across a reconnection, or computed
     * before the peer processed newer entries. Adopting it would corrupt the peer's
     * witness position and, paired with the fresh liveness stamp the caller then sets,
     * could drag the commit quorum backwards; keep the stored (higher) tail instead.
     *
     * <p>INDEX-FIRST, deliberately not the term-first {@code compareTo} (endurance-hot
     * WGL, 2026-12-13): a SAME index with a different term is the peer reporting the
     * TRUE term of the entry it holds there — not a rewind. The term-first ordering
     * classified (41 @ I) as "lower" than a stored (42 @ I), so once the stored view's
     * term was poisoned (install-completion reply packed with the follower's election
     * term) EVERY subsequent refusal ack from that peer -- the only message carrying the
     * real pair -- was dropped, and the append-rejection loop was self-perpetuating.
     * While we remain leader, the term of the peer's entry at a given index is constant
     * (changing it requires a higher-term append, which raises the peer's term and steps
     * us down first), so a same-index report always carries the truth.
     */
    private void adoptIfNotLower(NodeConnectionOutbound sender, com.github.jocull.raftcache.lib.raft.messages.TermIndex reported) {
        final TermIndex previous = sender.getTermIndex();
        final TermIndex candidate = new TermIndex(reported.getTerm(), reported.getIndex());
        if (candidate.getIndex() >= previous.getIndex()) {
            sender.setTermIndex(candidate);
            return;
        }
        LOGGER.warn("{} Ack from {} reports a LOWER tail index ({} vs stored {}) - keeping stored (stale/out-of-order)",
                self.getId(), sender.getRemoteNodeId(), candidate, previous);
    }

    /**
     * A laggard's reply to one of our snapshot chunks (SNAPSHOTS.md stage 6a). The
     * reply's {@code offset} is the follower's byte cursor — its next expected byte —
     * and is AUTHORITATIVE: we adopt it verbatim, never advancing past it and never
     * insisting on our own view.
     * <ul>
     *   <li>cursor at or past the end of the pinned capture, or the follower's reported
     *       index already at/past the capture's boundary — the transfer is complete:
     *       adopt the reported tail, drop the transfer state, and resume appends behind
     *       it (Raft §7 post-snapshot recovery, the CONTINUATION path sends any entries
     *       behind the boundary exactly as the ack path does);</li>
     *   <li>cursor below that (including 0 — the follower's "start over from byte 0"
     *       reply) — rewind {@code sentOffset} there; the next laggard pass
     *       retransmits from that byte over the SAME pinned capture.</li>
     * </ul>
     *
     * <p>Loop guard: the "index already at/past boundary" completion test catches the
     * follower that already holds everything we would resend — a lost done-reply over an
     * already-caught-up follower would otherwise be re-sent forever (refused, replied 0,
     * re-sent ...). Completing is correct in that case: its tail is at or past our
     * boundary, which is precisely the post-install state.
     *
     * <p>No transfer state (stale reply after completion, or a legacy
     * two-argument reply from an older build) lands in the completion branch too:
     * its index IS the follower's tail, the very pre-chunking acceptance semantics.
     *
     * <p>Term handling mirrors {@link #onAcknowledgeEntries}: a strictly higher term in
     * the response means we are the laggard, step down. A lower-or-equal term is the
     * normal reply from the follower we are installing.
     */
    @Override
    public void onInstallSnapshotResponse(NodeConnectionOutbound sender, InstallSnapshotResponse installSnapshotResponse) {
        final int rawResponseTerm = installSnapshotResponse.getTerm();
        final long rawResponseIndex = installSnapshotResponse.getIndex();
        // A cursor is a byte offset into the pinned capture -- always >= 0, with 0 the contract
        // value for "start over from byte 0". A misbehaving or buggy peer could send a NEGATIVE
        // one; adopting it verbatim would wedge the transfer (the next pass computes
        // end = min(sentOffset + chunk, length) with a negative start and throws out of
        // Arrays.copyOfRange, and the bad cursor would be re-adopted on every reply). Clamp it
        // to the closest legal cursor: 0 (stage 6d).
        final long rawResponseOffset = installSnapshotResponse.getOffset();
        final long responseOffset;
        if (rawResponseOffset < 0) {
            LOGGER.warn("{} Follower {} reported an illegal negative snapshot cursor {} - a cursor is a byte offset >= 0, so treating it as a restart from byte 0",
                    self.getId(), sender.getRemoteNodeId(), rawResponseOffset);
            responseOffset = 0L;
        } else {
            responseOffset = rawResponseOffset;
        }

        // (6g) The sibling of the clamp above, for the other two axes of the SAME reply: term
        // and index. The completion branch below adopts them verbatim into
        // new TermIndex(responseTerm, responseIndex), and TermIndex's constructor throws IAE
        // for a negative term or index (stage 6d covered only the cursor axis). That IAE
        // would land mid-cleanup -- snapshotsInFlight is already deleted on that branch --
        // leaving the leader half-processed with an undelivered reply. Only a misbehaving
        // peer reports a negative value; clamp each axis to the closest legal one: 0. (A
        // negative term can never exceed ours, so clamping before the step-down check below
        // changes nothing legitimate.)
        final int responseTerm;
        if (rawResponseTerm < 0) {
            LOGGER.warn("{} Follower {} reported an illegal negative snapshot term {} - a term is >= 0, so treating it as start term 0",
                    self.getId(), sender.getRemoteNodeId(), rawResponseTerm);
            responseTerm = 0;
        } else {
            responseTerm = rawResponseTerm;
        }
        final long responseIndex;
        if (rawResponseIndex < 0) {
            LOGGER.warn("{} Follower {} reported an illegal negative snapshot index {} - a log index is >= 0, so treating it as index 0",
                    self.getId(), sender.getRemoteNodeId(), rawResponseIndex);
            responseIndex = 0L;
        } else {
            responseIndex = rawResponseIndex;
        }

        if (responseTerm > term) {
            LOGGER.info("{} Received install-snapshot response from {} for term {} above our term {} - stepping down",
                    self.getId(), sender.getRemoteNodeId(), responseTerm, term);
            self.convertToFollower(responseTerm, Function.identity());
            return;
        }

        final String nodeId = sender.getRemoteNodeId();
        final SnapshotTransfer transfer = snapshotsInFlight.get(nodeId);

        if (transfer == null
                || responseIndex >= transfer.boundaryIndex
                || responseOffset >= transfer.length) {
            // Transfer complete (or a stale/legacy reply with no transfer to track):
            // the follower reports a log tail at or past our capture boundary. Adopt it.
            snapshotsInFlight.remove(nodeId);
            if (transfer != null) {
                transfer.discard();
            }

            final TermIndex previous = sender.getTermIndex();
            // TAIL-TERM GROUND TRUTH (endurance-hot WGL, 2026-12-13): the stored view on
            // this connection drives every prev we send the peer, and OUR log is the only
            // containment source of truth for what term sits at the peer's reported index
            // (Log Matching): a peer holding an entry at that index holds it under the
            // term we carry there -- it accepted it from a leader holding it, or installed
            // a capture of our own state, whose boundary we pinned from this very log.
            // The FOLLOWER's own election term is NOT that term: it can legitimately
            // outrun it (it voted for us while holding lower-term entries), and a reply
            // that packs (election term, tail index) -- the older-build shape -- adopted
            // verbatim stores a poisoned view (42 @ an index whose real term is 41).
            // Every prev built from it fails the peer's acceptance gate, every refusal
            // ack then reports the REAL pair (41 @ index) which the old term-first
            // adoptIfNotLower classified as "lower" and dropped: the self-perpetuating
            // append-rejection loop. So: our log contains the index -> its term wins;
            // our log no longer carries it (compacted past it, or the peer already runs
            // ahead) -> fall back to the reported term, which a correct follower packs
            // as the tail entry's own term anyway.
            //
            // "Contains" means a REAL record: the log is seeded by the EPOCH position
            // marker (term 0, index 0), which termAtIndex(0) answers with -- but the
            // epoch is never content, so it carries no real term to adopt (a tail reply
            // at index 0 is the empty-log state; adopting the epoch's term 0 would poison
            // the view in the same direction as the election term). A record with a real
            // term (>= 1) -- a logged entry or a compact boundary -- IS Log-Matching
            // ground truth and wins.
            final TermIndex ownAtReported = self.logs.termAtIndex(responseIndex);
            final int adoptedTerm;
            if (ownAtReported != null && ownAtReported.getTerm() > 0) {
                adoptedTerm = ownAtReported.getTerm();
                if (adoptedTerm != responseTerm) {
                    LOGGER.warn("{} Follower {} reported install tail ({}, {}) but our log carries term {} at that index - adopting our log's term (the reported term is the follower's election term, not its tail entry's)",
                            self.getId(), nodeId, responseTerm, responseIndex, adoptedTerm);
                }
            } else {
                adoptedTerm = responseTerm;
            }
            sender.setTermIndex(new TermIndex(adoptedTerm, responseIndex));
            // VERIFIED MATCH INDEX (endurance-hot WGL, 2026-12-13): install completion is the
            // peer's ACCEPT of our snapshot state THROUGH the boundary — the furthest position
            // we have verified it holds. Advance the connection's verified match index to the
            // boundary (the setter is forward-only, so a reply whose tail already outruns it
            // keeps the higher verified position). A stale/legacy reply with NO transfer in
            // flight carries no boundary: verify the reported tail against our own log, the
            // same containment rule the ack path uses (the leader contains it iff the peer
            // could have accepted it from a leader holding it).
            if (transfer != null) {
                sender.setVerifiedMatchIndex(new TermIndex(transfer.boundaryTerm, transfer.boundaryIndex));
            } else {
                final TermIndex reportedTail = new TermIndex(responseTerm, responseIndex);
                if (self.logs.containsStartPoint(reportedTail)) {
                    sender.setVerifiedMatchIndex(reportedTail);
                }
            }
            LOGGER.info("{} Follower {} installed to {} (was {}) - resuming appends",
                    self.getId(), nodeId, responseIndex, previous);

            // The install is itself an acknowledgement of everything up to the boundary:
            // recompute the commit point in case the response's index outruns it, and let
            // the CONTINUATION append path deliver any entries that sit behind the boundary
            // (Raft §7 recovery). Marking the ack time clears the shouldSendNextEntries gate
            // so the continuation actually sends on this same tick (the same ordering the
            // AcknowledgeEntries path uses). The catch-up stamp carries over one last time:
            // the peer is now at the boundary and re-entering the 50 ms append cadence, and
            // the stamp bridges any slow first continuation ack.
            updateCommittedIndex();
            final Instant completionNow = Instant.now();
            sender.setLastEntriesAcknowledged(completionNow);
            sender.noteSnapshotInstallActivity(completionNow);
            appendEntries(AppendEntriesTrigger.CONTINUATION);
            return;
        }

        // In-progress: adopt the follower's cursor verbatim (0 = "start over from
        // byte 0"; a value equal to our inFlightEnd = the chunk we sent was accepted,
        // keep the cursor and advance next pass; below/above = rewind/jump there).
        LOGGER.debug("{} Follower {} reported snapshot cursor {} (in-flight end {}) - resuming transfer from byte {}",
                self.getId(), nodeId, responseOffset, transfer.inFlightEnd, responseOffset);
        transfer.sentOffset = responseOffset;
        // A reply re-anchors the cursor: clear the re-send pace so that even a "start over"
        // reply (cursor back to the very chunk we already handed to the wire) retransmits
        // immediately — the pace only throttles re-sends with NO reply since (the SIGSTOP
        // wedge of 2026-12-02), never a re-send the follower explicitly asked for.
        transfer.lastChunkSentAt = null;

        // A reply is proof the follower is live and responsive: open the pacing gate
        // so the next chunk (re)send need not wait out the heartbeat window. It is also
        // the CATCH-UP STAMP (2026-12-17): the peer is actively exchanging install bytes,
        // so the commit-quorum witness gate must not misread its chunk-cadence acks as
        // death in the gap between replies (the two-kill-storm RED: a peer excluded 213 ms
        // after a fresh ack, directly after its install completed).
        final Instant replyNow = Instant.now();
        sender.setLastEntriesAcknowledged(replyNow);
        sender.noteSnapshotInstallActivity(replyNow);
        // Pipeline: send the next chunk now rather than waiting for the next tick.
        appendEntries(AppendEntriesTrigger.CONTINUATION);
    }

    // LEADER-CATCHUP (spec §11.3): the takeover window is still open. Writes are refused
    // retryable — a racing local proposal could land an entry the fetched committed range
    // cannot conflict-replace (the §5.3 ISE shape); reads chain behind the future instead
    // of serving stale.
    private boolean catchUpPending() {
        return !catchUp.isDone();
    }

    // Client B §3.4 (2026-11-25, B2) — cache write verbs over the wire

    /**
     * Client B §3.4 (2026-11-25, B2): the leader's write verbs. The entry rides the SAME
     * commit path an in-JVM facade write takes — {@code self.submit(append, replicate,
     * commit, apply)} — and the reply is sent once THAT future completes, so an OK reply
     * implies majority-commit AND leader-local apply (the read-your-own-write guarantee).
     * A failure in flight — this node stepped down between dispatch and commit, or lost
     * its quorum — yields a retryable NOT_LEADER reply, never a hung or broken client
     * (B §4.2: the client re-discovers and retries on the new leader).
     *
     * <p>The reply carries the request's correlation id only: {@code CacheWriteResponse}
     * has no entry field by contract (the POJOs win over the doc line "return the
     * committed entry" — the ack-after-commit guarantee is the response itself).
     */
    @Override
    public void onCachePut(NodeConnectionOutbound sender, CachePutRequest request) {
        final KeyDataInput payload = request.getPayload();
        if (catchUpPending()) {
            LOGGER.warn("{} CachePut (key={}) arrived before the takeover catch-up settled — replying NOT_LEADER (retryable)",
                    self.getId(), payload.getKey());
            sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
            return;
        }
        LOGGER.debug("{} CachePutRequest from {} (key={}) — submitting to the commit log",
                self.getId(), sender.getRemoteNodeId(), payload.getKey());
        self.submit(payload)
                .whenComplete((ignored, error) -> {
                    if (error != null) {
                        LOGGER.warn("{} CachePut (key={}) did not commit ({}: {}) — replying NOT_LEADER (retryable)",
                                self.getId(), payload.getKey(), error.getClass().getSimpleName(), error.getMessage());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
                    } else {
                        LOGGER.debug("{} CachePut (key={}) committed and applied — replying OK", self.getId(), payload.getKey());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.OK, null));
                    }
                });
    }

    @Override
    public void onCacheDelete(NodeConnectionOutbound sender, CacheDeleteRequest request) {
        final KeyDataDeleteInput payload = request.getPayload();
        if (catchUpPending()) {
            LOGGER.warn("{} CacheDelete (key={}) arrived before the takeover catch-up settled — replying NOT_LEADER (retryable)",
                    self.getId(), payload.getKey());
            sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
            return;
        }
        LOGGER.debug("{} CacheDeleteRequest from {} (key={}) — submitting to the commit log",
                self.getId(), sender.getRemoteNodeId(), payload.getKey());
        self.submit(payload)
                .whenComplete((ignored, error) -> {
                    if (error != null) {
                        LOGGER.warn("{} CacheDelete (key={}) did not commit ({}: {}) — replying NOT_LEADER (retryable)",
                                self.getId(), payload.getKey(), error.getClass().getSimpleName(), error.getMessage());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
                    } else {
                        LOGGER.debug("{} CacheDelete (key={}) committed and applied — replying OK", self.getId(), payload.getKey());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.OK, null));
                    }
                });
    }

    @Override
    public void onCacheExpire(NodeConnectionOutbound sender, CacheExpireRequest request) {
        final KeyDataExpireInput payload = request.getPayload();
        if (catchUpPending()) {
            LOGGER.warn("{} CacheExpire (key={}) arrived before the takeover catch-up settled — replying NOT_LEADER (retryable)",
                    self.getId(), payload.getKey());
            sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
            return;
        }
        LOGGER.debug("{} CacheExpireRequest from {} (key={}) — submitting to the commit log",
                self.getId(), sender.getRemoteNodeId(), payload.getKey());
        self.submit(payload)
                .whenComplete((ignored, error) -> {
                    if (error != null) {
                        LOGGER.warn("{} CacheExpire (key={}) did not commit ({}: {}) — replying NOT_LEADER (retryable)",
                                self.getId(), payload.getKey(), error.getClass().getSimpleName(), error.getMessage());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
                    } else {
                        LOGGER.debug("{} CacheExpire (key={}) committed and applied — replying OK", self.getId(), payload.getKey());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.OK, null));
                    }
                });
    }

    @Override
    public void onCachePersist(NodeConnectionOutbound sender, CachePersistRequest request) {
        final KeyDataPersistInput payload = request.getPayload();
        if (catchUpPending()) {
            LOGGER.warn("{} CachePersist (key={}) arrived before the takeover catch-up settled — replying NOT_LEADER (retryable)",
                    self.getId(), payload.getKey());
            sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
            return;
        }
        LOGGER.debug("{} CachePersistRequest from {} (key={}) — submitting to the commit log",
                self.getId(), sender.getRemoteNodeId(), payload.getKey());
        self.submit(payload)
                .whenComplete((ignored, error) -> {
                    if (error != null) {
                        LOGGER.warn("{} CachePersist (key={}) did not commit ({}: {}) — replying NOT_LEADER (retryable)",
                                self.getId(), payload.getKey(), error.getClass().getSimpleName(), error.getMessage());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
                    } else {
                        LOGGER.debug("{} CachePersist (key={}) committed and applied — replying OK", self.getId(), payload.getKey());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.OK, null));
                    }
                });
    }

    /**
     * READ-INDEX (design/READ-INDEX-SPEC.md §5.1): the quorum-confirmation round — the
     * freshness proof a read needs before the leader serves its local state.
     *
     * <p>The round captures the LEADER'S COMMITTED POSITION at round start ({@code required})
     * and then polls, on the node executor at the heartbeat cadence, until
     * {@link #READ_CONFIRM_TIMEOUT_MS}, for the proof that a MAJORITY of the cluster is
     * live and verified at that position:
     *
     * <pre>
     * 1 (the leader itself — it always holds its own committed log)
     *   + count(c : c is bound, !c.isDead(),
     *             c.getVerifiedMatchIndex() ≥ required,
     *             c.getLastEntriesAcknowledged() > roundStart)
     *   ≥ clusterTopology.getMajorityCount()
     * </pre>
     *
     * <p>The three witness terms reuse the commit path's machinery verbatim (spec §1.5, §5.1):
     * <ul>
     *   <li>{@link NodeConnectionOutbound#getVerifiedMatchIndex()} — the WGL-fix projection:
     *       a position the leader CHECKED against its own log (a success ack whose tail the
     *       leader contains, or a completed snapshot install). A refusal ack stamps liveness
     *       but verifies nothing — correctly excluded here, exactly as the commit path
     *       excludes it. A catch-up peer counts only at its verified position, as in the
     *       commit path: one verified past {@code required} counts, one still at the epoch
     *       does not.</li>
     *   <li>{@link NodeConnectionOutbound#isDead()} — a dead transport's retained position
     *       is unbacked (the bug-#2 premise), excluded unconditionally.</li>
     *   <li>{@code lastEntriesAcknowledged > roundStart} — THE LOAD-BEARING TERM (spec §5.1):
     *       a witness whose last ack PREDATES the round is not proof the cluster is connected
     *       to THIS leader NOW. The §4.1 ghost — a demoted leader whose peers have since
     *       voted for a higher-term leader — has exactly such stale-acked peers (their acks
     *       may even sit inside the 200 ms {@code isCommitWitness} window). A peer that has
     *       since elected a higher-term leader REFUSES this leader's fresh lower-term
     *       append, so it never contributes a post-roundStart ack: the round fails and the
     *       read fails. This is what separates read-index from the rejected lease (spec §4.1)
     *       and is the pin the A1 "ghost discriminator" test drives.</li>
     * </ul>
     *
     * <p>No new frame is sent to elicit the acks: the heartbeat loop (50 ms cadence, the RC2
     * fix keeps it alive even when the replica list empties) already re-probes every live,
     * bound replica and live followers already reply, so the round simply WAITS for the
     * proof the loop is producing (spec §5.1 step 2). If that loop is ever restructured, the
     * round's requirement is "fresh acks keep arriving while the cluster is healthy" — the
     * A1 "confirms on a healthy cluster" pin is the guard (spec §8.2).
     *
     * <p>Safety of the serve (spec §5.1): every counted witness verified-holds every entry
     * at or below {@code required} (accepted them; committed entries are never overwritten),
     * and the confirming set (leader + fresh-acked witnesses) is a majority — any
     * subsequently elected leader's vote quorum intersects it, so the new leader holds every
     * entry ≤ {@code required}. {@code required} was COMMITTED under the same witness gate
     * before the round started, so the value served from the leader's local committed state
     * (which is exactly the committed log state: commit → synchronous apply → client ack,
     * all on this executor) is a value in the true total order — linearizable at the moment
     * of service, not at an earlier log position (the reads-via-Raft pin's ordering residual,
     * spec §5.4, is removed by construction).
     *
     * <p>Failure paths (spec §5.3): deadline without quorum, or a leader step-down
     * ({@link #isTerminated()} mid-round — the close fires before the next poll), complete
     * the future with {@code false}; the handler then replies NOT_LEADER, the exact
     * retryable shape the reads-via-Raft path and the non-leader path already use, so the
     * client's existing rotation is the recovery and a STALE view is never served.
     *
     * <p>Threading: every poll and completion runs on the single node executor
     * ({@link RaftNodeImpl#nodeExecutor}), the same thread that updates the witnesses'
     * stamps in {@link #onAcknowledgeEntries} and the commit path in
     * {@link #updateCommittedIndex()} — the reads below need no synchronization beyond the
     * connection-list monitor, exactly as the commit quorum above.
     *
     * @param roundStart the instant the round began (the freshness lower bound for acks)
     * @return a future that completes {@code true} when a quorum is confirmed, {@code false}
     *         on deadline or step-down — never exceptionally
     */
    CompletableFuture<Boolean> confirmReadQuorum(Instant roundStart) {
        // The bar is captured ONCE at round start (spec §5.1 step 1): the leader's
        // committed position. It is forward-only (a commit point never moves backwards),
        // so witnesses verified past it keep counting for the round's life, and a serve
        // after the bar only ever includes more committed state — each of it already
        // applied + client-acked before the serve (the apply-then-ack order), which is
        // the WGL-legal direction (spec §5.4).
        final TermIndex required = self.logs.getCommittedTermIndex();
        final CompletableFuture<Boolean> result = new CompletableFuture<>();
        pollReadQuorum(roundStart, required, result);
        return result;
    }

    /**
     * One evaluation of the confirmation round; reschedules itself at the heartbeat
     * cadence until it confirms, the deadline lapses, or the leader is gone (spec §5.1).
     * Runs on the node executor; the future completes exactly once (idempotent).
     */
    private void pollReadQuorum(Instant roundStart, TermIndex required, CompletableFuture<Boolean> result) {
        if (result.isDone()) {
            return;
        }
        if (isTerminated()) {
            // A step-down (higher term observed) is a definite failure: this leader's
            // confirmations mean nothing under the new term, and the round's remaining
            // polls would run against a behavior that is being torn down. Fail NOW rather
            // than let the read hang to the deadline (the RaftNodeBehaviorLeaderStepDown
            // pin family: in-flight client work must settle on close).
            LOGGER.debug("{} Read-index confirmation round failed — leader stepped down mid-round", self.getId());
            result.complete(false);
            return;
        }
        final int confirmed = countReadQuorumWitnesses(required, roundStart);
        final int quorum = self.clusterTopology.getMajorityCount();
        if (confirmed >= quorum) {
            LOGGER.debug("{} Read-index confirmation round confirmed: {} witness(es) (leader + {}) at/above {} (roundStart={})",
                    self.getId(), confirmed, confirmed - 1, required, roundStart);
            result.complete(true);
            return;
        }
        final Instant deadline = roundStart.plus(READ_CONFIRM_TIMEOUT_MS, ChronoUnit.MILLIS);
        if (Instant.now().isBefore(deadline)) {
            // Not yet — and the loop is still producing: the heartbeat pass re-probes the
            // replicas on its own 50 ms cadence (spec §5.1 step 2), so wait one heartbeat
            // period and re-evaluate. A healthy follower acks within that window.
            CompletableFuture.runAsync(() -> pollReadQuorum(roundStart, required, result),
                    CompletableFuture.delayedExecutor(heartbeatTimeoutMillis, TimeUnit.MILLISECONDS, this.self.nodeExecutor));
            return;
        }
        LOGGER.warn("{} Read-index confirmation round failed — no quorum ({} witness(es), need {}, bar {}) within {} ms — the read fails, it is not served",
                self.getId(), confirmed, quorum, required, READ_CONFIRM_TIMEOUT_MS);
        result.complete(false);
    }

    /**
     * The round's witness count (spec §5.1 step 3): the leader itself, plus every BOUND,
     * LIVE connection whose VERIFIED position is at or past the round's bar and whose last
     * ack is AFTER the round began. Unbound client links (null id, never ack) are not
     * cluster members and are skipped, exactly as the commit quorum's witness list is
     * scoped (the null-id guard in {@link #updateCommittedIndex}).
     */
    private int countReadQuorumWitnesses(TermIndex required, Instant roundStart) {
        int confirmed = 1; // the leader itself: it always holds its own committed log
        synchronized (self.getActiveConnections()) {
            for (final NodeConnectionOutbound c : self.activeConnections) {
                if (c.getRemoteNodeId() == null) {
                    continue;
                }
                if (c.isDead()) {
                    continue;
                }
                if (c.getVerifiedMatchIndex().compareTo(required) < 0) {
                    continue;
                }
                if (!c.getLastEntriesAcknowledged().isAfter(roundStart)) {
                    continue;
                }
                confirmed++;
            }
        }
        return confirmed;
    }

    /**
     * READ-INDEX (design/READ-INDEX-SPEC.md §5.2/§5.3), the flag-ON branch of
     * {@link #onCacheRead}: run the confirmation round, then serve the key from the
     * leader's LOCAL committed state ({@link RaftNode#cacheReader()}) — no log entry, no
     * apply, no pin, no index consumed (spec §5.6).
     *
     * <p>The serve is a single step on the node executor (the round's future completes on
     * it), serialized against every commit → apply → notify step, so the served map state
     * is a complete committed prefix — and the linearization point is the moment of
     * service (spec §5.4), not an earlier log position.
     *
     * <p>A leader whose {@code cacheReader()} is {@code null} (a test double with no state
     * machine) fails CLOSED with NOT_LEADER — the retryable shape — never "not found":
     * a missing reader must not be answered with a fabricated miss (spec §5.2).
     */
    private void serveReadIndex(String key, NodeConnectionOutbound sender, CacheReadRequest request) {
        final Function<String, Object> reader = self.cacheReader();
        if (reader == null) {
            LOGGER.warn("{} CacheRead (key={}) — read-index enabled but no state-machine view is installed (cacheReader is null) — replying NOT_LEADER (retryable), never a fabricated miss",
                    self.getId(), key);
            sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.NOT_LEADER, false, null, null));
            return;
        }
        LOGGER.debug("{} CacheReadRequest from {} (key={}) — read-index: starting the quorum-confirmation round",
                self.getId(), sender.getRemoteNodeId(), key);
        confirmReadQuorum(Instant.now())
                .whenComplete((confirmed, error) -> {
                    if (!Boolean.TRUE.equals(confirmed)) {
                        // Round failed (no quorum by the deadline, or step-down mid-round):
                        // the retryable NOT_LEADER shape — the client abandons the
                        // leadership claim and rotates, exactly as on the reads-via-Raft
                        // path's failure (spec §5.3). The value is NEVER served.
                        LOGGER.warn("{} CacheRead (key={}) — confirmation round failed — replying NOT_LEADER (retryable)",
                                self.getId(), key);
                        sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.NOT_LEADER, false, null, null));
                        return;
                    }
                    final Object value = reader.apply(key);
                    if (value instanceof KeyDataOutput output) {
                        LOGGER.debug("{} CacheRead (key={}) confirmed (read-index) — serving from local committed state: found",
                                self.getId(), key);
                        sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.OK, true, output, null));
                    } else {
                        LOGGER.debug("{} CacheRead (key={}) confirmed (read-index) — serving from local committed state: not-found",
                                self.getId(), key);
                        sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.OK, false, null, null));
                    }
                });
    }

    /**
     * READS-VIA-RAFT (JEPSEN.md §6, 2026-12-09): the leader's read verb — the SAME commit
     * path as the key verbs, with the READ-ONLY entry as the log payload. The state machine
     * mutates nothing for it (there is nothing to apply — the bridge acknowledges and skips
     * it, advancing {@code lastApplied}); what it consumes is the LOG INDEX, which is the
     * whole point.
     *
     * <p>The {@code submit} future completes only once the entry is committed by a
     * majority AND applied (commit → synchronous apply → client ack, the order the commit
     * path guarantees for every verb). The value is NOT read from the live state machine
     * at that instant — by ack time the bridge has applied the WHOLE committed batch,
     * which includes writes at HIGHER indices than this read (KILL-LEADER-POSTMORTEM-
     * 2026-12-09: sampling the live map there is exactly how a read at index i served a
     * write committed at j &gt; i in the same batch and broke linearizability). Instead
     * the bridge pins the key's value at the instant THIS entry is applied — every
     * lower-index entry already applied, no higher-index one yet — and stashes it on the
     * entry, and the reply serves that captured value. It is exactly the log state at the
     * read's index — a total order every replica shares — so the served value is
     * linearizable by construction.
     *
     * <p>On the minority side of a partition the entry can never reach a majority, so the
     * future fails the request's budget instead — the reply is the retryable NOT_LEADER
     * shape (the client rotates to the next candidate) and a STALE local view is never
     * served: a failed read is the correct outcome there. This closes the stale-read hole
     * of the pre-reads-via-Raft local-serving base handler (JEPSEN.md §6 / the
     * HARDENING-PLAN.md gap-1 exception, which this change supersedes).
     *
     * <p>Default (read-index ON, design/READ-INDEX-SPEC.md A4 closeout): this handler takes
     * the read-index path instead — a fresh quorum-confirmation round, then a serve from the
     * leader's local committed state (see {@link #serveReadIndex}) — and the read entry below
     * is never submitted. The flag OFF (-Dnode.readIndex=false) takes the read-entry path
     * above.
     */
    @Override
    public void onCacheRead(NodeConnectionOutbound sender, CacheReadRequest request) {
        final String key = request.getKey();
        if (catchUpPending()) {
            // The future always settles (the state stage is bounded by the gate peer
            // deadline, the fetch stage by the request timeout — see RaftNodeImpl's
            // CATCHUP_*_STAGE constants), so the read answers within its own window — and
            // only after the caught-up committed state is in place (or the
            // documented-residual proceed).
            LOGGER.debug("{} CacheRead (key={}) arrived before the takeover catch-up settled — chaining behind it",
                    self.getId(), key);
            catchUp.whenComplete((ignored, error) -> onCacheRead(sender, request));
            return;
        }
        if (self.readIndex()) {
            serveReadIndex(key, sender, request);
            return;
        }
        LOGGER.debug("{} CacheReadRequest from {} (key={}) — submitting the read entry to the commit log",
                self.getId(), sender.getRemoteNodeId(), key);
        final KeyDataReadInput read = new KeyDataReadInput(key);
        self.submit(read)
                .whenComplete((ignored, error) -> {
                    if (error != null) {
                        LOGGER.warn("{} CacheRead (key={}) did not commit ({}: {}) — replying NOT_LEADER (retryable)",
                                self.getId(), key, error.getClass().getSimpleName(), error.getMessage());
                        sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.NOT_LEADER, false, null, null));
                    } else {
                        // READ-VALUE-PIN (KILL-LEADER-POSTMORTEM-2026-12-09): serve the
                        // value the bridge pinned at THIS entry's apply position — the
                        // state at the read's log index: every lower-index entry applied,
                        // no higher-index one yet. NOT the live map sampled at ack time:
                        // by then the WHOLE committed batch is applied, so a write at
                        // j > i from the same batch is already in it — serving that is
                        // exactly how the 2026-12-09 kill-leader read leaked a later
                        // write's value into an earlier read.
                        if (!read.hasServedValue()) {
                            // Defensive: a successful completion means committed AND
                            // applied, and the bridge pins every read entry it applies —
                            // reaching here would mean the apply path was bypassed, in
                            // which case no live-map guess is safe to serve. NOT_LEADER
                            // is the retryable shape (the client rotates and retries).
                            LOGGER.warn("{} CacheRead (key={}) committed but no value was pinned at apply — replying NOT_LEADER (retryable)",
                                    self.getId(), key);
                            sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.NOT_LEADER, false, null, null));
                            return;
                        }
                        final KeyDataOutput output = read.getServedValue();
                        if (output != null) {
                            LOGGER.debug("{} CacheRead (key={}) committed and applied — replying found", self.getId(), key);
                            sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.OK, true, output, null));
                        } else {
                            LOGGER.debug("{} CacheRead (key={}) committed and applied — replying not-found", self.getId(), key);
                            sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.OK, false, null, null));
                        }
                    }
                });
    }

    /**
     * TTL/PTTL: the leader answers the remaining TTL computed against its own
     * state machine's clock ({@link RaftNode#cacheTtlReader()}), after the same
     * read-index quorum confirmation a read gets — no log entry, no pin. The
     * reads-via-Raft opt-out ({@code -Dnode.readIndex=false}) has no pinned TTL
     * view, so TTL fails closed with the retryable NOT_LEADER shape there.
     */
    @Override
    public void onCacheTtl(NodeConnectionOutbound sender, CacheTtlRequest request) {
        final String key = request.getKey();
        if (catchUpPending()) {
            LOGGER.debug("{} CacheTtl (key={}) arrived before the takeover catch-up settled — chaining behind it",
                    self.getId(), key);
            catchUp.whenComplete((ignored, error) -> onCacheTtl(sender, request));
            return;
        }
        final Function<String, Long> ttlReader = self.cacheTtlReader();
        if (!self.readIndex() || ttlReader == null) {
            LOGGER.warn("{} CacheTtl (key={}) — no read-index TTL view installed — replying NOT_LEADER (retryable)",
                    self.getId(), key);
            sender.sendCacheTtlResponse(new CacheTtlResponse(request, CacheStatus.NOT_LEADER,
                    CacheTtlResponse.NO_KEY, null));
            return;
        }
        confirmReadQuorum(Instant.now()).whenComplete((confirmed, error) -> {
            if (!Boolean.TRUE.equals(confirmed)) {
                LOGGER.warn("{} CacheTtl (key={}) — confirmation round failed — replying NOT_LEADER (retryable)",
                        self.getId(), key);
                sender.sendCacheTtlResponse(new CacheTtlResponse(request, CacheStatus.NOT_LEADER,
                        CacheTtlResponse.NO_KEY, null));
                return;
            }
            final Long remaining = ttlReader.apply(key);
            if (remaining == null) {
                LOGGER.warn("{} CacheTtl (key={}) — TTL reader returned null — replying NOT_LEADER (retryable)",
                        self.getId(), key);
                sender.sendCacheTtlResponse(new CacheTtlResponse(request, CacheStatus.NOT_LEADER,
                        CacheTtlResponse.NO_KEY, null));
                return;
            }
            sender.sendCacheTtlResponse(new CacheTtlResponse(request, CacheStatus.OK, remaining, null));
        });
    }

    /**
     * KEYS/SCAN: glob-filtered enumeration of the leader's live keys, after the
     * same read-index quorum confirmation a read gets ({@link #cacheKeyScanner()}),
     * no log entry. The reads-via-Raft opt-out has no pinned enumeration view, so
     * these fail closed with the retryable NOT_LEADER shape there, like TTL.
     */
    @Override
    public void onCacheKeys(NodeConnectionOutbound sender, CacheKeysRequest request) {
        serveScan(sender, new com.github.jocull.raftcache.lib.data.KeyScanQuery("0", request.getPattern(),
                Integer.MAX_VALUE), page -> new CacheKeysResponse(request, CacheStatus.OK, page.keys(), null),
                () -> sender.sendCacheKeysResponse(new CacheKeysResponse(request, CacheStatus.NOT_LEADER,
                        List.of(), null)), "CacheKeys (pattern=" + request.getPattern() + ")",
                request.getPattern(), () -> onCacheKeys(sender, request));
    }

    @Override
    public void onCacheScan(NodeConnectionOutbound sender, CacheScanRequest request) {
        serveScan(sender, new com.github.jocull.raftcache.lib.data.KeyScanQuery(request.getCursor(),
                request.getPattern(), request.getCount()),
                page -> new CacheScanResponse(request, CacheStatus.OK, page.nextCursor(), page.keys(), null),
                () -> sender.sendCacheScanResponse(new CacheScanResponse(request, CacheStatus.NOT_LEADER,
                        "0", List.of(), null)), "CacheScan (cursor=" + request.getCursor() + ")",
                request.getPattern(), () -> onCacheScan(sender, request));
    }

    private void serveScan(NodeConnectionOutbound sender,
                           com.github.jocull.raftcache.lib.data.KeyScanQuery query,
                           java.util.function.Function<com.github.jocull.raftcache.lib.data.KeyScanPage, Object> buildOk,
                           Runnable notLeader,
                           String label, String pattern, Runnable redispatch) {
        if (catchUpPending()) {
            LOGGER.debug("{} {} arrived before the takeover catch-up settled — chaining behind it", self.getId(), label);
            catchUp.whenComplete((ignored, error) -> redispatch.run());
            return;
        }
        final Function<com.github.jocull.raftcache.lib.data.KeyScanQuery,
                com.github.jocull.raftcache.lib.data.KeyScanPage> scanner = self.cacheKeyScanner();
        if (!self.readIndex() || scanner == null) {
            LOGGER.warn("{} {} — no read-index scan view installed — replying NOT_LEADER (retryable)", self.getId(), label);
            notLeader.run();
            return;
        }
        confirmReadQuorum(Instant.now()).whenComplete((confirmed, error) -> {
            if (!Boolean.TRUE.equals(confirmed)) {
                LOGGER.warn("{} {} — confirmation round failed — replying NOT_LEADER (retryable)", self.getId(), label);
                notLeader.run();
                return;
            }
            // Enumeration off the node executor (SCAN_EXECUTOR): the quorum is
            // confirmed above, so serving from the local view here is sound — only
            // the O(keyspace) walk and the reply move to the scan pool.
            CompletableFuture.runAsync(() -> {
                final com.github.jocull.raftcache.lib.data.KeyScanPage page;
                try {
                    page = scanner.apply(query);
                } catch (IllegalArgumentException badQuery) {
                    LOGGER.warn("{} {} — bad query (pattern={}): {} — replying NOT_LEADER (retryable)",
                            self.getId(), label, pattern, badQuery.getMessage());
                    notLeader.run();
                    return;
                }
                final Object response = buildOk.apply(page);
                if (response instanceof CacheKeysResponse keysResponse) {
                    sender.sendCacheKeysResponse(keysResponse);
                } else if (response instanceof CacheScanResponse scanResponse) {
                    sender.sendCacheScanResponse(scanResponse);
                }
            }, SCAN_EXECUTOR);
        });
    }

    // FLUSHALL (2026-12-07): the leader's flush verb — the SAME commit path as the key
    // verbs, with the empty marker entry as the log payload (no key, no data).
    @Override
    public void onCacheFlush(NodeConnectionOutbound sender, CacheFlushRequest request) {
        if (catchUpPending()) {
            LOGGER.warn("{} CacheFlush arrived before the takeover catch-up settled — replying NOT_LEADER (retryable)",
                    self.getId());
            sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
            return;
        }
        LOGGER.debug("{} CacheFlushRequest from {} — submitting the flush entry to the commit log",
                self.getId(), sender.getRemoteNodeId());
        self.submit(new KeyDataFlushInput())
                .whenComplete((ignored, error) -> {
                    if (error != null) {
                        LOGGER.warn("{} CacheFlush did not commit ({}: {}) — replying NOT_LEADER (retryable)",
                                self.getId(), error.getClass().getSimpleName(), error.getMessage());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, null));
                    } else {
                        LOGGER.debug("{} CacheFlush committed and applied — replying OK", self.getId());
                        sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.OK, null));
                    }
                });
    }
}
