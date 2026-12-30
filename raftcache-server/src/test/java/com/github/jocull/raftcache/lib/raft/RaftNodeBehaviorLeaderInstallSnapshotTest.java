package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.data.DataVersion;
import com.github.jocull.raftcache.lib.data.Snapshot;
import com.github.jocull.raftcache.lib.raft.messages.AcknowledgeEntries;
import com.github.jocull.raftcache.lib.raft.messages.AnnounceClusterTopology;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.CacheDeleteRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheExpireRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheFlushRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheWriteResponse;
import com.github.jocull.raftcache.lib.raft.messages.Introduction;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchRequest;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchResponse;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteResponse;
import com.github.jocull.raftcache.lib.raft.messages.FailoverRequest;
import com.github.jocull.raftcache.lib.raft.messages.FailoverResponse;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshot;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshotResponse;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.VoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.VoteResponse;
import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.NotSerializableException;
import java.io.ObjectOutputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Stage 5 (SNAPSHOTS.md): the LEADER side of the snapshot protocol, driven deterministically
 * in-process the way {@link RaftNodeBehaviorPreVoteTest} drives its behaviors — a real node is
 * built, its log seeded past the laggard threshold, and the leader's send/receive paths are
 * invoked directly with {@link RecordingConnection} stubs standing in for the peers. No network,
 * no waiting on the node executor: every assertion observes a synchronous, event-bus-mediated
 * mutation. The 50 ms heartbeat timer the send path schedules is cancelled by closing the
 * behavior at the end of each test, so it can never add a send after the assertions.
 *
 * <ul>
 *   <li><b>Probe first</b> — a never-acknowledged follower's position is unknown; the first
 *       send is an empty-entry position probe, and its reply (accept or refusal) is adopted
 *       as the true tail before any append or snapshot is decided.</li>
 *   <li><b>Laggard switch</b> — a follower {@code SNAPSHOT_TRIGGER_ENTRIES} or more behind the
 *       committed point gets an {@link InstallSnapshot} instead of appends, exactly once, with
 *       the CAPTURE'S OWN coordinates as its boundary (BUG-3, 2026-12-14: pinning the
 *       boundary to the committed point advertised entries the payload never contained,
 *       which the follower then compacted away permanently).</li>
 *   <li><b>Back-compat</b> — a cluster with no snapshot supplier (plain raft, no state machine)
 *       keeps sending appends forever, and a supplier that refuses to capture (null payload)
 *       or offers a payload without capture coordinates
 *       ({@link CoordinatedSnapshot}) falls back to the slow replay path rather than
 *       stalling the follower.</li>
 *   <li><b>Compaction</b> — when every live follower is at the committed point, the log compacts
 *       to the captured snapshot (start point moves, payload recorded); while any follower lags,
 *       it must NOT (S1: the start point never outruns a live follower).</li>
 *   <li><b>Recovery</b> — the install-snapshot response is adopted as the follower's new start
 *       point and appending resumes behind it with no re-sends; a strictly higher term in the
 *       response steps the leader down (Raft term monotonicity).</li>
 * </ul>
 */
class RaftNodeBehaviorLeaderInstallSnapshotTest {
    // The node's entries and its leadership both sit at term 1 (PreVoteTest's
    // leader-of-term-1 setup). The log runs to LAST_INDEX (= the trigger + 1), so the laggard
    // at index 1 sits exactly AT the branch-(b) threshold. The boundary math is pinned to the
    // constant, so raising the constant moves the whole suite with it.
    private static final int TERM = 1;
    private static final long LAST_INDEX = RaftNodeBehaviorLeader.SNAPSHOT_TRIGGER_ENTRIES + 1;
    private static final long LAGGARD_INDEX = 1L;

    /**
     * The "already acknowledged once" pacing stamp the stubs default to. In production a
     * freshly bound connection starts at {@code Instant.EPOCH} — exactly the never-acked
     * state the probe-first gate exists to catch — but these tests model established,
     * post-handshake followers, so their default sits just past epoch and the gate stays
     * out of their way. The probe-first tests below seed {@code Instant.EPOCH} explicitly
     * where the gate itself is the subject.
     */
    private static final Instant ACKED_ONCE = Instant.EPOCH.plusMillis(1);

    // RC8: production compacts once COMPACTION_TRIGGER_ENTRIES (default 512) newly-committed
    // entries accumulate behind the start point; this class pins the pre-RC8 behavior (compact
    // the moment the commit point passes the start point, with a 6-entry log), so restore the
    // trigger to 1 for every test and put the production value back afterwards. Threshold 1
    // ("committed - start >= 1") is exactly the old strict "committed > start" gate.
    private int savedCompactionTriggerEntries;

    @BeforeEach
    void shrinkCompactionTriggerToPreRc8() {
        savedCompactionTriggerEntries = RaftNodeBehaviorLeader.COMPACTION_TRIGGER_ENTRIES;
        RaftNodeBehaviorLeader.COMPACTION_TRIGGER_ENTRIES = 1;
    }

    @AfterEach
    void restoreCompactionTrigger() {
        RaftNodeBehaviorLeader.COMPACTION_TRIGGER_ENTRIES = savedCompactionTriggerEntries;
    }

    /** Convenience for the messages-package TermIndex (clashes with the package-level one). */
    private static com.github.jocull.raftcache.lib.raft.messages.TermIndex ti(int term, long index) {
        return new com.github.jocull.raftcache.lib.raft.messages.TermIndex(term, index);
    }

    private static NodeStates stateOf(RaftNodeImpl node) {
        return ((RaftNodeBehavior) node.currentReceiver()).state;
    }

    private static int termOf(RaftNodeImpl node) {
        return ((RaftNodeBehavior) node.currentReceiver()).term;
    }

    /**
     * The exact serialization the leader performs on its laggard pass (JDK
     * {@code ObjectOutputStream} over the supplier payload): tests compare the wire
     * chunk against this byte stream so they pin the "one serialization, many chunks"
     * property (SNAPSHOTS.md stage 6a) without depending on object identity.
     */
    private static byte[] chunk(Object payload) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (final ObjectOutputStream oos = new ObjectOutputStream(out)) {
            oos.writeObject(payload);
        } catch (IOException e) {
            throw new IllegalStateException("failed to serialize test payload", e);
        }
        return out.toByteArray();
    }

    /**
     * A deterministic LEADER of {@link #TERM}: its log already holds entries
     * {@code 1..LAST_INDEX} (so it is past the laggard threshold), it registers two peers so
     * the majority is 2 and it never self-elects, and it is stepped straight to leader. At
     * conversion time it holds no connections yet, so nothing is committed and no heartbeat
     * timer is running — every effect observed below is driven explicitly by the test.
     */
    private static RaftNodeImpl newLeader(RaftManager raftManager) {
        final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
        for (long i = 1; i <= LAST_INDEX; i++) {
            node.logs.appendLog(TERM, "entry-" + i);
        }
        node.clusterTopology.register(new NodeIdentifier("peerA", new NodeAddress("peerA-addr")));
        node.clusterTopology.register(new NodeIdentifier("peerB", new NodeAddress("peerB-addr")));
        node.start().join();
        node.convertToCandidate(TERM);
        final RaftNodeBehaviorLeader leader = node.convertToLeader();
        assertEquals(NodeStates.LEADER, leader.state);
        assertEquals(TERM, leader.term);
        assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(), "nothing should be committed before the test drives an ack");
        return node;
    }

    /**
     * A LEADER of term 2 whose log still holds term-1 entries (indexes 1..LAST_INDEX): it
     * was a follower of a term-1 leader, then got elected at term 2. This is the exact
     * shape of the endurance-hot WGL leader (term 42, entries at term 41): the leader's
     * election term legitimately OUTRUNS the term of the entries it already replicated.
     * That is why a follower's install-COMPLETION reply that packs its OWN election term
     * with the new tail index is a poison -- once the leader adopts the pair verbatim it
     * stores (electionTerm @ tailIndex) where the entry really carries a lower term, and
     * every prev built from it is refused by the very follower it describes.
     */
    private static RaftNodeImpl newTerm2Leader(RaftManager raftManager) {
        final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
        for (long i = 1; i <= LAST_INDEX; i++) {
            node.logs.appendLog(TERM, "entry-" + i); // written under the previous (term-1) leader
        }
        node.clusterTopology.register(new NodeIdentifier("peerA", new NodeAddress("peerA-addr")));
        node.clusterTopology.register(new NodeIdentifier("peerB", new NodeAddress("peerB-addr")));
        node.start().join();
        node.convertToCandidate(2); // elected at term 2; the log keeps its term-1 entries
        final RaftNodeBehaviorLeader leader = node.convertToLeader();
        assertEquals(NodeStates.LEADER, leader.state);
        assertEquals(2, leader.term);
        assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(), "nothing committed before the test drives a reply");
        return node;
    }

    private static void closeCurrent(RaftNodeImpl node) {
        // Cancel whatever the current behavior has scheduled (the leader's 50 ms heartbeat,
        // a follower's election timer) so it cannot interleave further sends after we assert.
        ((RaftNodeBehavior) node.currentReceiver()).close();
    }

    /**
     * A LEADER of {@link #TERM} with a SMALL six-entry log (1..6): unlike {@link #newLeader},
     * its committed point sits well under the (raised) snapshot trigger, so a follower a
     * handful of entries behind is a "small gap" -- the exact shape the 2026-12-22 livelock
     * snapshot-transferred. Two peers keep the majority at 2 of 3 so nothing self-elects.
     */
    private static RaftNodeImpl smallLeader(RaftManager raftManager) {
        final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
        for (long i = 1; i <= 6; i++) {
            node.logs.appendLog(TERM, "entry-" + i);
        }
        node.clusterTopology.register(new NodeIdentifier("peerA", new NodeAddress("peerA-addr")));
        node.clusterTopology.register(new NodeIdentifier("peerB", new NodeAddress("peerB-addr")));
        node.start().join();
        node.convertToCandidate(TERM);
        final RaftNodeBehaviorLeader leader = node.convertToLeader();
        assertEquals(NodeStates.LEADER, leader.state);
        assertEquals(TERM, leader.term);
        assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(), "nothing committed before the test drives an ack");
        return node;
    }

    // ---- Laggard switch: InstallSnapshot instead of appends ----

    @Test
    void laggard_follower_receivesInstallSnapshot_notAppends() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            // The up-to-date follower's ack is what moves the commit point past the laggard:
            // majority is 2 of {upToDate, laggard, leader}, so committed becomes LAST_INDEX
            // with the laggard at LAGGARD_INDEX -- exactly the stage-5 laggard condition.
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            final InstallSnapshot install = laggard.installSnapshotsSent.get(0);
            assertEquals(TERM, install.getTerm());
            assertEquals("node", install.getLeaderId());
            assertEquals(LAST_INDEX, install.getLastIncludedIndex(), "the boundary must be the committed point we captured");
            assertEquals(TERM, install.getLastIncludedTerm());
            assertEquals(0L, install.getOffset(), "the transfer starts at byte 0");
            assertTrue(install.isDone(), "below the default 64 KiB chunk size, the whole capture fits one chunk");
            assertTrue(install.getPayload() instanceof byte[], "stage 6a: the wire payload is a serializable byte[] chunk, not the capture object");
            assertArrayEquals(chunk(payload), (byte[]) install.getPayload(),
                    "the chunk IS the leader's single pinned serialization of the capture");

            assertEquals(1, laggard.installSnapshotsSent.size(), "one install, not a burst");
            assertTrue(laggard.appendEntriesSent.isEmpty(), "a laggard gets the snapshot, not appends");
            // upToDate is at our tail, so whatever reaches it (the quiet CONTINUATION, or a
            // later background heartbeat tick) must be an EMPTY append -- never entries.
            assertTrue(upToDate.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex(), "the ack must still commit the log");
            assertFalse(node.logs.hasStartPointSnapshot(), "must NOT compact while a follower lags behind the commit point (S1)");

            closeCurrent(node);
        }
    }

    // ---- BUG-3 (2026-12-14): the boundary is the CAPTURE's coordinates, never a guess ----
    //
    // endurance-extreme RED: a WGL violation (read 269 after committed write 613) traced to
    // this exact seam. The leader captured a payload whose state stopped at the capture's
    // own (term, index) but advertised the COMMITTED point as the install boundary. The
    // installing follower saved those wire bytes under the committed boundary and compacted
    // to it, so every entry in (capture, commit] was lost permanently -- the replay guard
    // (index <= lastApplied) blocked its re-apply, and the state machine was missing the
    // writes they carried. The boundary must be the only coordinates for which the payload
    // is a true image of the state machine: the capture's own.

    @Test
    void captureBehindCommit_boundaryIsTheCaptureCoordinates_notTheCommitPoint() {
        // The supplier hands out a STALE capture: a true image of the state machine only
        // through (term 2, index LAST_INDEX - 2) -- the shape of a capture taken before the
        // tail entries were applied (a re-lead with an unapplied tail, a lagging applied
        // position). The leader MUST pin the install boundary to those coordinates, not to
        // the committed point: pre-fix it advertised LAST_INDEX with a payload that never
        // contained the entries (LAST_INDEX - 2, LAST_INDEX], and the installing follower
        // lost them permanently (compact-to-boundary + replay guard).
        final Snapshot staleCapture = new Snapshot(2, LAST_INDEX - 2, Map.of("stale", new DataVersion(Map.of("k", new byte[1]), 3)));
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> staleCapture);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            // upToDate's ack moves the commit to LAST_INDEX -- the OLD code's boundary -- so
            // the laggard condition holds with the maximum possible gap between capture and
            // commit (LAST_INDEX - 2 vs LAST_INDEX).
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex(),
                    "sanity: the commit point the old code advertised as the boundary");

            assertEquals(1, laggard.installSnapshotsSent.size(), "one install, not a burst");
            final InstallSnapshot install = laggard.installSnapshotsSent.get(0);
            assertEquals(LAST_INDEX - 2, install.getLastIncludedIndex(),
                    "the boundary is the CAPTURE's own index -- the payload is a true image only through it; "
                            + "advertising the commit point strands the entries in between (BUG-3)");
            assertEquals(2, install.getLastIncludedTerm(),
                    "the boundary term is the capture's term, not the commit term");
            assertArrayEquals(chunk(staleCapture), (byte[]) install.getPayload(),
                    "the streamed bytes are the stale capture itself");
            assertTrue(laggard.appendEntriesSent.isEmpty(), "a laggard gets the snapshot, not appends");
            closeCurrent(node);
        }
    }

    @Test
    void payloadWithoutCaptureCoordinates_fallsBackToAppends_neverGuessesABoundary() {
        // Sibling of the previous test, aimed at the untyped supplier seam: a payload that
        // IS Serializable but carries no capture coordinates at all (not a
        // CoordinatedSnapshot). The only boundary the leader could advertise for such a
        // payload is a guess -- and a guessed boundary is exactly how entries get stranded
        // (BUG-3). It must fail the way a declined capture does: no install at all, the
        // slow replay path instead, and no lingering transfer state. (A byte[] is the
        // simplest such payload: it serializes cleanly, unlike an anonymous inner class,
        // which drags in its non-serializable outer instance.)
        final Object untypedPayload = new byte[]{1, 2, 3};
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> untypedPayload);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertTrue(laggard.installSnapshotsSent.isEmpty(),
                    "an untyped payload must not start a snapshot transfer: the boundary would be a guess (BUG-3)");
            assertEquals(1, laggard.appendEntriesSent.size(), "the slow replay path must still send");
            final List<AppendEntries.RaftLog> entries = laggard.appendEntriesSent.get(0).getEntries();
            // The gap (512) exceeds one append batch, so this pass carries a full
            // MAX_APPEND_ENTRIES slice from the follower's tail; the rest follows on reply.
            assertEquals(RaftNodeBehaviorLeader.MAX_APPEND_ENTRIES, entries.size(), "one append batch per pass");
            assertEquals(LAGGARD_INDEX + 1, entries.get(0).getTermIndex().getIndex(), "the replay starts where the follower's log ends");
            assertEquals(LAGGARD_INDEX + entries.size(), entries.get(entries.size() - 1).getTermIndex().getIndex(),
                    "the batch is contiguous from the follower's tail");
            closeCurrent(node);
        }
    }

    // ---- Back-compat: no supplier / refusing supplier keeps the plain append path ----

    @Test
    void withoutSnapshotSupplier_plainAppendsAreKept() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            // No snapshot supplier: a plain raft cluster (no state machine) must keep its
            // original behavior -- appends, forever -- even for an arbitrarily far laggard.
            assertEquals(null, node.snapshotSupplier());

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);

            // The laggard gets the missing range in append batches from its tail (the gap,
            // 512, exceeds one batch, so this pass is a full MAX_APPEND_ENTRIES slice).
            assertEquals(1, laggard.appendEntriesSent.size());
            final List<AppendEntries.RaftLog> entries = laggard.appendEntriesSent.get(0).getEntries();
            assertEquals(RaftNodeBehaviorLeader.MAX_APPEND_ENTRIES, entries.size(), "one append batch per pass");
            assertEquals(LAGGARD_INDEX + 1, entries.get(0).getTermIndex().getIndex());
            assertEquals(LAGGARD_INDEX + entries.size(), entries.get(entries.size() - 1).getTermIndex().getIndex());
            assertTrue(laggard.installSnapshotsSent.isEmpty(), "no supplier, no installs");

            // The up-to-date follower still receives the (empty) INITIAL append that declares leadership.
            assertEquals(1, upToDate.appendEntriesSent.size());
            assertTrue(upToDate.appendEntriesSent.get(0).getEntries().isEmpty(), "an up-to-date INITIAL send is a heartbeat");

            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(), "an INITIAL send must not commit anything");
            closeCurrent(node);
        }
    }

    @Test
    void supplierRefusingNullPayload_fallsBackToAppends() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> null); // the state machine refuses to capture

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            // Laggard condition held (committed LAST_INDEX, laggard at LAGGARD_INDEX) but the
            // supplier returned null: instead of stalling, the leader replays the missing range.
            assertTrue(laggard.installSnapshotsSent.isEmpty(), "no install when the supplier refuses");
            assertEquals(1, laggard.appendEntriesSent.size(), "the slow replay path must still send");
            assertEquals(RaftNodeBehaviorLeader.MAX_APPEND_ENTRIES,
                    laggard.appendEntriesSent.get(0).getEntries().size(), "one append batch per pass");

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            assertFalse(node.logs.hasStartPointSnapshot(), "no compaction while a follower lags");
            closeCurrent(node);
        }
    }

    @Test
    void gapJustBelowTrigger_staysOnTheAppendPath() {
        // Branch (b) of the laggard decision needs the FULL gap (committed - followerIndex
        // >= SNAPSHOT_TRIGGER_ENTRIES): one entry short of it, the follower is merely
        // behind, not a laggard -- it gets the slow (but correct) append replay, no install.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> new Snapshot(TERM, LAST_INDEX, Map.of()));

            // Laggard at index 2: once quorum acks the tail, the commit point is LAST_INDEX
            // and the gap is exactly SNAPSHOT_TRIGGER_ENTRIES - 1, one short of the trigger.
            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, 2L));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            assertTrue(laggard.installSnapshotsSent.isEmpty(), "gap < trigger: this follower is behind, not a laggard, so no install");
            assertEquals(1, laggard.appendEntriesSent.size(), "the missing range is still delivered");
            final List<AppendEntries.RaftLog> entries = laggard.appendEntriesSent.get(0).getEntries();
            // The 511-entry gap exceeds one batch, so this pass is a full MAX_APPEND_ENTRIES
            // slice from the follower's tail; the rest follows on reply.
            assertEquals(RaftNodeBehaviorLeader.MAX_APPEND_ENTRIES, entries.size(), "one append batch per pass");
            assertEquals(3L, entries.get(0).getTermIndex().getIndex(), "the replay starts where the follower's log ends");
            assertEquals(2L + entries.size(), entries.get(entries.size() - 1).getTermIndex().getIndex(),
                    "the batch is contiguous from the follower's tail");
            assertFalse(node.logs.hasStartPointSnapshot(), "S1: no compaction while a live follower lags behind the commit point");
            closeCurrent(node);
        }
    }

    @Test
    void smallAppendableGap_isAppended_notSnapshot() {
        // The 2026-12-22 livelock (design/ELECTION-STORM-NONCONVERGENCE): a follower a HANDFUL
        // of entries behind the committed point (here, five -- the old trigger size) was
        // snapshot-transferred: a 10 MB capture, ~154 chunk round-trips, non-converging under
        // ~1 s leadership rotations, which starved the follower and ignited the election storm.
        // The fix raises the branch-(b) threshold to the compaction retention window (512), so
        // a gap this small takes the FAST append path. This is the liveness guarantee: a
        // healthy-but-slightly-behind follower closes its gap in one append, never a storm.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = smallLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> new Snapshot(TERM, 6, Map.of()));

            // The laggard at index 1 of 6: a five-entry gap, entirely appendable (the log
            // still holds entries 2..6). This is the shape the old threshold snapshotted.
            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, 6L));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, 1L));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, 6L)));

            assertEquals(new TermIndex(TERM, 6L), node.logs.getCommittedTermIndex());
            assertTrue(laggard.installSnapshotsSent.isEmpty(),
                    "a small, appendable gap must NOT be snapshot-transferred -- that is the livelock");
            assertEquals(1, laggard.appendEntriesSent.size(), "the gap closes via the fast append path");
            assertEquals(2L, laggard.appendEntriesSent.get(0).getEntries().get(0).getTermIndex().getIndex(),
                    "the append starts where the follower's log ends");
            assertEquals(6L, laggard.appendEntriesSent.get(0).getEntries()
                    .get(laggard.appendEntriesSent.get(0).getEntries().size() - 1).getTermIndex().getIndex(),
                    "the five appendable entries are all delivered");
            closeCurrent(node);
        }
    }

    // ---- Branch (a): a follower BELOW the compacted start point has no append replay ----

    @Test
    void belowStartPoint_gapBelowTrigger_stillReceivesInstallSnapshot() {
        // Branch (a) of the laggard decision (SNAPSHOTS.md stage 6f): a follower strictly BELOW
        // the compacted start point cannot be replayed to -- getLogRange never serves records at
        // or below the seed, and not even the boundary record itself -- so the snapshot is its
        // ONLY catch-up path. The trigger threshold applies only to branch (b): even a gap of
        // SNAPSHOT_TRIGGER_ENTRIES - 1 or less must still get an install, because an append
        // replay here would be a permanent empty stream (a stalled follower).
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);

            // Phase 1: the log compacts to the committed point the ordinary way (all live
            // followers are at it), producing the compacted start point branch (a) needs.
            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection caughtUp = new RecordingConnection("caughtUp", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(caughtUp);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getStartTermIndex(),
                    "sanity: the compacted log is the precondition for branch (a)");

            // Precondition branch (a) relies on: a compacted log literally cannot serve the
            // records a below-boundary follower needs (only its boundary record survives).
            assertEquals(0, node.logs.getLogRange(new TermIndex(TERM, 4L), 200).size(),
                    "an append replay could never reach index 4: no record below the start point survives");

            // Phase 2: a re-appeared (re)joiner sits BELOW the start point at index 4 -- gap
            // 2 < SNAPSHOT_TRIGGER_ENTRIES, so branch (b) does NOT fire; only (a) can install it.
            final RecordingConnection below = new RecordingConnection("below", new TermIndex(TERM, 4L));
            node.activeConnections.add(below);

            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);

            // A racing heartbeat timer tick may re-send the install (the documented retransmit
            // path -- the follower never replied, so the cursor never advanced), so bound the
            // count rather than pin it: at least one install, and the transfer always restarts
            // from byte 0 while the cursor is still 0.
            assertFalse(below.installSnapshotsSent.isEmpty(),
                    "a below-start-point follower gets the snapshot even when its gap is below the trigger threshold");
            final InstallSnapshot install = below.installSnapshotsSent.get(0);
            assertEquals(TERM, install.getTerm());
            assertEquals("node", install.getLeaderId());
            assertEquals(LAST_INDEX, install.getLastIncludedIndex(), "the boundary is the compacted start point");
            assertEquals(TERM, install.getLastIncludedTerm());
            assertEquals(0L, install.getOffset());
            assertTrue(install.isDone(), "the whole capture fits the default chunk size");
            assertArrayEquals(chunk(payload), (byte[]) install.getPayload(), "the chunk is the pinned serialization");
            assertTrue(below.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "nothing is ever appended: a replay cannot bridge a gap with no records left behind the seed");
            assertEquals(new TermIndex(TERM, 4L), below.getTermIndex(),
                    "the send does not move the follower's index -- only its reply does");

            // The other followers sit at our tail: whatever reaches them is only ever an
            // EMPTY append (the quiet CONTINUATION, or a racing heartbeat), never entries.
            assertTrue(upToDate.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");
            assertTrue(caughtUp.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            assertEquals(NodeStates.LEADER, stateOf(node));
            closeCurrent(node);
        }
    }

    @Test
    void atStartPoint_gapBelowTrigger_heartbeats_notInstall() {
        // The "strictly below" edge of branch (a) (SNAPSHOTS.md stage 6f): a follower AT the
        // compacted start point is not below it, so it must NOT be installed from -- it
        // legitimately sits at the boundary and only ever receives heartbeats there (no
        // entries remain behind it to replay, so the append path is equally quiet).
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> new Snapshot(TERM, LAST_INDEX, Map.of()));

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection caughtUp = new RecordingConnection("caughtUp", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(caughtUp);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getStartTermIndex(),
                    "sanity: the compacted log is the precondition for the at-boundary edge");

            // A (re)joiner AT the start point: gap 0, neither branch (a) (not below) nor
            // branch (b) (below threshold) fires.
            final RecordingConnection atBoundary = new RecordingConnection("atBoundary", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(atBoundary);

            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);

            assertTrue(atBoundary.installSnapshotsSent.isEmpty(),
                    "a follower at the start point is not a laggard, so no install");
            // A racing heartbeat timer tick may add another heartbeat, so bound (>= 1, the
            // driven INITIAL pass always lands) and pin what every append may contain: nothing.
            assertTrue(atBoundary.appendEntriesSent.size() >= 1, "the quiet INITIAL heartbeat still reaches it");
            assertTrue(atBoundary.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "nothing remains behind the boundary, so every append is a bare heartbeat");

            assertTrue(upToDate.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");
            assertTrue(caughtUp.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            assertEquals(NodeStates.LEADER, stateOf(node));
            closeCurrent(node);
        }
    }

    // ---- Compaction: only when every live follower is at the committed point ----

    @Test
    void allFollowersAtCommittedPoint_logCompactsToSnapshot() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);

            // Every live follower already holds the committed tail, so S1 imposes no bound.
            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection caughtUp = new RecordingConnection("caughtUp", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(caughtUp);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertTrue(node.logs.hasStartPointSnapshot(), "once quorum is at the commit point, the log compacts");
            assertSame(payload, node.logs.getSnapshotPayload(), "the captured state becomes the portable start point");
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getStartTermIndex());
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCurrentTermIndex(), "a full install keeps the true tail");

            // upToDate and caughtUp are at our tail, so whatever reaches them -- the quiet
            // CONTINUATION, or a background heartbeat tick racing our assertions -- must be an
            // EMPTY append (a heartbeat), never entries. (A strict isEmpty() here is racy: the
            // send path always re-arms the heartbeat timer, and it can tick between the ack
            // and this line; the safety property we actually care about is "no real entries".)
            assertTrue(upToDate.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");
            assertTrue(caughtUp.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");
            assertEquals(NodeStates.LEADER, stateOf(node));
            closeCurrent(node);
        }
    }

    // ---- Recovery: the install response resumes appending behind the boundary ----

    @Test
    void installSnapshotResponse_adoptsTail_andResumesAppends() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            // Phase 1: the commit point moves past the laggard on the other follower's ack,
            // and the laggard receives exactly one install.
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            assertEquals(1, laggard.installSnapshotsSent.size());
            assertEquals(new TermIndex(TERM, LAGGARD_INDEX), laggard.getTermIndex(), "the leader learns the new tail from the response, not the ack");

            // Phase 2: the follower finished installing and reports our boundary as its new tail.
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, LAST_INDEX));

            assertEquals(new TermIndex(TERM, LAST_INDEX), laggard.getTermIndex(), "the response's tail becomes the follower's new start point (Raft §7)");
            assertEquals(1, laggard.installSnapshotsSent.size(), "an accepted response must not re-send the snapshot");
            // Whatever reaches the laggard now (the zero-entry CONTINUATION, or a background
            // heartbeat tick that re-armed and raced our assertions -- the 50 ms timer is
            // rescheduled at the end of every send pass) must be an EMPTY append, never
            // real entries: a strict isEmpty() here is racy for the same reason as the
            // same-named assertion in allFollowersAtCommittedPoint_logCompactsToSnapshot.
            assertTrue(laggard.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "a follower at our tail only ever receives empty heartbeats");
            // upToDate is at our tail: anything that reaches it (the quiet CONTINUATION, or a
            // background heartbeat tick) must be an EMPTY append -- never entries.
            assertTrue(upToDate.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            assertEquals(NodeStates.LEADER, stateOf(node), "our own term in the response keeps us the leader");
            // The response already put the laggard at the committed point (the install IS the
            // acknowledgement of everything up to it), so the compaction gate -- evaluated on
            // every updateCommittedIndex call -- fires here and the log compacts now.
            assertTrue(node.logs.hasStartPointSnapshot(), "every live follower is at the committed point after the install response, so the log compacts");
            assertSame(payload, node.logs.getSnapshotPayload(), "the captured state becomes the portable start point");
            closeCurrent(node);
        }
    }

    // ---- Probe first: a never-acknowledged follower's position is unknown ----

    @Test
    void neverAcknowledgedFollower_receivesProbe_notSnapshot() {
        // Probe-first (the stage-5 baseline failure): a freshly bound or re-dial'd follower has
        // NEVER acknowledged, so our (term, index) view of it is the handshake default (0,0) --
        // a position, not a fact. Without this gate the laggard check below would classify
        // (0,0) as "5+ entries behind committed" and stream a full snapshot at a follower that
        // may in fact be right at the tail. Instead the first send is an empty-entries append
        // (a position probe) whose reply -- accept OR refusal -- is adopted as the true tail.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            // The fresh follower: bound, but at the exact state NodeConnectionOutboundImpl
            // seeds a new connection in -- term-index (0,0), ack stamp at EPOCH.
            final RecordingConnection fresh = new RecordingConnection("fresh");
            fresh.setLastEntriesAcknowledged(Instant.EPOCH);
            node.activeConnections.add(upToDate);
            node.activeConnections.add(fresh);

            // The up-to-date follower's ack commits the log past the fresh follower's unknown
            // position (witnesses upToDate + leader = the 2-of-3 majority), and drives the
            // CONTINUATION pass we are about to inspect.
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex(), "the ack must still commit the log");
            // The distinction the gate exists for: at commit LAST_INDEX the fresh follower's
            // (0,0) is a LAST_INDEX-entry gap -- PAST the laggard threshold. Without the probe gate the
            // snapshot would have flown; with it, the position is still unknown, so NO
            // snapshot may be decided for this connection.
            assertTrue(fresh.installSnapshotsSent.isEmpty(),
                    "a never-acked follower's position is unknown -- the snapshot branch must not decide for it");
            // ... and the CONTINUATION pass probed it instead: an empty-entries append whose
            // prev points at the only position we hold (the connection's own handshake default).
            assertFalse(fresh.appendEntriesSent.isEmpty(), "the first thing a never-acked follower gets is a probe");
            assertTrue(fresh.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "the probe carries no entries -- it asks the follower to report its real tail");
            assertTrue(fresh.appendEntriesSent.stream().allMatch(a ->
                    a.getPreviousLogTermIndex().getTerm() == 0 && a.getPreviousLogTermIndex().getIndex() == 0L),
                    "the probe's prev points at the connection's own term-index, the epoch seed every follower holds");
            // upToDate is at our tail: whatever reached it (the quiet CONTINUATION, or a
            // background heartbeat tick) must be an EMPTY append -- never entries.
            assertTrue(upToDate.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "an up-to-date follower only ever receives empty heartbeats");
            // The probe stamped the SEND time (pacing) but never the ack time: until a reply
            // lands, the gate must stay armed for the next heartbeat.
            assertTrue(fresh.getLastEntriesSent().isAfter(Instant.EPOCH), "the probe counts as a send for pacing");
            assertFalse(fresh.getLastEntriesAcknowledged().isAfter(Instant.EPOCH),
                    "no reply has landed, so the position is still unknown");
            // And no compaction: the fresh follower's (0,0) fails the allMatch gate (S1: the
            // start point never outruns a live follower -- even an unacknowledged one).
            assertFalse(node.logs.hasStartPointSnapshot(), "the start point never outruns a live follower (S1)");
            closeCurrent(node);
        }
    }

    @Test
    void probeReplyAdoptsTail_compactsAndResumesAppendsBehindBoundary() {
        // The accept side of the probe (Raft §7 recovery through the append path): the
        // follower accepts the epoch-seed probe (containsStartPoint holds at the seed),
        // no-ops the zero-entry append, and answers with its REAL tail -- LAST_INDEX - 1,
        // one entry short of ours. That reply commits the log, fires the compaction gate
        // (this is the ONLY live replica, now at the committed point), and the CONTINUATION
        // pass must resume appending the surviving last entry BEHIND the new boundary.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);

            final RecordingConnection fresh = new RecordingConnection("fresh");
            fresh.setLastEntriesAcknowledged(Instant.EPOCH);
            node.activeConnections.add(fresh);

            // Pass 1: the probe.
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            assertEquals(1, fresh.appendEntriesSent.size(), "one probe, not a burst");
            assertTrue(fresh.appendEntriesSent.get(0).getEntries().isEmpty(), "the probe carries no entries");
            assertTrue(fresh.installSnapshotsSent.isEmpty(), "no snapshot while the position is unknown");

            // The follower's reply: success, reporting its true tail at index 5.
            openPacingGate(fresh);
            leader.onAcknowledgeEntries(fresh, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX - 1)));

            assertEquals(new TermIndex(TERM, LAST_INDEX - 1), fresh.getTermIndex(), "the reply's tail is adopted as the follower's position");
            assertEquals(new TermIndex(TERM, LAST_INDEX - 1), node.logs.getCommittedTermIndex(),
                    "adopted tail + our own = the majority; the commit point lands on the reported tail");
            // Compaction fired inside that ack: the only live replica is now at the committed
            // point, past the start point -- so the log trims to (TERM, LAST_INDEX - 1) and
            // the last entry survives behind the boundary.
            assertTrue(node.logs.hasStartPointSnapshot(), "every live replica is at the committed point -- the log compacts");
            assertEquals(new TermIndex(TERM, LAST_INDEX - 1), node.logs.getStartTermIndex());
            assertSame(payload, node.logs.getSnapshotPayload(), "the captured state becomes the portable start point");

            // Pass 2 (the ack's CONTINUATION): the surviving last entry is served BEHIND the
            // boundary -- appends resume, no snapshot (a 1-entry gap is not a laggard).
            assertEquals(2, fresh.appendEntriesSent.size(), "probe, then exactly one resume append");
            final AppendEntries resume = fresh.appendEntriesSent.get(1);
            assertEquals(1, resume.getEntries().size(), "the resume carries the one entry behind the boundary");
            assertEquals(LAST_INDEX, resume.getEntries().get(0).getTermIndex().getIndex(), "it is the last entry, past the compacted boundary");
            assertTrue(fresh.installSnapshotsSent.isEmpty(), "the resume is appends, not a snapshot");
            closeCurrent(node);
        }
    }

    @Test
    void probeRefusal_adoptedTailRoutesNextPassToTheLaggardGate() {
        // The refuse side of the probe: a follower that already compacted below our start
        // point (or otherwise refuses) answers with success=false -- but its reply STILL
        // carries its real tail. The leader must (a) adopt that tail, (b) treat the refusal
        // as a position report so the gate does not re-probe forever, and (c) route the NEXT
        // pass into the snapshot branch -- the only catch-up path for a below-threshold gap.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            // The never-acked follower sits at LAGGARD_INDEX: without the probe gate this gap
            // (LAST_INDEX - 1, at the trigger) would have sent a snapshot on the very first
            // pass -- the probe must fire FIRST, position unknown.
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            laggard.setLastEntriesAcknowledged(Instant.EPOCH);
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            // The CONTINUATION pass probed the never-acked laggard ...
            assertEquals(1, laggard.appendEntriesSent.size(), "the probe is the first thing the laggard gets");
            assertTrue(laggard.appendEntriesSent.get(0).getEntries().isEmpty(), "the probe carries no entries");
            assertTrue(laggard.appendEntriesSent.get(0).getPreviousLogTermIndex().getTerm() == TERM
                    && laggard.appendEntriesSent.get(0).getPreviousLogTermIndex().getIndex() == LAGGARD_INDEX,
                    "the probe's prev points at the connection's own term-index");
            // ... instead of snapshotting it, and nothing compacted (S1: it is still lagging).
            assertTrue(laggard.installSnapshotsSent.isEmpty(),
                    "the position is still unknown -- the snapshot branch must not decide for it");
            assertFalse(node.logs.hasStartPointSnapshot(), "the laggard blocks compaction (S1)");

            // The laggard refuses (its own start point is below our probe's prev) -- but a
            // refusal is a position report: adopt the tail, mark the position known.
            leader.onAcknowledgeEntries(laggard, new AcknowledgeEntries(TERM, false, ti(TERM, LAGGARD_INDEX)));

            assertEquals(new TermIndex(TERM, LAGGARD_INDEX), laggard.getTermIndex(), "the refusal's tail is adopted");
            assertTrue(laggard.getLastEntriesAcknowledged().isAfter(Instant.EPOCH),
                    "the refusal reports a position, so the probe must not be re-sent");
            assertEquals(1, laggard.appendEntriesSent.size(), "a refused ack drives no continuation");
            assertTrue(laggard.installSnapshotsSent.isEmpty());

            // Next send pass: the position is known (1,1) and 5 behind committed 6 -- the
            // laggard gate fires and the snapshot finally goes out, from byte 0.
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);

            assertTrue(laggard.installSnapshotsSent.size() >= 1, "the known below-threshold position routes to the snapshot branch");
            assertEquals(0L, laggard.installSnapshotsSent.get(0).getOffset(), "the transfer starts at byte 0");
            assertEquals(1, laggard.appendEntriesSent.size(), "no second probe: the refusal already reported the position");
            assertTrue(laggard.getLastEntriesAcknowledged().isAfter(Instant.EPOCH), "the position stayed known across the snapshot pass");
            closeCurrent(node);
        }
    }

    // ---- Term monotonicity: a higher term in the response steps the leader down ----

    @Test
    void higherTermSnapshotResponse_stepsDownToFollower() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> new Snapshot(TERM, LAST_INDEX, Map.of()));

            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(laggard);

            // The follower we just installed reports a HIGHER term: a newer leader exists, so
            // we are the laggard now and must step down -- exactly as AcknowledgeEntries does.
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM + 1, LAST_INDEX));

            assertEquals(NodeStates.FOLLOWER, stateOf(node), "a higher term in the response steps us down");
            assertEquals(TERM + 1, termOf(node), "the term advances to the reported one");
            assertEquals(new TermIndex(TERM, LAGGARD_INDEX), laggard.getTermIndex(), "we step down BEFORE adopting the response's tail");
            assertTrue(laggard.installSnapshotsSent.isEmpty());
            closeCurrent(node);
        }
    }

    // ---- Stage 6f: a lower-term reply is the ordinary case -- no step-down, adopt the tail ----

    @Test
    void lowerTermSnapshotResponse_keepsLeadership_adoptsTail() {
        // The other side of the term check (SNAPSHOTS.md stage 6f): the leader steps down only
        // on a STRICTLY higher term (Raft, and the onAcknowledgeEntries parity). A reply that
        // carries a LOWER term -- a buggy or misbehaving peer, or an older build echoing a stale
        // term -- is a normal reply on the index axis: it must not drop our leadership, and it
        // still adopts the reported tail as the follower's new start point.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            // No supplier is registered: the reply takes the "no transfer in flight" branch and
            // the compaction gate stays inert either way -- everything we assert is state, not a send.

            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(laggard);

            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(0, LAST_INDEX));

            assertEquals(NodeStates.LEADER, stateOf(node),
                    "a strictly-lower term must NOT step us down -- only a strictly-higher one does");
            assertEquals(TERM, termOf(node), "our term is untouched by a lower-term reply");
            assertEquals(LAST_INDEX, laggard.getTermIndex().getIndex(),
                    "the reported tail still becomes the follower's new start point -- the index axis is what drives progress");
            assertTrue(laggard.installSnapshotsSent.isEmpty(), "a reply with no transfer in flight must not fabricate a retransmit");
            // A racing heartbeat timer tick may still land, so pin only what every append may
            // contain after the tail is adopted: nothing (a quiet CONTINUATION, or a heartbeat).
            assertTrue(laggard.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "a follower at our tail only ever receives empty heartbeats");
            // VERIFIED MATCH INDEX (endurance-hot WGL, 2026-12-13): the reply's tail (0, LAST_INDEX)
            // sits at the SAME index as our last entry but under a CONFLICTING term -- by the
            // log-matching property that is a DIFFERENT entry, so the peer's report does not
            // verify that it holds OUR entry. The pre-fix code counted this self-reported
            // tail into the commit quorum and committed (1, LAST_INDEX) on its evidence; the verified
            // match index refuses it (containsStartPoint(0, LAST_INDEX) is false), so nothing commits.
            // A correct follower that actually holds our (1, LAST_INDEX) will say so in its next ack,
            // and THAT verifies (fail-closed, never fail-open).
            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                    "a conflicting-term report at our index verifies NOTHING about our entries: no commit");
            closeCurrent(node);
        }
    }

    // ---- Stage 6e: a reply that arrives with no transfer in flight is treated as a completion ----

    @Test
    void aSnapshotResponseBeforeAnyTransfer_isTreatedAsCompletion_andResendsNothing() {
        // Edge of the completion condition (SNAPSHOTS.md 6e): a reply arrives when no transfer
        // is in flight (snapshotsInFlight is empty -- a duplicated, late, or mis-routed reply).
        // The leader must handle it exactly like a completed transfer: adopt the reported tail,
        // attempt no retransmit (there is no pinned capture to re-send), and leave the log alone.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            // No snapshot supplier is registered: even if the commit point lands on a snapshot
            // gate that fires, the log cannot be trimmed either way -- the log is what we assert.

            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(laggard);

            // No ack, no capture: snapshotsInFlight is still empty when the reply arrives. Must
            // not throw out of the handler and must not fabricate a retransmit of a capture
            // that was never made.
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, LAST_INDEX));

            assertEquals(new TermIndex(TERM, LAST_INDEX), laggard.getTermIndex(), "a stale reply still adopts the reported tail");
            assertTrue(laggard.installSnapshotsSent.isEmpty(), "a reply with no transfer in flight must NOT fabricate a retransmit");
            assertTrue(laggard.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "a follower at our tail only ever receives empty heartbeats");
            assertEquals(NodeStates.LEADER, stateOf(node), "a same-term reply keeps us the leader");
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex(),
                    "the install IS the acknowledgement of everything up to the reported tail (Raft \u00a77)");
            assertFalse(node.logs.hasStartPointSnapshot(), "no supplier was registered, so the log is left untouched");
            closeCurrent(node);
        }
    }

    // ---- Chunked transfer (stage 6a): one pinned serialization, byte cursor, idempotent re-sends ----

    @Test
    void chunkedSnapshot_restartsFromByteZero_whenTheFollowerRefuses_thenCompletesOnTheFinalChunk() {
        // The capture's serialized size is unknown in advance (JDK header + map), so split
        // it into two chunks of exactly half a byte: shrink the chunk size to half the
        // serialized length and restore it on exit.
        final Object payload = new Snapshot(TERM, LAST_INDEX,
                Map.of("key1", new DataVersion(Map.of("big", new byte[1536]), 7)));
        final long chunkBytes = halfOfSerialized(payload);
        final long originalChunkBytes = RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES;
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES = chunkBytes;

            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object pinned;
            pinned = payload;
            node.setSnapshotSupplier(() -> pinned);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            // Phase 1: the commit point moves past the laggard and the FIRST chunk is sent
            // (byte 0, done=false because the capture is half a chunk larger than the slice).
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            final byte[] data = chunk(payload);
            final long end1 = chunkBytes;
            assertEquals(1, laggard.installSnapshotsSent.size());
            InstallSnapshot c1 = laggard.installSnapshotsSent.get(0);
            assertEquals(0L, c1.getOffset(), "chunk 1 starts at byte 0");
            assertEquals(LAST_INDEX, c1.getLastIncludedIndex());
            assertFalse(c1.isDone(), "a capture larger than one chunk does not end with chunk 1");
            assertArrayEquals(Arrays.copyOfRange(data, 0, (int) end1), (byte[]) c1.getPayload());

            // Phase 2: the follower REFUSES (reply cursor 0 = "start over"). The leader
            // retransmits chunk 1 from byte 0 on its next pass over the SAME pinned capture
            // (the in-progress reply even pipelines the resend before we drive a pass -- an
            // exact send count is racy, so we assert on the LAST install delivered). The
            // supplier hands back the SAME object every time, so a byte-for-byte match
            // proves the retransmit is the original serialization, not a new capture.
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, LAGGARD_INDEX, 0L));
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            assertTrue(laggard.installSnapshotsSent.size() >= 2, "a 'start over' reply must trigger a retransmit");
            c1 = laggard.installSnapshotsSent.get(laggard.installSnapshotsSent.size() - 1);
            assertEquals(0L, c1.getOffset(), "the retransmit starts at byte 0");
            assertArrayEquals(Arrays.copyOfRange(data, 0, (int) end1), (byte[]) c1.getPayload(),
                    "the retransmitted chunk is the SAME pinned serialization, not a new capture");

            // Phase 3: the follower accepts chunk 1 and reports its cursor (byte end1). Any
            // further send is chunk 2, the LAST one (done=true), resuming at the cursor.
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, LAGGARD_INDEX, end1));
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            final InstallSnapshot c2 = laggard.installSnapshotsSent.get(laggard.installSnapshotsSent.size() - 1);
            assertEquals(end1, c2.getOffset(), "chunk 2 resumes where the follower's cursor left off");
            assertTrue(c2.isDone(), "the final chunk is done");
            assertArrayEquals(Arrays.copyOfRange(data, (int) end1, data.length), (byte[]) c2.getPayload());

            // Phase 4: the done-reply reports our boundary as the follower's new tail: the
            // transfer completes, its tail is adopted, and the FOLLOWING pass is plain
            // heartbeats -- no more installs of a completed capture.
            final int installsAfterCompletion = laggard.installSnapshotsSent.size();
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, LAST_INDEX, (long) data.length));
            assertEquals(new TermIndex(TERM, LAST_INDEX), laggard.getTermIndex(), "the installed tail is adopted");
            assertEquals(NodeStates.LEADER, stateOf(node), "a same-term reply keeps us the leader");
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            assertEquals(installsAfterCompletion, laggard.installSnapshotsSent.size(), "a completed transfer is NOT re-sent");
            assertTrue(laggard.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "post-completion traffic to the laggard is heartbeats only");

            closeCurrent(node);
        } finally {
            RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES = originalChunkBytes;
        }
    }

    @Test
    void anOverLengthCursorReply_completesTheTransfer_soTheLeaderNeverSeeksPastTheCapture() {
        // Edge of the completion condition (SNAPSHOTS.md 6e): the follower reports a cursor
        // PAST the last byte of the pinned capture while its index is still BELOW our boundary,
        // so the OFFSET (not the index) must trigger completion. Misclassified as in-progress,
        // the leader would adopt the out-of-bounds cursor as its resume point and the next pass
        // would throw out of appendEntries (Arrays.copyOfRange with a start past the capture).
        final Object payload = new Snapshot(TERM, LAST_INDEX,
                Map.of("key1", new DataVersion(Map.of("big", new byte[1536]), 7)));
        final long chunkBytes = halfOfSerialized(payload);
        final long originalChunkBytes = RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES;
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES = chunkBytes;

            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> payload);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            // Phase 1: the first half-chunk is in flight (offset 0, not done).
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            final byte[] data = chunk(payload);
            assertEquals(1, laggard.installSnapshotsSent.size());
            assertEquals(0L, laggard.installSnapshotsSent.get(0).getOffset());
            assertFalse(laggard.installSnapshotsSent.get(0).isDone());

            // Phase 2: the reply's cursor runs past the capture's last byte while its index stays
            // below our boundary: it must be treated as COMPLETE -- and must not throw.
            leader.onInstallSnapshotResponse(laggard,
                    new InstallSnapshotResponse(TERM, LAGGARD_INDEX, data.length + 1000L));
            assertEquals(new TermIndex(TERM, LAGGARD_INDEX), laggard.getTermIndex(),
                    "the reported tail is adopted verbatim (the cursor is a hint, the index is what we trust)");
            assertEquals(NodeStates.LEADER, stateOf(node), "a same-term reply keeps us the leader");

            // Phase 3: the transfer is torn down and the laggard is below our tail again, so the
            // next pass is a FRESH install (byte 0, the pinned capture) -- never a "resume" from
            // the out-of-bounds cursor.
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            assertTrue(laggard.installSnapshotsSent.size() >= 2, "a follower below our tail is installed again");
            final InstallSnapshot again = laggard.installSnapshotsSent.get(laggard.installSnapshotsSent.size() - 1);
            assertEquals(0L, again.getOffset(), "the fresh transfer starts at byte 0, not past the capture");
            assertArrayEquals(Arrays.copyOfRange(data, 0, (int) chunkBytes), (byte[]) again.getPayload(),
                    "the fresh transfer re-sends the same pinned capture, not a new one");
            closeCurrent(node);
        } finally {
            RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES = originalChunkBytes;
        }
    }

    private static long halfOfSerialized(Object payload) {
        final long len = chunk(payload).length;
        return Math.max(1L, len / 2);
    }

    /**
     * Clear the pacing gate for one more send pass: the reply stamps the ack time at
     * {@code Instant.now()} (millisecond precision), which may not be strictly AFTER the
     * send stamp, so the gate could still be closed when the test drives the next pass.
     * The ack stamp stays just past epoch — a never-acked connection (ack at EPOCH) would
     * receive the probe-first position probe instead of the send the test is driving.
     */
    private static void openPacingGate(NodeCommunicationState connection) {
        connection.setLastEntriesSent(Instant.EPOCH);
        connection.setLastEntriesAcknowledged(ACKED_ONCE);
    }

    @Test
    void chunkSizeAnExactDivisor_endsOnTheLastByte_doneWithoutAnEmptyTrailer() {
        // Edge of the chunking loop (SNAPSHOTS.md 6a, end = min(sentOffset + chunk, data.length)):
        // when the serialized capture is an EVEN multiple of two, the second chunk lands EXACTLY
        // on the last byte. done must fire on that final chunk — with a FULL payload slice, a
        // naive "while (sentOffset < length)" loop would emit a spurious third, zero-byte chunk.
        final Object payload = new Snapshot(TERM, LAST_INDEX,
                Map.of("key1", new DataVersion(Map.of("big", new byte[256]), 7)));
        final byte[] data = chunk(payload);
        final long chunkBytes = (data.length + 1) / 2; // chunk 1 full-size; chunk 2 reaches the last byte exactly
        final long originalChunkBytes = RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES;
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES = chunkBytes;

            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object pinned = payload;
            node.setSnapshotSupplier(() -> pinned);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            // Chunk 1: a FULL chunkBytes slice starting at byte 0, not done (it does not reach the end).
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            assertEquals(1, laggard.installSnapshotsSent.size(), "one chunk per pass");
            final InstallSnapshot c1 = laggard.installSnapshotsSent.get(0);
            assertEquals(0L, c1.getOffset());
            assertFalse(c1.isDone());
            assertArrayEquals(Arrays.copyOfRange(data, 0, (int) chunkBytes), (byte[]) c1.getPayload());

            // Chunk 2: the reply cursor is chunkBytes, so the next send resumes there and ends
            // EXACTLY on the last byte: done=true on the chunk that carries the trailing slice.
            // (An in-progress reply may pipeline a resend before we drive a pass, so the count
            // is not exact here -- the LAST delivered install carries the properties.)
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, LAGGARD_INDEX, chunkBytes));
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            final InstallSnapshot c2 = laggard.installSnapshotsSent.get(laggard.installSnapshotsSent.size() - 1);
            assertEquals(chunkBytes, c2.getOffset(), "the final chunk resumes at the follower's cursor");
            assertTrue(c2.isDone(), "the chunk that reaches the last byte carries the done flag");
            assertArrayEquals(Arrays.copyOfRange(data, (int) chunkBytes, data.length), (byte[]) c2.getPayload(),
                    "the done chunk is a real slice of the capture, not an empty terminator");

            // No empty trailer: nothing in the transfer so far is zero-byte, and once the
            // done-reply completes the transfer, no further pass may emit another chunk at all.
            assertTrue(laggard.installSnapshotsSent.stream().allMatch(i -> ((byte[]) i.getPayload()).length > 0),
                    "a capture of exactly two chunks carries no zero-byte chunk");
            final int installsBeforeCompletion = laggard.installSnapshotsSent.size();
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, LAST_INDEX, (long) data.length));
            assertEquals(new TermIndex(TERM, LAST_INDEX), laggard.getTermIndex(), "the installed boundary is adopted as the follower's new tail");
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            assertEquals(installsBeforeCompletion, laggard.installSnapshotsSent.size(), "a completed transfer emits NO further chunk, empty or otherwise");
            assertTrue(laggard.appendEntriesSent.stream().allMatch(a -> a.getEntries().isEmpty()),
                    "post-completion traffic to the laggard is heartbeats only");

            closeCurrent(node);
        } finally {
            RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES = originalChunkBytes;
        }
    }

    // ---- SNAPSHOT STORE (stage 6b): compaction persists the wire bytes before the trim ----

    @Test
    void allFollowersAtCommittedPoint_snapshotIsPersistedBeforeCompact() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);
            final InMemorySnapshotStore store = new InMemorySnapshotStore();
            node.setSnapshotStore(store);

            // Same gate-satisfaction as the stage-5 test: quorum acks the tail and every live
            // follower already holds it, so the compaction is triggered.
            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection caughtUp = new RecordingConnection("caughtUp", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(caughtUp);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertTrue(node.logs.hasStartPointSnapshot(), "sanity: the log compacted");
            // THE CORE (stage 6b): the compaction persisted the leader's ONE serialization under the
            // committed boundary, BEFORE trimming the log to it (a failed save would have aborted
            // before the trim, so reaching this point guarantees the bytes are durable).
            final SnapshotStore.Stored stored = store.loadLatest()
                    .orElseThrow(() -> new AssertionError("compaction must persist the snapshot"));
            assertEquals(new TermIndex(TERM, LAST_INDEX), stored.boundary(), "the boundary is the committed point");
            assertArrayEquals(chunk(payload), stored.payload(), "the store holds the leader's one serialization");
            closeCurrent(node);
        }
    }

    @Test
    void compactionWithFailingSnapshotStore_failsClosed_logNotTrimmed_committedStillAdvanced() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> new Snapshot(TERM, LAST_INDEX, Map.of()));
            final SnapshotStore failing = new SnapshotStore() {
                @Override
                public void save(TermIndex boundary, byte[] payload) {
                    throw new IllegalStateException("simulated snapshot-store failure");
                }

                @Override
                public Optional<SnapshotStore.Stored> loadLatest() {
                    return Optional.empty();
                }
            };
            node.setSnapshotStore(failing);

            // Same gate-satisfaction as the stage-6b test: quorum at the committed point,
            // every live follower there, supplier set -- compaction is triggered.
            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection caughtUp = new RecordingConnection("caughtUp", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(caughtUp);

            // THE CORE (6c): the failing save aborts the compaction BEFORE the trim and the
            // error escapes to the caller instead of being swallowed -- the leader fails
            // closed: the commit advanced (happening first) but the log is left fully intact
            // and no snapshot is recorded in it, so the next ack retries the capture.
            assertThrows(IllegalStateException.class,
                    () -> leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX))),
                    "a failed save is a hard error, not a silent skip");

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex(),
                    "the commit advance happens before the compaction gate and is not rolled back");
            assertFalse(node.logs.hasStartPointSnapshot(), "fail-safe: no snapshot is recorded in the log");
            // UN-trimmed: every entry behind the commit point is still addressable. Had the
            // trim run, only the boundary record would remain and this range would be empty.
            assertEquals(LAST_INDEX - LAGGARD_INDEX,
                    node.logs.getLogRange(new TermIndex(TERM, LAGGARD_INDEX), (int) (LAST_INDEX - LAGGARD_INDEX)).size(),
                    "fail-safe: the log was not trimmed while the snapshot save failed");
            closeCurrent(node);
        }
    }

    @Test
    void snapshotSupplierThatThrows_fallsBackToAppends_thePassSurvives_andAHealthySupplierRecovers() {
        // (6d) capture side of the laggard path: snapshotSupplier.get() and the serialization
        // that follows it can THROW (a flaky state machine), not merely return null. This pass
        // iterates every live connection inside one lambda, so an uncaught exception would
        // leave the connections queued AFTER this laggard unserved for this tick, and on
        // reply-driven passes it would escape the message handler. A thrown capture must fail
        // exactly the way a declined one does (the null-payload contract): this follower drops
        // to the appends, the remaining connections are served, no transfer lingers, and the
        // very next pass retries the supplier cleanly.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> {
                throw new IllegalStateException("simulated state-machine capture failure");
            });

            // Order carries the "the pass survives" assertion: needsMore (index LAST_INDEX-1,
            // just below the trigger) sits AFTER the laggard, so an abandoned pass would leave
            // it unserved. On a live pass it receives the appends for the entries past index 5.
            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            final RecordingConnection needsMore = new RecordingConnection("needsMore", new TermIndex(TERM, LAST_INDEX - 1));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);
            node.activeConnections.add(needsMore);

            // THE CORE (6d): a throwing capture degrades to the appends path WITHOUT escaping
            // the ack handler and WITHOUT abandoning the rest of the connection pass.
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            assertEquals(0, laggard.installSnapshotsSent.size(), "a failed capture must not start a snapshot transfer");
            assertTrue(laggard.appendEntriesSent.stream().anyMatch(a -> a.getEntries().size() >= 1),
                    "the failed follower falls back to the slow appends path");
            assertTrue(needsMore.appendEntriesSent.stream().anyMatch(a -> a.getEntries().size() >= 1),
                    "the pass is not abandoned after the failed capture: the next connection still gets served");
            assertEquals(NodeStates.LEADER, stateOf(node), "a failed capture must not disturb leadership");

            // RECOVERY: a healthy supplier turns the very next pass into a clean transfer —
            // nothing lingers from the failed one (the snapshotsInFlight map was never touched).
            final Object payload = new Snapshot(TERM, LAST_INDEX, Map.of());
            node.setSnapshotSupplier(() -> payload);
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            // "AT LEAST ONE", not exactly one: the throw-fallback pass above (:912) ran as a
            // CONTINUATION in which upToDate (nothing left to append) never refreshed its
            // send stamp, so it closed with a ZERO-delay heartbeat scheduled on the node
            // executor. That background pass can lawfully service the laggard in the very
            // same window as this explicit INITIAL pass -- both see the open pacing gate
            // before either closes it, and both create a fresh offset-0 transfer.
            // That overlap is the documented, idempotent InstallSnapshot retransmit
            // (the :206-:213 contract above: a duplicate install is a no-op for the
            // follower, who answers its own term + tail), and the sibling pins in this
            // class tolerate it the same way (>=, never ==). The discriminating facts
            // are the ones below: a fresh offset-0 install at the CAPTURE's boundary
            // (this supplier captures at LAST_INDEX, so here the capture and the commit
            // point coincide), from the healthy supplier -- impossible while a failed
            // transfer lingers.
            assertTrue(laggard.installSnapshotsSent.size() >= 1,
                    "a healthy supplier resumes the snapshot transfer on the next pass");
            assertEquals(0L, laggard.installSnapshotsSent.get(0).getOffset(), "the resumed transfer starts at byte 0");
            assertEquals(LAST_INDEX, laggard.installSnapshotsSent.get(0).getLastIncludedIndex(),
                    "the boundary is the capture's own coordinates (== the commit point, since this capture is at the tail)");
            closeCurrent(node);
        }
    }

    @Test
    void snapshotPayloadThatIsNeitherCoordinatedNorSerializable_fallsBackToAppends_withoutEscaping() {
        // (6d) sibling of the previous test, aimed at the DOUBLE-unsuitable payload: a supplier
        // that hands out a payload that is neither a CoordinatedSnapshot nor Serializable.
        // Pre-BUG-3 this payload exploded inside serializeSnapshotPayload
        // (NotSerializableException); since the fix the leader rejects it at the
        // CoordinatedSnapshot gate BEFORE serialization is even attempted. The observable
        // contract is the same either way, and is what this test pins: the follower falls back
        // to appends, the pass continues, the leader keeps its position, and nothing escapes.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            // Deliberately a bare Object: not Serializable, so the leader's exact JDK
            // serialization of it WOULD fail (sanity-check the precondition the same way the
            // leader serializes -- a raw ObjectOutputStream, since chunk() swallows the exact
            // exception type into an IllegalStateException). The post-fix gate rejects it
            // earlier, on the coordinates check, so the probe documents a second, independent
            // disqualifier of the same payload.
            final Object payload = new Object() {
            };
            assertThrows(NotSerializableException.class, () -> {
                final ByteArrayOutputStream probe = new ByteArrayOutputStream();
                try (final ObjectOutputStream oos = new ObjectOutputStream(probe)) {
                    oos.writeObject(payload);
                    oos.flush();
                }
            }, "a bare Object must fail JDK serialization the way the leader serializes");

            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> payload);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            final RecordingConnection needsMore = new RecordingConnection("needsMore", new TermIndex(TERM, LAST_INDEX - 1));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);
            node.activeConnections.add(needsMore);

            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            assertEquals(0, laggard.installSnapshotsSent.size(),
                    "a payload without capture coordinates must not start a snapshot transfer (its serializability failure is a redundant disqualifier)");
            assertTrue(laggard.appendEntriesSent.stream().anyMatch(a -> a.getEntries().size() >= 1),
                    "the failed follower still falls back to the slow appends path");
            assertTrue(needsMore.appendEntriesSent.stream().anyMatch(a -> a.getEntries().size() >= 1),
                    "the pass is not abandoned after the failed capture");
            assertEquals(NodeStates.LEADER, stateOf(node), "a failed capture must not disturb leadership");
            closeCurrent(node);
        }
    }

    @Test
    void aNegativeCursorReply_isTreatedAsStartOverFromByteZero() {
        // (6d) Edge of the reply handling: the cursor on the wire is contractually a byte
        // offset (0 = "start over"), so a NEGATIVE value can only arrive from a misbehaving
        // peer. Adopting one verbatim would wedge the transfer: the leader stores it as the
        // in-progress sentinel and the next chunking pass throws out of Arrays.copyOfRange
        // (end = min(negative + chunk, length), from > to). The only sane reading of a
        // negative cursor is the closest legal one -- 0, restart from byte 0 of the SAME
        // pinned capture.
        final Object payload = new Snapshot(TERM, LAST_INDEX,
                Map.of("key1", new DataVersion(Map.of("big", new byte[1536]), 7)));
        final long chunkBytes = halfOfSerialized(payload);
        final long originalChunkBytes = RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES;
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES = chunkBytes;
            final byte[] data = chunk(payload);

            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final Object pinned = payload;
            node.setSnapshotSupplier(() -> pinned);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);

            // Chunk 1 is out (byte 0, not done) and the transfer is in progress.
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));
            assertEquals(1, laggard.installSnapshotsSent.size());
            assertEquals(0L, laggard.installSnapshotsSent.get(0).getOffset());
            assertFalse(laggard.installSnapshotsSent.get(0).isDone());

            // THE CORE (6d): an illegal negative cursor reply is treated as "start over from
            // byte 0" -- no exception, and the retransmit picks up again at byte 0 of the same
            // pinned capture (the reply's index is the laggard's unchanged tail, below the
            // boundary, so completion is out of the question).
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, LAGGARD_INDEX, -1L));
            openPacingGate(laggard);
            leader.appendEntries(RaftNodeBehaviorLeader.AppendEntriesTrigger.INITIAL);
            assertTrue(laggard.installSnapshotsSent.size() >= 2, "a start-over reply must trigger a retransmit");
            final InstallSnapshot resend = laggard.installSnapshotsSent.get(laggard.installSnapshotsSent.size() - 1);
            assertEquals(0L, resend.getOffset(), "a negative cursor is clamped to the restart cursor 0");
            assertArrayEquals(Arrays.copyOfRange(data, 0, (int) chunkBytes), (byte[]) resend.getPayload(),
                    "the retransmit is byte 0 of the SAME pinned capture, not a new one");
            assertEquals(NodeStates.LEADER, stateOf(node), "an illegal reply must not disturb leadership");
            closeCurrent(node);
        } finally {
            RaftNodeBehaviorLeader.SNAPSHOT_CHUNK_BYTES = originalChunkBytes;
        }
    }

    @Test
    void aNegativeTermOrIndexInAReply_isClampedToZero_andAdoptedWithoutEscaping() {
        // (6g) Siblings of the negative-CURSOR pin (6d), aimed at the other two axes of the
        // same reply: term and index. The completion branch adopts them verbatim into
        // new TermIndex(responseTerm, responseIndex), whose constructor throws IAE for a
        // negative value -- 6d covered only the cursor axis. That IAE lands after
        // snapshotsInFlight has already been deleted, mid-cleanup: a stale reply from a
        // misbehaving peer could wedge the leader half-processed. A negative value can only
        // arrive that way, so the only sane reading is the closest legal one -- 0 -- clamped,
        // adopted, and resumed exactly like a genuine tail-0 reply.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            // No supplier is registered: the reply takes the "no transfer in flight" (i.e.
            // completion) branch -- the very branch the unguarded TermIndex construction sat
            // in -- and nothing is fabricated to re-send.
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(laggard);
            final TermIndex committedBefore = node.logs.getCommittedTermIndex();

            // The hostile axes, one per reply: first a negative INDEX from a same-term peer ...
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(TERM, -5L, 0));
            assertEquals(new TermIndex(TERM, 0), laggard.getTermIndex(),
                    "a negative index clamps to 0 and is adopted like that tail");
            // ... then a negative TERM in the same reply shape (a negative term still never
            // exceeds ours, so the step-down branch is untouched).
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(-7, 0, 0));
            assertEquals(new TermIndex(0, 0), laggard.getTermIndex(),
                    "a negative term clamps to 0 the same way");

            assertEquals(NodeStates.LEADER, stateOf(node), "hostile replies must not disturb leadership");
            assertEquals(TERM, termOf(node), "a negative term is not a higher one, so step-down never fires");
            // The commit may legitimately ADVANCE to the clamped tail (a snapshot reply is
            // itself the acknowledgement of everything up to it, Raft §7 -- the 6f pin below
            // asserts exactly that). The hostile direction is the one it must never take: back.
            assertTrue(node.logs.getCommittedTermIndex().compareTo(committedBefore) >= 0,
                    "a clamped hostile tail can advance the commit to itself but never move it back");
            assertFalse(node.logs.hasStartPointSnapshot(), "no supplier was registered, so the log is left untouched");
            assertTrue(laggard.installSnapshotsSent.isEmpty(), "a reply with no transfer in flight must not fabricate a retransmit");
            // The clamped tail (0,0) is below every logged entry: the catch-up pass that the
            // handler triggers must deliver REAL entries now -- no IAE out of the handler,
            // no install (there is no capture to serve).
            assertTrue(laggard.appendEntriesSent.stream().anyMatch(a -> !a.getEntries().isEmpty()),
                    "a clamped-to-0 tail resumes the slow appends catch-up path");
            closeCurrent(node);
        }
    }

    @Test
    void compactionWithThrowingSnapshotSupplier_failsClosed_logNotTrimmed_committedStillAdvanced() {
        // (6c-family, supplier half) the compaction gate calls snapshotSupplier.get() directly.
        // A capture that THROWs (as opposed to failing at the store) is pinned to the SAME
        // fail-closed contract as the failing-store case (compactionWithFailingSnapshotStore_...):
        // the error escapes to the caller unswallowed, the commit advance has already happened
        // (it precedes the gate) and is not rolled back, the log is left fully intact with no
        // snapshot recorded, so the next ack retries the capture -- and nothing reached the
        // store, because the failure is upstream of it.
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> {
                throw new IllegalStateException("simulated state-machine capture failure");
            });
            final InMemorySnapshotStore store = new InMemorySnapshotStore();
            node.setSnapshotStore(store);

            // Same gate satisfaction as the stage-6b tests: quorum at the committed point,
            // every live follower there, supplier set -- compaction is triggered.
            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection caughtUp = new RecordingConnection("caughtUp", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(caughtUp);

            assertThrows(IllegalStateException.class,
                    () -> leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX))),
                    "a failed capture is a hard error, not a silent skip");

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex(),
                    "the commit advance happens before the compaction gate and is not rolled back");
            assertFalse(node.logs.hasStartPointSnapshot(), "fail-safe: no snapshot is recorded in the log");
            assertEquals(LAST_INDEX - LAGGARD_INDEX,
                    node.logs.getLogRange(new TermIndex(TERM, LAGGARD_INDEX), (int) (LAST_INDEX - LAGGARD_INDEX)).size(),
                    "fail-safe: the log was not trimmed while the supplier failed");
            assertTrue(store.loadLatest().isEmpty(),
                    "the supplier failed before the store was ever consulted");
            closeCurrent(node);
        }
    }

    // ---- Stage 6h: a hostile acked tail is refused before adoption, commit or send ----

    /**
     * Stage 6h: the leader's ack path is the mirror image of the follower's append path
     * (same 6(h) surface): both of its branches feed the follower's reported tail
     * straight into {@code new TermIndex(...)} -- the rewind on the failure branch
     * ({@code setTermIndex}) and the adoption on the success branch -- whose constructor
     * throws IAE for a negative index (the stage 6(g) root mechanism, this time on the
     * ack path). Without a guard either pin below would IAE out of the handler before
     * anything else could run: no adoption, no commit alignment, no catch-up send, no
     * pacing update -- but the throw itself escapes to the caller, which is the hazard.
     * An ack has no reply to send (the follower already spoke), so the refusal is the
     * sibling of the 6(g) follower-side one in shape, not in wording: a warn and an
     * ignore -- the connection's book-keeping, the log, and the leadership state must be
     * byte-for-byte untouched, and the next legitimate ack or heartbeat moves the
     * replication along. Each pin drives one branch so both constructions are covered.
     */
    @Test
    void negativeAckedTail_successAck_isRefusedBeforeAnyAdoption() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final RecordingConnection follower = new RecordingConnection("follower");

            leader.onAcknowledgeEntries(follower, new AcknowledgeEntries(TERM, true, ti(TERM, -1)));

            assertEquals(new TermIndex(0, 0L), follower.getTermIndex(),
                    "a refused ack must not adopt the follower's reported tail");
            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                    "a refused ack must not run commit alignment");
            assertTrue(follower.appendEntriesSent.isEmpty(),
                    "a refused ack must not trigger the continuation catch-up send");
            assertEquals(ACKED_ONCE, follower.getLastEntriesAcknowledged(),
                    "a refused ack must not touch the pacing stamps (they stay at the stub seed)");
            assertEquals(NodeStates.LEADER, stateOf(node), "refusal is not a step-down");
            closeCurrent(node);
        }
    }

    @Test
    void negativeAckedTail_failureAck_isRefusedBeforeTheRewind() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final RecordingConnection follower = new RecordingConnection("follower");

            leader.onAcknowledgeEntries(follower, new AcknowledgeEntries(TERM, false, ti(TERM, -1)));

            // The failure branch's first mutation is the rewind to the reported tail --
            // the very construction that would IAE without the guard.
            assertEquals(new TermIndex(0, 0L), follower.getTermIndex(),
                    "a refused ack must not rewind the connection to the hostile tail");
            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                    "a refused ack must not move the commit point");
            assertTrue(follower.appendEntriesSent.isEmpty(),
                    "a refused ack must not send anything");
            assertEquals(NodeStates.LEADER, stateOf(node), "refusal is not a step-down");
            closeCurrent(node);
        }
    }

    @Test
    void nullAckedTail_isRefusedWithoutThrowing() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final RecordingConnection follower = new RecordingConnection("follower");

            // A wire field is absent (null): equally hostile -- both branches call the
            // tail's getters, so without the guard this NPEs out of the handler.
            leader.onAcknowledgeEntries(follower, new AcknowledgeEntries(TERM, true, null));

            assertEquals(new TermIndex(0, 0L), follower.getTermIndex(),
                    "a refused ack must not adopt the follower's reported tail");
            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                    "a refused ack must not run commit alignment");
            assertTrue(follower.appendEntriesSent.isEmpty(),
                    "a refused ack must not send anything");
            assertEquals(NodeStates.LEADER, stateOf(node), "refusal is not a step-down");
            closeCurrent(node);
        }
    }

    // ---- LIVENESS WITNESS GATE (bug #2, 2026-12-09): a dead peer's retained tail ----
    // neither completes a commit quorum nor blocks the compaction gate.

    @Test
    void staleWitness_reportingATailPastTheLiveWitness_isExcludedFromCommitQuorum() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

            // The LIVE follower acks index 4 (not the tail); the DEAD peer (killed, EOF'd,
            // or wedged half-open) still sits in the list retaining its last-reported tail
            // 6. Without the gate, {leader@6, dead@6} is a fake quorum and commit advances
            // to 6 -- entries the live quorum never held (leader death then loses them:
            // non-linearizable). With it, commit stops at the live witness's tail.
            final RecordingConnection live = new RecordingConnection("live", new TermIndex(TERM, 4L));
            final NonWitness dead = new NonWitness("dead", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(live);
            node.activeConnections.add(dead);

            leader.onAcknowledgeEntries(live, new AcknowledgeEntries(TERM, true, ti(TERM, 4L)));

            assertEquals(new TermIndex(TERM, 4L), node.logs.getCommittedTermIndex(),
                    "commit stops at the LIVE witness's tail: a dead peer's retained tail must not count toward quorum");
            closeCurrent(node);
        }
    }

    @Test
    void staleLaggard_doesNotBlockCompactionOfTheCaughtUpLog() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> new Snapshot(TERM, LAST_INDEX, Map.of()));

            // One live replica at the tail, one DEAD peer stuck at index 1. Without the
            // gate, the compaction allMatch over replicas includes the dead laggard
            // (1 < 6) and compaction is blocked for the life of the session -- the RC8
            // wedge, a second cause. With it, compaction proceeds; the dead peer, on
            // recovery below the start point, takes the designed InstallSnapshot path.
            final RecordingConnection live = new RecordingConnection("live", new TermIndex(TERM, LAST_INDEX));
            final NonWitness dead = new NonWitness("dead", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(live);
            node.activeConnections.add(dead);

            leader.onAcknowledgeEntries(live, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            assertTrue(node.logs.hasStartPointSnapshot(),
                    "a dead laggard must not block compaction: every LIVE replica is at the commit point");
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getStartTermIndex(),
                    "the log is compacted to the committed boundary");
            closeCurrent(node);
        }
    }

    // ---- CATCH-UP EXEMPTION (two-kill-storm A3 staging, 2026-12-17): the witness gate ----
    // must not misread a catching-up follower's chunk-cadence acks as death. A peer the
    // leader is actively installing a snapshot to is provably alive and completes the
    // commit quorum at its VERIFIED position (capped, never the leader's tail); a WEDGED
    // peer whose install activity went stale is excluded exactly as before (bug #2 intact).

    @Test
    void catchingUpPeer_ackOutsideTheWitnessWindow_completesTheCommitQuorumAtItsVerifiedPosition() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

            // The 12-17 RED shape on 3 nodes (majority 2): a LIVE witness at index 3 and a
            // CATCHING-UP peer whose ack sits outside the 200 ms window at the commit check
            // (the stub's standing isCommitWitness=false) but whose catch-up stamp is fresh
            // — driven by the LEADER's real install path, which verifies the peer at (1,5)
            // and stamps the activity. Without the exemption the quorum is
            // [leader@6, live@3] and commit stops at 3 (the 12-17 stall, 2 of 3 instead of
            // the 2-of-3 the live set genuinely holds); with it, [leader@6, catching@5,
            // live@3] and the quorum minimum is 5. Commit must also NOT reach 6: the peer
            // counts only at the position the leader VERIFIED (1,5) — never the leader's
            // own tail.
            final RecordingConnection live = new RecordingConnection("live", new TermIndex(TERM, 3L));
            final CatchingUp catchingUp = new CatchingUp("catchingUp", new TermIndex(TERM, 5L));
            node.activeConnections.add(live);
            node.activeConnections.add(catchingUp);

            // The install completes: the real leader path verifies (1,5) and stamps the
            // catch-up activity. Its own commit check runs BEFORE the stamp is set (the
            // reply handler's ordering), so the exemption does not kick in yet — and
            // nothing has been committed anyway, since live has not spoken.
            leader.onInstallSnapshotResponse(catchingUp, new InstallSnapshotResponse(TERM, 5L));
            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                    "before the live witness acks, nothing is committed (the reply's own commit check precedes the stamp)");

            // The live witness's ack lands IN THE GAP after the reply — the 12-17 moment
            // (a commit check 213 ms after a fresh ack, while the catching-up peer's ack is
            // outside the window). The gate must count the catching-up peer on its fresh
            // install stamp, not its stale-by-window ack.
            leader.onAcknowledgeEntries(live, new AcknowledgeEntries(TERM, true, ti(TERM, 3L)));

            assertEquals(new TermIndex(TERM, 5L), node.logs.getCommittedTermIndex(),
                    "a catching-up peer completes the quorum at its VERIFIED position: commit is leader(6) + catching(5), not leader(6) + live(3)");
            closeCurrent(node);
        }
    }

    @Test
    void wedgedPeer_staleInstallActivity_isExcludedAgain_evenWithAVerifiedPosition() {
        // The SIGSTOP wedge (2026-12-02) with a verified position: a peer that ONCE caught
        // up (verified at the boundary) then stops replying. The exemption must LAPSE once
        // its activity is outside the catch-up window — counting its retained verified
        // position would commit [leader@6, wedged@5], a quorum the live set never held
        // (leader death then loses the entries: non-linearizable). The window is zeroed
        // (try/finally) so "now" sits past the stamp deterministically — the same
        // precedent as the NOT_LIVE_PERIOD boundary pins in AutoReconnectEvictionTest.
        final Duration savedWindow = NodeConnectionOutboundImpl.CATCH_UP_WINDOW;
        NodeConnectionOutboundImpl.CATCH_UP_WINDOW = Duration.ZERO;
        try {
            try (final PassThruMiddleware middleware = new PassThruMiddleware();
                 final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
                final RaftNodeImpl node = newLeader(raftManager);
                final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

                final RecordingConnection live = new RecordingConnection("live", new TermIndex(TERM, 3L));
                final CatchingUp wedged = new CatchingUp("wedged", new TermIndex(TERM, 5L));
                node.activeConnections.add(live);
                node.activeConnections.add(wedged);

                // The install completed (verified (1,5), activity stamped) — then the peer
                // wedged: with the window zeroed, its activity is already outside it.
                leader.onInstallSnapshotResponse(wedged, new InstallSnapshotResponse(TERM, 5L));
                assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                        "nothing committed before the live witness speaks");

                // The live witness's ack drives the decisive commit check: the wedged peer
                // fails BOTH predicates (witness window AND the lapsed catch-up window) and
                // must be excluded — its verified (1,5) stays out of the quorum.
                leader.onAcknowledgeEntries(live, new AcknowledgeEntries(TERM, true, ti(TERM, 3L)));

                assertEquals(new TermIndex(TERM, 3L), node.logs.getCommittedTermIndex(),
                        "a peer whose install activity went stale is excluded again: its verified position must not complete the quorum (bug #2 intact)");
                closeCurrent(node);
            }
        } finally {
            NodeConnectionOutboundImpl.CATCH_UP_WINDOW = savedWindow;
        }
    }

    // ---- NO-REWIND (bug #2, 2026-12-09): a stale ack reporting a LOWER tail keeps the
    // ---- stored (higher) tail; genuine forward progress is still adopted.

    @Test
    void refusalAck_reportingALowerTail_keepsTheStoredHigherTail() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

            // The peer already reported the tail (6) on an earlier ack; this refusal is a
            // STALE answer (out-of-order delivery, or computed before it processed newer
            // entries) reporting index 1. Adopting it would corrupt the peer's witness
            // position -- and pair that corruption with the FRESH liveness stamp the
            // handler sets, the worst combination for the commit quorum.
            final RecordingConnection follower = new RecordingConnection("follower", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(follower);

            leader.onAcknowledgeEntries(follower, new AcknowledgeEntries(TERM, false, ti(TERM, LAGGARD_INDEX)));

            assertEquals(new TermIndex(TERM, LAST_INDEX), follower.getTermIndex(),
                    "a stale refusal must not rewind the connection to its reported (lower) tail");
            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                    "the refusal branch performs no commit alignment");
            assertTrue(follower.getLastEntriesAcknowledged().isAfter(ACKED_ONCE),
                    "the refusal still reported the peer's real position: the liveness stamp updates (no re-probe loop)");
            closeCurrent(node);
        }
    }

    @Test
    void successAck_reportingALowerTail_keepsTheStoredHigherTailAndCommitsOnIt() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

            // Same stale-answer shape on the SUCCESS branch: a success ack reporting
            // index 1 from a peer that already reported 6. The seed
            // models that earlier ack having VERIFIED the tail (the peer accepted entries up
            // to 6 back then), which is what the commit quorum now counts.
            final RecordingConnection follower = new RecordingConnection("follower", new TermIndex(TERM, LAST_INDEX));
            follower.setVerifiedMatchIndex(new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(follower);

            leader.onAcknowledgeEntries(follower, new AcknowledgeEntries(TERM, true, ti(TERM, LAGGARD_INDEX)));

            assertEquals(new TermIndex(TERM, LAST_INDEX), follower.getTermIndex(),
                    "a stale success ack must not rewind the connection to its reported (lower) tail");
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex(),
                    "commit alignment uses the RETAINED tail (the peer's true position), not the stale report");
            closeCurrent(node);
        }
    }

    @Test
    void successAck_reportingAHigherTail_adoptsTheProgress() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

            // The guard is ONE-directional: genuine forward progress (a higher reported
            // tail) is adopted exactly as before -- only STALE (lower) answers refuse.
            final RecordingConnection follower = new RecordingConnection("follower", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(follower);

            leader.onAcknowledgeEntries(follower, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertEquals(new TermIndex(TERM, LAST_INDEX), follower.getTermIndex(),
                    "genuine forward progress is adopted (the guard only refuses lower tails)");
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex());
            closeCurrent(node);
        }
    }

    // ---- VERIFIED MATCH INDEX (endurance-hot WGL, 2026-12-13) ----------------
    // ---- A success ack reporting a tail under a term CONFLICTING with our entry at that
    // ---- index verifies NOTHING: the witness stays at the epoch until it reports a
    // ---- position our own log actually contains.

    @Test
    void successAck_reportingConflictingTermAtOurIndex_verifiesNothing_commitWaitsForAContainedTail() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

            // The key-6 shape (endurance-hot, 2026-12-13): this follower's entry at index
            // LAST_INDEX sits under an EARLIER term (0) -- the leftover of a superseded
            // leadership -- while OUR entry at that index sits at TERM. By the log-matching
            // property the two entries at the same index are DIFFERENT: the peer's report of
            // (0, LAST_INDEX) says nothing about whether it holds OUR (TERM, LAST_INDEX).
            // The pre-fix code counted the peer's SELF-REPORTED tail into the commit quorum
            // ({leader (TERM, LAST_INDEX), witness (0, LAST_INDEX)} -> quorum minimum at LAST_INDEX -> commit),
            // applied the entry and acked the client; the peer then led after the kill and
            // carried its (0, LAST_INDEX) forward -- the client's write was lost (the WGL on keys
            // 6/11/44). The verified match index is the only quorum input, and this report
            // does not advance it (containsStartPoint(0, LAST_INDEX) is false for our log).
            final RecordingConnection follower = new RecordingConnection("follower");
            node.activeConnections.add(follower);

            leader.onAcknowledgeEntries(follower, new AcknowledgeEntries(TERM, true, ti(0, LAST_INDEX)));

            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                    "a conflicting-term tail at our index verifies nothing about our entries: nothing commits");
            assertEquals(TermIndex.EPOCH, follower.getVerifiedMatchIndex(),
                    "a report our log does not contain must not advance the verified match index");
            assertEquals(new TermIndex(0, LAST_INDEX), follower.getTermIndex(),
                    "the peer's real position is still adopted for replication addressing (only the quorum input is refused)");

            // Fail-closed, never fail-open: once the peer has actually adopted OUR entry at
            // that index (a snapshot install, or an overwrite append of (TERM, LAST_INDEX)
            // truncating its divergent tail) and reports a position OUR LOG CONTAINS, the
            // same witness counts and commit proceeds exactly as before the fix -- the
            // healthy-cluster path is unchanged.
            leader.onAcknowledgeEntries(follower, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertEquals(new TermIndex(TERM, LAST_INDEX), follower.getVerifiedMatchIndex(),
                    "a contained report verifies the peer and advances its match index");
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getCommittedTermIndex(),
                    "with the witness verified at our tail, the quorum commits exactly as before the fix");
            closeCurrent(node);
        }
    }

    // ---- endurance-hot WGL (2026-12-13): the install-response term POISONING, leader side ----
    //
    // The RED shape in miniature (the incident: leader 42 / entry 41 / reply 42). A follower's
    // install-COMPLETION reply, packed with the FOLLOWER's election term and the new tail
    // index, is (2, LAST_INDEX) even though the entry at LAST_INDEX really carries term 1. The pre-fix
    // leader adopted that pair verbatim and stored a poisoned view (2 @ LAST_INDEX); every prev
    // built from it failed the peer's acceptance gate, the peer's refusal ack reported the
    // TRUE pair (1 @ LAST_INDEX), and the old TERM-FIRST adoptIfNotLower classified that true report
    // as "lower" and DROPPED it -- the self-perpetuating append-rejection loop that stalled
    // write-goes-linear + liveness in endurance-hot. The two leader-side fixes, pinned here:
    //   (1) the leader's OWN log is the containment ground truth for the term at a reported
    //       index, so install-completion adoption uses OUR term, never the follower's
    //       election term (and a report our log does not contain verifies nothing);
    //   (2) adoptIfNotLower is INDEX-first, so a same-index report -- even under a lower
    //       term -- is the peer's true pair and is adopted as a correction, not dropped.

    @Test
    void refusalAck_sameIndexLowerTerm_adoptsTheTruePair_asCorrection_notDroppedAsRewind() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newTerm2Leader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

            // The poisoned stored view on this connection: (2, LAST_INDEX) -- the old verbatim
            // adoption of the install reply (election term 2 @ the tail index), while our
            // own log carries term 1 at that index.
            final RecordingConnection peer = new RecordingConnection("peer", new TermIndex(2, LAST_INDEX));
            node.activeConnections.add(peer);

            // The peer's refusal ack: message term 2 (its own, = ours, so no step-down),
            // success=false, and the reported tail is the TRUE pair (1, LAST_INDEX) -- the term
            // our entry at that index really carries. This is the one message carrying the truth.
            leader.onAcknowledgeEntries(peer, new AcknowledgeEntries(2, false, ti(1, LAST_INDEX)));

            assertEquals(new TermIndex(1, LAST_INDEX), peer.getTermIndex(),
                    "a same-index report is the peer's TRUE pair: adopt it as a correction -- the old term-first gate dropped it (the loop)");
            assertEquals(2, termOf(node), "a same-term refusal does not step us down");
            assertEquals(NodeStates.LEADER, stateOf(node));

            // The guard stays one-directional on the INDEX axis: a genuinely lower index is
            // still a stale answer and must not rewind the connection (bug #2 preserved).
            leader.onAcknowledgeEntries(peer, new AcknowledgeEntries(2, false, ti(1, LAGGARD_INDEX)));
            assertEquals(new TermIndex(1, LAST_INDEX), peer.getTermIndex(),
                    "a lower INDEX is still stale: keep the stored (higher) tail");
            closeCurrent(node);
        }
    }

    @Test
    void installCompletionReply_reportedTermOutrunsOwnLogTerm_adoptsOwnLogTerm_notTheFollowerElectionTerm() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newTerm2Leader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            // No supplier, no transfer in flight: the reply takes the "no transfer" completion
            // branch (the legacy/stale-reply path) -- the branch that adopted the pair verbatim.

            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(laggard);

            // The poison reply: term 2 (the follower's election term) paired with the tail index,
            // while the entry at that index really carries term 1. Pre-fix this stored (2, LAST_INDEX).
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(2, LAST_INDEX));

            assertEquals(new TermIndex(TERM, LAST_INDEX), laggard.getTermIndex(),
                    "our log is the containment ground truth: the term it carries at that index (1) wins over the follower's election term (2)");
            assertEquals(NodeStates.LEADER, stateOf(node), "a same-term reply keeps us leader");
            assertEquals(2, termOf(node), "our term is untouched");
            // A (term,index) our log does NOT contain verifies nothing (fail-closed): the
            // (2, 6) the reply claims does not advance the verified match index, so the
            // quorum never commits on it.
            assertEquals(TermIndex.EPOCH, laggard.getVerifiedMatchIndex(),
                    "a (term,index) our log does not contain verifies nothing: the quorum input stays at the epoch");
            assertEquals(0L, node.logs.getCommittedTermIndex().getIndex(),
                    "with no verified witness past the epoch, nothing commits");
            closeCurrent(node);
        }
    }

    @Test
    void installCompletionReply_indexBeyondOwnLog_fallsBackToTheReportedTerm() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newTerm2Leader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            // No supplier, no transfer: the "no transfer" completion branch.

            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(laggard);

            // The peer's tail (2, 7) is BEYOND our log (1..6): our log carries no entry at
            // index 7, so there is no containment ground truth to prefer (the peer already
            // runs ahead, or the log compacted past it). A correct follower packs the tail
            // entry's OWN term, so falling back to the reported term (2) is safe.
            leader.onInstallSnapshotResponse(laggard, new InstallSnapshotResponse(2, LAST_INDEX + 1));

            assertEquals(new TermIndex(2, LAST_INDEX + 1), laggard.getTermIndex(),
                    "own log does not carry the index: fall back to the reported term (a correct follower packs its tail's own term)");
            assertEquals(NodeStates.LEADER, stateOf(node), "a same-term reply keeps us leader");
            assertEquals(2, termOf(node), "our term is untouched");
            closeCurrent(node);
        }
    }

    /**
     * A minimal mutable {@link NodeConnectionOutbound}: the leader's send path mutates its
     * term-index and pacing stamps, so (unlike the read-only pre-vote stubs) the accessors
     * keep real state, defaulting to the fresh-follower values: the epoch term-index and
     * a just-past-epoch ack stamp ({@link #ACKED_ONCE}, NOT epoch) — the stubs model
     * established, post-handshake followers, and a connection still at an epoch ack is the
     * probe-first gate's target state, which the dedicated probe tests seed explicitly.
     * {@link #sendInstallSnapshot} and {@link #sendAppendEntries} are recorded; everything
     * else is inert.
     */
    // NOT final: NonWitness extends it to flip isCommitWitness (witness tests below).
    private static class RecordingConnection implements NodeConnectionOutbound {
        private final String remoteNodeId;
        private final List<AppendEntries> appendEntriesSent = new ArrayList<>();
        private final List<InstallSnapshot> installSnapshotsSent = new ArrayList<>();
        private TermIndex termIndex = new TermIndex(0, 0L);
        // VERIFIED MATCH INDEX: a real forward-only mirror of the production
        // NodeConnectionOutboundImpl book-keeping (the leader's own verification advances it;
        // the commit quorum counts it, not the self-reported termIndex). It deliberately does
        // NOT track the termIndex seed: a constructor-seeded tail is only "verified" when a
        // driven ack (or the test itself, seeding it explicitly as "the peer already reported
        // this tail on a previous ack") says so -- exactly the production fail-closed default.
        private TermIndex verifiedMatchIndex = TermIndex.EPOCH;
        private Instant lastEntriesSent = Instant.EPOCH;
        private Instant lastEntriesAcknowledged = ACKED_ONCE;
        // CATCH-UP STAMP: a real mirror of NodeConnectionOutboundImpl's stamp — the leader's
        // install path (transfer start, in-flight reply, completion) stamps it through the
        // interface, and isCatchingUp checks it against the same CATCH_UP_WINDOW production
        // uses. Starts at the epoch (never catching up) exactly like production.
        private Instant lastSnapshotInstallActivity = Instant.EPOCH;

        RecordingConnection(String remoteNodeId) {
            this.remoteNodeId = remoteNodeId;
        }

        RecordingConnection(String remoteNodeId, TermIndex termIndex) {
            this(remoteNodeId);
            this.termIndex = termIndex;
        }

        // ---- NodeCommunicationState (real, since the leader mutates it) ----

        @Override
        public String getRemoteNodeId() {
            return remoteNodeId;
        }

        @Override
        public void setRemoteNodeId(String remoteNodeId) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public NodeAddress getRemoteNodeAddress() {
            return new NodeAddress("stub-" + remoteNodeId);
        }

        @Override
        public TermIndex getTermIndex() {
            return termIndex;
        }

        @Override
        public void setTermIndex(TermIndex termIndex) {
            this.termIndex = termIndex;
        }

        @Override
        public TermIndex getVerifiedMatchIndex() {
            return verifiedMatchIndex;
        }

        @Override
        public void setVerifiedMatchIndex(TermIndex verifiedMatchIndex) {
            // Forward-only, mirroring NodeConnectionOutboundImpl: the stub models the
            // leader's verified view, and a lower value offered to it is a stale verification,
            // not a fact.
            if (verifiedMatchIndex.compareTo(this.verifiedMatchIndex) >= 0) {
                this.verifiedMatchIndex = verifiedMatchIndex;
            }
        }

        @Override
        public Instant getLastEntriesSent() {
            return lastEntriesSent;
        }

        @Override
        public void setLastEntriesSent(Instant lastEntriesSent) {
            this.lastEntriesSent = lastEntriesSent;
        }

        @Override
        public Instant getLastEntriesAcknowledged() {
            return lastEntriesAcknowledged;
        }

        @Override
        public void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged) {
            this.lastEntriesAcknowledged = lastEntriesAcknowledged;
        }

        @Override
        public void noteSnapshotInstallActivity(Instant now) {
            this.lastSnapshotInstallActivity = now;
        }

        @Override
        public boolean isCatchingUp(Instant now) {
            // Real window check against the production constant (same package): a never-
            // stamped stub (epoch) is never catching up — the fail-closed default.
            return lastSnapshotInstallActivity.plus(NodeConnectionOutboundImpl.CATCH_UP_WINDOW).isAfter(now);
        }

        // ---- NodeCommunicationSender (record the two we are here for) ----

        @Override
        public void sendAppendEntries(AppendEntries appendEntries) {
            appendEntriesSent.add(appendEntries);
        }

        @Override
        public void sendInstallSnapshot(InstallSnapshot installSnapshot) {
            installSnapshotsSent.add(installSnapshot);
        }

        @Override
        public CompletableFuture<StateResponse> sendStateRequest(StateRequest stateRequest) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendStateResponse(StateResponse stateResponse) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendIntroduction(Introduction introduction) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendVoteRequest(VoteRequest voteRequest) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendVoteResponse(VoteResponse voteResponse) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendPreVoteRequest(PreVoteRequest preVoteRequest) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendPreVoteResponse(PreVoteResponse preVoteResponse) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendAcknowledgeEntries(AcknowledgeEntries acknowledgeEntries) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendInstallSnapshotResponse(InstallSnapshotResponse installSnapshotResponse) {
            throw new UnsupportedOperationException("test stub");
        }

        // Client B first cut (B §3.3, 2026-11-25): the cache verb seams are not exercised by these behavior tests.
        @Override
        public CompletableFuture<CacheWriteResponse> sendCachePut(CachePutRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheDelete(CacheDeleteRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheExpire(CacheExpireRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheFlush(CacheFlushRequest request) {
            throw new UnsupportedOperationException("test stub");
        }


        @Override
        public CompletableFuture<CacheReadResponse> sendCacheRead(CacheReadRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendCacheWriteResponse(CacheWriteResponse response) {
        }

        @Override
        public void sendCacheReadResponse(CacheReadResponse response) {
        }

        @Override
        public CompletableFuture<FailoverResponse> sendFailoverRequest(FailoverRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendFailoverResponse(FailoverResponse response) {
        }

        @Override
        public CompletableFuture<LogFetchResponse> sendLogFetchRequest(LogFetchRequest request) {
            throw new UnsupportedOperationException("test stub");
        }

        @Override
        public void sendLogFetchResponse(LogFetchResponse response) {
        }
    }

    // ---- P3: background sealed pairs (SNAPSHOT-CAPTURE-REDESIGN.md) ----

    private static void awaitSealed(BackgroundSnapshotCapture capture, long boundaryIndex) throws Exception {
        final long deadline = System.currentTimeMillis() + 5_000L;
        while (capture.peekLatest().filter(p -> p.boundaryIndex == boundaryIndex).isEmpty()
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(10L);
        }
        assertTrue(capture.peekLatest().filter(p -> p.boundaryIndex == boundaryIndex).isPresent(),
                "no sealed pair at boundary " + boundaryIndex);
    }

    @Test
    void compactionUsesSealedBackgroundPair_withoutSynchronousCapture() throws Exception {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware);
             final BackgroundSnapshotCapture capture = new BackgroundSnapshotCapture(
                     () -> new Snapshot(TERM, LAST_INDEX, Map.of()), Duration.ofMinutes(1))) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final AtomicInteger synchronousCalls = new AtomicInteger();
            node.setSnapshotSupplier(() -> {
                synchronousCalls.incrementAndGet();
                return new Snapshot(TERM, LAST_INDEX, Map.of());
            });
            node.setBackgroundSnapshotCapture(capture);
            capture.triggerCapture();
            awaitSealed(capture, LAST_INDEX);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection caughtUp = new RecordingConnection("caughtUp", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(caughtUp);
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertTrue(node.logs.hasStartPointSnapshot(), "the sealed pair compacts the log");
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getStartTermIndex());
            assertEquals(0, synchronousCalls.get(),
                    "compaction must poll the sealed pair, never capture on the raft executor");
            awaitSealed(capture, LAST_INDEX);
            assertTrue(capture.peekLatest().isPresent(),
                    "compaction consumes the pair but immediately triggers a fresh seal for the next pin");
            closeCurrent(node);
        }
    }

    @Test
    void compactionBehindSealedPair_skipsThenCompactsOnFreshPair() throws Exception {
        final AtomicReference<Snapshot> current = new AtomicReference<>(new Snapshot(TERM, LAST_INDEX - 2, Map.of()));
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware);
             final BackgroundSnapshotCapture capture = new BackgroundSnapshotCapture(current::get, Duration.ofMinutes(1))) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            node.setSnapshotSupplier(() -> {
                throw new AssertionError("compaction must not call the synchronous supplier while background capture is on");
            });
            node.setBackgroundSnapshotCapture(capture);
            capture.triggerCapture();
            awaitSealed(capture, LAST_INDEX - 2);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection caughtUp = new RecordingConnection("caughtUp", new TermIndex(TERM, LAST_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(caughtUp);
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertFalse(node.logs.hasStartPointSnapshot(),
                    "a sealed pair behind committed must skip compaction, log intact");
            assertTrue(capture.peekLatest().isPresent(),
                    "the behind pair stays available for a laggard pin");

            current.set(new Snapshot(TERM, LAST_INDEX, Map.of()));
            capture.triggerCapture();
            awaitSealed(capture, LAST_INDEX);
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertTrue(node.logs.hasStartPointSnapshot(), "the fresh sealed pair compacts");
            assertEquals(new TermIndex(TERM, LAST_INDEX), node.logs.getStartTermIndex());
            closeCurrent(node);
        }
    }

    @Test
    void laggardPinUsesSealedBackgroundPair_withoutSynchronousCapture() throws Exception {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware);
             final BackgroundSnapshotCapture capture = new BackgroundSnapshotCapture(
                     () -> new Snapshot(TERM, LAST_INDEX, Map.of("sealed", new DataVersion(Map.of("k", new byte[]{1}), 1))),
                     Duration.ofMinutes(1))) {
            final RaftNodeImpl node = newLeader(raftManager);
            final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
            final AtomicInteger synchronousCalls = new AtomicInteger();
            node.setSnapshotSupplier(() -> {
                synchronousCalls.incrementAndGet();
                return new Snapshot(TERM, LAST_INDEX - 1, Map.of());
            });
            node.setBackgroundSnapshotCapture(capture);
            capture.triggerCapture();
            awaitSealed(capture, LAST_INDEX);

            final RecordingConnection upToDate = new RecordingConnection("upToDate", new TermIndex(TERM, LAST_INDEX));
            final RecordingConnection laggard = new RecordingConnection("laggard", new TermIndex(TERM, LAGGARD_INDEX));
            node.activeConnections.add(upToDate);
            node.activeConnections.add(laggard);
            leader.onAcknowledgeEntries(upToDate, new AcknowledgeEntries(TERM, true, ti(TERM, LAST_INDEX)));

            assertEquals(1, laggard.installSnapshotsSent.size(), "one install, from the sealed pair");
            final InstallSnapshot install = laggard.installSnapshotsSent.get(0);
            assertEquals(LAST_INDEX, install.getLastIncludedIndex());
            assertArrayEquals(chunk(new Snapshot(TERM, LAST_INDEX, Map.of("sealed", new DataVersion(Map.of("k", new byte[]{1}), 1)))),
                    (byte[]) install.getPayload(), "the chunk IS the sealed pair's serialization");
            assertEquals(0, synchronousCalls.get(),
                    "the pin must consume the sealed pair, never capture on the raft executor");
            assertTrue(capture.peekLatest().isEmpty(), "the sealed pair is consumed once");
            closeCurrent(node);
        }
    }

    /**
     * A {@link RecordingConnection} whose peer is NO LONGER A COMMIT WITNESS: the production
     * impl returns false once the connection is dead or its last ack is older than the
     * 200 ms window. The witness-gate tests need a connection that retains its last-reported
     * tail (the failure shape the fix targets) while the gate excludes it from quorums.
     */
    private static final class NonWitness extends RecordingConnection {
        NonWitness(String remoteNodeId, TermIndex termIndex) {
            super(remoteNodeId, termIndex);
        }

        @Override
        public boolean isCommitWitness(Instant now) {
            return false;
        }
    }

    /**
     * A {@link RecordingConnection} whose ack sits OUTSIDE the 200 ms witness window at the
     * commit check — the production shape of a peer acking on a chunk-reply cadence (or a
     * dead/wedged one) — while its CATCH-UP stamp is driven by the leader's real install
     * path ({@link RecordingConnection#isCatchingUp} checks it against the production
     * {@code CATCH_UP_WINDOW}). This is the exact composition the 12-17 exemption changes:
     * {@code !isCommitWitness && isCatchingUp} counts the peer in the quorum;
     * {@code !isCommitWitness && !isCatchingUp} excludes it exactly as before.
     */
    private static final class CatchingUp extends RecordingConnection {
        CatchingUp(String remoteNodeId, TermIndex termIndex) {
            super(remoteNodeId, termIndex);
        }

        @Override
        public boolean isCommitWitness(Instant now) {
            return false;
        }
    }
}
