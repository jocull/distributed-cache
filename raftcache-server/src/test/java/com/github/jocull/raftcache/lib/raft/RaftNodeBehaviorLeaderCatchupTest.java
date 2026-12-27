package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.data.DataVersion;
import com.github.jocull.raftcache.lib.data.Snapshot;
import com.github.jocull.raftcache.lib.event.EventSubscriber;
import com.github.jocull.raftcache.lib.raft.events.LogsCommitted;
import com.github.jocull.raftcache.lib.raft.events.SnapshotInstalled;
import com.github.jocull.raftcache.lib.raft.messages.AcknowledgeEntries;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.AnnounceClusterTopology;
import com.github.jocull.raftcache.lib.raft.messages.CacheDeleteRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheExpireRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheFlushRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheStatus;
import com.github.jocull.raftcache.lib.raft.messages.CacheWriteResponse;
import com.github.jocull.raftcache.lib.raft.messages.FailoverRequest;
import com.github.jocull.raftcache.lib.raft.messages.FailoverResponse;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshot;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshotResponse;
import com.github.jocull.raftcache.lib.raft.messages.Introduction;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchRequest;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchResponse;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteResponse;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.VoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.VoteResponse;
import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * LEADER-CATCHUP acceptance pins (design/LEADER-CATCHUP-SPEC.md §7, sign-off 2026-12-21):
 * the lagging-leader-takeover shapes — a reachable higher-committed holder (catch up and
 * serve the committed value), no reachable higher-committed holder (proceed, the documented
 * residual), the compacted-holder degrade, the truncate-first collision discriminator
 * (§11.2), and the takeover-window gates (§11.3). Object-level (PassThru), the same
 * harness convention as the READ-INDEX and AUTO-RECONNECT pins.
 */
class RaftNodeBehaviorLeaderCatchupTest {

    private static final int TERM = 1;
    private static final long AWAIT_MS = 5_000L;

    private static final ScheduledExecutorService DELAY = Executors.newSingleThreadScheduledExecutor(runnable -> {
        final Thread thread = new Thread(runnable, "catchup-test-delay");
        thread.setDaemon(true);
        return thread;
    });

    /** Convenience for the messages-package TermIndex (clashes with the package-level one). */
    private static com.github.jocull.raftcache.lib.raft.messages.TermIndex wire(int term, long index) {
        return new com.github.jocull.raftcache.lib.raft.messages.TermIndex(term, index);
    }

    private static RaftNodeBehaviorLeader leaderOf(RaftNodeImpl node) {
        return (RaftNodeBehaviorLeader) node.currentReceiver();
    }

    private static void addConnection(RaftNodeImpl node, NodeConnectionOutbound connection) {
        synchronized (node.activeConnections) {
            node.activeConnections.add(connection);
        }
    }

    /**
     * A lagging deterministic CANDIDATE of {@link #TERM}: the committed prefix is already in
     * the log (and committed), the peers the catch-up will query are linked BEFORE takeover
     * (so the fan-out sees them deterministically), and the candidate→leader conversion is
     * left to the test — which is what starts the catch-up when the flag is ON.
     */
    private static RaftNodeImpl newLaggingCandidate(PassThruMiddleware middleware, RaftManager raftManager,
                                                    List<KeyDataInput> committed,
                                                    List<PeerConnection> peers,
                                                    Map<String, KeyDataOutput> view,
                                                    String... peerIds) {
        final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
        middleware.addNode(node);
        for (final String peerId : peerIds) {
            node.clusterTopology.register(new NodeIdentifier(peerId, new NodeAddress(peerId + "-addr")));
        }
        node.start().join();
        for (final PeerConnection peer : peers) {
            addConnection(node, peer);
        }
        if (view != null) {
            // The lagging committed prefix was applied when that commit landed (the
            // direct logs.commit here does not publish — the caller does, spec §4),
            // and the subscriber catches what the catch-up commits.
            for (final KeyDataInput entry : committed) {
                view.put(entry.getKey(), new KeyDataOutput(entry.getKey(), entry.getData(), 0L));
            }
            node.getEventBus().subscribe(stateMachineSubscriber(view));
        }
        for (final KeyDataInput entry : committed) {
            node.logs.appendLog(TERM, entry);
        }
        if (!committed.isEmpty()) {
            node.logs.commit(new TermIndex(TERM, committed.size()));
        }
        node.convertToCandidate(TERM);
        return node;
    }

    /** The state-machine view (spec §4): applied entries, keyed. */
    private static EventSubscriber stateMachineSubscriber(Map<String, KeyDataOutput> map) {
        return new EventSubscriber() {
            @Override
            public void onEvent(Object event) {
                if (event instanceof LogsCommitted) {
                    for (final RaftLog<?> log : ((LogsCommitted) event).getLogs()) {
                        if (log.getEntry() instanceof KeyDataInput) {
                            final KeyDataInput in = (KeyDataInput) log.getEntry();
                            map.put(in.getKey(), new KeyDataOutput(in.getKey(), in.getData(), 0L));
                        }
                    }
                }
            }
        };
    }

    private static StateResponse state(String nodeId, long committedIndex) {
        return new StateResponse(new StateRequest(), nodeId, new NodeAddress(nodeId + "-addr"),
                NodeStates.FOLLOWER, TERM,
                wire(TERM, committedIndex), wire(TERM, committedIndex));
    }

    private static LogFetchResponse fetchCovered(List<AppendEntries.RaftLog> entries, long committedIndex) {
        return new LogFetchResponse(new LogFetchRequest(wire(0, 0), wire(TERM, committedIndex)),
                true, entries, wire(TERM, committedIndex));
    }

    private static AppendEntries.RaftLog entry(long index, KeyDataInput payload) {
        return new AppendEntries.RaftLog(wire(TERM, index), payload);
    }

    /** Value compare for the single field "f" — byte[] has no value equality, so plain equals cannot pin the bytes. */
    private static void assertEntry(KeyDataOutput out, String key, byte v) {
        assertNotNull(out, "no state-machine value for " + key);
        assertEquals(key, out.getKey());
        assertTrue(Arrays.equals(new byte[]{v}, out.getData().get("f")),
                "value bytes for " + key + " (got " + Arrays.toString(out.getData().get("f")) + ")");
    }

    private static void awaitSettled(RaftNodeBehaviorLeader leader) {
        final long deadline = System.currentTimeMillis() + AWAIT_MS;
        while (!leader.catchUp.isDone()) {
            if (System.currentTimeMillis() > deadline) {
                fail("the takeover window never settled");
            }
            sleep(5L);
        }
    }

    private static CacheReadResponse awaitReply(PeerConnection client, long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            final CacheReadResponse reply = client.firstReadResponse();
            if (reply != null) {
                return reply;
            }
            if (System.currentTimeMillis() > deadline) {
                fail("no read reply within " + timeoutMs + " ms");
            }
            sleep(5L);
        }
    }

    private static CacheWriteResponse awaitWriteReply(PeerConnection client, long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            final CacheWriteResponse reply = client.firstWriteResponse();
            if (reply != null) {
                return reply;
            }
            if (System.currentTimeMillis() > deadline) {
                fail("no write reply within " + timeoutMs + " ms");
            }
            sleep(5L);
        }
    }

    private static void awaitTailIndex(RaftNodeImpl node, long index) {
        final long deadline = System.currentTimeMillis() + AWAIT_MS;
        while (node.logs.getCurrentTermIndex().getIndex() < index) {
            if (System.currentTimeMillis() > deadline) {
                fail("the log never reached tail index " + index
                        + " (tail: " + node.logs.getCurrentTermIndex() + ")");
            }
            sleep(5L);
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted", e);
        }
    }

    // the flag's default (ON — the #7 gate closed) and the opt-out round-trip

    @Test
    void flagPlumbing_defaultsOn_andRoundTrips() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNode node = raftManager.newNode("node", new NodeAddress("node-addr"));
            assertTrue(node.leaderCatchup(),
                    "the catch-up flag must default ON (the #7 gate closed — design/LEADER-CATCHUP-COMPACTION-EDGE-2026-12-22.md)");
            node.setLeaderCatchup(false);
            assertFalse(node.leaderCatchup(), "setLeaderCatchup(false) must opt the flag out");
            node.setLeaderCatchup(true);
            assertTrue(node.leaderCatchup(), "setLeaderCatchup(true) must re-enable the flag");
        }
    }

    @Test
    void flagOff_zeroBehaviorChange_noFanOutNoAdoption() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            // A reachable higher-committed holder — present, and unreachable in effect:
            // the flag is OFF, so the leader must not even query it.
            final PeerConnection holder = new PeerConnection("holder");
            holder.setStateResponse(state("holder", 5L));
            holder.setFetchResponse(fetchCovered(List.of(
                    entry(3L, new KeyDataInput("keyC", Map.of("f", new byte[]{3}))),
                    entry(4L, new KeyDataInput("keyD", Map.of("f", new byte[]{4}))),
                    entry(5L, new KeyDataInput("keyE", Map.of("f", new byte[]{5})))),
                    5L));

            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(holder), null, "peerA", "peerB");
            node.setLeaderCatchup(false); // the default is now ON — opt OUT to exercise the flag-OFF path
            try {
                node.convertToLeader(); // flag OFF — the takeover is bit-identical to the pre-feature one
                awaitSettled(leaderOf(node));
                sleep(150L);

                assertEquals(2L, node.logs.getCommittedTermIndex().getIndex(),
                        "flag OFF: the committed point must not move");
                assertEquals(0, holder.stateRequests(),
                        "flag OFF: no committed-point query fan-out");
                assertTrue(holder.fetchRequests().isEmpty(),
                        "flag OFF: no log-fetch frame may be sent");
            } finally {
                leaderOf(node).close();
            }
        }
    }

    // the #7 shape (spec §7 acceptance 1): a reachable higher-committed holder

    @Test
    void catchUpWithReachableHolder_advancesCommits_appliesEntries_servesCaughtUpValue() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            final PeerConnection holder = new PeerConnection("holder");
            holder.setStateResponse(state("holder", 5L));
            holder.setFetchResponse(fetchCovered(List.of(
                    entry(3L, new KeyDataInput("keyC", Map.of("f", new byte[]{3}))),
                    entry(4L, new KeyDataInput("keyD", Map.of("f", new byte[]{4}))),
                    entry(5L, new KeyDataInput("keyE", Map.of("f", new byte[]{5})))),
                    5L));
            // A second peer at a lower committed point: M is the MAX over responders, not
            // a quorum (spec §2) — the minority-holder shape the vote gate cannot close.
            final PeerConnection laggard = new PeerConnection("laggard");
            laggard.setStateResponse(state("laggard", 3L));

            final Map<String, KeyDataOutput> map = new HashMap<>();
            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(holder, laggard), map, "peerA", "peerB");
            try {
                node.setLeaderCatchup(true);
                node.convertToLeader();
                final RaftNodeBehaviorLeader leader = leaderOf(node);
                awaitSettled(leader);

                assertEquals(new TermIndex(TERM, 5L), node.logs.getCommittedTermIndex(),
                        "the committed point must advance to the holder's (M) — the #7 shape closed");
                // The adopted entries applied to the state machine (spec §4: the leader's
                // local committed state now includes the caught-up data) — the two
                // pre-committed entries plus the fetched [C+1..M] range.
                assertEquals(5, map.size(), "the committed prefix plus the fetched [C+1..M] range is applied");
                assertEntry(map.get("keyC"), "keyC", (byte) 3);

                // And the read path serves it — the quorum-confirmation round over the
                // registered peer set, the same harness shape as the READ-INDEX pins.
                node.setCacheReader(key -> map.get(key));
                final PeerConnection witness = new PeerConnection("peerA");
                witness.setVerified(new TermIndex(TERM, 6L));
                witness.setFreshAck(true);
                addConnection(node, witness);
                final PeerConnection client = new PeerConnection(null);
                leader.onCacheRead(client, new CacheReadRequest("keyC"));
                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus(),
                        "the caught-up read is served — not failed (got " + reply.getStatus() + ")");
                assertTrue(reply.isFound());
                assertEntry(reply.getValue(), "keyC", (byte) 3);
            } finally {
                leaderOf(node).close();
            }
        }
    }

    @Test
    void noHigherCommittedHolder_proceedsWithOwnC_andStillServes() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            // The only peer is AT our committed point: the holders-down shape (spec §3) —
            // the committed data the leader is missing is on peers that are not reachable.
            final PeerConnection peer = new PeerConnection("peerA");
            peer.setStateResponse(state("peerA", 2L));
            // Witness for the post-takeover read (the quorum-confirmation round).
            peer.setVerified(new TermIndex(TERM, 2L));
            peer.setFreshAck(true);

            final Map<String, KeyDataOutput> map = new HashMap<>();
            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(peer), map, "peerA", "peerB");
            try {
                node.setLeaderCatchup(true);
                node.convertToLeader();
                awaitSettled(leaderOf(node));

                assertEquals(2L, node.logs.getCommittedTermIndex().getIndex(),
                        "no higher-committed holder: the leader proceeds with its own C");
                assertTrue(peer.fetchRequests().isEmpty(),
                        "M == C: there is nothing to fetch — no fetch frame may be sent");

                // Liveness (spec §6): the leader still serves what it has.
                node.setCacheReader(key -> map.get(key));
                final PeerConnection client = new PeerConnection(null);
                node.currentReceiver().onCacheRead(client, new CacheReadRequest("keyA"));
                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus());
                assertTrue(reply.isFound(), "a committed key is still served after a proceed");
                assertEntry(reply.getValue(), "keyA", (byte) 1);
            } finally {
                leaderOf(node).close();
            }
        }
    }

    @Test
    void compactedHolder_degradesToProceed() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            // The holder is committed AHEAD but compacted the range away — it reports
            // covered=false honestly (the §11.4 compaction edge).
            final PeerConnection holder = new PeerConnection("holder");
            holder.setStateResponse(state("holder", 5L));
            holder.setFetchResponse(new LogFetchResponse(
                    new LogFetchRequest(wire(0, 3L), wire(TERM, 5L)), false, List.of(), wire(TERM, 5L)));

            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(holder), null, "peerA", "peerB");
            try {
                node.setLeaderCatchup(true);
                node.convertToLeader();
                awaitSettled(leaderOf(node));

                assertEquals(1, holder.fetchRequests().size(),
                        "the leader must have asked the only candidate holder");
                assertEquals(2L, node.logs.getCommittedTermIndex().getIndex(),
                        "no full coverage: the leader degrades to proceeding with its own C (the §11.4 residual)");
            } finally {
                leaderOf(node).close();
            }
        }
    }

    // combined fetch: compacted holder with applied < M offers snapshot at A
    // plus trailing (A+1..M] — the committed-but-unapplied shape the
    // snapshot-only fallback discarded

    /** The holder's state at applied 4 (one behind its committed 5). */
    private static Snapshot holderStateAtFour() {
        return new Snapshot(TERM, 4L, Map.of(
                "keyA", new DataVersion(Map.of("f", new byte[]{1}), 1L),
                "keyB", new DataVersion(Map.of("f", new byte[]{2}), 1L),
                "keyC", new DataVersion(Map.of("f", new byte[]{3}), 1L),
                "keyD", new DataVersion(Map.of("f", new byte[]{4}), 1L)));
    }

    @Test
    void compactedHolderAppliedBelowM_offersSnapshotPlusTrailingEntries() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl holder = (RaftNodeImpl) raftManager.newNode("holder", new NodeAddress("holder-addr"));
            middleware.addNode(holder);
            holder.start().join();
            for (int i = 1; i <= 3; i++) {
                holder.logs.appendLog(TERM, new KeyDataInput("key" + (char) ('A' + i - 1), Map.of("f", new byte[]{(byte) i})));
            }
            holder.logs.commit(new TermIndex(TERM, 3L));
            holder.logs.compact(new TermIndex(TERM, 3L), holderStateAtFour());
            // Committed ahead of applied: entries 4-5 land and commit, but the
            // snapshot source still captures at applied 4.
            holder.logs.appendLog(TERM, new KeyDataInput("keyD", Map.of("f", new byte[]{4})));
            holder.logs.appendLog(TERM, new KeyDataInput("keyE", Map.of("f", new byte[]{5})));
            holder.logs.commit(new TermIndex(TERM, 5L));
            holder.setSnapshotSupplier(() -> holderStateAtFour());

            final LogFetchResponse response = ((RaftNodeBehavior) holder.currentReceiver())
                    .getLogFetchResponse(new LogFetchRequest(wire(0, 3L), wire(TERM, 5L)));
            assertFalse(response.isCovered(), "start at `from` must not claim coverage");
            assertNotNull(response.getSnapshotPayload(), "the holder must offer its in-memory state");
            assertEquals(4L, response.getSnapshotAppliedIndex(), "the snapshot boundary is applied, below M");
            assertEquals(1, response.getEntries().size(), "only the trailing entry past applied rides along");
            assertEquals(5L, response.getEntries().get(0).getTermIndex().getIndex(),
                    "the trailing entry must be (applied+1..M]");
        }
    }

    @Test
    void compactedHolderAppliedBelowM_combinedFetchAdvancesCommits() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            final PeerConnection holder = new PeerConnection("holder");
            holder.setStateResponse(state("holder", 5L));
            holder.setFetchResponse(new LogFetchResponse(
                    new LogFetchRequest(wire(0, 3L), wire(TERM, 5L)), false,
                    List.of(entry(5L, new KeyDataInput("keyE", Map.of("f", new byte[]{5})))),
                    wire(TERM, 5L), serializeSnapshot(holderStateAtFour()), 4L));

            final Map<String, KeyDataOutput> map = new HashMap<>();
            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(holder), map, "peerA", "peerB");
            node.getEventBus().subscribe(new EventSubscriber() {
                @Override
                public void onEvent(Object event) {
                    if (event instanceof SnapshotInstalled) {
                        final Object payload = ((SnapshotInstalled) event).getPayload();
                        if (payload instanceof Snapshot snapshot) {
                            for (final Map.Entry<String, DataVersion> e : snapshot.entries().entrySet()) {
                                map.put(e.getKey(), new KeyDataOutput(e.getKey(),
                                        e.getValue().getData(), e.getValue().getVersion()));
                            }
                        }
                    }
                }
            });
            try {
                node.setLeaderCatchup(true);
                node.convertToLeader();
                awaitSettled(leaderOf(node));

                assertEquals(new TermIndex(TERM, 5L), node.logs.getCommittedTermIndex(),
                        "combined fetch must advance committed to M, not degrade to C");
                assertEquals(new TermIndex(TERM, 5L), node.logs.getCurrentTermIndex(),
                        "the log must end at the trailing entry");
                assertEntry(map.get("keyC"), "keyC", (byte) 3);
                assertEntry(map.get("keyE"), "keyE", (byte) 5);
            } finally {
                leaderOf(node).close();
            }
        }
    }

    // the §4 compaction-edge fallback (2026-12-22): a compacted holder that HOLDS the
    // state in memory offers it, and the leader adopts it — disk-write-free

    private static byte[] serializeSnapshot(Snapshot snapshot) {
        final java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try (java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(out)) {
            oos.writeObject(snapshot);
        } catch (java.io.IOException e) {
            throw new AssertionError("serialize snapshot", e);
        }
        return out.toByteArray();
    }

    /** The holder's state (applied == committed == 5): the range [3..5] the leader misses. */
    private static Snapshot holderStateAtFive() {
        return new Snapshot(TERM, 5L, Map.of(
                "keyC", new DataVersion(Map.of("f", new byte[]{3}), 1L),
                "keyD", new DataVersion(Map.of("f", new byte[]{4}), 1L),
                "keyE", new DataVersion(Map.of("f", new byte[]{5}), 1L)));
    }

    @Test
    void compactedHolder_offersInMemoryState_aCoveredOneDoesNot() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final Snapshot state = holderStateAtFive();
            // A holder whose log is compacted past the wanted range but whose state
            // machine applied the same range (the endurance-storm #7 shape).
            final RaftNodeImpl holder = (RaftNodeImpl) raftManager.newNode("holder", new NodeAddress("holder-addr"));
            middleware.addNode(holder);
            holder.start().join();
            for (int i = 1; i <= 5; i++) {
                holder.logs.appendLog(TERM, new KeyDataInput("key" + (char) ('A' + i - 1), Map.of("f", new byte[]{(byte) i})));
            }
            holder.logs.commit(new TermIndex(TERM, 5L));
            holder.logs.compact(new TermIndex(TERM, 5L), state);
            holder.setSnapshotSupplier(() -> state);

            final LogFetchRequest request = new LogFetchRequest(wire(0, 3L), wire(TERM, 5L));
            final LogFetchResponse response =
                    ((RaftNodeBehavior) holder.currentReceiver()).getLogFetchResponse(request);
            assertFalse(response.isCovered(), "a compacted holder must not claim coverage (the §11.4 honesty)");
            assertNotNull(response.getSnapshotPayload(), "the holder must offer its in-memory state");
            assertEquals(5L, response.getSnapshotAppliedIndex(), "the applied boundary must ride the reply");
            final Object back;
            try (java.io.ObjectInputStream ois = new java.io.ObjectInputStream(
                    new java.io.ByteArrayInputStream(response.getSnapshotPayload()))) {
                back = ois.readObject();
            } catch (Exception e) {
                throw new AssertionError("the offered payload must be JDK-deserializable", e);
            }
            assertTrue(back instanceof Snapshot);
            assertEquals(5L, ((Snapshot) back).index(), "the payload must be bound to its applied boundary");
            // byte[] has no value equality — compare the bytes, as assertEntry does.
            assertEquals(1, ((Snapshot) back).entry("keyD").getData().size());
            assertTrue(Arrays.equals(new byte[]{4}, ((Snapshot) back).entry("keyD").getData().get("f")),
                    "the payload must carry the holder's data");

            // The fast path is untouched: a covered holder serves entries and offers
            // no state (the fallback must not burn bytes on the common case).
            final RaftNodeImpl fresh = (RaftNodeImpl) raftManager.newNode("fresh", new NodeAddress("fresh-addr"));
            middleware.addNode(fresh);
            fresh.start().join();
            for (int i = 1; i <= 3; i++) {
                fresh.logs.appendLog(TERM, new KeyDataInput("key" + (char) ('A' + i - 1), Map.of("f", new byte[]{(byte) i})));
            }
            fresh.logs.commit(new TermIndex(TERM, 3L));
            fresh.setSnapshotSupplier(() -> new Snapshot(TERM, 3L, Map.of()));
            final LogFetchResponse covered = ((RaftNodeBehavior) fresh.currentReceiver())
                    .getLogFetchResponse(new LogFetchRequest(wire(0, 1L), wire(TERM, 3L)));
            assertTrue(covered.isCovered(), "a non-compacted holder serves the range as entries");
            assertNull(covered.getSnapshotPayload(), "a covered holder offers no state — the fast path is unchanged");
        }
    }

    @Test
    void compactedHolderSnapshot_adoptAdvancesCommits_servesStateValue() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            // The compacted holder: covered=false (its log is re-anchored past [3..5]),
            // but it offers its in-memory state, applied exactly to M.
            final PeerConnection holder = new PeerConnection("holder");
            holder.setStateResponse(state("holder", 5L));
            holder.setFetchResponse(new LogFetchResponse(
                    new LogFetchRequest(wire(0, 3L), wire(TERM, 5L)), false, List.of(), wire(TERM, 5L),
                    serializeSnapshot(holderStateAtFive()), 5L));

            final Map<String, KeyDataOutput> map = new HashMap<>();
            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(holder), map, "peerA", "peerB");
            // The state-machine half of the adopt (the real system's bridge does this):
            // a SnapshotInstalled event installs the offered state into the view.
            node.getEventBus().subscribe(new EventSubscriber() {
                @Override
                public void onEvent(Object event) {
                    if (event instanceof SnapshotInstalled) {
                        final Object payload = ((SnapshotInstalled) event).getPayload();
                        if (payload instanceof Snapshot snapshot) {
                            for (final Map.Entry<String, DataVersion> e : snapshot.entries().entrySet()) {
                                map.put(e.getKey(), new KeyDataOutput(e.getKey(),
                                        e.getValue().getData(), e.getValue().getVersion()));
                            }
                        }
                    }
                }
            });
            try {
                node.setLeaderCatchup(true);
                node.convertToLeader();
                awaitSettled(leaderOf(node));

                assertEquals(new TermIndex(TERM, 5L), node.logs.getCommittedTermIndex(),
                        "the committed point must advance to the holder's M via the adopted state");
                assertEquals(new TermIndex(TERM, 5L), node.logs.getCurrentTermIndex(),
                        "the log must be re-anchored on the adopted boundary");
                assertEntry(map.get("keyC"), "keyC", (byte) 3);
                assertEntry(map.get("keyE"), "keyE", (byte) 5);

                // And the read path serves what the adopt brought in (the #7 stale read
                // is the one this closes).
                node.setCacheReader(key -> map.get(key));
                final PeerConnection witness = new PeerConnection("peerA");
                witness.setVerified(new TermIndex(TERM, 6L));
                witness.setFreshAck(true);
                addConnection(node, witness);
                final PeerConnection client = new PeerConnection(null);
                leaderOf(node).onCacheRead(client, new CacheReadRequest("keyD"));
                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus(),
                        "the adopted-state read is served — not failed (got " + reply.getStatus() + ")");
                assertTrue(reply.isFound());
                assertEntry(reply.getValue(), "keyD", (byte) 4);
            } finally {
                leaderOf(node).close();
            }
        }
    }

    // the collision discriminator (spec §7 acceptance 3 / §11.2): truncate-first is what
    // lands the committed range where a same-or-lower-term local record collides

    @Test
    void collisionDiscriminator_truncateFirstAdoptsWhereDirectAppendWouldISE() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            final PeerConnection holder = new PeerConnection("holder");
            holder.setStateResponse(state("holder", 4L));
            // The fetched entries carry term 1 — LOWER than the colliding local record's
            // term 3: a direct append at index 3 would ISE ("Unexpected log gap"), which is
            // exactly the shape conflict-replacement cannot handle (§11.2).
            holder.setFetchResponse(fetchCovered(List.of(
                    entry(3L, new KeyDataInput("keyC", Map.of("f", new byte[]{3}))),
                    entry(4L, new KeyDataInput("keyD", Map.of("f", new byte[]{4})))),
                    4L));

            final Map<String, KeyDataOutput> map = new HashMap<>();
            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(holder), map, "peerA", "peerB");
            try {
                // The lagging leader's uncommitted local record beyond C, at a term the
                // fetched entries do not exceed (never client-acked: it is discardable).
                node.logs.appendLog(3, new KeyDataInput("junk", Map.of("f", new byte[]{9})));
                assertEquals(3L, node.logs.getCurrentTermIndex().getIndex(), "sanity: the colliding record is at index 3");

                node.setLeaderCatchup(true);
                node.convertToLeader();
                awaitSettled(leaderOf(node));

                assertEquals(new TermIndex(TERM, 4L), node.logs.getCommittedTermIndex(),
                        "truncate-first must land the committed range (a conflict-replacement attempt ISEs on this shape)");
                assertEquals(new TermIndex(TERM, 3L), node.logs.termAtIndex(3L),
                        "the fetched entry at index 3 must replace the colliding local record");
                assertEntry(map.get("keyC"), "keyC", (byte) 3);
                assertNull(map.get("junk"), "the discarded uncommitted record must never be applied");
            } finally {
                leaderOf(node).close();
            }
        }
    }

    // the takeover-window gates (spec §11.3): writes refused retryable, reads chained

    @Test
    void writeGate_refusesRetryableWhilePending_thenProceeds() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            final PeerConnection holder = new PeerConnection("holder");
            // Both stages delayed: the window stays open long enough to act inside it.
            holder.setStateResponse(state("holder", 3L), 300L);
            holder.setFetchResponse(fetchCovered(List.of(
                    entry(3L, new KeyDataInput("keyC", Map.of("f", new byte[]{3})))), 3L), 300L);

            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(holder), null, "peerA", "peerB");
            try {
                node.setLeaderCatchup(true);
                node.convertToLeader();
                final RaftNodeBehaviorLeader leader = leaderOf(node);

                final PeerConnection client = new PeerConnection(null);
                leader.onCachePut(client, new CachePutRequest(new KeyDataInput("keyD", Map.of("f", new byte[]{4}))));
                final CacheWriteResponse refused = awaitWriteReply(client, AWAIT_MS);
                assertEquals(CacheStatus.NOT_LEADER, refused.getStatus(),
                        "a write inside the takeover window is refused retryable (the §11.3 write-gate)");

                awaitSettled(leader);
                assertEquals(3L, node.logs.getCommittedTermIndex().getIndex(),
                        "the catch-up itself must still land");

                // After the window: the write-gate is off and the write is submitted to
                // the log (it cannot commit in this harness — no live witness — so no reply
                // is expected, the same shape as the flag-OFF READ-INDEX pin).
                final PeerConnection client2 = new PeerConnection(null);
                leader.onCachePut(client2, new CachePutRequest(new KeyDataInput("keyE", Map.of("f", new byte[]{5}))));
                awaitTailIndex(node, 4L);
            } finally {
                leaderOf(node).close();
            }
        }
    }

    @Test
    void readGate_chainsBehindCatchUp_servesCaughtUpValueNotStale() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final KeyDataInput keyA = new KeyDataInput("keyA", Map.of("f", new byte[]{1}));
            final KeyDataInput keyB = new KeyDataInput("keyB", Map.of("f", new byte[]{2}));
            final PeerConnection holder = new PeerConnection("holder");
            holder.setStateResponse(state("holder", 3L), 300L);
            holder.setFetchResponse(fetchCovered(List.of(
                    entry(3L, new KeyDataInput("keyC", Map.of("f", new byte[]{3})))), 3L), 300L);
            // Witness for the post-window read (the quorum-confirmation round).
            holder.setVerified(new TermIndex(TERM, 3L));
            holder.setFreshAck(true);

            final Map<String, KeyDataOutput> map = new HashMap<>();
            final RaftNodeImpl node = newLaggingCandidate(middleware, raftManager,
                    List.of(keyA, keyB), List.of(holder), map, "peerA", "peerB");
            try {
                node.setLeaderCatchup(true);
                node.convertToLeader();
                node.setCacheReader(key -> map.get(key));
                final RaftNodeBehaviorLeader leader = leaderOf(node);

                // A read for the key ONLY the catch-up brings in — served before the
                // window settles it would answer a stale miss, not the committed value.
                final PeerConnection client = new PeerConnection(null);
                leader.onCacheRead(client, new CacheReadRequest("keyC"));
                sleep(150L);
                assertNull(client.firstReadResponse(),
                        "a read inside the takeover window must not be answered before the catch-up settles");

                awaitSettled(leader);
                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus());
                assertTrue(reply.isFound(),
                        "after the window the read serves the caught-up committed value, not a stale miss");
                assertEntry(reply.getValue(), "keyC", (byte) 3);
            } finally {
                leaderOf(node).close();
            }
        }
    }

    // ------------------------------------------------------------------ the stub

    /**
     * A peer connection for the catch-up shapes: configurable StateResponse / LogFetchResponse
     * (optionally delayed, to hold the takeover window open), and the reply recorders. The
     * rest of the surface is inert, the same convention as the sibling pins' stubs.
     */
    private static final class PeerConnection implements NodeConnectionOutbound {
        private final String remoteNodeId;
        private volatile StateResponse stateResponse;
        private volatile long stateDelayMs = 0L;
        private volatile LogFetchResponse fetchResponse;
        private volatile long fetchDelayMs = 0L;
        private volatile boolean freshAck = false;

        private final List<LogFetchRequest> fetchRequests = new ArrayList<>();
        private final List<CacheWriteResponse> writeResponses = new ArrayList<>();
        private final List<CacheReadResponse> readResponses = new ArrayList<>();
        private int stateRequests = 0;

        private volatile TermIndex tail = TermIndex.EPOCH;
        private volatile TermIndex verified = TermIndex.EPOCH;
        private volatile Instant lastEntriesSent = Instant.EPOCH;
        private volatile Instant lastEntriesAcknowledged = Instant.EPOCH;

        PeerConnection(String remoteNodeId) {
            this.remoteNodeId = remoteNodeId;
        }

        void setStateResponse(StateResponse stateResponse) {
            this.stateResponse = stateResponse;
        }

        void setStateResponse(StateResponse stateResponse, long delayMs) {
            this.stateResponse = stateResponse;
            this.stateDelayMs = delayMs;
        }

        void setFetchResponse(LogFetchResponse fetchResponse) {
            this.fetchResponse = fetchResponse;
        }

        void setFetchResponse(LogFetchResponse fetchResponse, long delayMs) {
            this.fetchResponse = fetchResponse;
            this.fetchDelayMs = delayMs;
        }

        void setFreshAck(boolean freshAck) {
            this.freshAck = freshAck;
        }

        void setVerified(TermIndex verified) {
            this.verified = verified;
        }

        int stateRequests() {
            return stateRequests;
        }

        List<LogFetchRequest> fetchRequests() {
            return List.copyOf(fetchRequests);
        }

        CacheWriteResponse firstWriteResponse() {
            synchronized (writeResponses) {
                return writeResponses.isEmpty() ? null : writeResponses.get(0);
            }
        }

        CacheReadResponse firstReadResponse() {
            synchronized (readResponses) {
                return readResponses.isEmpty() ? null : readResponses.get(0);
            }
        }

        private static <T> CompletableFuture<T> delayed(T value, long delayMs) {
            final CompletableFuture<T> future = new CompletableFuture<>();
            if (delayMs > 0) {
                DELAY.schedule(() -> future.complete(value), delayMs, TimeUnit.MILLISECONDS);
            } else {
                future.complete(value);
            }
            return future;
        }

        // -- NodeCommunicationSender

        @Override
        public void sendIntroduction(Introduction introduction) {
        }

        @Override
        public void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology) {
        }

        @Override
        public CompletableFuture<StateResponse> sendStateRequest(StateRequest stateRequest) {
            synchronized (this) {
                stateRequests++;
            }
            return delayed(stateResponse, stateDelayMs);
        }

        @Override
        public void sendStateResponse(StateResponse stateResponse) {
        }

        @Override
        public void sendVoteRequest(VoteRequest voteRequest) {
        }

        @Override
        public void sendVoteResponse(VoteResponse voteResponse) {
        }

        @Override
        public void sendPreVoteRequest(PreVoteRequest preVoteRequest) {
        }

        @Override
        public void sendPreVoteResponse(PreVoteResponse preVoteResponse) {
        }

        @Override
        public void sendAppendEntries(AppendEntries appendEntries) {
        }

        @Override
        public void sendAcknowledgeEntries(AcknowledgeEntries acknowledgeEntries) {
        }

        @Override
        public void sendInstallSnapshot(InstallSnapshot installSnapshot) {
        }

        @Override
        public void sendInstallSnapshotResponse(InstallSnapshotResponse installSnapshotResponse) {
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCachePut(CachePutRequest request) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheDelete(CacheDeleteRequest request) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheExpire(CacheExpireRequest request) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<CacheWriteResponse> sendCacheFlush(CacheFlushRequest request) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<CacheReadResponse> sendCacheRead(CacheReadRequest request) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void sendCacheWriteResponse(CacheWriteResponse response) {
            synchronized (writeResponses) {
                writeResponses.add(response);
            }
        }

        @Override
        public void sendCacheReadResponse(CacheReadResponse response) {
            synchronized (readResponses) {
                readResponses.add(response);
            }
        }

        @Override
        public CompletableFuture<FailoverResponse> sendFailoverRequest(FailoverRequest request) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void sendFailoverResponse(FailoverResponse response) {
        }

        @Override
        public CompletableFuture<LogFetchResponse> sendLogFetchRequest(LogFetchRequest request) {
            synchronized (fetchRequests) {
                fetchRequests.add(request);
            }
            return delayed(fetchResponse, fetchDelayMs);
        }

        @Override
        public void sendLogFetchResponse(LogFetchResponse response) {
        }

        // -- NodeCommunicationState

        @Override
        public String getRemoteNodeId() {
            return remoteNodeId;
        }

        @Override
        public void setRemoteNodeId(String remoteNodeId) {
            // Safe recorder: the test fixes the identity at construction.
        }

        @Override
        public NodeAddress getRemoteNodeAddress() {
            return new NodeAddress("peer-" + remoteNodeId + "-addr");
        }

        @Override
        public TermIndex getTermIndex() {
            return tail;
        }

        @Override
        public void setTermIndex(TermIndex termIndex) {
            this.tail = termIndex;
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
            return freshAck ? Instant.now() : lastEntriesAcknowledged;
        }

        @Override
        public void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged) {
            if (!freshAck) {
                this.lastEntriesAcknowledged = lastEntriesAcknowledged;
            }
        }

        @Override
        public boolean isDead() {
            return false;
        }

        @Override
        public TermIndex getVerifiedMatchIndex() {
            return verified;
        }

        @Override
        public void setVerifiedMatchIndex(TermIndex verifiedMatchIndex) {
            this.verified = verifiedMatchIndex;
        }
    }
}
