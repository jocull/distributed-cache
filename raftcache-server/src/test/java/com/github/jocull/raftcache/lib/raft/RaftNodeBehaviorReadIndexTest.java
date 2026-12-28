package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.communication.KeyDataReadInput;
import com.github.jocull.raftcache.lib.data.KeyScanPage;
import com.github.jocull.raftcache.lib.data.KeyScanQuery;
import com.github.jocull.raftcache.lib.raft.messages.AcknowledgeEntries;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.AnnounceClusterTopology;
import com.github.jocull.raftcache.lib.raft.messages.CacheDeleteRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheExpireRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheFlushRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheKeysRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheKeysResponse;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheScanRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheScanResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheTtlRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheTtlResponse;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * READ-INDEX A1 pins (design/READ-INDEX-SPEC.md §6, gate A1).
 *
 * <p>What A1 claims: with the flag ON, the leader's read path is a fresh quorum-confirmation
 * round (spec §5.1) plus a serve from the leader's local committed state (spec §5.2); a read
 * that cannot confirm fails the retryable {@code NOT_LEADER} shape (spec §5.3) and is NEVER
 * served; and with the flag OFF (the default through A3) the reads-via-Raft log-entry path
 * (JEPSEN.md §6) is the default and untouched.
 *
 * <p>The witness state is driven through the same seams the production connection uses —
 * {@link NodeConnectionOutbound#getVerifiedMatchIndex()} (the WGL-fix projection),
 * {@link NodeConnectionOutbound#isDead()}, and the {@code lastEntriesAcknowledged} stamp —
 * with the round's load-bearing freshness term ({@code lastEntriesAcknowledged > roundStart})
 * exercised by stamping the witness relative to the round's start, exactly as the production
 * heartbeat loop would produce it.
 *
 * <ul>
 *   <li>flag plumbing: default ON (the A4 gate passed), {@code setReadIndex} round-trips;</li>
 *   <li>flag OFF: the read entry is submitted to the commit log (path unchanged), no reply
 *       before it commits, the installed reader is never used;</li>
 *   <li>flag ON, quorum: found is served from local state, miss as not-found, and the read
 *       consumes NO log index (spec §5.6);</li>
 *   <li>flag ON, each exclusion term of the round: the ghost (fresh-ness: ack before
 *       roundStart — the §4.1 discriminator), a dead transport (bug #2), unbound client links
 *       (null id), and a fresh-ack-without-verification below the committed bar (the WGL
 *       projection term) — each one alone defeats the majority, each reply is NOT_LEADER;</li>
 *   <li>flag ON, step-down mid-round: the in-flight read settles promptly (the close fires the
 *       round's failure, not the deadline) with NOT_LEADER — never stranded;</li>
 *   <li>flag ON, single-node cluster: the leader alone is the majority and confirms;</li>
 *   <li>flag ON, no reader installed: fails closed with NOT_LEADER, never a fabricated miss;</li>
 *   <li>the round's future contract: completes {@code true} on a quorum, {@code false} at the
 *       deadline — never exceptionally.</li>
 * </ul>
 *
 * <p>Same deterministic single-node harness as {@link RaftNodeBehaviorLeaderStepDownTest}:
 * a bare leader of term 1 at the direct-handler surface, connection list injected as interface
 * stubs (the production connection is package-private; the stubs implement the same
 * {@link NodeConnectionOutbound} contract the round reads).
 */
class RaftNodeBehaviorReadIndexTest {
    private static final int TERM = 1;
    private static final long AWAIT_MS = 5_000L;
    /** The round's deadline, shrunk for the failure-shape tests (restored in a try/finally —
     *  the same precedent as the {@code SNAPSHOT_*} tuning shrinks in the sibling pins). */
    private static final long SHORT_CONFIRM_TIMEOUT_MS = 150L;

    /** Convenience for the messages-package TermIndex (clashes with the package-level one). */
    private static com.github.jocull.raftcache.lib.raft.messages.TermIndex ti(int term, long index) {
        return new com.github.jocull.raftcache.lib.raft.messages.TermIndex(term, index);
    }

    private static int termOf(RaftNodeImpl node) {
        return ((RaftNodeBehavior) node.currentReceiver()).term;
    }

    private static NodeStates stateOf(RaftNodeImpl node) {
        return ((RaftNodeBehavior) node.currentReceiver()).state;
    }

    private static void closeCurrent(RaftNodeImpl node) {
        // Cancel whatever the current behavior has scheduled (a leader heartbeat pass, or a
        // follower's election timer after a step-down) so it cannot interleave further
        // mutations after the asserts.
        ((RaftNodeBehavior) node.currentReceiver()).close();
    }

    /**
     * A deterministic LEADER of {@link #TERM}, with the REGISTERED PEER SET (the quorum
     * denominator) chosen per test: 0 → single-node cluster (majority 1); 2 or 3 → majority 2
     * (the leader plus one counting witness).
     */
    private static RaftNodeImpl newLeader(PassThruMiddleware middleware, RaftManager raftManager, String... peerIds) {
        final RaftNodeImpl node = (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
        middleware.addNode(node);
        for (final String peerId : peerIds) {
            node.clusterTopology.register(new NodeIdentifier(peerId, new NodeAddress(peerId + "-addr")));
        }
        node.start().join();
        node.convertToCandidate(TERM);
        node.convertToLeader(); // deterministic LEADER of term 1
        assertEquals(NodeStates.LEADER, stateOf(node));
        assertEquals(TERM, termOf(node));
        return node;
    }

    private static void addConnection(RaftNodeImpl node, NodeConnectionOutbound connection) {
        synchronized (node.activeConnections) {
            node.activeConnections.add(connection);
        }
    }

    private static CacheReadResponse awaitReply(WitnessConnection sender, long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            final CacheReadResponse reply = sender.firstReadResponse();
            if (reply != null) {
                return reply;
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("no read reply within " + timeoutMs + " ms");
            }
            sleep(5L);
        }
    }

    /** The log must reach the given tail index (the flag-OFF submit lands on the executor). */
    private static void awaitTailIndex(RaftNodeImpl node, long index) {
        final long deadline = System.currentTimeMillis() + 10_000L;
        while (node.logs.getCurrentTermIndex().getIndex() < index) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("the read entry never landed in the log (tail: "
                        + node.logs.getCurrentTermIndex() + ")");
            }
            sleep(5L);
        }
    }

    /** A round future must COMPLETE (the contract), so a failure to get one is a test error. */
    private static Boolean awaitResult(java.util.concurrent.CompletableFuture<Boolean> result) {
        try {
            return result.get(AWAIT_MS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted waiting for the round future", e);
        } catch (Exception e) {
            throw new AssertionError("the round future must never complete exceptionally, got: " + e, e);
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

    // A1 — the flag's default, and the flag-OFF zero-behavior-change claim

    @Test
    void flagPlumbing_defaultsOn_andRoundTrips() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNode node = raftManager.newNode("node", new NodeAddress("node-addr"));
            assertTrue(node.readIndex(),
                    "the read-index flag must default ON (the A4 gate, spec §6, passed)");
            node.setReadIndex(false);
            assertFalse(node.readIndex(), "setReadIndex(false) must opt the flag out");
            node.setReadIndex(true);
            assertTrue(node.readIndex(), "setReadIndex(true) must enable the flag again");
        }
    }

    @Test
    void flagExplicitlyOff_theReadEntryPathIsUnchanged() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
            try {
                // The read-index flag is ON by default (the A4 gate, spec §6, passed); this
                // test pins the OPT-OUT path, so the flag is set explicitly OFF.
                node.setReadIndex(false);
                // A state-machine view is installed, but the flag-OFF path must NOT use it —
                // the read resolves through the log (JEPSEN.md §6), exactly as before.
                node.setCacheReader(key -> new KeyDataOutput(key, Map.of("f", new byte[]{1}), 1L));

                final WitnessConnection client = new WitnessConnection(null, true);
                node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                // THE PIN: the flag-OFF path submits the read entry to the commit log —
                // exactly one entry, and it is the read-only entry.
                awaitTailIndex(node, 1L);
                final List<RaftLog<?>> entries = node.logs.getLogRange(TermIndex.EPOCH, 10);
                assertEquals(1, entries.size(), "the flag-OFF read must submit exactly one log entry");
                assertTrue(entries.get(0).getEntry() instanceof KeyDataReadInput,
                        "the submitted entry must be the read-only entry, got: " + entries.get(0).getEntry());

                // ...and it is NOT yet answered (the entry cannot reach a majority in this
                // harness — no live witness): no premature serve, no reply at all.
                sleep(250L);
                assertNull(client.firstReadResponse(),
                        "the flag-OFF read must not reply before its entry commits (no local-state serve on this path)");
            } finally {
                closeCurrent(node);
            }
        }
    }

    // A1 — flag ON: the confirmation round + the local-state serve

    @Test
    void flagOn_freshWitnessQuorum_servesFoundFromLocalState_andConsumesNoLogIndex() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
            try {
                node.setReadIndex(true);
                final KeyDataOutput value = new KeyDataOutput("k", Map.of("f", new byte[]{1}), 7L);
                node.setCacheReader(key -> "k".equals(key) ? value : null);

                // One live witness at/above the committed bar, acking on the heartbeat cadence
                // (fresh): with the leader, that is the majority (2 of 2).
                final WitnessConnection witness = new WitnessConnection("peerA", true);
                witness.setVerified(new TermIndex(TERM, 3L));
                addConnection(node, witness);

                final WitnessConnection client = new WitnessConnection(null, true);
                node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus(),
                        "a confirmed read is served — not failed (got " + reply.getStatus() + ")");
                assertTrue(reply.isFound());
                assertEquals(value, reply.getValue(), "the served value is the leader's local committed state");
                // spec §5.6: the read consumed NO log index — no entry was submitted at all.
                assertTrue(node.logs.getLogRange(TermIndex.EPOCH, 10).isEmpty(),
                        "a read-index serve must not submit a read entry to the log");
            } finally {
                closeCurrent(node);
            }
        }
    }

    @Test
    void flagOn_freshWitnessQuorum_missIsServedAsNotFound() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
            try {
                node.setReadIndex(true);
                node.setCacheReader(key -> null); // the key is not in the committed state
                final WitnessConnection witness = new WitnessConnection("peerA", true);
                witness.setVerified(new TermIndex(TERM, 3L));
                addConnection(node, witness);

                final WitnessConnection client = new WitnessConnection(null, true);
                node.currentReceiver().onCacheRead(client, new CacheReadRequest("missing"));

                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus(), "a confirmed miss is a normal answer, not a failure");
                assertFalse(reply.isFound());
                assertNull(reply.getValue());
                assertTrue(node.logs.getLogRange(TermIndex.EPOCH, 10).isEmpty(),
                        "a read-index serve (found or not) must not touch the log");
            } finally {
                closeCurrent(node);
            }
        }
    }

    @Test
    void flagOn_singleNodeCluster_leaderAloneIsTheMajority_andConfirms() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager); // 0 registered peers → majority 1
            try {
                node.setReadIndex(true);
                final KeyDataOutput value = new KeyDataOutput("k", Map.of("f", new byte[]{1}), 7L);
                node.setCacheReader(key -> "k".equals(key) ? value : null);

                final WitnessConnection client = new WitnessConnection(null, true);
                node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus(),
                        "a single-node cluster's leader IS the majority — the read confirms with no witness (got "
                                + reply.getStatus() + ")");
                assertTrue(reply.isFound());
                assertEquals(value, reply.getValue());
                assertTrue(node.logs.getLogRange(TermIndex.EPOCH, 10).isEmpty());
            } finally {
                closeCurrent(node);
            }
        }
    }

    @Test
    void flagOn_nullReader_failsClosed_notLeader_neverFabricatesAMiss() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager); // single-node: the round WOULD confirm
            try {
                node.setReadIndex(true);
                assertNull(node.cacheReader(), "sanity: the state-machine view really is absent");

                final WitnessConnection client = new WitnessConnection(null, true);
                node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertTrue(reply.isNotLeader(),
                        "no reader installed: fail the retryable shape, never a fabricated miss (got "
                                + reply.getStatus() + ")");
                assertFalse(reply.isFound());
                assertNull(reply.getValue());
            } finally {
                closeCurrent(node);
            }
        }
    }

    private static CacheKeysResponse awaitKeysReply(WitnessConnection sender, long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            final CacheKeysResponse reply = sender.firstKeysResponse();
            if (reply != null) {
                return reply;
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("no KEYS reply within " + timeoutMs + " ms");
            }
            sleep(5L);
        }
    }

    private static CacheScanResponse awaitScanReply(WitnessConnection sender, long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            final CacheScanResponse reply = sender.firstScanResponse();
            if (reply != null) {
                return reply;
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("no SCAN reply within " + timeoutMs + " ms");
            }
            sleep(5L);
        }
    }

    private static CacheTtlResponse awaitTtlReply(WitnessConnection sender, long timeoutMs) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            final CacheTtlResponse reply = sender.firstTtlResponse();
            if (reply != null) {
                return reply;
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("no TTL reply within " + timeoutMs + " ms");
            }
            sleep(5L);
        }
    }

    @Test
    void flagOn_freshWitnessQuorum_keysScanAndTtlServeAndConsumeNoLogIndex() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
            try {
                node.setReadIndex(true);
                final List<String> live = List.of("a", "b", "c");
                node.setCacheKeyScanner(query -> {
                    final int from = Integer.parseInt(query.cursor());
                    final int to = Math.min(live.size(), from + query.count());
                    return new KeyScanPage(live.subList(from, to), to >= live.size() ? "0" : String.valueOf(to));
                });
                node.setCacheTtlReader(key -> 1234L);

                final WitnessConnection witness = new WitnessConnection("peerA", true);
                witness.setVerified(new TermIndex(TERM, 3L));
                addConnection(node, witness);

                final WitnessConnection client = new WitnessConnection(null, true);
                node.currentReceiver().onCacheKeys(client, new CacheKeysRequest("*"));
                final CacheKeysResponse keys = awaitKeysReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, keys.getStatus());
                assertEquals(live, keys.getKeys());

                node.currentReceiver().onCacheScan(client, new CacheScanRequest("0", "*", 2));
                final CacheScanResponse first = awaitScanReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, first.getStatus());
                assertEquals(List.of("a", "b"), first.getKeys());
                assertEquals("2", first.getNextCursor());
                node.currentReceiver().onCacheScan(client, new CacheScanRequest("2", "*", 2));
                // awaitScanReply returns the FIRST recorded reply, so poll for the
                // second recorded one directly.
                final CacheScanResponse last;
                {
                    long deadline = System.currentTimeMillis() + AWAIT_MS;
                    CacheScanResponse found = null;
                    while (System.currentTimeMillis() < deadline) {
                        synchronized (client.scanResponses) {
                            if (client.scanResponses.size() >= 2) {
                                found = client.scanResponses.get(1);
                                break;
                            }
                        }
                        sleep(5L);
                    }
                    if (found == null) {
                        throw new AssertionError("no second SCAN reply within " + AWAIT_MS + " ms");
                    }
                    last = found;
                }
                assertEquals(CacheStatus.OK, last.getStatus());
                assertEquals(List.of("c"), last.getKeys());
                assertEquals("0", last.getNextCursor());

                node.currentReceiver().onCacheTtl(client, new CacheTtlRequest("a"));
                final CacheTtlResponse ttl = awaitTtlReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, ttl.getStatus());
                assertEquals(1234L, ttl.getRemainingMillis());
                assertTrue(node.logs.getLogRange(TermIndex.EPOCH, 10).isEmpty(),
                        "KEYS/SCAN/TTL are read-index serves: no log entry is consumed");
            } finally {
                closeCurrent(node);
            }
        }
    }

    @Test
    void flagOn_noQuorum_keysScanAndTtlFailClosedNotLeader() {
        final long saved = RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS;
        RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = SHORT_CONFIRM_TIMEOUT_MS;
        try {
            try (final PassThruMiddleware middleware = new PassThruMiddleware();
                 final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
                final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
                try {
                    node.setReadIndex(true);
                    node.setCacheKeyScanner(query -> new KeyScanPage(List.of("a"), "0"));
                    node.setCacheTtlReader(key -> 1234L);
                    // No witnesses at all: the confirmation round cannot confirm.
                    final WitnessConnection client = new WitnessConnection(null, true);
                    node.currentReceiver().onCacheKeys(client, new CacheKeysRequest("*"));
                    final CacheKeysResponse keys = awaitKeysReply(client, AWAIT_MS);
                    assertTrue(keys.isNotLeader(), "unconfirmed KEYS must fail NOT_LEADER, never serve");
                    assertTrue(keys.getKeys().isEmpty());

                    node.currentReceiver().onCacheScan(client, new CacheScanRequest("0", "*", 10));
                    final CacheScanResponse scan = awaitScanReply(client, AWAIT_MS);
                    assertTrue(scan.isNotLeader(), "unconfirmed SCAN must fail NOT_LEADER, never serve");
                    assertTrue(scan.getKeys().isEmpty());

                    node.currentReceiver().onCacheTtl(client, new CacheTtlRequest("a"));
                    final CacheTtlResponse ttl = awaitTtlReply(client, AWAIT_MS);
                    assertTrue(ttl.isNotLeader(), "unconfirmed TTL must fail NOT_LEADER, never serve");
                } finally {
                    closeCurrent(node);
                }
            }
        } finally {
            RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = saved;
        }
    }

    // A2 — serve-from-local, end-to-end: read-your-own-write + the §5.4 ordering

    @Test
    void flagOn_readYourOwnWrite_ackedPutIsVisibleToASubsequentGet() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
            try {
                node.setReadIndex(true);
                // The leader's committed state (its PartitionMap view): starts EMPTY — the
                // key has not been written yet.
                final Map<String, KeyDataOutput> committed = new HashMap<>();
                node.setCacheReader(committed::get);

                final WitnessConnection witness = new WitnessConnection("peerA", true);
                addConnection(node, witness);

                // THE ACKED PUT (spec §6/A2 pin 1): the write is appended, the witness
                // success-acks it → it commits (the bar advances past it), and the commit →
                // synchronous apply step updates the committed state. The put's index is (1,1).
                node.logs.appendLog(TERM, "put-entry"); // tail (1,1)
                final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
                leader.onAcknowledgeEntries(witness, new AcknowledgeEntries(TERM, true, ti(TERM, 1)));
                assertEquals(new TermIndex(TERM, 1L), node.logs.getCommittedTermIndex(),
                        "sanity: the acked put is committed — the round's bar is now past the epoch");
                final KeyDataOutput value = new KeyDataOutput("k", Map.of("f", new byte[]{9}), 42L);
                committed.put("k", value); // the apply step (commit → synchronous apply on the executor)

                // THE SUBSEQUENT GET (flag ON): the round's bar is the committed position
                // (past the put); the witness is verified at/above it and fresh-acked → the
                // round CONFIRMS; the serve samples the CURRENT committed state → the put.
                final WitnessConnection client = new WitnessConnection(null, true);
                node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus(),
                        "read-your-own-write: the acked put must be readable (got " + reply.getStatus() + ")");
                assertTrue(reply.isFound());
                assertEquals(value, reply.getValue(),
                        "read-your-own-write: the get must serve the value the acked put wrote");
                // The read consumed NO additional log index: the tail is still the put's
                // index (1), not a second (read) entry — spec §5.6.
                assertEquals(1L, node.logs.getCurrentTermIndex().getIndex(),
                        "the flag-ON read must not append a read entry — the tail stays at the put's index");
            } finally {
                closeCurrent(node);
            }
        }
    }

    @Test
    void flagOn_ordering_writeCommittedBeforeTheRound_servesTheNewValue_notAStalePin() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
            try {
                node.setReadIndex(true);
                // THE RESIDUAL SHAPE (spec §1.4/§5.4): with reads-via-Raft the read's value
                // was pinned at its commit INDEX, so a write that committed after the read
                // entry but acked before the read's reply broke linearizability. The key
                // therefore STARTS with an older committed value…
                final KeyDataOutput stale = new KeyDataOutput("k", Map.of("f", new byte[]{1}), 1L);
                final Map<String, KeyDataOutput> committed = new HashMap<>(Map.of("k", stale));
                node.setCacheReader(committed::get);

                final WitnessConnection witness = new WitnessConnection("peerA", true);
                addConnection(node, witness);

                // …and a NEWER write commits and applies, overwriting it (index (1,1)).
                node.logs.appendLog(TERM, "put-2"); // tail (1,1)
                final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
                leader.onAcknowledgeEntries(witness, new AcknowledgeEntries(TERM, true, ti(TERM, 1)));
                assertEquals(new TermIndex(TERM, 1L), node.logs.getCommittedTermIndex(),
                        "sanity: the newer write is committed (the bar is past it)");
                final KeyDataOutput fresh = new KeyDataOutput("k", Map.of("f", new byte[]{2}), 2L);
                committed.put("k", fresh); // the apply step overwrites the key

                // THE READ (flag ON), whose round confirms AFTER the write's commit: the
                // serve samples the CURRENT committed state (spec §5.2) — an atomic step on
                // the node executor serialized against the write's commit→apply→notify — so
                // it serves the NEW value, not the stale pin. Either interleaving is
                // WGL-legal by construction; this is the unit-level form of the A4 gate.
                final WitnessConnection client = new WitnessConnection(null, true);
                node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                assertEquals(CacheStatus.OK, reply.getStatus());
                assertTrue(reply.isFound());
                assertEquals(fresh, reply.getValue(),
                        "a read confirmed after the write's commit must serve the NEW value, not the stale pin");
                assertTrue(stale != reply.getValue(), "the served value must be the newer one, not the pre-write value");
            } finally {
                closeCurrent(node);
            }
        }
    }

    // A1 — flag ON: the round's failure shape (spec §5.3), one pin per exclusion term

    @Test
    void flagOn_ghost_ackBeforeRoundStart_cannotConfirm_failsNotLeader() {
        final long saved = RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS;
        RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = SHORT_CONFIRM_TIMEOUT_MS;
        try {
            try (final PassThruMiddleware middleware = new PassThruMiddleware();
                 final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
                final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
                try {
                    node.setReadIndex(true);
                    node.setCacheReader(key -> new KeyDataOutput(key, Map.of("f", new byte[]{1}), 1L));

                    // THE GHOST (spec §4.1): acked 50 ms ago — inside the commit-witness
                    // window (200 ms) and the not-live period (5 s), so every liveness gate
                    // the commit path uses still calls it a live witness; its verified
                    // position is at/above the bar too. But its last ack PREDATES the round:
                    // the peer has since gone elsewhere (voted for a higher-term leader, or
                    // partitioned), and no post-roundStart ack will ever arrive for THIS
                    // leader. A lease (spec §4) would have served off exactly this stamp; the
                    // round's freshness term is what refuses it.
                    final WitnessConnection ghost = new WitnessConnection("peerA", false);
                    ghost.setVerified(new TermIndex(TERM, 3L));
                    ghost.stampAck(Instant.now().minusMillis(50));
                    addConnection(node, ghost);

                    final WitnessConnection client = new WitnessConnection(null, true);
                    node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                    final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                    assertTrue(reply.isNotLeader(),
                            "a ghost-acked quorum must not confirm — the read fails (got " + reply.getStatus() + ")");
                    assertFalse(reply.isFound());
                    assertNull(reply.getValue(), "a failed read serves nothing — never the local value");
                } finally {
                    closeCurrent(node);
                }
            }
        } finally {
            RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = saved;
        }
    }

    @Test
    void flagOn_deadWitness_isExcluded_failsNotLeader() {
        final long saved = RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS;
        RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = SHORT_CONFIRM_TIMEOUT_MS;
        try {
            try (final PassThruMiddleware middleware = new PassThruMiddleware();
                 final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
                final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
                try {
                    node.setReadIndex(true);
                    node.setCacheReader(key -> new KeyDataOutput(key, Map.of("f", new byte[]{1}), 1L));

                    // The bug-#2 premise: a DEAD transport's retained position is unbacked —
                    // its verified index and (even) its ack stamp say nothing about the
                    // cluster NOW. Fresh-acked and verified, but dead: still excluded.
                    final WitnessConnection deadWitness = new WitnessConnection("peerA", true);
                    deadWitness.setVerified(new TermIndex(TERM, 3L));
                    deadWitness.markDead();
                    addConnection(node, deadWitness);

                    final WitnessConnection client = new WitnessConnection(null, true);
                    node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                    final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                    assertTrue(reply.isNotLeader(),
                            "a dead witness's retained position must not count — the read fails (got "
                                    + reply.getStatus() + ")");
                    assertFalse(reply.isFound());
                    assertNull(reply.getValue());
                } finally {
                    closeCurrent(node);
                }
            }
        } finally {
            RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = saved;
        }
    }

    @Test
    void flagOn_unboundClientLinks_areNotClusterMembers_failsNotLeader() {
        final long saved = RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS;
        RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = SHORT_CONFIRM_TIMEOUT_MS;
        try {
            try (final PassThruMiddleware middleware = new PassThruMiddleware();
                 final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
                final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
                try {
                    node.setReadIndex(true);
                    node.setCacheReader(key -> new KeyDataOutput(key, Map.of("f", new byte[]{1}), 1L));

                    // The B4 wire client's shape: an UNBOUND link (remoteNodeId == null) that
                    // is fresh-acked and verified by construction of the stub — but it is a
                    // client, not a cluster member, and must not count toward the majority
                    // (the null-id guard the commit quorum's witness list already scopes).
                    final WitnessConnection clientLink = new WitnessConnection(null, true);
                    clientLink.setVerified(new TermIndex(TERM, 3L));
                    addConnection(node, clientLink);

                    final WitnessConnection client = new WitnessConnection(null, true);
                    node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                    final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                    assertTrue(reply.isNotLeader(),
                            "unbound client links are not cluster members — the leader alone (1 of 2) fails (got "
                                    + reply.getStatus() + ")");
                    assertFalse(reply.isFound());
                    assertNull(reply.getValue());
                } finally {
                    closeCurrent(node);
                }
            }
        } finally {
            RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = saved;
        }
    }

    @Test
    void flagOn_freshAckWithoutVerifiedPosition_belowBar_failsNotLeader() {
        final long saved = RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS;
        RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = SHORT_CONFIRM_TIMEOUT_MS;
        try {
            try (final PassThruMiddleware middleware = new PassThruMiddleware();
                 final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
                final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
                try {
                    // (The node self-registers in its own topology — RaftNodeImpl ctor — so
                    // two registered peers mean identifiers {node, peerA, peerB} → majority
                    // 2 = the leader plus one witness.)
                    //
                    // First: push the committed bar ABOVE the epoch through the real commit
                    // path (success ack → verify → commit), so "below the bar" is a real
                    // position to be excluded.
                    final WitnessConnection counted = new WitnessConnection("peerA", true);
                    addConnection(node, counted);
                    node.logs.appendLog(TERM, "entry-1"); // tail (1,1)
                    final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();
                    leader.onAcknowledgeEntries(counted, new AcknowledgeEntries(TERM, true, ti(TERM, 1)));
                    assertEquals(new TermIndex(TERM, 1L), node.logs.getCommittedTermIndex(),
                            "sanity: the success ack committed (1,1) — the round's bar is now above the epoch");

                    // Then the REFUSAL shape (spec §1.5 / the WGL premise): a peer that
                    // refuses this leader's append — a follower that has since voted for a
                    // higher-term leader does exactly this. The refusal stamps FRESH
                    // liveness but verifies NOTHING: its verified position stays at the
                    // epoch, below the bar. The witness keeps its heartbeat-cadence liveness
                    // (freshAck) for the round's whole life, so the ONLY term that can
                    // exclude it is the verified one — which is what this pin isolates.
                    // The first witness goes dead so the refuser is the only counting
                    // candidate.
                    counted.markDead();
                    final WitnessConnection refuser = new WitnessConnection("peerB", true);
                    addConnection(node, refuser);
                    leader.onAcknowledgeEntries(refuser, new AcknowledgeEntries(TERM, false, ti(TERM, 99)));
                    assertEquals(TermIndex.EPOCH, refuser.getVerifiedMatchIndex(),
                            "sanity: the refusal verified NOTHING — its verified position is still at the epoch, below the bar");

                    node.setReadIndex(true);
                    node.setCacheReader(key -> new KeyDataOutput(key, Map.of("f", new byte[]{1}), 1L));
                    final WitnessConnection client = new WitnessConnection(null, true);
                    node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                    final CacheReadResponse reply = awaitReply(client, AWAIT_MS);
                    assertTrue(reply.isNotLeader(),
                            "a fresh-acked but UNVERIFIED witness (below the bar) must not count — the read fails (got "
                                    + reply.getStatus() + ")");
                    assertFalse(reply.isFound());
                    assertNull(reply.getValue());
                } finally {
                    closeCurrent(node);
                }
            }
        } finally {
            RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = saved;
        }
    }

    // A1 — flag ON: step-down mid-round settles the read (never strands it)

    @Test
    void flagOn_stepDownMidRound_settlesNotLeader_fromTheClose_notTheDeadline() {
        final long saved = RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS;
        // Deliberately FAR out: if the reply lands within 1.5 s, the settle came from the
        // step-down's close (the round's isTerminated failure), not from the deadline.
        RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = 2_000L;
        try {
            try (final PassThruMiddleware middleware = new PassThruMiddleware();
                 final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
                final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
                try {
                    node.setReadIndex(true);
                    node.setCacheReader(key -> new KeyDataOutput(key, Map.of("f", new byte[]{1}), 1L));

                    // No witnesses: the round is in flight, waiting for acks that will never
                    // come — the exact shape of a read in flight when the seat is taken.
                    final WitnessConnection client = new WitnessConnection(null, true);
                    node.currentReceiver().onCacheRead(client, new CacheReadRequest("k"));

                    // THE STEP-DOWN (the RaftNodeBehaviorLeaderStepDownTest shape): a
                    // legitimate higher-term vote from a bound voter with a tail ahead —
                    // the leader closes mid-round.
                    final WitnessConnection rival = new WitnessConnection("boundCandidate", true);
                    node.currentReceiver().onVoteRequest(rival,
                            new VoteRequest(TERM + 1, "boundCandidate", ti(TERM + 1, 1)));

                    assertEquals(NodeStates.FOLLOWER, stateOf(node),
                            "the bound higher-term vote must step the leader down to follower");
                    final VoteResponse vote = rival.firstVoteResponse();
                    assertNotNull(vote, "the legitimate voter must get exactly one reply");
                    assertTrue(vote.isVoteGranted(),
                            "the up-to-date rule must grant against the intact log");

                    // THE PIN: the in-flight read settles promptly with the retryable shape —
                    // NOT_LEADER, nothing served — so the client's rotation recovers it,
                    // exactly as on the reads-via-Raft path's failure.
                    final CacheReadResponse reply = awaitReply(client, 1_500L);
                    assertTrue(reply.isNotLeader(),
                            "a read in flight across a step-down must fail NOT_LEADER (got " + reply.getStatus() + ")");
                    assertFalse(reply.isFound());
                    assertNull(reply.getValue());
                } finally {
                    closeCurrent(node);
                }
            }
        } finally {
            RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = saved;
        }
    }

    // A1 — the round's future contract (the documented seam)

    @Test
    void confirmReadQuorum_completesTrueOnQuorum_andFalseAtDeadline_neverExceptionally() {
        final long saved = RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS;
        RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = SHORT_CONFIRM_TIMEOUT_MS;
        try {
            try (final PassThruMiddleware middleware = new PassThruMiddleware();
                 final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
                final RaftNodeImpl node = newLeader(middleware, raftManager, "peerA", "peerB");
                try {
                    final RaftNodeBehaviorLeader leader = (RaftNodeBehaviorLeader) node.currentReceiver();

                    // (a) A fresh-acked quorum at/above the committed bar → true.
                    final WitnessConnection witness = new WitnessConnection("peerA", true);
                    witness.setVerified(new TermIndex(TERM, 3L));
                    addConnection(node, witness);
                    assertTrue(awaitResult(leader.confirmReadQuorum(Instant.now())),
                            "a fresh-acked quorum at/above the bar must confirm (true)");

                    // (b) No quorum (the witness goes dead) → false at the deadline — the
                    //     future contract: it completes, it never completes exceptionally.
                    witness.markDead();
                    assertFalse(awaitResult(leader.confirmReadQuorum(Instant.now())),
                            "without a quorum the future must complete FALSE at the deadline, never exceptionally");
                } finally {
                    closeCurrent(node);
                }
            }
        } finally {
            RaftNodeBehaviorLeader.READ_CONFIRM_TIMEOUT_MS = saved;
        }
    }

    // The witness stub

    /**
     * A witness / voter / client connection whose transport liveness and witness state are
     * under the test's control: the round's three witness terms ({@link #isDead()},
     * {@link #getVerifiedMatchIndex()}, {@link #getLastEntriesAcknowledged()}) are driven
     * per test, and every setter is a SAFE RECORDER — the leader's heartbeat send-pass and
     * ack paths call them on the node executor, and a throwing stub would kill that thread.
     *
     * <p>{@code freshAck} models the production shape the round waits for: a live follower
     * acking on the 50 ms heartbeat cadence, so its last ack is, to within a tick, "now" —
     * always after the round's start. A non-fresh witness carries a FIXED stamp set by the
     * test (the ghost shape: acked, but before the round began).
     */
    private static final class WitnessConnection implements NodeConnectionOutbound {
        private final String remoteNodeId;
        private final boolean freshAck;
        private volatile boolean dead = false;
        private volatile TermIndex verified = TermIndex.EPOCH;
        private volatile Instant fixedAck = Instant.EPOCH;
        private volatile Instant lastSent = Instant.EPOCH;
        private volatile TermIndex tail = new TermIndex(TERM, 5L);
        private final List<CacheReadResponse> readResponses = new ArrayList<>();
        private final List<CacheKeysResponse> keysResponses = new ArrayList<>();
        private final List<CacheScanResponse> scanResponses = new ArrayList<>();
        private final List<CacheTtlResponse> ttlResponses = new ArrayList<>();
        private final List<VoteResponse> voteResponses = new ArrayList<>();

        WitnessConnection(String remoteNodeId, boolean freshAck) {
            this.remoteNodeId = remoteNodeId;
            this.freshAck = freshAck;
        }

        void markDead() {
            this.dead = true;
        }

        void setVerified(TermIndex verified) {
            this.verified = verified;
        }

        void stampAck(Instant stamp) {
            this.fixedAck = stamp;
        }

        CacheReadResponse firstReadResponse() {
            synchronized (readResponses) {
                return readResponses.isEmpty() ? null : readResponses.get(0);
            }
        }

        CacheKeysResponse firstKeysResponse() {
            synchronized (keysResponses) {
                return keysResponses.isEmpty() ? null : keysResponses.get(0);
            }
        }

        CacheScanResponse firstScanResponse() {
            synchronized (scanResponses) {
                return scanResponses.isEmpty() ? null : scanResponses.get(0);
            }
        }

        CacheTtlResponse firstTtlResponse() {
            synchronized (ttlResponses) {
                return ttlResponses.isEmpty() ? null : ttlResponses.get(0);
            }
        }

        VoteResponse firstVoteResponse() {
            synchronized (voteResponses) {
                return voteResponses.isEmpty() ? null : voteResponses.get(0);
            }
        }

        // -- NodeCommunicationSender: the send surface the leader's loops call.

        @Override
        public void sendIntroduction(Introduction introduction) {
        }

        @Override
        public void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology) {
        }

        @Override
        public CompletableFuture<StateResponse> sendStateRequest(StateRequest stateRequest) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void sendStateResponse(StateResponse stateResponse) {
        }

        @Override
        public void sendVoteRequest(VoteRequest voteRequest) {
        }

        @Override
        public void sendVoteResponse(VoteResponse voteResponse) {
            synchronized (voteResponses) {
                voteResponses.add(voteResponse);
            }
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
        }

        @Override
        public void sendCacheReadResponse(CacheReadResponse response) {
            synchronized (readResponses) {
                readResponses.add(response);
            }
        }

        @Override
        public void sendCacheTtlResponse(CacheTtlResponse response) {
            synchronized (ttlResponses) {
                ttlResponses.add(response);
            }
        }

        @Override
        public void sendCacheKeysResponse(CacheKeysResponse response) {
            synchronized (keysResponses) {
                keysResponses.add(response);
            }
        }

        @Override
        public void sendCacheScanResponse(CacheScanResponse response) {
            synchronized (scanResponses) {
                scanResponses.add(response);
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
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void sendLogFetchResponse(LogFetchResponse response) {
        }

        // -- NodeCommunicationState: the witness/liveness seams the round reads.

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
            return new NodeAddress("witness-" + remoteNodeId);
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
            return lastSent;
        }

        @Override
        public void setLastEntriesSent(Instant lastEntriesSent) {
            this.lastSent = lastEntriesSent;
        }

        @Override
        public Instant getLastEntriesAcknowledged() {
            return freshAck ? Instant.now() : fixedAck;
        }

        @Override
        public void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged) {
            if (!freshAck) {
                this.fixedAck = lastEntriesAcknowledged;
            }
        }

        @Override
        public boolean isDead() {
            return dead;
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
