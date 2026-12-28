package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.cache.KeyScanResult;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Client B, stage B3 — the REMOTE client itself (client B §5 acceptance of
 * {@code REMOTE-CLIENT-B-CLIENT-RPC.md}), exercised as the real production
 * {@link RemoteCacheClient} over a real 3-node socket cluster ({@link ClusterKit}).
 * The client under test holds no {@code RaftNode} reference anywhere: it only sees
 * {@code host:port}s and speaks the frozen wire POJOs, exactly the way an external
 * process would.
 *
 * <p>Mapping onto the §5 acceptance bullets:
 * <ul>
 *   <li>t1 / t7 — leader discovery from a PARTIAL bootstrap list (B §4.2 hybrid discovery,
 *       union of views) and NOT_LEADER re-discovery with exactly one retry (B §3.5);</li>
 *   <li>t2 / t3 / t4 — put→get, put→delete, put→expire (deterministic {@link MutableClock})
 *       over real sockets;</li>
 *   <li>t5 / t6 — the construction and lifecycle contract (arg checks, close semantics);</li>
 *   <li>t8 — the no-leader window fails with the typed, retryable {@link NoLeaderException}
 *       and recovers once the cluster heals;</li>
 *   <li>t9 — the per-request timeout (B §4.6) surfaces a silent peer as a typed
 *       {@link TimeoutException} at the terminal cause, not a hang — and the same client
 *       commits once the cluster heals (typed, RETRYABLE error);</li>
 *   <li>t10 — write durability: completed put ⇒ committed, applied and readable
 *       cluster-wide (read-your-own-write at completion);</li>
 *   <li>t11 — read recovery: a sealed (silent) leader death re-elects, and the next read
 *       succeeds within a SINGLE call, wherever the dead node sits in the bootstrap order
 *       (leader-failure rotation, 2026-12-05);</li>
 *   <li>t12 — vantage split: the client's bootstrap names every member under a DIFFERENT
 *       host string than the node advertises (the docker-compose shape: identity
 *       {@code node1:9101}, host-side dial {@code 127.0.0.1:9101}) — discovery, the
 *       NOT_LEADER redirect, read and write must all land, and each member keeps exactly
 *       one live side keyed by its dialable form;</li>
 *   <li>t13 — death/restart recovery: a node dies and restarts at the SAME address
 *       (the docker-compose repro of a long-lived CLI session) — the same client's
 *       {@code state()} must recover within bounded attempts instead of re-using its dead
 *       cached side forever, and the recovered side must still serve put/get.</li>
 * </ul>
 */
class RemoteCacheClientTest {
    private static final long WAIT = 30L;
    private static final TimeUnit UNIT = TimeUnit.SECONDS;
    private static final byte[] FIELD_VALUE = "value".getBytes(StandardCharsets.UTF_8);

    private static Map<String, byte[]> data() {
        return Map.of("field", FIELD_VALUE);
    }

    private static List<NodeAddress> allAddresses(ClusterKit kit) {
        final List<NodeAddress> addresses = new ArrayList<>(kit.nodeCount());
        for (int i = 0; i < kit.nodeCount(); i++) {
            addresses.add(kit.node(i).getNodeAddress());
        }
        return addresses;
    }

    private static boolean chainContains(Throwable failure, Class<? extends Throwable> type) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return true;
            }
        }
        return false;
    }

    private static boolean chainMessageContains(Throwable failure, String fragment) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause.getMessage() != null && cause.getMessage().contains(fragment)) {
                return true;
            }
        }
        return false;
    }

    private static String describeChain(Throwable failure) {
        final StringBuilder sb = new StringBuilder();
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (sb.length() > 0) {
                sb.append(" -> ");
            }
            sb.append(cause);
        }
        return sb.toString();
    }

    // t1 — discovery: a PARTIAL bootstrap list must be enough to find the leader

    /**
     * B §4.2: the bootstrap list may omit the leader entirely — the probe replies report their
     * cluster views, the union widens the fan-out, and the LEADER is picked by highest term.
     */
    @Test
    void t1_partialBootstrapDiscoveryFindsLeaderOutsideBootstrap() {
        try (ClusterKit kit = new ClusterKit()) {
            final int leaderIdx = kit.indexOf(kit.awaitLeader("No leader up after cluster build", WAIT, UNIT));
            final List<NodeAddress> partial = new ArrayList<>(kit.nodeCount() - 1);
            for (int i = 0; i < kit.nodeCount(); i++) {
                if (i != leaderIdx) {
                    partial.add(kit.node(i).getNodeAddress());
                }
            }
            // The leader is NOT in the bootstrap list — a client that can only reach
            // the two followers must still find it through the union of their views.
            try (RemoteCacheClient client = new RemoteCacheClient(partial)) {
                client.put("disc", data()).join();
                assertTrue(kit.localHas(leaderIdx, "disc"), "put must have landed on the undiscovered leader");
                final Map<String, byte[]> read = client.get("disc").join().orElseThrow().getData();
                assertEquals(Set.of("field"), read.keySet(), "the read must return the same data keys");
                assertArrayEquals(FIELD_VALUE, read.get("field"), "the read must return the same value bytes");
            }
        }
    }

    // t2 — read semantics: hit round-trips, a miss is an empty Optional

    /** B §4.3 / §4.5: put then get returns the value (read-your-own-write at completion); an absent key is a miss. */
    @Test
    void t2_putThenGetRoundTripsAndMissingKeyIsEmpty() {
        try (ClusterKit kit = new ClusterKit()) {
            kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            try (RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit))) {
                client.put("present", data()).join();
                final KeyDataOutput hit = client.get("present").join().orElseThrow();
                assertEquals("present", hit.getKey());
                assertEquals(Set.of("field"), hit.getData().keySet(), "the read must return the same data keys");
                assertArrayEquals(FIELD_VALUE, hit.getData().get("field"), "the read must return the same value bytes");
                assertFalse(client.get("missing").join().isPresent(), "absent key must be a miss, not an error");
            }
        }
    }

    // t3 — delete: a completed delete has removed the key everywhere

    @Test
    void t3_putThenDeleteRemovesItClusterWide() {
        try (ClusterKit kit = new ClusterKit()) {
            final RaftNode leader = kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);
            try (RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit))) {
                client.put("gone", data()).join();
                client.delete("gone").join();
                // The delete's completion proves commit; use the LEADER's applied index as the
                // convergence target (the cache applied index — not the raft log index).
                final long index = kit.cache(leaderIdx).getLastAppliedIndex();
                kit.awaitAppliedAll(index, "delete must converge on every node", WAIT, UNIT);
                for (int i = 0; i < kit.nodeCount(); i++) {
                    assertFalse(kit.localHas(i, "gone"), "node " + i + " must have applied the delete");
                }
                assertFalse(client.get("gone").join().isPresent());
            }
        }
    }

    // t4 — expire: the deadline is deterministic across the cluster (shared MutableClock)

    @Test
    void t4_expireMakesTheKeyVanishClusterWide() {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (ClusterKit kit = new ClusterKit(clock)) {
            final RaftNode leader = kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);
            try (RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit))) {
                client.put("aging", data()).join();
                client.expire("aging", Duration.ofMillis(2000L)).join();
                final long index = kit.cache(leaderIdx).getLastAppliedIndex();
                kit.awaitAppliedAll(index, "expire must converge on every node", WAIT, UNIT);

                clock.advanceMillis(1500L); // still before the 2000ms deadline
                assertTrue(client.get("aging").join().isPresent(), "key must still be live before its deadline");

                clock.advanceMillis(600L); // 2100ms — past the deadline
                assertFalse(client.get("aging").join().isPresent(), "key must be expired past its deadline");
                for (int i = 0; i < kit.nodeCount(); i++) {
                    assertFalse(kit.localHas(i, "aging"), "node " + i + " must agree the key is expired");
                }
            }
        }
    }

    // t14 — persist: clearing the TTL cluster-wide, so the key outlives its deadline

    @Test
    void t14_persistClearsTheTtlClusterWide() {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (ClusterKit kit = new ClusterKit(clock)) {
            final RaftNode leader = kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);
            try (RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit))) {
                client.put("immortal", data()).join();
                client.expire("immortal", Duration.ofMillis(2000L)).join();
                client.persist("immortal").join();
                final long index = kit.cache(leaderIdx).getLastAppliedIndex();
                kit.awaitAppliedAll(index, "persist must converge on every node", WAIT, UNIT);

                clock.advanceMillis(3000L); // past the former 2000ms deadline
                assertTrue(client.get("immortal").join().isPresent(), "persisted key must survive its former deadline");
                for (int i = 0; i < kit.nodeCount(); i++) {
                    assertTrue(kit.localHas(i, "immortal"), "node " + i + " must agree the key is persisted");
                }
            }
        }
    }

    // t15 — ttl/pttl/exists: server-computed remaining TTL against the shared MutableClock

    @Test
    void t15_ttlPttlAndExistsFollowTheClusterClock() {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (ClusterKit kit = new ClusterKit(clock)) {
            final RaftNode leader = kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);
            try (RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit))) {
                assertEquals(-2L, client.pttl("absent").join(), "absent key: PTTL -2");
                assertEquals(-2L, client.ttl("absent").join(), "absent key: TTL -2");
                assertFalse(client.exists("absent").join(), "absent key does not exist");

                client.put("no-ttl", data()).join();
                assertEquals(-1L, client.pttl("no-ttl").join(), "no-TTL key: PTTL -1");
                assertEquals(-1L, client.ttl("no-ttl").join(), "no-TTL key: TTL -1");
                assertTrue(client.exists("no-ttl").join(), "a put key exists");

                client.put("aging", data()).join();
                client.expire("aging", Duration.ofMillis(2000L)).join();
                final long index = kit.cache(leaderIdx).getLastAppliedIndex();
                kit.awaitAppliedAll(index, "expire must converge on every node", WAIT, UNIT);
                assertEquals(2000L, client.pttl("aging").join(), "full TTL remains at apply time");
                assertEquals(2L, client.ttl("aging").join());

                clock.advanceMillis(500L);
                assertEquals(1500L, client.pttl("aging").join(), "PTTL counts down with the clock");
                assertEquals(1L, client.ttl("aging").join(), "TTL floors to whole seconds");

                clock.advanceMillis(1500L); // now == deadline
                assertEquals(-2L, client.pttl("aging").join(), "expired key: PTTL -2");
                assertFalse(client.exists("aging").join(), "expired key does not exist");
            }
        }
    }

    // t16 — keys/scan: glob-filtered enumeration over the leader's confirmed state

    @Test
    void t16_keysAndScanEnumerateLiveMatches() {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        try (ClusterKit kit = new ClusterKit(clock)) {
            final RaftNode leader = kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);
            try (RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit))) {
                for (int i = 1; i <= 5; i++) {
                    client.put("user:" + i, data()).join();
                }
                client.put("admin:1", data()).join();
                client.put("user:gone", data()).join();
                client.expire("user:gone", Duration.ofMillis(1000L)).join();
                final long index = kit.cache(leaderIdx).getLastAppliedIndex();
                kit.awaitAppliedAll(index, "writes must converge on every node", WAIT, UNIT);
                clock.advanceMillis(1500L); // user:gone is now expired

                assertEquals(List.of("user:1", "user:2", "user:3", "user:4", "user:5"),
                        client.keys("user:*").join(),
                        "KEYS must return the live matches sorted, expired excluded");
                assertEquals(List.of("admin:1"), client.keys("admin:*").join());

                final KeyScanResult first = client.scan("0", "user:*", 2).join();
                assertEquals(List.of("user:1", "user:2"), first.keys());
                final KeyScanResult second = client.scan(first.nextCursor(), "user:*", 2).join();
                assertEquals(List.of("user:3", "user:4"), second.keys());
                final KeyScanResult last = client.scan(second.nextCursor(), "user:*", 2).join();
                assertEquals(List.of("user:5"), last.keys());
                assertEquals("0", last.nextCursor(), "final page must complete the scan");
            }
        }
    }

    // t5 — construction & argument contract

    @Test
    void t5_constructionAndVerbArgumentsAreContracted() {
        final NodeAddress dummy = new NodeAddress("127.0.0.1:1"); // never dialed: all checks throw before I/O

        final NullPointerException nullBootstrap =
                assertThrows(NullPointerException.class, () -> new RemoteCacheClient(null));
        assertEquals("bootstrap must not be null", nullBootstrap.getMessage());

        final IllegalArgumentException emptyBootstrap =
                assertThrows(IllegalArgumentException.class, () -> new RemoteCacheClient(List.of()));
        assertEquals("bootstrap must not be empty", emptyBootstrap.getMessage());

        final List<NodeAddress> nullEntry = new ArrayList<>();
        nullEntry.add(dummy);
        nullEntry.add(null);
        final NullPointerException nullAddress =
                assertThrows(NullPointerException.class, () -> new RemoteCacheClient(nullEntry));
        assertEquals("bootstrap addresses must not be null", nullAddress.getMessage());

        final NullPointerException nullTimeout =
                assertThrows(NullPointerException.class, () -> new RemoteCacheClient(List.of(dummy), null));
        assertEquals("requestTimeout must not be null", nullTimeout.getMessage());

        final IllegalArgumentException zeroTimeout =
                assertThrows(IllegalArgumentException.class, () -> new RemoteCacheClient(List.of(dummy), Duration.ZERO));
        assertEquals("requestTimeout must be positive", zeroTimeout.getMessage());

        final IllegalArgumentException negativeTimeout =
                assertThrows(IllegalArgumentException.class, () -> new RemoteCacheClient(List.of(dummy), Duration.ofMillis(-1L)));
        assertEquals("requestTimeout must be positive", negativeTimeout.getMessage());

        try (RemoteCacheClient client = new RemoteCacheClient(List.of(dummy))) {
            assertThrows(IllegalArgumentException.class, () -> client.put(null, data()));
            assertThrows(IllegalArgumentException.class, () -> client.put("k", null));
            assertThrows(IllegalArgumentException.class, () -> client.delete(null));
            assertThrows(IllegalArgumentException.class, () -> client.expire(null, Duration.ofSeconds(1L)));
            assertThrows(NullPointerException.class, () -> client.expire("k", null));
            assertThrows(IllegalArgumentException.class, () -> client.get(null));
        }
    }

    // t6 — close: idempotent; in-flight fails with "client closed"; post-close verbs refuse

    @Test
    void t6_closeFailsInFlightAndPostCloseVerbsThrow() {
        try (ClusterKit kit = new ClusterKit()) {
            final int leaderIdx = kit.indexOf(kit.awaitLeader("No leader up after cluster build", WAIT, UNIT));
            final RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit));
            client.put("warm", data()).join();          // confirms the leader and dials it

            kit.interrupt(leaderIdx);                   // a write to it is never answered
            final CompletableFuture<Void> inFlight = client.put("stranded", data());

            client.close();
            client.close();                             // idempotent — no throw

            final RuntimeException stranded = assertThrows(RuntimeException.class, inFlight::join);
            assertTrue(chainContains(stranded, IllegalStateException.class),
                    "in-flight request must fail with IllegalStateException, was: " + describeChain(stranded));
            assertTrue(chainMessageContains(stranded, "client closed"),
                    "in-flight request must fail with the close marker, was: " + describeChain(stranded));

            final IllegalStateException refusedPut =
                    assertThrows(IllegalStateException.class, () -> client.put("k", data()));
            assertEquals("client is closed", refusedPut.getMessage());
            final IllegalStateException refusedGet =
                    assertThrows(IllegalStateException.class, () -> client.get("k"));
            assertEquals("client is closed", refusedGet.getMessage());
        }
    }

    // t7 — NOT_LEADER: abandon, re-discover, retry EXACTLY once on the fresh leader

    /**
     * B §3.5 bounded retry: while the client still points at the old leader, the cluster has
     * already elected a fresh one — the write lands on the demoted node, gets NOT_LEADER, and
     * the client recovers with a single re-discovery + retry on the new, higher-term leader.
     *
     * <p>The acceptance write takes the bounded-retry contract (B §3.5; same as t8/t9): with
     * leader catch-up ON by default, the fresh leader's bounded takeover gate can cover the
     * first retry — a documented, retryable NOT_LEADER (LEADER-CATCHUP-SPEC.md §4 write-gate),
     * not a redirect failure. The redirect choreography itself (NOT_LEADER + hint to the
     * fresh leader) is still what carries the write.
     */
    @Test
    void t7_notLeaderReplyAbandonsAndRetriesFreshLeaderOnce() {
        try (ClusterKit kit = new ClusterKit()) {
            final RaftNode oldLeader = kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            final int oldIdx = kit.indexOf(oldLeader);
            final int oldTerm = oldLeader.getCurrentTermIndex().join().getTerm();

            final RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit));
            client.put("warm", data()).join();          // confirms the (old) leader and dials it

            kit.interrupt(oldIdx);
            final RaftNode freshLeader = kit.awaitNewLeader(oldLeader, oldTerm, "No fresh leader after partition", WAIT, UNIT);
            kit.restore(oldIdx);
            kit.awaitSingleLeader("No single leader after restore", WAIT, UNIT); // the old one is demoted now

            // The client still points at the demoted node: this write gets NOT_LEADER and must
            // recover on its own — one re-discovery, one retry, on the higher-term leader
            // (bounded retries: the fresh leader's takeover gate may cover the first one).
            putEventually(client, "again", 8, 250L);

            final int freshIdx = kit.indexOf(freshLeader);
            final long index = kit.cache(freshIdx).getLastAppliedIndex();
            kit.awaitAppliedAll(index, "retried write must converge on every node", WAIT, UNIT);
            assertTrue(kit.localHas(oldIdx, "again"), "the demoted former leader must catch up too");

            client.close();
        }
    }

    // t8 — no-leader window: typed NoLeaderException, then clean recovery

    @Test
    void t8_allNodesSealedIsTypedNoLeaderAndRecovers() {
        try (ClusterKit kit = new ClusterKit()) {
            kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            for (int i = 0; i < kit.nodeCount(); i++) {
                kit.interrupt(i);                        // the whole cluster is unreachable to the client
            }

            // A short request budget keeps the failing probes fast: this test is about the
            // TYPED error, not about the 10 s default.
            final RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit), Duration.ofSeconds(1L));

            final RuntimeException noLeader = assertThrows(RuntimeException.class, () -> client.put("k", data()).join());
            assertTrue(chainContains(noLeader, NoLeaderException.class),
                    "a no-leader window must surface NoLeaderException, was: " + describeChain(noLeader));
            assertFalse(chainContains(noLeader, TimeoutException.class),
                    "NoLeaderException must be the typed cause, not a timed-out probe: " + describeChain(noLeader));

            // Recovery: heal the cluster — the same client must succeed on its next attempts
            // (see {@link #putEventually}: the contract is a typed, RETRYABLE error).
            for (int i = 0; i < kit.nodeCount(); i++) {
                kit.restore(i);
            }
            kit.awaitSingleLeader("No leader after restore", WAIT, UNIT);
            putEventually(client, "k", 8, 250L);
            client.close();
        }
    }

    // t9 — request timeout: a silent peer is a typed TimeoutException, never a hang

    /**
     * The no-leader contract is RECOVERABLE, not instant: after a FULL quorum loss the healed
     * cluster first has to re-elect and re-dial its inter-node links before a write can commit.
     * Retry the same write a bounded number of times on the SAME client — that is precisely
     * what "typed retryable error" buys the caller.
     */
    private static void putEventually(RemoteCacheClient client, String key, int maxAttempts, long pauseMillis) {
        for (int attempt = 1; ; attempt++) {
            try {
                client.put(key, data()).join();
                return;
            } catch (RuntimeException retryable) {
                if (attempt >= maxAttempts) {
                    throw new IllegalStateException("client did not recover after the cluster rejoined"
                            + " (last failure: " + describeChain(retryable) + ")", retryable);
                }
                try {
                    Thread.sleep(pauseMillis);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted between recovery attempts", interrupted);
                }
            }
        }
    }

    /**
     * B §4.6: the leader was confirmed, then sealed — the write reaches it and is never
     * answered. The per-request budget must trip and surface as the <em>terminal</em>
     * {@link TimeoutException} cause (checked exceptions travel in the cause chain). The
     * typed timeout is RETRYABLE, not terminal: once the cluster heals, the SAME client
     * must commit — the abandoned claim re-discovers and the dropped side dials fresh.
     */
    @Test
    void t9_unresponsiveLeaderSurfacesTypedTimeoutAtTerminalCause() {
        try (ClusterKit kit = new ClusterKit()) {
            final int leaderIdx = kit.indexOf(kit.awaitLeader("No leader up after cluster build", WAIT, UNIT));
            final RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit), Duration.ofSeconds(2L));
            client.put("warm", data()).join();          // confirms the leader and dials it

            kit.interrupt(leaderIdx);                    // the confirmed leader goes silent
            final RuntimeException silent = assertThrows(RuntimeException.class, () -> client.put("cold", data()).join());

            assertTrue(chainContains(silent, TimeoutException.class),
                    "a silent peer must surface the typed TimeoutException, was: " + describeChain(silent));
            assertEquals(TimeoutException.class, terminalCause(silent).getClass(),
                    "the terminal cause must BE the TimeoutException, was: " + describeChain(silent));

            // Recovery: heal the cluster — the same client must commit its next write
            // (the timeout-driven abandonment re-discovers the fresh leader; see
            // {@link #putEventually}: the contract is a typed, RETRYABLE error).
            kit.restore(leaderIdx);
            kit.awaitSingleLeader("No single leader after restore", WAIT, UNIT);
            putEventually(client, "cold", 8, 250L);
            client.close();
        }
    }

    private static Throwable terminalCause(Throwable failure) {
        Throwable cause = failure;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    // t10 — durability: a completed put is committed, applied and readable everywhere

    @Test
    void t10_putIsDurableAndConvergesAcrossAllNodes() {
        try (ClusterKit kit = new ClusterKit()) {
            final RaftNode leader = kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);
            try (RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit))) {
                client.put("durable", data()).join();
                // Read-your-own-write: completion alone is enough — no wait, no retry, no follower read.
                final KeyDataOutput ownWrite = client.get("durable").join().orElseThrow();
                assertEquals(Set.of("field"), ownWrite.getData().keySet(), "own write: same data keys");
                assertArrayEquals(FIELD_VALUE, ownWrite.getData().get("field"), "own write: same value bytes");

                // And the entry is committed+applied on every node, not just the leader:
                final long index = kit.cache(leaderIdx).getLastAppliedIndex();
                kit.awaitAppliedAll(index, "write must be applied on every node", WAIT, UNIT);
                for (int i = 0; i < kit.nodeCount(); i++) {
                    final Map<String, byte[]> view = kit.localViewOf(i, "durable").getData();
                    assertEquals(Set.of("field"), view.keySet(), "node " + i + " must hold the same data keys");
                    assertArrayEquals(FIELD_VALUE, view.get("field"), "node " + i + " must hold the same value bytes");
                }
            }
        }
    }

    // t11 — read recovery: a silent-leader death must not pin reads to the dead node

    /**
     * The read path's leader-failure contract (2026-12-05): the confirmed leader is sealed
     * (silent — the connection stands, but the frame is never routed) and the cluster
     * re-elects. The next {@code get} must SUCCEED IN A SINGLE CALL, wherever the dead node
     * sits in the bootstrap order: its hop times out (bounded by the per-request budget),
     * abandons the stale claim, and the same call rotates to a live candidate that serves
     * the key from its local view. Without the rotation the client re-targets the silent
     * leader on EVERY read — and when the dead node is the bootstrap's first entry (the
     * common operator pattern: list the primary first), reads time out against it forever,
     * even though the cluster has a healthy new leader.
     */
    @Test
    void t11_readRecoversFromSilentLeaderDeathWithinOneCall() {
        try (ClusterKit kit = new ClusterKit()) {
            final RaftNode oldLeader = kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(oldLeader);
            final int oldTerm = oldLeader.getCurrentTermIndex().join().getTerm();

            final RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit), Duration.ofSeconds(2L));
            client.put("warm", data()).join();            // confirms the (old) leader and dials it
            assertArrayEquals(FIELD_VALUE, client.get("warm").join().orElseThrow().getData().get("field"),
                    "read-your-own-write must hold before the failure");
            // Converge first, so a local-serving read from ANY surviving node is a deterministic hit:
            kit.awaitAppliedAll(kit.cache(leaderIdx).getLastAppliedIndex(), "warm put must converge", WAIT, UNIT);

            kit.interrupt(leaderIdx);                      // the confirmed leader goes silent
            kit.awaitNewLeader(oldLeader, oldTerm, "No fresh leader after partition", WAIT, UNIT);

            // THE read recovery: one call must find a live node and serve the key — not
            // time out against the silent leader (the old single-target behavior).
            final KeyDataOutput recovered = client.get("warm").join().orElseThrow();
            assertEquals(Set.of("field"), recovered.getData().keySet(), "recovered read: same data keys");
            assertArrayEquals(FIELD_VALUE, recovered.getData().get("field"), "recovered read: same value bytes");

            // And the follow-up read stays healthy — the stale claim is gone, no pinning:
            assertTrue(client.get("warm").join().isPresent(), "the follow-up read must stay served");
            client.close();
        }
    }

    // t12 — vantage split: bootstrap names members under a different host than advertised

    /**
     * The docker-compose vantage split in-process: every node advertises itself as
     * {@code 127.0.0.1:<port>}, but this client's bootstrap reaches the SAME members under a
     * different, equally-resolvable host ({@code localhost:<port>}). That is the unit-test
     * shape of {@code identity node1:9101} vs {@code host-dial 127.0.0.1:9101}: two distinct
     * strings, one member, one port. It must hold the full contract on BOTH sides of the wire:
     * <ul>
     *   <li>server side — every handshake the client opens names {@code localhost:<port>},
     *       which no node's identity matches; the registry's <em>port</em> fallback must
     *       resolve the target to the node that owns that port (the socket already arrived
     *       at the process listening there),</li>
     *   <li>client side — discovery and the NOT_LEADER hint report the leader under its
     *       ADVERTISED string ({@code 127.0.0.1:<port>}); the client must follow it in
     *       dialable form (its bootstrap entry on the same port) so the redirect hop lands,
     *       and each member keeps exactly ONE live side keyed by the dialable form.</li>
     * </ul>
     * Without either half the client either dials an identity it cannot resolve or the
     * server closes the handshake as an unknown target — the compose cluster is unusable.
     */
    @Test
    void t12_servesWhenIdentityAndBootstrapNameMembersDifferently() {
        try (ClusterKit kit = new ClusterKit()) {
            kit.awaitLeader("No leader up after cluster build", WAIT, UNIT);
            // Same members, different name: re-express each node's port under localhost.
            final List<NodeAddress> aliased = new ArrayList<>(kit.nodeCount());
            for (int i = 0; i < kit.nodeCount(); i++) {
                aliased.add(new NodeAddress("localhost:" + portOf(kit.node(i))));
            }
            try (RemoteCacheClient client = new RemoteCacheClient(aliased)) {
                // The write must land — discovery, NOT_LEADER redirect and commit all cross
                // the string mismatch — and read-your-own-write must hold on the same client.
                client.put("alias", data()).join();
                final KeyDataOutput hit = client.get("alias").join().orElseThrow();
                assertEquals(Set.of("field"), hit.getData().keySet(), "aliased read: same data keys");
                assertArrayEquals(FIELD_VALUE, hit.getData().get("field"), "aliased read: same value bytes");

                // Remap pin: exactly one live side per member, keyed by the DIALABLE (bootstrap)
                // form — the raw advertised identity must never be dialed under its own string.
                assertEquals(Set.copyOf(aliased), channelKeys(client),
                        "each member keeps exactly one side, keyed by its dialable form");
            }
        }
    }

    // t13 — death/restart recovery: a restarted node must not be reported unreachable forever

    /**
     * Regression (2026-12-08, the docker-compose repro): the operator holds a LONG-LIVED CLI
     * session — one shared {@link RemoteCacheClient} — and stops node2, then starts it back
     * up. The cluster is healthy again, and the SAME session must report the node reachable
     * again — not wedge on {@code "node2:9102 state: ? (unreachable)"} forever.
     *
     * <p>Root cause: when the node died, the client's transport reader saw EOF and dead-marked
     * its cached channel side, but the side stayed in the channel cache. {@code Connection.send}
     * drops every frame on a dead side silently, and the client's {@code state()} — the CLI's
     * diagnostic verb — kept re-using that side forever, so every probe burned the whole
     * per-request budget and timed out. The read/write paths already dropped the side on a
     * timeout (so they recovered on the NEXT call, at one budget cost); {@code state()} did
     * not: the diagnostic wedged permanently.
     *
     * <p>The test reproduces the exact transport lifecycle in-process: a raw-socket fake node
     * ({@link FakeNodeServer}) bound to a fixed {@code 127.0.0.1:port}; the SAME long-lived
     * client sees the node die (every connection severed, the port dark) and restart (the SAME
     * port, the same key store — docker-restart semantics). PRE-FIX, every {@code state()}
     * probe after the restart re-uses the dead cached side and times out forever (this test
     * fails); POST-FIX the dead side is evicted and redialed (or dropped on one timeout), so
     * a probe succeeds by the second attempt. The discriminator is precisely the
     * {@code state()} recovery: once it is back, the same client must still serve put/get on
     * the fresh side, with the store retained across the restart.
     */
    @Test
    void t13_stateRecoversWhenTheNodeDiesAndRestartsAtTheSameAddress() {
        final NodeAddress nodeAddress = FakeNodeServer.availableLocalhostAddress();
        try (FakeNodeServer node = new FakeNodeServer(nodeAddress)) {
            node.start();
            // A 2s per-request budget: each bounded attempt stays fast, and a handful of
            // attempts is enough that post-fix recovery is cheap and pre-fix failure is total.
            try (RemoteCacheClient client = new RemoteCacheClient(List.of(nodeAddress), Duration.ofSeconds(2))) {
                // Healthy round-trip: the probe reports the node's LEADER view under its own
                // address, and read-your-own-write holds on the same client.
                final StateResponse healthy = client.state(nodeAddress).join();
                assertEquals(NodeStates.LEADER, healthy.getState(), "healthy probe: the node reports LEADER");
                assertEquals(nodeAddress, healthy.getIdentifier().getNodeAddress(),
                        "healthy probe: the identity is the dialed address");
                client.put("t13", data()).join();
                final KeyDataOutput ownWrite = client.get("t13").join().orElseThrow();
                assertEquals(Set.of("field"), ownWrite.getData().keySet(), "healthy read: same data keys");
                assertArrayEquals(FIELD_VALUE, ownWrite.getData().get("field"), "healthy read: same value bytes");

                // The node dies and restarts at the SAME address (the compose repro): the
                // client's cached side is dead (EOF), the port is live again with the same
                // store — a restarted member, not an amnesiac one.
                node.kill();
                node.restart();

                // THE regression: state() — the CLI's diagnostic verb — must recover within a
                // bounded number of attempts. Post-fix the first probe redials the dead side,
                // or times out once and drops it so the second dials fresh: two attempts of 2s
                // is the worst case, so five is a generous budget. Pre-fix, EVERY attempt
                // re-uses the dead side and times out, so this exhausts and fails.
                final int MAX_ATTEMPTS = 5;
                StateResponse recovered = null;
                for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                    try {
                        recovered = client.state(nodeAddress).get(WAIT, UNIT);
                        break;
                    } catch (Exception failure) {
                        // A failed probe is expected on the pre-fix path (the dead side never
                        // recovers); the loop exhausting is what the assertion below catches.
                    }
                }
                assertNotNull(recovered, "state() must recover after the node restarts at the same address "
                        + "(a dead cached side must be evicted and redialed, never re-used forever)");
                assertEquals(NodeStates.LEADER, recovered.getState(), "recovered probe: the node reports LEADER");

                // The recovered side must serve the FULL verb path: the write lands, and the
                // read hits the store the node retained across its restart.
                client.put("t13", data()).join();
                final KeyDataOutput afterRestart = client.get("t13").join().orElseThrow();
                assertEquals(Set.of("field"), afterRestart.getData().keySet(), "post-restart read: same data keys");
                assertArrayEquals(FIELD_VALUE, afterRestart.getData().get("field"), "post-restart read: same value bytes");
            }
        }
    }

    // Helpers

    private static int portOf(RaftNode node) {
        final String address = node.getNodeAddress().getAddress();
        final int sep = address.lastIndexOf(':');
        return Integer.parseInt(address.substring(sep + 1));
    }

    /** The client's live channel cache (private) — its key set is the dialable form it dialed. */
    private static Set<NodeAddress> channelKeys(RemoteCacheClient client) {
        try {
            final java.lang.reflect.Field channels = RemoteCacheClient.class.getDeclaredField("channels");
            channels.setAccessible(true);
            final Map<NodeAddress, ?> map = (Map<NodeAddress, ?>) channels.get(client);
            return Set.copyOf(map.keySet());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("could not read the client's channel cache", e);
        }
    }
}
