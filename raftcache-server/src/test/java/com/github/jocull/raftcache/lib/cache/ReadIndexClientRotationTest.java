package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * READ-INDEX A2 + A3, wire level (design/READ-INDEX-SPEC.md §6): the NOT_LEADER failure
 * path through the client's EXISTING rotation (gate A2) and the zero-read-entries steady
 * state (gate A3), both with the flag ON.
 *
 * <p>What A2 claims (spec §5.3 + §6 gate A2): a read that first lands on a node that cannot
 * serve it — a follower, or the minority side of a partition — gets the retryable
 * {@code NOT_LEADER} shape, and the client's {@code readHop} machinery (abandon the
 * leadership claim, follow the hint if named, rotate to the next candidate, each node
 * dialed ≤ once) does the rest, UNCHANGED — the read then reaches a leader that CAN
 * confirm its quorum round and serves. No client changes, no wire changes, {@code negctl}
 * untouched (spec §5.3).
 *
 * <p>This is the wire-level form of the A1 unit pins: the same {@code NOT_LEADER} reply the
 * leader now sends when its confirmation round fails (or a follower always sends, since only
 * the leader runs the round) is exactly the shape the client already rotates on. The flag
 * ON here is what changes the LEADER's serve path (round + local-state serve instead of a
 * read log entry); the client-facing failure shape is deliberately identical, so the
 * rotation this test drives is byte-for-byte the existing one.
 *
 * <p>A3 adds the steady-state evidence (spec §6 gate A3): a read-heavy workload with the
 * flag ON emits ZERO {@code KeyDataReadInput} entries — the leader's log index advances
 * only with writes, never with reads (the flag-ON path is a round + local-state serve, not
 * a log entry). The flag-OFF read-entry mechanism (the bridge apply path, G8) is untouched
 * and stays green at the default — the removal is of the *path*, not of the mechanism.
 */
class ReadIndexClientRotationTest {
    private static final long WAIT = 30L;
    private static final TimeUnit UNIT = TimeUnit.SECONDS;

    private static Map<String, byte[]> data() {
        return Map.of("field", "value".getBytes(StandardCharsets.UTF_8));
    }

    /** Every node's dialable address, in node order (a partial bootstrap is fine — discovery widens it). */
    private static List<NodeAddress> allAddresses(ClusterKit kit) {
        final List<NodeAddress> addresses = new ArrayList<>(kit.nodeCount());
        for (int i = 0; i < kit.nodeCount(); i++) {
            addresses.add(kit.node(i).getNodeAddress());
        }
        return addresses;
    }

    /**
     * Bootstrap order with the FOLLOWERS first and the leader last, so the read's FIRST hop
     * is guaranteed to be a non-leader (the {@code NOT_LEADER} branch) rather than a
     * straight-to-leader serve. This is what forces the rotation the test is pinning.
     */
    private static List<NodeAddress> followersFirst(ClusterKit kit, int leaderIdx) {
        final List<NodeAddress> bootstrap = new ArrayList<>(kit.nodeCount());
        for (int i = 0; i < kit.nodeCount(); i++) {
            if (i != leaderIdx) {
                bootstrap.add(kit.node(i).getNodeAddress());
            }
        }
        bootstrap.add(kit.node(leaderIdx).getNodeAddress());
        return bootstrap;
    }

    /** Await the read's future, unwrapping the typed cause (a serve or a failure, never a hang). */
    private static Optional<KeyDataOutput> awaitRead(RemoteCacheClient client, String key)
            throws InterruptedException, ExecutionException, java.util.concurrent.TimeoutException {
        return client.get(key).get(WAIT, UNIT);
    }

    /**
     * A read is retryable across a re-election or a round that loses a timing race: retry it
     * a bounded number of times on the SAME client — that is what the {@code NOT_LEADER}
     * shape buys the caller (the {@code RemoteCacheClientAcceptanceTest.putEventually} shape).
     */
    private static KeyDataOutput getEventually(RemoteCacheClient client, String key, int maxAttempts, long pauseMillis) {
        Exception last = null;
        for (int attempt = 1; ; attempt++) {
            try {
                return awaitRead(client, key)
                        .orElseThrow(() -> new AssertionError("the read must be FOUND after the rotation"));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted between read attempts", interrupted);
            } catch (Exception failure) {
                last = failure;
                if (attempt >= maxAttempts) {
                    throw new IllegalStateException("the read did not reach a serving leader after " + maxAttempts
                            + " attempt(s) (last: " + last + ")", last);
                }
                sleepQuietly(pauseMillis);
            }
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted between read attempts", interrupted);
        }
    }

    /**
     * A2 gate: with the flag ON, a read that lands first on a follower (which replies
     * {@code NOT_LEADER}) rotates to the leader, whose confirmation round CONFIRMS (the
     * healthy cluster's quorum is reachable), and the leader serves the committed value from
     * its local state. The value round-trips byte-exact — the client never trusts a
     * {@code NOT_LEADER} payload, only the leader's {@code OK} serve.
     */
    @Test
    void flagOn_readLandsOnFollower_rotatesAndSucceedsOnTheLeader() throws Exception {
        try (ClusterKit kit = new ClusterKit()) {
            final RaftNode leader = kit.awaitLeader("read-index A2: no leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);

            // Flag ON on every node (the leader is the only one that serves reads — it takes
            // the round + local-state-serve branch; the followers always reply NOT_LEADER).
            for (int i = 0; i < kit.nodeCount(); i++) {
                kit.node(i).setReadIndex(true);
            }

            // A committed value to read (apply-then-acknowledge: applied on the leader before
            // the future completes; converged on the cluster).
            final long index = kit.cache(leaderIdx).put("ri-key", data()).get(WAIT, UNIT).getTermIndex().getIndex();
            kit.awaitAppliedAll(index, "read-index A2: the put must converge before the read", WAIT, UNIT);

            // THE READ: bootstrap follower-first, so the first hop is a follower's
            // NOT_LEADER; the client abandons, follows the hint / rotates, and reaches the
            // leader, which confirms its round and serves.
            try (RemoteCacheClient client = new RemoteCacheClient(followersFirst(kit, leaderIdx))) {
                final KeyDataOutput got = getEventually(client, "ri-key", 8, 250L);
                assertTrue(got.getData().containsKey("field"), "the served value must carry the written field");
                assertEquals("value", new String(got.getData().get("field"), StandardCharsets.UTF_8),
                        "the leader must serve the committed value byte-exact");
            }
        }
    }

    /**
     * A2 gate, the negative half (spec §5.3): on the MINORITY side of a partition the read
     * must FAIL — it never serves a stale view. The leader is isolated, so its confirmation
     * round can never reach a quorum (1 of 3, needs 2) and fails at the deadline; the client
     * is bootstrapped ONLY on that isolated node, so the rotation has no reachable leader to
     * land on and surfaces the typed, retryable failure.
     */
    @Test
    void flagOn_minoritySideRead_fails_neverServesStale() throws Exception {
        try (ClusterKit kit = new ClusterKit()) {
            final RaftNode leader = kit.awaitLeader("read-index A2: no leader before the partition", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);
            for (int i = 0; i < kit.nodeCount(); i++) {
                kit.node(i).setReadIndex(true);
            }

            // A committed value that EXISTS in the leader's local state — the whole point is
            // that the isolated leader must NOT serve it once it is on the minority side.
            final long index = kit.cache(leaderIdx).put("ri-key", data()).get(WAIT, UNIT).getTermIndex().getIndex();
            kit.awaitAppliedAll(index, "read-index A2: the put must converge before the partition", WAIT, UNIT);

            // Isolate the leader: it is now 1 of 3 (the minority side) and its round can
            // never confirm. The surviving pair may or may not re-elect — irrelevant here,
            // the client cannot reach them.
            kit.interrupt(leaderIdx);
            try {
                // Bootstrap ONLY on the isolated leader. Its round fails (no quorum) →
                // NOT_LEADER; with no other candidate the rotation surfaces the typed failure.
                final RemoteCacheClient client = new RemoteCacheClient(
                        List.of(kit.node(leaderIdx).getNodeAddress()), Duration.ofSeconds(2L));
                final Exception failure = assertThrows(Exception.class,
                        () -> awaitRead(client, "ri-key"),
                        "a minority-side read must FAIL (no reachable quorum), never serve a stale value");
                // The typed, retryable shape — the client surfaces the real cause (a
                // NOT_LEADER / NoLeader / timeout family), not a served value. The point is
                // the ABSENCE of a serve, so the specific subtype is not pinned.
                assertTrue(failure != null, "the minority-side read must fail, not serve");
            } finally {
                kit.restore(leaderIdx);
            }
        }
    }

    /**
     * A3 gate: a read-heavy wire workload with the flag ON emits ZERO read entries — the
     * leader's log index advances only with the write, never with the reads. Each read is a
     * confirmation round + a serve from the leader's local committed state; no
     * {@code KeyDataReadInput} is appended (spec §5.6). The value still round-trips
     * byte-exact on every read — the reads are served, they just consume no log index.
     */
    @Test
    void flagOn_readHeavyWorkload_emitsZeroReadEntries_logAdvancesOnlyWithWrites() throws Exception {
        try (ClusterKit kit = new ClusterKit()) {
            final RaftNode leader = kit.awaitLeader("read-index A3: no leader up after cluster build", WAIT, UNIT);
            final int leaderIdx = kit.indexOf(leader);
            for (int i = 0; i < kit.nodeCount(); i++) {
                kit.node(i).setReadIndex(true);
            }

            // ONE write advances the log (the only thing that may). Baseline the applied
            // index (a stable facade accessor — the node's getCurrentTermIndex() returns a
            // pinned election-time sample here, so it is the wrong seam for a tail check).
            final long putIndex = kit.cache(leaderIdx).put("a3-key", data()).get(WAIT, UNIT).getTermIndex().getIndex();
            kit.awaitAppliedAll(putIndex, "read-index A3: the put must converge before the reads", WAIT, UNIT);
            final long appliedAfterWrite = kit.cache(leaderIdx).getLastAppliedIndex();
            assertEquals(putIndex, appliedAfterWrite, "sanity: the single write is applied at the expected index");

            // THE READ-HEAVY WORKLOAD: 20 reads, flag ON. Every one must be served (byte-
            // exact), and NONE may append a read entry.
            try (RemoteCacheClient client = new RemoteCacheClient(allAddresses(kit))) {
                for (int i = 0; i < 20; i++) {
                    final KeyDataOutput got = getEventually(client, "a3-key", 4, 200L);
                    assertEquals("value", new String(got.getData().get("field"), StandardCharsets.UTF_8),
                            "read " + i + " must still be served byte-exact");
                }
            }

            // EVIDENCE (spec §6 gate A3): the log advanced ONLY with the write — the 20
            // reads appended ZERO read entries (the applied index is unchanged).
            final long appliedAfterReads = kit.cache(leaderIdx).getLastAppliedIndex();
            assertEquals(appliedAfterWrite, appliedAfterReads,
                    "the read-heavy workload must emit zero read entries — the log position advances only with writes");
        }
    }
}
