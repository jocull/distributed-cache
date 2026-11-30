package com.github.jocull.raftcache.conformance;

import com.github.jocull.raftcache.proto.admin.v1.SetLimitsRequest;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import com.github.jocull.raftcache.proto.client.v1.PutResponse;
import com.github.jocull.raftcache.proto.client.v1.SessionExpired;
import com.github.jocull.raftcache.proto.client.v1.StaleRequest;
import com.github.jocull.raftcache.proto.conformance.v1.Error;
import com.github.jocull.raftcache.proto.conformance.v1.Outcome;
import com.github.jocull.raftcache.proto.conformance.v1.PutCall;
import com.github.jocull.raftcache.server.CacheNode;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The client conformance suite (docs/CLIENT.md §10). Each test is one scenario of the table
 * there, run against a fresh three-node cluster behind fault-injecting proxies; after each one,
 * the traffic the proxies recorded must keep the session rules.
 */
class ConformanceTest {
    private static final Logger log = LoggerFactory.getLogger(ConformanceTest.class);

    private ConformanceCluster cluster;
    private DriverConnection driver;
    private final List<DriverConnection.Client> clients = new ArrayList<>();

    @BeforeEach
    void start() throws Exception {
        cluster = ConformanceCluster.start();
        driver = DriverConnection.start();
    }

    @AfterEach
    void stop() {
        try {
            if (cluster != null) {
                checkSessionRules(cluster.calls());
            }
        } finally {
            clients.forEach(c -> {
                try {
                    c.close();
                } catch (RuntimeException ignored) {
                    // the driver may be gone
                }
            });
            if (driver != null) {
                driver.close();
            }
            if (cluster != null) {
                cluster.close();
            }
        }
    }

    // region Helpers

    private DriverConnection.Client open(List<String> seeds) {
        return track(driver.open(seeds));
    }

    private DriverConnection.Client open(List<String> seeds, long attemptMs, long requestMs, int maxSessions) {
        return track(driver.open(seeds, attemptMs, requestMs, maxSessions));
    }

    private DriverConnection.Client track(DriverConnection.Client c) {
        clients.add(c);
        return c;
    }

    private DriverConnection.Client openAll() {
        return open(cluster.addresses());
    }

    private static long written(Outcome o) {
        assertEquals(Outcome.OutcomeCase.WRITTEN, o.getOutcomeCase(), "expected a write: " + o);
        return o.getWritten().getVersion();
    }

    private static Outcome.OutcomeCase kind(Outcome o) {
        return o.getOutcomeCase();
    }

    private static void assertError(Error.Kind expected, Outcome o) {
        assertEquals(Outcome.OutcomeCase.ERROR, o.getOutcomeCase(), "expected " + expected + ": " + o);
        assertEquals(expected, o.getError().getKind(), o.getError().getMessage());
    }

    private static long versionOf(Outcome o) {
        assertEquals(Outcome.OutcomeCase.FOUND, o.getOutcomeCase(), "expected a value: " + o);
        return o.getFound().getVersion();
    }

    private List<FaultProxy.Call> callsFor(String method, String key) {
        return cluster.calls().stream().filter(c -> c.method().equals(method) && c.key().equals(key)).toList();
    }

    /** The write was retried with one session and sequence, and applied exactly once. */
    private void assertRetriedOnce(DriverConnection.Client c, String key, long version) {
        final List<FaultProxy.Call> puts = callsFor("Put", key);
        assertTrue(puts.size() >= 2, "the write was retried: " + puts);
        assertEquals(1, puts.stream().map(p -> p.session() + "/" + p.seq()).distinct().count(),
                "every retry reused the session and sequence: " + puts);
        assertEquals(version, versionOf(c.get(key)), "applied once: the stored version is the answered one");
    }

    private static PutResponse.Builder putResponse() {
        return PutResponse.newBuilder();
    }

    /**
     * The rules of §6 that traffic shows: every write has a session; a (session, sequence) pair
     * never carries two different requests; a session's sequence numbers never go back.
     */
    static void checkSessionRules(List<FaultProxy.Call> calls) {
        final Map<String, byte[]> bodies = new HashMap<>();
        final Map<Long, Long> highest = new HashMap<>();
        for (FaultProxy.Call c : calls) {
            if (!c.isWrite()) {
                continue;
            }
            assertTrue(c.session() != 0, "a write without a session: " + c);
            final byte[] earlier = bodies.putIfAbsent(c.session() + "/" + c.seq(), c.request());
            if (earlier != null) {
                assertArrayEquals(earlier, c.request(), "two different requests under one sequence number: " + c);
            }
            final long top = highest.getOrDefault(c.session(), 0L);
            assertTrue(c.seq() >= top, "a session's sequence went back from " + top + ": " + c);
            highest.put(c.session(), c.seq());
        }
    }

    private static <T> List<T> parallel(int n, java.util.function.IntFunction<T> task) throws Exception {
        final ExecutorService pool = Executors.newFixedThreadPool(n);
        try {
            final List<Future<T>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                final int index = i;
                futures.add(pool.submit(() -> task.apply(index)));
            }
            final List<T> results = new ArrayList<>();
            for (Future<T> f : futures) {
                results.add(f.get(120, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    // endregion

    @Test
    @DisplayName("basic")
    void basic() throws Exception {
        final DriverConnection.Client c = openAll();
        final long v1 = written(c.put(PutCall.newBuilder().setKey("k").setValue(ByteString.copyFromUtf8("v1"))
                .putMetadata("content-type", "text/plain")));
        final Outcome got = c.get("k");
        assertEquals(v1, versionOf(got));
        assertEquals("v1", got.getFound().getValue().toStringUtf8());
        assertEquals(Map.of("content-type", "text/plain"), got.getFound().getMetadataMap());

        final Outcome casAbsent = c.put(PutCall.newBuilder().setKey("k").setValue(ByteString.copyFromUtf8("x")).setIfVersion(0));
        assertEquals(v1, casAbsent.getConditionFailed().getCurrentVersion(), casAbsent.toString());
        final long v2 = written(c.put(PutCall.newBuilder().setKey("k").setValue(ByteString.copyFromUtf8("v2")).setIfVersion(v1)));
        assertTrue(v2 > v1);
        assertEquals(v2, c.delete("k", v1).getConditionFailed().getCurrentVersion());
        assertTrue(c.delete("k").getDeleted().getExisted());
        assertEquals(Outcome.OutcomeCase.DELETED, kind(c.delete("k")));
        assertTrue(!c.delete("k").getDeleted().getExisted());
        assertEquals(Outcome.OutcomeCase.NOT_FOUND, kind(c.get("k")));
        assertEquals(Outcome.OutcomeCase.WRITTEN,
                kind(c.put(PutCall.newBuilder().setKey("new").setValue(ByteString.copyFromUtf8("n")).setIfVersion(0))));

        written(c.put(PutCall.newBuilder().setKey("ttl").setValue(ByteString.copyFromUtf8("t")).setTtlMs(300)));
        ConformanceCluster.await("the entry to expire", 15_000, () -> kind(c.get("ttl")) == Outcome.OutcomeCase.NOT_FOUND);

        final CacheNode leader = cluster.nodes.get(cluster.leader());
        leader.setLimits(SetLimitsRequest.newBuilder().setMaxBytes(1_000).build()).get(10, TimeUnit.SECONDS);
        final Outcome large = c.put(PutCall.newBuilder().setKey("big").setValue(ByteString.copyFrom(new byte[5_000])));
        assertEquals(Outcome.OutcomeCase.TOO_LARGE, kind(large), large.toString());
        assertEquals(1_000, large.getTooLarge().getLimit());
    }

    @Test
    @DisplayName("discovery-follower-seed")
    void discoveryFromAFollower() throws Exception {
        final String leader = cluster.leader();
        final DriverConnection.Client c = open(List.of(cluster.address(cluster.follower())));
        written(c.put("a", "1"));
        cluster.clearCalls();
        for (int i = 0; i < 5; i++) {
            written(c.put("a", "x" + i));
            versionOf(c.get("a"));
        }
        final Set<String> served = cluster.calls().stream().filter(x -> Set.of("Get", "Put").contains(x.method()))
                .map(FaultProxy.Call::proxy).collect(Collectors.toSet());
        assertEquals(Set.of(leader), served, "once the leader is known, requests go straight to it");
    }

    @Test
    @DisplayName("discovery-dead-seed")
    void discoveryPastADeadSeed() throws Exception {
        final int deadPort;
        try (ServerSocket s = new ServerSocket(0)) {
            deadPort = s.getLocalPort();
        }
        final DriverConnection.Client c = open(List.of("127.0.0.1:" + deadPort, cluster.address(cluster.follower())));
        final long v = written(c.put("a", "1"));
        assertEquals(v, versionOf(c.get("a")));
    }

    @Test
    @DisplayName("redirect-on-transfer")
    void followsTheLeaderWhenItMoves() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("a", "1"));
        final String newLeader = cluster.transferLeadership();
        cluster.clearCalls();
        final long v = written(c.put("a", "2"));
        assertEquals(v, versionOf(c.get("a")));
        final List<FaultProxy.Call> calls = cluster.calls().stream()
                .filter(x -> Set.of("Get", "Put").contains(x.method())).toList();
        assertEquals(newLeader, calls.get(calls.size() - 1).proxy());
        assertTrue(calls.size() <= 5, "a redirect, not a search: " + calls);
    }

    @Test
    @DisplayName("lost-response")
    void aLostAnswerIsRetriedUnderTheSameSequence() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 1, x -> x.key().equals("k"),
                FaultProxy.lose(Status.UNAVAILABLE, null));
        assertRetriedOnce(c, "k", written(c.put("k", "v")));
    }

    @Test
    @DisplayName("outcome-unknown")
    void outcomeUnknownIsRetriedUnderTheSameSequence() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 1, x -> x.key().equals("k"),
                FaultProxy.lose(Status.UNAVAILABLE, ErrorDetail.Code.OUTCOME_UNKNOWN));
        assertRetriedOnce(c, "k", written(c.put("k", "v")));
    }

    @Test
    @DisplayName("attempt-timeout")
    void aSlowAnswerIsRetriedUnderTheSameSequence() throws Exception {
        final DriverConnection.Client c = open(cluster.addresses(), 300, 30_000, 0);
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 1, x -> x.key().equals("k"),
                new FaultProxy.ForwardThenDelay(1_500));
        assertRetriedOnce(c, "k", written(c.put("k", "v")));
    }

    @Test
    @DisplayName("overloaded")
    void overloadIsRetriedAfterBackingOff() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 3, x -> x.key().equals("k"),
                FaultProxy.fail(Status.RESOURCE_EXHAUSTED, ErrorDetail.Code.OVERLOADED));
        final long start = System.nanoTime();
        final long v = written(c.put("k", "v"));
        final long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(tookMs >= 35, "backed off between attempts: " + tookMs + " ms");
        assertTrue(callsFor("Put", "k").size() >= 4);
        assertEquals(v, versionOf(c.get("k")));
    }

    @Test
    @DisplayName("no-leader")
    void noLeaderIsRetried() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 3, x -> x.key().equals("k"),
                FaultProxy.fail(Status.UNAVAILABLE, ErrorDetail.Code.NO_LEADER));
        final long v = written(c.put("k", "v"));
        assertEquals(v, versionOf(c.get("k")));
    }

    @Test
    @DisplayName("invalid")
    void invalidRequestsAreNotRetried() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 1, x -> x.key().equals("k"),
                FaultProxy.fail(Status.INVALID_ARGUMENT, ErrorDetail.Code.INVALID_REQUEST));
        assertError(Error.Kind.INVALID_REQUEST, c.put("k", "v"));
        assertEquals(1, callsFor("Put", "k").size(), "not retried");
        final String tooLong = "k".repeat(2_000);
        assertError(Error.Kind.INVALID_REQUEST, c.put(tooLong, "v"));
        assertTrue(callsFor("Put", tooLong).size() <= 1);
        assertError(Error.Kind.INVALID_REQUEST, c.get(""));
    }

    @Test
    @DisplayName("gives-up-unapplied")
    void givesUpAsUnavailableWhenNothingApplied() throws Exception {
        final DriverConnection.Client c = open(cluster.addresses(), 0, 1_000, 0);
        written(c.put("warm", "up"));
        versionOf(c.get("warm"));
        for (FaultProxy p : cluster.proxies.values()) {
            p.rule("Put", Integer.MAX_VALUE, FaultProxy.fail(Status.UNAVAILABLE, ErrorDetail.Code.NO_LEADER));
            p.rule("Get", Integer.MAX_VALUE, FaultProxy.fail(Status.UNAVAILABLE, ErrorDetail.Code.NO_LEADER));
        }
        long start = System.nanoTime();
        assertError(Error.Kind.UNAVAILABLE, c.put("k", "v"));
        long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(tookMs >= 900 && tookMs < 3_000, "gave up at the request timeout: " + tookMs + " ms");
        start = System.nanoTime();
        assertError(Error.Kind.UNAVAILABLE, c.get("warm"));
        tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(tookMs >= 900 && tookMs < 3_000, "gave up at the request timeout: " + tookMs + " ms");
    }

    @Test
    @DisplayName("gives-up-maybe-applied")
    void givesUpAsOutcomeUnknownWhenAnAttemptMayHaveApplied() throws Exception {
        final DriverConnection.Client c = open(cluster.addresses(), 0, 1_000, 0);
        written(c.put("warm", "up"));
        for (FaultProxy p : cluster.proxies.values()) {
            p.rule("Put", Integer.MAX_VALUE, FaultProxy.lose(Status.UNAVAILABLE, null));
        }
        final long start = System.nanoTime();
        assertError(Error.Kind.OUTCOME_UNKNOWN, c.put("k", "v"));
        final long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(tookMs >= 900 && tookMs < 3_000, "gave up at the request timeout: " + tookMs + " ms");
    }

    @Test
    @DisplayName("session-expired-first")
    void anExpiredSessionIsReplacedWhenNothingApplied() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 1, x -> x.key().equals("k"), new FaultProxy.Respond(
                putResponse().setSessionExpired(SessionExpired.getDefaultInstance()).build().toByteArray(), false));
        final long v = written(c.put("k", "v"));
        final List<FaultProxy.Call> puts = callsFor("Put", "k");
        assertEquals(2, puts.size(), puts.toString());
        assertTrue(puts.get(0).session() != puts.get(1).session(), "the retry used a new session: " + puts);
        assertEquals(v, versionOf(c.get("k")));
    }

    @Test
    @DisplayName("session-expired-after-maybe")
    void anExpiredSessionAfterAMaybeAppliedAttemptIsOutcomeUnknown() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        final FaultProxy leader = cluster.proxies.get(cluster.leader());
        leader.rule("Put", 1, x -> x.key().equals("k"), FaultProxy.lose(Status.UNAVAILABLE, null));
        leader.rule("Put", 1, x -> x.key().equals("k"), new FaultProxy.Respond(
                putResponse().setSessionExpired(SessionExpired.getDefaultInstance()).build().toByteArray(), false));
        assertError(Error.Kind.OUTCOME_UNKNOWN, c.put("k", "v"));
    }

    @Test
    @DisplayName("session-expiry-real")
    void writesContinueAfterTheClusterExpiresASession() throws Exception {
        final DriverConnection.Client c = openAll();
        cluster.nodes.get(cluster.leader()).setLimits(SetLimitsRequest.newBuilder().setSessionTimeoutMs(1_000).build())
                .get(10, TimeUnit.SECONDS);
        written(c.put("a", "1"));
        Thread.sleep(3_500); // the replicated clock advances by ticks; the session idles past 1 s
        final long v = written(c.put("a", "2"));
        assertEquals(v, versionOf(c.get("a")));
        assertTrue(callsFor("Put", "a").stream().map(FaultProxy.Call::session).distinct().count() >= 2,
                "the client registered a new session");
    }

    @Test
    @DisplayName("stale-request")
    void aStaleRequestAnswerIsOutcomeUnknown() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 1, x -> x.key().equals("k"), new FaultProxy.Respond(
                putResponse().setStaleRequest(StaleRequest.newBuilder().setLatestSequence(99)).build().toByteArray(), false));
        assertError(Error.Kind.OUTCOME_UNKNOWN, c.put("k", "v"));
    }

    @Test
    @DisplayName("unknown-result")
    void aResponseWithoutAResultIsOutcomeUnknown() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        cluster.proxies.get(cluster.leader()).rule("Put", 1, x -> x.key().equals("k"),
                new FaultProxy.Respond(new byte[0], true));
        assertError(Error.Kind.OUTCOME_UNKNOWN, c.put("k", "v"));
    }

    @Test
    @DisplayName("leader-crash")
    void writesSurviveTheLeadersCrash() throws Exception {
        final DriverConnection.Client c = openAll();
        written(c.put("warm", "up"));
        final String leader = cluster.leader();
        final ExecutorService crash = Executors.newSingleThreadExecutor();
        try {
            final Future<?> crashed = crash.submit(() -> {
                Thread.sleep(50);
                cluster.nodes.get(leader).close();
                return null;
            });
            final List<Outcome> outcomes = parallel(20, i -> c.put("k" + i, "v" + i));
            crashed.get(30, TimeUnit.SECONDS);
            for (int i = 0; i < outcomes.size(); i++) {
                final long v = written(outcomes.get(i));
                assertEquals(v, versionOf(c.get("k" + i)));
            }
        } finally {
            crash.shutdownNow();
        }
        log.info("leader-crash: {} put attempts for 20 writes", cluster.calls().stream()
                .filter(x -> x.method().equals("Put")).count());
    }

    @Test
    @DisplayName("concurrency")
    void concurrentWritesShareABoundedPoolOfSessions() throws Exception {
        final DriverConnection.Client c = open(cluster.addresses(), 0, 0, 4);
        final List<Outcome> outcomes = parallel(64, i -> c.put("k" + i, "v" + i));
        outcomes.forEach(ConformanceTest::written);
        final Set<Long> sessions = cluster.calls().stream().filter(FaultProxy.Call::isWrite).map(FaultProxy.Call::session)
                .collect(Collectors.toCollection(TreeSet::new));
        assertTrue(sessions.size() <= 4, "at most 4 sessions: " + sessions);
    }

    @Test
    @DisplayName("membership-change")
    void theClientOutlivesItsSeed() throws Exception {
        final DriverConnection.Client c = open(List.of(cluster.address("n1")));
        written(c.put("a", "1"));
        cluster.nodes.get("n1").leave().get(30, TimeUnit.SECONDS);
        ConformanceCluster.await("n1 to stop", 30_000, () -> cluster.nodes.get("n1").status().stopped());
        final long v = written(c.put("a", "2"));
        assertEquals(v, versionOf(c.get("a")));
    }

    @Test
    @DisplayName("read-after-failover")
    void aReadAfterFailoverSeesTheWrite() throws Exception {
        final DriverConnection.Client c = openAll();
        final long v = written(c.put("a", "1"));
        cluster.transferLeadership();
        assertEquals(v, versionOf(c.get("a")));
    }
}
