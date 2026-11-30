package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.cache.CacheCommand;
import com.github.jocull.raftcache.cache.CacheResult;
import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.DeleteRequest;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.GetResponse;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.proto.client.v1.PutResponse;
import com.github.jocull.raftcache.proto.client.v1.RegisterSessionRequest;
import com.github.jocull.raftcache.proto.client.v1.WriteSession;
import com.github.jocull.raftcache.transport.CacheGrpcService;
import com.github.jocull.raftcache.transport.CacheUnavailableException;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Three real nodes on localhost: mutual TLS between peers, TLS to clients, real sockets throughout. */
class CacheNodeIntegrationTest {
    private LocalCluster cluster;

    @AfterEach
    void stop() {
        if (cluster != null) {
            cluster.close();
        }
    }

    private static ByteString bytes(String s) {
        return ByteString.copyFrom(s, StandardCharsets.UTF_8);
    }

    private static PutRequest put(long session, long seq, String key, String value) {
        return PutRequest.newBuilder().setSession(WriteSession.newBuilder().setSessionId(session).setSequence(seq))
                .setKey(key).setValue(bytes(value)).build();
    }

    private static CacheGrpc.CacheBlockingStub withDeadline(CacheGrpc.CacheBlockingStub stub) {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    @Test
    void readsAndWritesWithCompareAndSetOverTls() throws Exception {
        cluster = new LocalCluster(3, c -> c).start();
        final CacheGrpc.CacheBlockingStub client = withDeadline(cluster.client(cluster.awaitLeader()));

        final long session = client.registerSession(RegisterSessionRequest.getDefaultInstance()).getSessionId();
        assertTrue(session > 0);
        final PutResponse written = client.put(put(session, 1, "greeting", "hello").toBuilder()
                .putMetadata("content-type", "text/plain").build());
        assertTrue(written.hasWritten());
        final long version = written.getWritten().getVersion();

        final GetResponse got = client.get(GetRequest.newBuilder().setKey("greeting").build());
        assertTrue(got.getFound());
        assertEquals("hello", got.getValue().toStringUtf8());
        assertEquals("text/plain", got.getMetadataMap().get("content-type"));
        assertEquals(version, got.getVersion());

        final PutResponse casAbsent = client.put(put(session, 2, "greeting", "again").toBuilder().setIfVersion(0).build());
        assertEquals(version, casAbsent.getConditionFailed().getCurrentVersion(), "the key exists");
        final PutResponse cas = client.put(put(session, 3, "greeting", "hi").toBuilder().setIfVersion(version).build());
        assertTrue(cas.hasWritten());

        assertFalse(client.delete(DeleteRequest.newBuilder().setSession(WriteSession.newBuilder()
                .setSessionId(session).setSequence(4)).setKey("greeting").setIfVersion(version).build()).hasDeleted());
        assertTrue(client.delete(DeleteRequest.newBuilder().setSession(WriteSession.newBuilder()
                .setSessionId(session).setSequence(5)).setKey("greeting").build()).getDeleted().getExisted());
        assertFalse(client.get(GetRequest.newBuilder().setKey("greeting").build()).getFound());

        cluster.awaitConverged();
        final byte[] state = cluster.awaitLeader().stateSnapshot();
        for (CacheNode n : cluster.nodes.values()) {
            assertArrayEquals(state, n.stateSnapshot(), n.id() + " diverged");
        }
    }

    @Test
    void followersRedirectClientsToTheLeader() throws Exception {
        cluster = new LocalCluster(3, c -> c).start();
        final CacheNode leader = cluster.awaitLeader();
        final CacheNode follower = cluster.follower();
        final StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                () -> withDeadline(cluster.client(follower)).put(put(0, 0, "k", "v")));
        assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        final ErrorDetail detail = e.getTrailers().get(CacheGrpcService.ERROR_DETAIL);
        assertEquals(ErrorDetail.Code.NOT_LEADER, detail.getCode());
        assertEquals(leader.id(), detail.getLeaderId());
        assertEquals("127.0.0.1:" + leader.clientPort(), detail.getLeaderAddress());

        final StatusRuntimeException read = assertThrows(StatusRuntimeException.class,
                () -> withDeadline(cluster.client(follower)).get(GetRequest.newBuilder().setKey("k").build()));
        assertEquals(Status.Code.FAILED_PRECONDITION, read.getStatus().getCode());
    }

    @Test
    void aRetriedWriteAppliesOnce() throws Exception {
        cluster = new LocalCluster(3, c -> c).start();
        final CacheGrpc.CacheBlockingStub client = withDeadline(cluster.client(cluster.awaitLeader()));
        final long session = client.registerSession(RegisterSessionRequest.getDefaultInstance()).getSessionId();
        final long first = client.put(put(session, 1, "k", "v1")).getWritten().getVersion();
        assertEquals(first, client.put(put(session, 1, "k", "v1")).getWritten().getVersion(), "the retry is answered, not applied");
        assertEquals(first, client.get(GetRequest.newBuilder().setKey("k").build()).getVersion());
        client.put(put(session, 2, "k", "v2"));
        assertEquals(2, client.put(put(session, 1, "k", "v1")).getStaleRequest().getLatestSequence());
    }

    @Test
    void committedWritesSurviveTheLeadersDeath() throws Exception {
        cluster = new LocalCluster(3, c -> c).start();
        final CacheNode leader = cluster.awaitLeader();
        final long version = withDeadline(cluster.client(leader)).put(put(0, 0, "durable", "yes")).getWritten().getVersion();
        cluster.stop(leader.id());

        final CacheNode next = cluster.awaitLeader();
        assertNotEquals(leader.id(), next.id());
        final GetResponse got = withDeadline(cluster.client(next)).get(GetRequest.newBuilder().setKey("durable").build());
        assertEquals("yes", got.getValue().toStringUtf8());
        assertEquals(version, got.getVersion());
        assertTrue(withDeadline(cluster.client(next)).put(put(0, 0, "after", "failover")).hasWritten());
    }

    @Test
    void aLateNodeCatchesUpFromAChunkedSnapshotOverTheNetwork() throws Exception {
        cluster = new LocalCluster(3, c -> c.withCompaction(20, 0)
                .withRaft(RaftConfig.defaults().withMessageLimits(RaftConfig.DEFAULT_MAX_APPEND_BYTES, 64)));
        cluster.startNode("n1");
        cluster.startNode("n2");
        final CacheGrpc.CacheBlockingStub client = withDeadline(cluster.client(cluster.awaitLeader()));
        for (int i = 0; i < 100; i++) {
            client.put(put(0, 0, "key-" + i, "value-" + i));
        }
        LocalCluster.await("compaction", 5_000, () -> cluster.awaitLeaderQuietly().status().snapshotIndex() > 50);

        final CacheNode late = cluster.startNode("n3");
        cluster.awaitConverged();
        assertTrue(late.status().snapshotIndex() > 0, "n3 must have caught up from a snapshot");
        final byte[] state = cluster.awaitLeader().stateSnapshot();
        assertTrue(state.length > 10 * 64, "a snapshot of many chunks: " + state.length + " bytes");
        assertArrayEquals(state, late.stateSnapshot());
    }

    @Test
    void withoutAQuorumAWriteFailsWithinItsDeadline() throws Exception {
        cluster = new LocalCluster(3, c -> c).start();
        final CacheNode leader = cluster.awaitLeader();
        cluster.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).toList().forEach(cluster::stop);
        final long start = System.nanoTime();
        final StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                () -> cluster.client(leader).withDeadlineAfter(500, TimeUnit.MILLISECONDS).put(put(0, 0, "k", "v")));
        final long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(Set.of(Status.Code.DEADLINE_EXCEEDED, Status.Code.UNAVAILABLE).contains(e.getStatus().getCode()),
                e.getStatus().toString());
        assertTrue(tookMs < 2_000, "took " + tookMs + " ms");
    }

    @Test
    void aWriteProposedWhenItsNodeStopsHasAnUnknownOutcome() throws Exception {
        cluster = new LocalCluster(3, c -> c).start();
        final CacheNode leader = cluster.awaitLeader();
        cluster.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).toList().forEach(cluster::stop);
        // Proposed but not committed: the next leader may still commit it, so this is not "retry freely".
        final CompletableFuture<CacheResult> write = leader.write(
                new CacheCommand.Put(0, 0, "k", new byte[] {1}, new TreeMap<>(), 0, CacheCommand.ANY_VERSION));
        Thread.sleep(100);
        assertFalse(write.isDone());
        leader.close();
        final ExecutionException e = assertThrows(ExecutionException.class, () -> write.get(5, TimeUnit.SECONDS));
        assertEquals(CacheUnavailableException.Code.OUTCOME_UNKNOWN, ((CacheUnavailableException) e.getCause()).code());
        // A request that arrives after the stop was never proposed.
        final ExecutionException after = assertThrows(ExecutionException.class,
                () -> leader.read("k").get(5, TimeUnit.SECONDS));
        assertEquals(CacheUnavailableException.Code.SHUTTING_DOWN, ((CacheUnavailableException) after.getCause()).code());
    }

    @Test
    void requestsThatCanNeverSucceedAreInvalid() throws Exception {
        cluster = new LocalCluster(3, c -> c).start();
        final CacheGrpc.CacheBlockingStub client = withDeadline(cluster.client(cluster.awaitLeader()));
        for (PutRequest bad : new PutRequest[] {
                put(0, 0, "", "empty key"),
                put(0, 0, "k".repeat(2_000), "key too long"),
                put(7, 0, "k", "a session needs a sequence number"),
        }) {
            final StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> client.put(bad));
            assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode(), bad.getKey());
            assertEquals(ErrorDetail.Code.INVALID_REQUEST, e.getTrailers().get(CacheGrpcService.ERROR_DETAIL).getCode());
        }
    }
}
