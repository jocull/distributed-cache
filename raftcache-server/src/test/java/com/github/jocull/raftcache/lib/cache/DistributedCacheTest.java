package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.data.PartitionMap;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.event.EventSubscriber;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.RaftLog;
import com.github.jocull.raftcache.lib.raft.RaftManager;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/*
 * End-to-end tests of the phase-4 client API over a live in-process cluster:
 * writes are routed through the leader, and the apply-then-acknowledge ordering
 * guarantees a read immediately after put sees the value (no polling here by design --
 * any regression of the ordering would surface as an immediate-miss assertion failure).
 */
public class DistributedCacheTest {
    private static Stream<Arguments> provideIterations() {
        return IntStream.range(1, 6)
                .mapToObj(Arguments::of);
    }

    @ParameterizedTest
    @MethodSource("provideIterations")
    void testPutThenGetThroughCluster(int iteration) {
        final InMemoryTopologyDiscovery inMemoryTopologyDiscovery = new InMemoryTopologyDiscovery();
        // Production has one bus per process (nodes, map, and cache all share it); this
        // in-process harness separates them to prove the cache wires the right bus itself
        final PartitionMap partitionMap = new PartitionMap(new EventBus(), 4);
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(inMemoryTopologyDiscovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            final RaftNode nodeB = raftManager.newNode("nodeB", new NodeAddress("addressB"));
            final RaftNode nodeC = raftManager.newNode("nodeC", new NodeAddress("addressC"));
            inMemoryTopologyDiscovery
                    .addKnownNode(nodeA.getNodeAddress())
                    .addKnownNode(nodeB.getNodeAddress())
                    .addKnownNode(nodeC.getNodeAddress());
            middleware.addNode(nodeA).addNode(nodeB).addNode(nodeC);

            // Starting the nodes will begin election timeouts
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            final RaftNode leader = awaitLeader(middleware, "Did not get expected leader");
            assertNotNull(leader, "No leader elected");

            try (final DistributedCache cache = new DistributedCache(raftManager.getEventBus(),
                    List.of(nodeA, nodeB, nodeC), partitionMap)) {

                // Reads of a key that has never been written are empty
                assertFalse(cache.get("facade-key").isPresent(), "Key should not exist before the first write");

                final RaftLog<KeyDataInput> logFirst = assertDoesNotThrow(
                        () -> cache.put("facade-key", Map.of("value", "v1".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put(v1) to commit through the leader within the timeout");

                // The put future only completes after the entry was committed AND applied (apply-
                // then-acknowledge), so the value must be visible right now -- no polling. This is
                // the client-visible half of the ordering guarantee
                final KeyDataOutput afterFirst = cache.get("facade-key")
                        .orElseThrow(() -> new AssertionError("Expected facade-key to be visible immediately after put(v1) completed"));
                assertEquals("facade-key", afterFirst.getKey());
                assertEquals("v1", new String(afterFirst.getData().get("value"), StandardCharsets.UTF_8), "Applied entry should be v1");
                assertEquals(1L, afterFirst.getVersion(), "First write should be applied exactly once");
                assertTrue(cache.getLastAppliedIndex() >= logFirst.getTermIndex().getIndex(),
                        "Cache applied index " + cache.getLastAppliedIndex() + " is below the committed index "
                                + logFirst.getTermIndex().getIndex()
                                + " -- put must only be acknowledged after the entry was applied");

                final RaftLog<KeyDataInput> logSecond = assertDoesNotThrow(
                        () -> cache.put("facade-key", Map.of("value", "v2".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put(v2) to commit through the leader within the timeout");

                final KeyDataOutput afterSecond = cache.get("facade-key")
                        .orElseThrow(() -> new AssertionError("Expected facade-key to be visible immediately after put(v2) completed"));
                assertEquals("v2", new String(afterSecond.getData().get("value"), StandardCharsets.UTF_8), "Applied entry should be the latest write");
                assertEquals(2L, afterSecond.getVersion(), "Both writes should be applied exactly once");
                assertTrue(cache.getLastAppliedIndex() >= logSecond.getTermIndex().getIndex(),
                        "Cache applied index " + cache.getLastAppliedIndex() + " is below the committed index "
                                + logSecond.getTermIndex().getIndex());
            }
        }
    }

    /*
     * DELETE over Raft (Signed-off work plan, item 1): put -> delete -> re-put, all routed
     * through the leader. The delete future only completes after its entry is committed AND
     * applied (apply-then-acknowledge), so a read immediately after delete sees the key
     * absent -- no polling. Version numbers are the exactly-once-apply counter: v1(1) ->
     * delete(2) -> no-op delete(3) -> v2(4), in that order.
     */
    @ParameterizedTest
    @MethodSource("provideIterations")
    void testPutDeleteReputThroughCluster(int iteration) {
        final InMemoryTopologyDiscovery inMemoryTopologyDiscovery = new InMemoryTopologyDiscovery();
        final PartitionMap partitionMap = new PartitionMap(new EventBus(), 4);
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(inMemoryTopologyDiscovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            final RaftNode nodeB = raftManager.newNode("nodeB", new NodeAddress("addressB"));
            final RaftNode nodeC = raftManager.newNode("nodeC", new NodeAddress("addressC"));
            inMemoryTopologyDiscovery
                    .addKnownNode(nodeA.getNodeAddress())
                    .addKnownNode(nodeB.getNodeAddress())
                    .addKnownNode(nodeC.getNodeAddress());
            middleware.addNode(nodeA).addNode(nodeB).addNode(nodeC);

            // Starting the nodes will begin election timeouts
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            final RaftNode leader = awaitLeader(middleware, "Did not get expected leader");
            assertNotNull(leader, "No leader elected");

            try (final DistributedCache cache = new DistributedCache(raftManager.getEventBus(),
                    List.of(nodeA, nodeB, nodeC), partitionMap)) {
                assertDoesNotThrow(
                        () -> cache.put("del-key", Map.of("value", "v1".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put(v1) to commit through the leader within the timeout");
                assertTrue(cache.get("del-key").isPresent(), "Key should be present after put(v1)");

                // Delete is a replicated write like put: committed by a majority AND applied before
                // the future completes, so the key must be gone right now -- no polling
                assertDoesNotThrow(
                        () -> cache.delete("del-key").get(5, TimeUnit.SECONDS),
                        "Expected delete to commit through the leader within the timeout");
                assertTrue(cache.get("del-key").isEmpty(),
                        "Key should be absent immediately after the delete future completed");

                // Deleting an already-absent key is a no-op in the state machine, but still a
                // committed entry -- the future completes normally, so retries are safe
                assertDoesNotThrow(
                        () -> cache.delete("del-key").get(5, TimeUnit.SECONDS),
                        "Expected a second (no-op) delete to complete");
                assertTrue(cache.get("del-key").isEmpty(),
                        "Key should still be absent after the no-op delete");

                // A put after the delete must win and be visible immediately
                assertDoesNotThrow(
                        () -> cache.put("del-key", Map.of("value", "v2".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put(v2) to commit through the leader within the timeout");
                final KeyDataOutput output = cache.get("del-key")
                        .orElseThrow(() -> new AssertionError("Expected del-key to be visible immediately after the re-put"));
                assertEquals("v2", new String(output.getData().get("value"), StandardCharsets.UTF_8),
                        "The re-put should be the authoritative value");
                assertEquals(4L, output.getVersion(),
                        "v1(1) -> delete(2) -> no-op delete(3) -> v2(4): every write applied exactly once, in log order");
            }
        }
    }

    // A single-node cluster is its own quorum (election, commit, apply), and the facade must
    // route the write through that node and see the result. Before the self-election/quorum
    // fixes this whole flow was impossible
    @ParameterizedTest
    @MethodSource("provideIterations")
    void testPutThenGetSingleNodeCluster(int iteration) {
        final InMemoryTopologyDiscovery inMemoryTopologyDiscovery = new InMemoryTopologyDiscovery();
        final PartitionMap partitionMap = new PartitionMap(new EventBus(), 4);
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(inMemoryTopologyDiscovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            inMemoryTopologyDiscovery
                    .addKnownNode(nodeA.getNodeAddress());
            middleware.addNode(nodeA);

            // Starting the nodes will begin election timeouts
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            final RaftNode leader = awaitLeader(middleware, "Did not get expected single-node leader");
            assertNotNull(leader, "No leader elected");
            assertEquals("nodeA", leader.getId());

            try (final DistributedCache cache = new DistributedCache(raftManager.getEventBus(),
                    List.of(nodeA), partitionMap)) {
                final RaftLog<KeyDataInput> log = assertDoesNotThrow(
                        () -> cache.put("single-node-key", Map.of("value", "lone".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put to commit on the single-node cluster within the timeout");

                final KeyDataOutput output = cache.get("single-node-key")
                        .orElseThrow(() -> new AssertionError("Expected single-node-key to be visible immediately after put completed"));
                assertEquals("lone", new String(output.getData().get("value"), StandardCharsets.UTF_8), "Applied entry should be the committed write");
                assertEquals(1L, output.getVersion(), "Entry should be applied exactly once");
                assertTrue(cache.getLastAppliedIndex() >= log.getTermIndex().getIndex(),
                        "Cache applied index " + cache.getLastAppliedIndex() + " is below the committed index "
                                + log.getTermIndex().getIndex());
            }
        }
    }

    // DELETE over Raft on the single-node cluster path: delete commits on its own log and
    // applies locally, and the no-op delete / re-put ordering holds there too
    @ParameterizedTest
    @MethodSource("provideIterations")
    void testPutDeleteSingleNodeCluster(int iteration) {
        final InMemoryTopologyDiscovery inMemoryTopologyDiscovery = new InMemoryTopologyDiscovery();
        final PartitionMap partitionMap = new PartitionMap(new EventBus(), 4);
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(inMemoryTopologyDiscovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            inMemoryTopologyDiscovery
                    .addKnownNode(nodeA.getNodeAddress());
            middleware.addNode(nodeA);

            // Starting the nodes will begin election timeouts
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            final RaftNode leader = awaitLeader(middleware, "Did not get expected single-node leader");
            assertNotNull(leader, "No leader elected");
            assertEquals("nodeA", leader.getId());

            try (final DistributedCache cache = new DistributedCache(raftManager.getEventBus(),
                    List.of(nodeA), partitionMap)) {
                assertDoesNotThrow(
                        () -> cache.put("single-del-key", Map.of("value", "v1".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put to commit on the single-node cluster within the timeout");
                assertTrue(cache.get("single-del-key").isPresent(), "Key should be present after put");

                assertDoesNotThrow(
                        () -> cache.delete("single-del-key").get(5, TimeUnit.SECONDS),
                        "Expected delete to commit on the single-node cluster within the timeout");
                assertTrue(cache.get("single-del-key").isEmpty(),
                        "Key should be absent immediately after the delete future completed");

                assertDoesNotThrow(
                        () -> cache.put("single-del-key", Map.of("value", "v2".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected re-put to commit on the single-node cluster within the timeout");
                final KeyDataOutput output = cache.get("single-del-key")
                        .orElseThrow(() -> new AssertionError("Expected single-del-key to be visible immediately after the re-put"));
                assertEquals("v2", new String(output.getData().get("value"), StandardCharsets.UTF_8), "The re-put should be the authoritative value");
                assertEquals(3L, output.getVersion(),
                        "v1(1) -> delete(2) -> v2(3): every write applied exactly once, in log order");
            }
        }
    }

    // EXPIRE over Raft (Signed-off work plan, item 2/TTL): the facade routes an EXPIRE through
    // the leader like a SET/DELETE, the entry carries its TTL through replication, and once the
    // (deterministic, cluster-wide) clock passes the deadline the key reads absent on every node.
    @ParameterizedTest
    @MethodSource("provideIterations")
    void testExpireThroughCluster(int iteration) {
        final InMemoryTopologyDiscovery inMemoryTopologyDiscovery = new InMemoryTopologyDiscovery();
        // One clock for the whole in-process cluster: expiration is resolved at apply time
        // against this clock, so advancing it makes the expiry deterministic without sleeping
        final MutableClock clusterClock = new MutableClock(Instant.EPOCH);
        final PartitionMap partitionMap = new PartitionMap(new EventBus(), 4, clusterClock);
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(inMemoryTopologyDiscovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            final RaftNode nodeB = raftManager.newNode("nodeB", new NodeAddress("addressB"));
            final RaftNode nodeC = raftManager.newNode("nodeC", new NodeAddress("addressC"));
            inMemoryTopologyDiscovery
                    .addKnownNode(nodeA.getNodeAddress())
                    .addKnownNode(nodeB.getNodeAddress())
                    .addKnownNode(nodeC.getNodeAddress());
            middleware.addNode(nodeA).addNode(nodeB).addNode(nodeC);

            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            final RaftNode leader = awaitLeader(middleware, "Did not get expected leader");
            assertNotNull(leader, "No leader elected");

            try (final DistributedCache cache = new DistributedCache(raftManager.getEventBus(),
                    List.of(nodeA, nodeB, nodeC), partitionMap)) {
                assertDoesNotThrow(
                        () -> cache.put("ttl-key", Map.of("value", "v1".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put(v1) to commit through the leader within the timeout");
                assertTrue(cache.get("ttl-key").isPresent(), "Key should be present after put(v1)");

                // EXPIRE is a replicated write: the future only completes after the entry is
                // committed AND applied (apply-then-acknowledge), pinning the deadline at clock 0 + 2s
                assertDoesNotThrow(
                        () -> cache.expire("ttl-key", Duration.ofSeconds(2L)).get(5, TimeUnit.SECONDS),
                        "Expected expire to commit through the leader within the timeout");
                assertTrue(cache.get("ttl-key").isPresent(),
                        "Key must still be readable before its expiry deadline has passed");

                clusterClock.advanceMillis(1500L);
                assertTrue(cache.get("ttl-key").isPresent(),
                        "Key must still be present just under half the TTL later than its deadline... "
                                + "at 1500ms, well before the 2000ms deadline");

                clusterClock.advanceMillis(600L); // now past the 2000ms deadline
                assertTrue(cache.get("ttl-key").isEmpty(),
                        "Key must read absent once the deadline has passed, on the reading node");

                // EXPIRE of an absent key is a no-op through the facade: the future completes
                // normally (idempotent for the client)
                assertDoesNotThrow(
                        () -> cache.expire("never-written", Duration.ofSeconds(2L)).get(5, TimeUnit.SECONDS),
                        "Expected expire of an absent key to complete without error");
                assertTrue(cache.get("never-written").isEmpty(),
                        "EXPIRE of an absent key must not create an entry");
            }
        }
    }

    // EXPIRE on the single-node cluster path: the same semantics without any peer traffic
    @ParameterizedTest
    @MethodSource("provideIterations")
    void testExpireSingleNodeCluster(int iteration) {
        final InMemoryTopologyDiscovery inMemoryTopologyDiscovery = new InMemoryTopologyDiscovery();
        final MutableClock clusterClock = new MutableClock(Instant.EPOCH);
        final PartitionMap partitionMap = new PartitionMap(new EventBus(), 4, clusterClock);
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(inMemoryTopologyDiscovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            inMemoryTopologyDiscovery
                    .addKnownNode(nodeA.getNodeAddress());
            middleware.addNode(nodeA);

            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            final RaftNode leader = awaitLeader(middleware, "Did not get expected single-node leader");
            assertNotNull(leader, "No leader elected");
            assertEquals("nodeA", leader.getId());

            try (final DistributedCache cache = new DistributedCache(raftManager.getEventBus(),
                    List.of(nodeA), partitionMap)) {
                assertDoesNotThrow(
                        () -> cache.put("single-ttl-key", Map.of("value", "v1".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put to commit on the single-node cluster within the timeout");
                assertDoesNotThrow(
                        () -> cache.expire("single-ttl-key", Duration.ofSeconds(2L)).get(5, TimeUnit.SECONDS),
                        "Expected expire to commit on the single-node cluster within the timeout");
                assertTrue(cache.get("single-ttl-key").isPresent(),
                        "Key must still be present before its deadline, on the single-node cluster");

                clusterClock.advanceMillis(2100L);
                assertTrue(cache.get("single-ttl-key").isEmpty(),
                        "Key must read absent once its deadline has passed, on the single-node cluster");
            }
        }
    }

    // The scheduled sweeper: expired entries are read as absent immediately (lazy),
    // but the sweeper must physically drop them (a DeleteDataEvent per removal) so
    // expired keys do not accumulate for the life of the process.
    @Test
    void testScheduledSweepPhysicallyDropsExpiredEntries() {
        final InMemoryTopologyDiscovery inMemoryTopologyDiscovery = new InMemoryTopologyDiscovery();
        final MutableClock clusterClock = new MutableClock(Instant.EPOCH);
        final EventBus mapEventBus = new EventBus();
        final PartitionMap partitionMap = new PartitionMap(mapEventBus, 4, clusterClock);
        final List<String> sweptKeys = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        mapEventBus.subscribe(new EventSubscriber() {
            @Override
            public void onEvent(Object event) {
                if (event instanceof com.github.jocull.raftcache.lib.event.events.DeleteDataEvent deleted) {
                    sweptKeys.add(deleted.getKey());
                }
            }
        });
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(inMemoryTopologyDiscovery, middleware)) {
            final RaftNode nodeA = raftManager.newNode("nodeA", new NodeAddress("addressA"));
            inMemoryTopologyDiscovery.addKnownNode(nodeA.getNodeAddress());
            middleware.addNode(nodeA);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());
            assertNotNull(awaitLeader(middleware, "Did not get expected single-node leader"));

            try (final DistributedCache cache = new DistributedCache(raftManager.getEventBus(),
                    List.of(nodeA), partitionMap, Duration.ofMillis(200L))) {
                assertDoesNotThrow(
                        () -> cache.put("sweep-key", Map.of("value", "v1".getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS),
                        "Expected put to commit on the single-node cluster within the timeout");
                assertDoesNotThrow(
                        () -> cache.expire("sweep-key", Duration.ofMillis(1000L)).get(5, TimeUnit.SECONDS),
                        "Expected expire to commit on the single-node cluster within the timeout");

                // Before the deadline, sweeps run but remove nothing.
                try {
                    TimeUnit.MILLISECONDS.sleep(450L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                assertFalse(sweptKeys.contains("sweep-key"), "No sweep may drop the key before its deadline");

                clusterClock.advanceMillis(1500L); // past the deadline
                final long deadline = System.currentTimeMillis() + 5_000L;
                while (System.currentTimeMillis() < deadline && !sweptKeys.contains("sweep-key")) {
                    try {
                        TimeUnit.MILLISECONDS.sleep(50L);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
                assertTrue(sweptKeys.contains("sweep-key"),
                        "The scheduled sweeper must physically drop the expired entry");
            }
        }
    }

    @Test
    void testConstructorRejectsEmptyNodeList() {
        assertThrows(IllegalArgumentException.class,
                () -> new DistributedCache(new EventBus(), List.of(), new PartitionMap(new EventBus(), 1)),
                "The cache needs at least one node to route writes through");
    }

    private RaftNode awaitLeader(PassThruMiddleware middleware, String message) {
        return assertResultWithinTimeout(message, 5, TimeUnit.SECONDS, () -> middleware.getAddressRaftNodeMap().values().stream()
                .filter(r -> NodeStates.LEADER.equals(r.getNodeState().join()))
                .max(Comparator.comparingInt(r -> r.getCurrentTermIndex().join().getTerm()))
                .orElse(null));
    }

    private <T> T assertResultWithinTimeout(String message, long wait, TimeUnit unit, Supplier<T> fnAction) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        while (System.currentTimeMillis() < deadline) {
            final T result = fnAction.get();
            if (result != null) {
                return result;
            }
            try {
                //noinspection BusyWait
                Thread.sleep(50);
            } catch (InterruptedException ex) {
                throw new RuntimeException(ex);
            }
        }
        throw new AssertionError(message);
    }
}
