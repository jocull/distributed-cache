package com.github.jocull.raftcache.it;

import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.GetResponse;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.server.CacheNode;
import com.github.jocull.raftcache.sim.LinearizabilityChecker;
import com.github.jocull.raftcache.sim.Op;
import com.google.protobuf.ByteString;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.Testcontainers;
import org.testcontainers.toxiproxy.ToxiproxyContainer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Real nodes, real sockets, mutual TLS, and network faults from Toxiproxy: partitions,
 * one-way links, latency with jitter, connections reset mid-stream, TCP streams sliced into
 * tiny segments, and limited bandwidth. Skipped without Docker.
 *
 * <p>Toxics go UPSTREAM: a peer stream is a client stream, so its payload flows from the sending
 * node (the proxy's client) to the receiving node (upstream). Downstream carries only HTTP/2
 * control frames.
 */
class NetworkFaultsTest {
    private static final Logger log = LoggerFactory.getLogger(NetworkFaultsTest.class);
    private static final int CLUSTERS = 6;
    private static final int FIRST_PROXY_PORT = 8666;

    private static ToxiproxyContainer toxiproxy;
    private static ToxiproxyClient toxiproxyClient;
    private static final List<int[]> PORTS = new ArrayList<>();
    // The sockets holding each cluster's peer ports until it starts: a port that was free but
    // released early can be handed to some outgoing connection meanwhile (it happened in CI).
    private static final List<ServerSocket[]> RESERVED = new ArrayList<>();
    private static int nextCluster;
    private ProxiedCluster cluster;

    @BeforeAll
    static void startToxiproxy() throws IOException {
        assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
        // Peer ports are fixed up front: the container reaches them through Testcontainers'
        // host port forwarding, which must know them before the container starts.
        final List<Integer> all = new ArrayList<>();
        for (int c = 0; c < CLUSTERS; c++) {
            final int[] ports = new int[3];
            final ServerSocket[] held = new ServerSocket[3];
            for (int i = 0; i < 3; i++) {
                held[i] = new ServerSocket();
                held[i].setReuseAddress(true);
                held[i].bind(new InetSocketAddress("127.0.0.1", 0));
                ports[i] = held[i].getLocalPort();
                all.add(ports[i]);
            }
            PORTS.add(ports);
            RESERVED.add(held);
        }
        Testcontainers.exposeHostPorts(all.stream().mapToInt(Integer::intValue).toArray());
        toxiproxy = new ToxiproxyContainer("ghcr.io/shopify/toxiproxy:2.5.0");
        toxiproxy.start();
        toxiproxyClient = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());
    }

    @AfterAll
    static void stopToxiproxy() throws IOException {
        for (ServerSocket[] held : RESERVED) {
            release(held);
        }
        if (toxiproxy != null) {
            toxiproxy.stop();
        }
    }

    @AfterEach
    void stopCluster() throws IOException {
        if (cluster != null) {
            cluster.close();
        }
    }

    private ProxiedCluster start(String name, UnaryOperator<CacheNode.Config> customize) throws Exception {
        final int index = nextCluster++;
        assertTrue(index < CLUSTERS, "raise CLUSTERS");
        release(RESERVED.get(index));
        // Each cluster gets its own six proxy ports (the container maps 8666-8697).
        cluster = new ProxiedCluster(toxiproxy, toxiproxyClient, PORTS.get(index), FIRST_PROXY_PORT + 6 * index,
                name, customize);
        return cluster;
    }

    private static void release(ServerSocket[] held) throws IOException {
        for (ServerSocket s : held) {
            s.close();
        }
    }

    /**
     * {@code -Dit.mutation=NAME} reintroduces a known bug (a TestMutation or CacheMutation) in
     * every node, to check that the chaos test can fail.
     */
    private static CacheNode.Config withMutation(CacheNode.Config c, String name) {
        if (name.isEmpty()) {
            return c;
        }
        for (com.github.jocull.raftcache.core.TestMutation m : com.github.jocull.raftcache.core.TestMutation.values()) {
            if (m.name().equals(name)) {
                return c.withRaft(c.raft().withMutations(java.util.EnumSet.of(m)));
            }
        }
        return c.withCacheMutations(java.util.EnumSet.of(com.github.jocull.raftcache.cache.CacheMutation.valueOf(name)));
    }

    private static PutRequest put(String key, String value) {
        return PutRequest.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value)).build();
    }

    private static CacheGrpc.CacheBlockingStub deadline(CacheGrpc.CacheBlockingStub stub) {
        return stub.withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    @Test
    void aPartitionedLeaderIsReplacedAndRejoinsWithoutLosingWrites() throws Exception {
        start("partition", c -> c);
        final CacheNode old = cluster.awaitLeader();
        final long v1 = deadline(cluster.client(old)).put(put("k", "before")).getWritten().getVersion();

        cluster.isolate(old.id());
        // The cut-off leader can't commit: this write never gets a definite answer there.
        try {
            cluster.client(old).withDeadlineAfter(500, TimeUnit.MILLISECONDS).put(put("k", "lost?"));
        } catch (StatusRuntimeException expected) {
            // DEADLINE_EXCEEDED, or UNAVAILABLE once check-quorum makes it step down
        }
        ProxiedCluster.await("a new leader on the majority side", 20_000, () -> cluster.nodes.values().stream()
                .anyMatch(n -> n != old && n.status().role() == com.github.jocull.raftcache.core.Role.LEADER));
        final CacheNode next = cluster.nodes.values().stream()
                .filter(n -> n != old && n.status().role() == com.github.jocull.raftcache.core.Role.LEADER)
                .findFirst().orElseThrow();
        final long v2 = deadline(cluster.client(next)).put(put("k", "during")).getWritten().getVersion();
        assertTrue(v2 > v1);

        cluster.heal();
        final CacheNode leader = cluster.awaitLeader();
        cluster.awaitIdenticalState();
        final GetResponse got = deadline(cluster.client(leader)).get(GetRequest.newBuilder().setKey("k").build());
        assertTrue(got.getVersion() >= v2, "the majority's write survived the old leader's return");
        assertNotEquals("before", got.getValue().toStringUtf8());
    }

    @Test
    void slowJitteryLinksSlicedIntoTinySegmentsStillReplicate() throws Exception {
        start("slow", c -> c);
        for (Proxy p : cluster.links.values()) {
            p.toxics().latency("latency", ToxicDirection.UPSTREAM, 20).setJitter(15);
            p.toxics().slicer("slicer", ToxicDirection.UPSTREAM, 16, 4).setSizeVariation(12);
        }
        final CacheGrpc.CacheBlockingStub client = deadline(cluster.client(cluster.awaitLeader()));
        final String big = "x".repeat(20_000);
        for (int i = 0; i < 40; i++) {
            client.put(put("key-" + i, i % 10 == 0 ? big : "value-" + i));
        }
        cluster.awaitIdenticalState();
    }

    @Test
    void connectionsResetMidStreamAreReestablished() throws Exception {
        start("reset", c -> c);
        cluster.awaitLeader();
        final Map<String, CacheGrpc.CacheBlockingStub> stubs = new TreeMap<>();
        for (CacheNode n : cluster.nodes.values()) {
            stubs.put(n.id(), cluster.client(n));
        }
        final long before = cluster.nodes.values().stream().mapToLong(n -> n.transportStats().streamsOpened()).sum();
        final Random random = new Random(1);
        int written = 0;
        for (int round = 0; round < 6; round++) {
            final List<Proxy> victims = new ArrayList<>(cluster.links.values());
            for (Proxy p : victims) {
                if (random.nextBoolean()) {
                    p.toxics().resetPeer("reset", ToxicDirection.UPSTREAM, 100 + random.nextInt(300));
                }
            }
            final long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(800);
            while (System.nanoTime() < until) {
                final CacheNode leader = cluster.anyLeader();
                if (leader == null) {
                    Thread.sleep(20);
                    continue;
                }
                try {
                    stubs.get(leader.id()).withDeadlineAfter(1, TimeUnit.SECONDS).put(put("k" + written, "v"));
                    written++;
                } catch (StatusRuntimeException e) {
                    // the connection was reset mid-write, or leadership moved; try again
                }
            }
            cluster.heal();
        }
        cluster.awaitLeader();
        cluster.awaitIdenticalState();
        final long after = cluster.nodes.values().stream().mapToLong(n -> n.transportStats().streamsOpened()).sum();
        assertTrue(written > 10, "wrote " + written);
        assertTrue(after > before + 3, "streams were re-established: " + before + " -> " + after);
    }

    @Test
    void aFollowerBehindALowBandwidthLinkCatchesUpFromAChunkedSnapshot() throws Exception {
        start("bandwidth", c -> c.withCompaction(50, 0).withRaft(ProxiedCluster.RAFT.withMessageLimits(
                RaftConfig.DEFAULT_MAX_APPEND_BYTES, 4 * 1024)));
        final CacheNode leader = cluster.awaitLeader();
        final String lagger = cluster.nodes.keySet().stream().filter(id -> !id.equals(leader.id())).findFirst().orElseThrow();
        cluster.isolate(lagger);
        final CacheGrpc.CacheBlockingStub client = deadline(cluster.client(leader));
        final String value = "v".repeat(1_000);
        for (int i = 0; i < 300; i++) {
            client.put(put("key-" + (i % 150), value + i));
        }
        assertTrue(leader.status().snapshotIndex() > 100, "the leader compacted past the lagging follower");

        cluster.heal();
        for (var e : cluster.links.entrySet()) {
            if (e.getKey().endsWith("->" + lagger)) {
                e.getValue().toxics().bandwidth("bandwidth", ToxicDirection.UPSTREAM, 64); // KB/s
            }
        }
        cluster.awaitIdenticalState();
        assertTrue(cluster.nodes.get(lagger).status().snapshotIndex() > 100, "caught up from a snapshot");
    }

    /**
     * Clients read, write and compare-and-set while a nemesis cuts nodes off, cuts single links
     * one way, adds latency and resets connections. The recorded history must be linearizable,
     * every write must get a definite outcome, and once healed every node must hold the same
     * state.
     */
    @Test
    void historiesUnderNetworkChaosAreLinearizable() throws Exception {
        start("chaos", c -> withMutation(c.withCompaction(200, 0), System.getProperty("it.mutation", "")));
        cluster.awaitLeader();
        final Map<String, CacheGrpc.CacheBlockingStub> stubs = new TreeMap<>();
        for (CacheNode n : cluster.nodes.values()) {
            stubs.put(n.id(), cluster.client(n));
        }
        final List<Op> history = new ArrayList<>();
        final AtomicInteger opIds = new AtomicInteger();
        final List<HistoryClient> clients = new ArrayList<>();
        final List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            final HistoryClient c = new HistoryClient(i, stubs, history, opIds, List.of("a", "b", "c"));
            clients.add(c);
            final Thread t = new Thread(c, "history-client-" + i);
            threads.add(t);
            t.start();
        }

        final Random random = new Random(7);
        final long chaosUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(Long.getLong("it.chaos.seconds", 20));
        int faults = 0;
        final java.util.TreeSet<String> leaders = new java.util.TreeSet<>();
        while (System.nanoTime() < chaosUntil) {
            final CacheNode leader = cluster.anyLeader();
            if (leader != null) {
                leaders.add(leader.id() + "@" + leader.status().term());
            }
            // Every kind of fault in turn; half the isolations hit the leader.
            final String victim = leader != null && random.nextBoolean() ? leader.id()
                    : ProxiedCluster.IDS.get(random.nextInt(3));
            final List<Proxy> links = new ArrayList<>(cluster.links.values());
            switch (faults % 4) {
                case 0 -> cluster.isolate(victim);
                case 1 -> links.get(random.nextInt(links.size())).disable(); // one direction of one link
                case 2 -> {
                    for (Proxy p : links) {
                        p.toxics().latency("latency", ToxicDirection.UPSTREAM, 10 + random.nextInt(60)).setJitter(20);
                    }
                }
                default -> links.get(random.nextInt(links.size())).toxics()
                        .resetPeer("reset", ToxicDirection.UPSTREAM, random.nextInt(500));
            }
            faults++;
            Thread.sleep(500 + random.nextInt(1_500));
            cluster.heal();
            Thread.sleep(random.nextInt(1_000));
        }
        cluster.heal();
        clients.forEach(HistoryClient::stop);
        for (Thread t : threads) {
            t.join(60_000);
        }

        final long ok = history.stream().filter(o -> o.status == Op.Status.OK).count();
        final long unknown = history.stream().filter(o -> o.status == Op.Status.INFO).count();
        log.info("chaos: {} faults, leaders {}, {} ops ({} ok, {} failed reads, {} unknown)", faults, leaders,
                history.size(), ok, history.stream().filter(o -> o.status == Op.Status.FAIL).count(), unknown);
        assertTrue(leaders.size() > 2, "the faults must actually move leadership around: " + leaders);
        assertEquals(0, unknown, "every write must reach a definite outcome");
        assertTrue(ok > 200, "too little work got done: " + ok);
        final LinearizabilityChecker.Result result = LinearizabilityChecker.check(history);
        assertTrue(result.ok(), "not linearizable on key " + result.key() + ": " + result.explanation());

        cluster.awaitLeader();
        cluster.awaitIdenticalState();
    }
}
