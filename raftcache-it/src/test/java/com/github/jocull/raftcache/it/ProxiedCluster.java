package com.github.jocull.raftcache.it;

import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.core.Role;
import com.github.jocull.raftcache.core.TestMutation;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.server.CacheNode;
import com.github.jocull.raftcache.transport.TlsConfig;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import io.grpc.ManagedChannel;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import org.testcontainers.toxiproxy.ToxiproxyContainer;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;

/**
 * Three real nodes in this JVM whose peer traffic all flows through Toxiproxy: every directed
 * link (n1 to n2, n2 to n1, ...) is its own proxy, so a test can cut, slow, slice or reset any
 * single link. Clients connect to nodes directly.
 */
final class ProxiedCluster implements AutoCloseable {
    static final Path TLS = Path.of("src", "test", "resources", "tls");
    static final List<String> IDS = List.of("n1", "n2", "n3");
    /** Election timeouts long enough for the injected latency: 300-600 ms, heartbeats every 30 ms. */
    static final RaftConfig RAFT = new RaftConfig(30, 3, 64, 32, true, true, EnumSet.noneOf(TestMutation.class));

    final TreeMap<String, CacheNode> nodes = new TreeMap<>();
    /** "from->to" to its proxy. */
    final TreeMap<String, Proxy> links = new TreeMap<>();
    private final List<ManagedChannel> channels = new ArrayList<>();

    /**
     * @param peerPorts host ports for n1..n3's peer servers, already exposed to the container
     * @param firstProxyPort the first of six consecutive proxy ports inside the container
     */
    ProxiedCluster(ToxiproxyContainer toxiproxy, ToxiproxyClient client, int[] peerPorts, int firstProxyPort,
                   String name, UnaryOperator<CacheNode.Config> customize) throws Exception {
        for (int i = 0; i < IDS.size(); i++) {
            final String id = IDS.get(i);
            final CacheNode.Config config = customize.apply(new CacheNode.Config(id, "it-" + name, IDS, RAFT, 10, 1_000,
                    10_000, 50_000, tls(id), tls(id), "127.0.0.1", peerPorts[i], 0, 10_000));
            nodes.put(id, CacheNode.start(config));
        }
        int proxyPort = firstProxyPort;
        for (String from : IDS) {
            for (int j = 0; j < IDS.size(); j++) {
                final String to = IDS.get(j);
                if (from.equals(to)) {
                    continue;
                }
                final String linkName = name + "-" + from + "-" + to;
                final Proxy proxy = client.createProxy(linkName, "0.0.0.0:" + proxyPort,
                        "host.testcontainers.internal:" + peerPorts[j]);
                links.put(from + "->" + to, proxy);
                nodes.get(from).setMember(to, toxiproxy.getHost() + ":" + toxiproxy.getMappedPort(proxyPort),
                        "127.0.0.1:" + nodes.get(to).clientPort());
                proxyPort++;
            }
        }
    }

    static TlsConfig tls(String id) {
        return new TlsConfig(TLS.resolve(id + ".pem"), TLS.resolve(id + "-key.pem"), TLS.resolve("ca.pem"));
    }

    /** Cuts every link into and out of {@code id}. */
    void isolate(String id) throws IOException {
        for (var e : links.entrySet()) {
            if (Arrays.asList(e.getKey().split("->")).contains(id)) {
                e.getValue().disable();
            }
        }
    }

    /** Restores every link and removes every toxic. */
    void heal() throws IOException {
        for (Proxy p : links.values()) {
            p.enable();
            for (var toxic : p.toxics().getAll()) {
                toxic.remove();
            }
        }
    }

    /** A node that currently believes it leads (the one with the highest term), or null. */
    CacheNode anyLeader() {
        CacheNode best = null;
        for (CacheNode n : nodes.values()) {
            if (n.status().role() == Role.LEADER && (best == null || n.status().term() > best.status().term())) {
                best = n;
            }
        }
        return best;
    }

    CacheNode awaitLeader() throws InterruptedException {
        final CacheNode[] found = new CacheNode[1];
        await("a leader all nodes agree on", 20_000, () -> {
            found[0] = null;
            for (CacheNode n : nodes.values()) {
                if (n.status().role() == Role.LEADER && (found[0] == null || n.status().term() > found[0].status().term())) {
                    found[0] = n;
                }
            }
            return found[0] != null && nodes.values().stream()
                    .allMatch(n -> found[0].id().equals(n.status().leaderId()));
        });
        return found[0];
    }

    /** Waits until every node has applied the same log and holds byte-identical state. */
    void awaitIdenticalState() throws Exception {
        await("identical state on every node", 30_000, () -> {
            final Map<Long, Integer> commits = new TreeMap<>();
            nodes.values().forEach(n -> commits.merge(n.status().commitIndex(), 1, Integer::sum));
            if (commits.size() != 1) {
                return false;
            }
            try {
                final byte[] first = nodes.firstEntry().getValue().stateSnapshot();
                for (CacheNode n : nodes.values()) {
                    if (!Arrays.equals(first, n.stateSnapshot())) {
                        return false;
                    }
                }
                return true;
            } catch (Exception e) {
                return false;
            }
        });
    }

    CacheGrpc.CacheBlockingStub client(CacheNode node) throws IOException {
        final ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", node.clientPort())
                .sslContext(GrpcSslContexts.forClient().trustManager(TLS.resolve("ca.pem").toFile()).build())
                .build();
        synchronized (channels) {
            channels.add(channel);
        }
        return CacheGrpc.newBlockingStub(channel);
    }

    static void await(String what, long timeoutMs, BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (channels) {
            channels.forEach(ManagedChannel::shutdownNow);
        }
        nodes.values().forEach(CacheNode::close);
        for (Proxy p : links.values()) {
            p.delete();
        }
    }
}
