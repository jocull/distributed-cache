package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.core.Role;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.transport.TlsConfig;
import io.grpc.ManagedChannel;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;

/**
 * Real nodes on localhost, talking over real sockets: peers with mutual TLS, clients with TLS.
 * Node addresses can be rewritten (to route through a fault-injecting proxy, for instance).
 */
final class LocalCluster implements AutoCloseable {
    static final Path TLS = Path.of("src", "test", "resources", "tls");

    final List<String> ids;
    final TreeMap<String, CacheNode> nodes = new TreeMap<>();
    private final UnaryOperator<CacheNode.Config> customize;
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final TreeMap<String, String> peerAddressOverrides = new TreeMap<>();

    LocalCluster(int size, UnaryOperator<CacheNode.Config> customize) {
        this.ids = new ArrayList<>();
        for (int i = 1; i <= size; i++) {
            ids.add("n" + i);
        }
        this.customize = customize;
    }

    static TlsConfig tls(String id) {
        return new TlsConfig(TLS.resolve(id + ".pem"), TLS.resolve(id + "-key.pem"), TLS.resolve("ca.pem"));
    }

    CacheNode.Config config(String id) {
        return customize.apply(CacheNode.Config.local(id, "test-cluster", ids, tls(id), tls(id)));
    }

    /** Starts every node. */
    LocalCluster start() throws Exception {
        for (String id : ids) {
            startNode(id);
        }
        return this;
    }

    CacheNode startNode(String id) throws Exception {
        final CacheNode node = CacheNode.start(config(id));
        nodes.put(id, node);
        wire();
        return node;
    }

    /** Tells every running node where every other running node is. */
    void wire() {
        for (CacheNode from : nodes.values()) {
            for (CacheNode to : nodes.values()) {
                if (from != to) {
                    from.setMember(to.id(), peerAddress(from.id(), to.id()), "127.0.0.1:" + to.clientPort());
                }
            }
        }
    }

    /** Route {@code from}'s traffic for {@code to} through {@code address} instead. */
    void overridePeerAddress(String from, String to, String address) {
        peerAddressOverrides.put(from + "->" + to, address);
        wire();
    }

    private String peerAddress(String from, String to) {
        return peerAddressOverrides.getOrDefault(from + "->" + to, "127.0.0.1:" + nodes.get(to).peerPort());
    }

    void stop(String id) {
        final CacheNode node = nodes.remove(id);
        if (node != null) {
            node.close();
        }
    }

    /** The one leader every running node agrees on, waiting up to 10 s for it. */
    CacheNode awaitLeader() throws InterruptedException {
        final CacheNode[] found = new CacheNode[1];
        await("a leader", 10_000, () -> {
            found[0] = null;
            for (CacheNode n : nodes.values()) {
                if (n.status().role() == Role.LEADER) {
                    if (found[0] != null) {
                        return false;
                    }
                    found[0] = n;
                }
            }
            if (found[0] == null) {
                return false;
            }
            for (CacheNode n : nodes.values()) {
                if (!found[0].id().equals(n.status().leaderId())) {
                    return false;
                }
            }
            return true;
        });
        return found[0];
    }

    /** The current leader, or any node if there is none (for polling loops). */
    CacheNode awaitLeaderQuietly() {
        return nodes.values().stream().filter(n -> n.status().role() == Role.LEADER).findFirst()
                .orElse(nodes.firstEntry().getValue());
    }

    CacheNode follower() throws InterruptedException {
        final CacheNode leader = awaitLeader();
        return nodes.values().stream().filter(n -> n != leader).findFirst().orElseThrow();
    }

    CacheGrpc.CacheBlockingStub client(CacheNode node) throws Exception {
        return client(node.clientPort());
    }

    CacheGrpc.CacheBlockingStub client(int port) throws Exception {
        final ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", port)
                .sslContext(GrpcSslContexts.forClient().trustManager(TLS.resolve("ca.pem").toFile()).build())
                .build();
        channels.add(channel);
        return CacheGrpc.newBlockingStub(channel);
    }

    /** Waits until every running node has applied what the leader committed. */
    void awaitConverged() throws InterruptedException {
        await("convergence", 15_000, () -> {
            final Map<Long, Integer> commits = new TreeMap<>();
            nodes.values().forEach(n -> commits.merge(n.status().commitIndex(), 1, Integer::sum));
            return commits.size() == 1;
        });
    }

    static void await(String what, long timeoutMs, BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }

    @Override
    public void close() {
        channels.forEach(ManagedChannel::shutdownNow);
        new ArrayList<>(nodes.keySet()).forEach(this::stop);
    }
}
