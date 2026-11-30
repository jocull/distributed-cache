package com.github.jocull.raftcache.conformance;

import com.github.jocull.raftcache.core.Role;
import com.github.jocull.raftcache.server.CacheNode;
import com.github.jocull.raftcache.server.Joiner;
import com.github.jocull.raftcache.server.NodeIds;
import com.github.jocull.raftcache.transport.AdminClient;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Three real nodes in this JVM, formed the deployment way (one bootstraps, two join), each
 * behind a {@link FaultProxy} whose address it advertises: every client request, redirect and
 * topology answer goes through the proxies. Plaintext: TLS is the client's own concern.
 */
final class ConformanceCluster implements AutoCloseable {
    final Map<String, CacheNode> nodes = new LinkedHashMap<>();
    final Map<String, FaultProxy> proxies = new LinkedHashMap<>();
    private final AdminClient admin = new AdminClient(null);

    static ConformanceCluster start() throws Exception {
        final ConformanceCluster c = new ConformanceCluster();
        try {
            c.form();
        } catch (Exception | AssertionError e) {
            c.close();
            throw e;
        }
        return c;
    }

    private CacheNode startNode(String name) throws Exception {
        final FaultProxy proxy = new FaultProxy(name);
        proxies.put(name, proxy);
        final CacheNode node = CacheNode.start(CacheNode.Config.local(NodeIds.newIncarnation(name), "conformance",
                List.of(), null, null).withAdvertised(null, proxy.address()).withLeaveTimeoutMs(20_000));
        proxy.connect("127.0.0.1:" + node.clientPort());
        nodes.put(name, node);
        return node;
    }

    private void form() throws Exception {
        final CacheNode n1 = startNode("n1");
        Joiner.join(n1, List.of(), true, admin);
        final CacheNode n2 = startNode("n2");
        final CacheNode n3 = startNode("n3");
        final List<CompletableFuture<Void>> joins = new ArrayList<>();
        for (CacheNode n : List.of(n2, n3)) {
            joins.add(CompletableFuture.runAsync(() -> {
                try {
                    Joiner.join(n, List.of(n1.advertisedClient()), false, admin);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        CompletableFuture.allOf(joins.toArray(CompletableFuture[]::new)).get(60, TimeUnit.SECONDS);
        await("three voters", 30_000, () -> nodes.values().stream().allMatch(n -> n.status().voters() == 3
                && n.status().learners() == 0 && n.status().state() == CacheNode.State.MEMBER));
        leader();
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

    private List<CacheNode> running() {
        return nodes.values().stream().filter(n -> !n.status().stopped()).toList();
    }

    /** The name of the leader every running node agrees on. */
    String leader() throws InterruptedException {
        final String[] found = new String[1];
        await("an agreed leader", 15_000, () -> {
            final List<CacheNode> up = running();
            final CacheNode l = up.stream().filter(n -> n.status().role() == Role.LEADER).findFirst().orElse(null);
            if (l == null || !up.stream().allMatch(n -> l.id().equals(n.status().leaderId()))) {
                return false;
            }
            found[0] = NodeIds.nameOf(l.id());
            return true;
        });
        return found[0];
    }

    String follower() throws InterruptedException {
        final String leader = leader();
        return nodes.keySet().stream().filter(n -> !n.equals(leader) && !nodes.get(n).status().stopped()).findFirst()
                .orElseThrow();
    }

    String address(String name) {
        return proxies.get(name).address();
    }

    List<String> addresses() {
        return proxies.values().stream().map(FaultProxy::address).toList();
    }

    /** Moves leadership to another node and waits until everyone agrees. */
    String transferLeadership() throws Exception {
        final String old = leader();
        final String target = follower();
        nodes.get(old).handOverLeadership(nodes.get(target).id()).get(10, TimeUnit.SECONDS);
        await("leadership to move to " + target, 15_000, () -> {
            try {
                return leader().equals(target);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return true;
            }
        });
        return target;
    }

    /** Every call any proxy saw, in time order. */
    List<FaultProxy.Call> calls() {
        final List<FaultProxy.Call> all = new ArrayList<>();
        proxies.values().forEach(p -> all.addAll(p.calls()));
        all.sort((a, b) -> Long.compare(a.atNanos(), b.atNanos()));
        return all;
    }

    void clearCalls() {
        proxies.values().forEach(FaultProxy::clearCalls);
    }

    void clearRules() {
        proxies.values().forEach(FaultProxy::clearRules);
    }

    @Override
    public void close() {
        nodes.values().forEach(CacheNode::close);
        proxies.values().forEach(FaultProxy::close);
        admin.close();
    }
}
