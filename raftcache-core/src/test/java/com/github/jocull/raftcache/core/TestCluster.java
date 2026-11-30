package com.github.jocull.raftcache.core;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * A tiny synchronous harness for unit tests: messages are delivered immediately and in order,
 * with optional isolation and drop rules. The randomized, fault-injecting harness lives in
 * raftcache-sim.
 */
final class TestCluster {
    final RaftConfig config;
    final TreeMap<String, RaftNode> nodes = new TreeMap<>();
    /** Committed command payloads applied by each node, in order (snapshots reset this to their marker). */
    final TreeMap<String, List<String>> applied = new TreeMap<>();
    final TreeMap<String, List<ReadState>> reads = new TreeMap<>();
    final TreeSet<String> isolated = new TreeSet<>();
    Predicate<Message> drop = m -> false;
    final List<Message> delivered = new ArrayList<>();
    private final Random random;

    private TestCluster(RaftConfig config, long seed) {
        this.config = config;
        this.random = new Random(seed);
    }

    static TestCluster of(int size) {
        return of(size, RaftConfig.defaults(), 1);
    }

    static TestCluster of(int size, RaftConfig config, long seed) {
        final TestCluster c = new TestCluster(config, seed);
        final List<String> ids = IntStream.rangeClosed(1, size).mapToObj(i -> "n" + i).collect(Collectors.toList());
        for (String id : ids) {
            c.add(RaftNode.bootstrap(id, ids, config, new Random(c.random.nextLong())));
        }
        return c;
    }

    RaftNode join(String id) {
        return add(RaftNode.join(id, config, new Random(random.nextLong())));
    }

    private RaftNode add(RaftNode node) {
        nodes.put(node.id(), node);
        applied.put(node.id(), new ArrayList<>());
        reads.put(node.id(), new ArrayList<>());
        return node;
    }

    RaftNode node(String id) {
        return nodes.get(id);
    }

    void tick(int times) {
        for (int i = 0; i < times; i++) {
            nodes.values().forEach(RaftNode::tick);
            deliver();
        }
    }

    /** Ticks until a single leader is known to everyone connected, failing after a bound. */
    RaftNode awaitLeader() {
        for (int i = 0; i < 1000; i++) {
            final RaftNode leader = leader();
            if (leader != null) {
                return leader;
            }
            tick(1);
        }
        throw new AssertionError("no leader elected: " + nodes.values());
    }

    RaftNode leader() {
        RaftNode found = null;
        for (RaftNode n : nodes.values()) {
            if (n.role() == Role.LEADER && !isolated.contains(n.id())) {
                if (found == null || n.term() > found.term()) {
                    found = n;
                }
            }
        }
        return found;
    }

    Proposal propose(String command) {
        final Proposal p = awaitLeader().propose(command.getBytes(StandardCharsets.UTF_8));
        deliver();
        return p;
    }

    /** Drains every node's Ready and delivers messages until the cluster is quiet. */
    void deliver() {
        final ArrayDeque<Message> queue = new ArrayDeque<>();
        for (int guard = 0; guard < 100_000; guard++) {
            for (RaftNode n : nodes.values()) {
                while (n.hasReady()) {
                    final Ready r = n.ready();
                    if (r.snapshotToRestore() != null) {
                        final List<String> list = applied.get(n.id());
                        list.clear();
                        list.add("snapshot@" + r.snapshotToRestore().index() + ":"
                                + new String(r.snapshotToRestore().data(), StandardCharsets.UTF_8));
                    }
                    for (Entry e : r.committedEntries()) {
                        if (e.payload() instanceof Entry.Command c) {
                            applied.get(n.id()).add(new String(c.data(), StandardCharsets.UTF_8));
                        }
                    }
                    reads.get(n.id()).addAll(r.readStates());
                    queue.addAll(r.messages());
                }
            }
            if (queue.isEmpty()) {
                return;
            }
            final Message m = queue.removeFirst();
            if (isolated.contains(m.from()) || isolated.contains(m.to()) || drop.test(m)) {
                continue;
            }
            final RaftNode target = nodes.get(m.to());
            if (target != null) {
                delivered.add(m);
                target.step(m);
            }
        }
        throw new AssertionError("cluster never went quiet");
    }

    Map<String, List<String>> appliedCommands() {
        return applied;
    }
}
