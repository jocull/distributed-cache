package com.github.jocull.raftcache.containers;

import com.github.jocull.raftcache.core.MembershipPolicy;
import com.github.jocull.raftcache.it.HistoryClient;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.proto.admin.v1.RemoveRequest;
import com.github.jocull.raftcache.proto.admin.v1.RemoveResponse;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.sim.LinearizabilityChecker;
import com.github.jocull.raftcache.sim.Op;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Phase 5's exit suite (docs/PLAN.md): the real image, real processes, real Docker networking.
 * Every scenario runs under client load; at the end the recorded history must be linearizable
 * and the surviving replicas byte-identical.
 */
class ContainerClusterTest {
    private static final Logger log = LoggerFactory.getLogger(ContainerClusterTest.class);
    private static final List<String> THREE = List.of("n1", "n2", "n3");
    private static final long FORM_MS = 60_000;

    private ContainerCluster cluster;
    private final List<Op> history = new ArrayList<>();
    private final List<HistoryClient> clients = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();

    @AfterEach
    void tearDown() {
        stopLoad();
        if (cluster != null) {
            cluster.close();
        }
    }

    /** Starts {@code names}; the first may bootstrap, every node has the first three as seeds. */
    private MembersResponse form(List<String> names) throws Exception {
        cluster = new ContainerCluster(THREE);
        for (String n : names) {
            cluster.start(n, n.equals("n1"));
        }
        return cluster.await(names.size() + " voters", names,
                m -> ContainerCluster.voters(m).size() == names.size() && m.getMembersList().stream()
                        .allMatch(s -> s.getVoter()), FORM_MS);
    }

    private void startLoad(List<String> names) {
        final Map<String, CacheGrpc.CacheBlockingStub> stubs = new TreeMap<>();
        names.forEach(n -> stubs.put(n, cluster.cache(n)));
        final AtomicInteger opIds = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            final HistoryClient c = new HistoryClient(i, stubs, history, opIds, List.of("a", "b", "c"));
            clients.add(c);
            final Thread t = new Thread(c, "history-" + i);
            threads.add(t);
            t.start();
        }
    }

    private void stopLoad() {
        clients.forEach(HistoryClient::stop);
        for (Thread t : threads) {
            try {
                t.join(60_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        clients.clear();
        threads.clear();
    }

    private void checkHistoryAndState(List<String> survivors) throws InterruptedException {
        stopLoad();
        final List<Op> ops;
        synchronized (history) {
            ops = new ArrayList<>(history);
        }
        final long ok = ops.stream().filter(op -> op.status == Op.Status.OK).count();
        final Map<String, Long> outcomes = new TreeMap<>();
        ops.forEach(op -> outcomes.merge(op.type + "/" + op.status, 1L, Long::sum));
        log.info("history: {} operations, {} ok; {}", ops.size(), ok, outcomes);
        assertTrue(ok > 50, "the clients made progress: " + ok + " ok of " + ops.size());
        final LinearizabilityChecker.Result result = LinearizabilityChecker.check(ops);
        assertTrue(result.ok(), "not linearizable on key " + result.key() + ": " + result.explanation());
        cluster.assertIdenticalState(survivors);
    }

    private static String idOf(MembersResponse m, String name) {
        return ContainerCluster.voters(m).stream().filter(id -> MembershipPolicy.nameOf(id).equals(name)).findFirst()
                .orElseThrow(() -> new AssertionError(name + " is not a voter in " + m));
    }

    private static boolean votersAre(MembersResponse m, int count, List<String> names) {
        final List<String> voters = ContainerCluster.voters(m);
        return voters.size() == count && m.getMembersList().stream().allMatch(s -> s.getVoter())
                && names.stream().allMatch(n -> voters.stream().anyMatch(id -> MembershipPolicy.nameOf(id).equals(n)));
    }

    @Test
    void bootstrapJoinAndACrashedNodeRejoinsAsANewIncarnation() throws Exception {
        final MembersResponse formed = form(THREE);
        final String oldN2 = idOf(formed, "n2");
        startLoad(THREE);
        Thread.sleep(3_000);

        cluster.crash("n2");
        log.info("crashed n2 ({})", oldN2);
        final MembersResponse after = cluster.await("n2's new incarnation to replace " + oldN2, THREE,
                m -> votersAre(m, 3, THREE) && !ContainerCluster.voters(m).contains(oldN2), 90_000);
        log.info("n2 is back as {}", idOf(after, "n2"));
        Thread.sleep(3_000);
        checkHistoryAndState(THREE);
    }

    @Test
    void aNodeLeavesOnSigtermAndAnOperatorRemovesADeadOne() throws Exception {
        final List<String> four = List.of("n1", "n2", "n3", "n4");
        form(four);
        startLoad(four);
        Thread.sleep(2_000);

        cluster.stopGracefully("n4");
        cluster.await("n4 to leave", THREE, m -> votersAre(m, 3, THREE), 60_000);
        log.info("n4 left");
        Thread.sleep(2_000);

        final MembersResponse before = cluster.leaderView(THREE).orElseThrow();
        final String deadN3 = idOf(before, "n3");
        cluster.killForGood("n3");
        log.info("killed n3 ({}) for good", deadN3);
        Thread.sleep(2_000);
        final RemoveResponse removed = cluster.admin.onLeader(cluster.address("n1"), 30_000,
                s -> s.remove(RemoveRequest.newBuilder().setNodeId(deadN3).build()));
        assertEquals(2, removed.getWarningsCount(), "two voters left: " + removed.getWarningsList());
        cluster.await("n3 removed", List.of("n1", "n2"), m -> votersAre(m, 2, List.of("n1", "n2")), 30_000);
        Thread.sleep(2_000);
        checkHistoryAndState(List.of("n1", "n2"));
    }

    @Test
    void partitionsUnderLoad() throws Exception {
        final MembersResponse formed = form(THREE);
        startLoad(THREE);
        Thread.sleep(2_000);

        final String leader = MembershipPolicy.nameOf(formed.getLeaderId());
        cluster.isolate(leader);
        log.info("isolated the leader {}", leader);
        Thread.sleep(5_000);
        cluster.reconnect(leader);
        Thread.sleep(3_000);

        final String follower = THREE.stream().filter(n -> !n.equals(leader)).findFirst().orElseThrow();
        cluster.isolate(follower);
        log.info("isolated {}", follower);
        Thread.sleep(4_000);
        cluster.reconnect(follower);
        cluster.await("everyone back", THREE, m -> votersAre(m, 3, THREE)
                && m.getMembersList().stream().allMatch(s -> s.getMatchIndex() + 50 >= m.getCommitIndex()), 60_000);
        Thread.sleep(2_000);
        checkHistoryAndState(THREE);
    }

    @Test
    void aRollingRestartUnderLoad() throws Exception {
        MembersResponse view = form(THREE);
        startLoad(THREE);
        Thread.sleep(2_000);
        for (String name : THREE) {
            final String old = idOf(view, name);
            final List<String> others = THREE.stream().filter(n -> !n.equals(name)).toList();
            cluster.stopGracefully(name);
            cluster.await(name + " to leave", others, m -> votersAre(m, 2, others), 60_000);
            cluster.startAgain(name);
            view = cluster.await(name + " to rejoin", THREE,
                    m -> votersAre(m, 3, THREE) && !ContainerCluster.voters(m).contains(old), 90_000);
            log.info("{} restarted as {}", old, idOf(view, name));
            assertFalse(ContainerCluster.voters(view).contains(old));
            Thread.sleep(1_000);
        }
        checkHistoryAndState(THREE);
    }
}
