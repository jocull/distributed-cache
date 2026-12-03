package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.data.Snapshot;
import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import com.github.jocull.raftcache.lib.raft.messages.ClusterOperation;
import com.github.jocull.raftcache.proto.raft.communication.ClusterJoinRequest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * MEMBERSHIP.md stage 4 pins: the newcomer starts empty and ends at the committed
 * term/index -- and until its apply catches up, a commit that WOULD need its count must
 * not reach a majority. That is the "register-and-immediately-quorum-count" bug the
 * announce-refusal guards against ({@code getMajorityCount()} inflation): a connection
 * record for an admitted member does not count as a witness; only an applied tail does.
 *
 * <p>Phase A pins the refusal: 2 -&gt; 3, the sole replica sealed at the join index, the
 * newcomer admitted with a live leader connection record and an EMPTY (0,0) tail -- the
 * entry appended after the join must not commit. The hold's only cause is that empty
 * tail, with every bug precondition present (fold ran, majority two-of-three, member
 * registered, leader unchanged).
 *
 * <p>Phase B pins the recovery through the install path: starting the newcomer is what
 * lets it apply -- it gains a snapshot boundary (it never held an append tail to
 * acknowledge), and its now-real tail carries that same stuck entry to a legitimate
 * two-of-three commit with the other peer still sealed.
 */
public class MembershipStage4Test {

    @Test
    void anAdmittedButUnstartedNewcomerIsNotCountedUntilItApplies() throws Exception {
        // Same rule as the earlier stages: the discovery instance MUST be the one handed
        // to the manager (RaftManager passes it to every node it creates and to the
        // join-link bridge); a separate instance would be invisible to
        // connectWithTopology() and no cluster would form.
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        // RC8: this test commits ~6 entries and relies on the leader compacting the moment
        // quorum is at the commit point (the pre-RC8 strict "committed > start" gate), so
        // shrink the trigger to 1 for the duration of the test and restore the production
        // value afterwards (threshold 1 IS the old gate).
        final int savedCompactionTriggerEntries = RaftNodeBehaviorLeader.COMPACTION_TRIGGER_ENTRIES;
        RaftNodeBehaviorLeader.COMPACTION_TRIGGER_ENTRIES = 1;
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            // 2-node base cluster: the pre-change config is {leader, peer}, quorum 2-of-2.
            final RaftNode nodeL = raftManager.newNode("nodeL", new NodeAddress("addressL"));
            final RaftNode nodeP = raftManager.newNode("nodeP", new NodeAddress("addressP"));
            discovery.addKnownNode(nodeL.getNodeAddress())
                    .addKnownNode(nodeP.getNodeAddress());
            middleware.addNode(nodeL).addNode(nodeP);
            middleware.getAddressRaftNodeMap().values().forEach(node -> node.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(node -> node.start().join());

            final RaftNode leader = assertElectedOneLeaderOneFollower(middleware);
            final RaftNodeImpl leaderImpl = (RaftNodeImpl) leader;
            final RaftNode peer = middleware.getAddressRaftNodeMap().values().stream()
                    .filter(node -> !node.equals(leader))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("the 2-node cluster has no peer"));

            // A log long enough for the leader to compact behind a snapshot boundary,
            // and a capture supplier sized to the committed position at capture time:
            // the lagging newcomer is then driven the install path, with no append
            // fallback to hide behind (its tail is below the start point).
            leader.setSnapshotSupplier(() -> {
                final TermIndex committed = leaderImpl.logs.getCommittedTermIndex();
                return new Snapshot(committed.getTerm(), committed.getIndex(), Map.of());
            });
            for (int i = 1; i <= 5; i++) {
                leader.submit("stage4-data-" + i).get(5, TimeUnit.SECONDS);
            }
            assertWithinTimeout("the committed data log was not compacted behind a snapshot boundary",
                    10, TimeUnit.SECONDS, () -> leaderImpl.logs.hasStartPointSnapshot());

            // The newcomer: created, linked SEQUENTIALLY from the main thread, never started.
            // The two connectTo() calls run BEFORE the join so that neither neighbor's
            // executor is busy when PassThruMiddleware.openChannel needs it: a fresh pair
            // blocks the SOURCE node's single-thread executor until the TARGET's executor
            // services the accept -- so the manager's post-commit fan-out (which enqueues
            // connectWithTopology on every managed node at once, with D newly discoverable)
            // would loop three concurrently-entering openChannels and never complete. After
            // the pre-connect, both ends of every link are registered (newConnection and
            // onNewConnection), so that fan-out finds hasNodeConnection true, skips, and is
            // a no-op. RaftNodeImpl construction leaves D as a FollowerInitial; in that
            // unstarted state the handshake handlers (intro/announce) still run -- and they
            // are the ONLY way D ever learns the cluster (no leader-driven announce exists),
            // so the handshake must complete BEFORE the join goes pending-and-unadmitted,
            // when gate (a) refuses the very intros that would carry it. D learns the cluster
            // -- but it applies nothing (FollowerInitial rejects every Raft protocol
            // message), which is exactly the state the Phase A pin needs.
            final RaftNode nodeD = raftManager.newNode("nodeD", new NodeAddress("addressD"));
            final RaftNodeImpl nodeDImpl = (RaftNodeImpl) nodeD;
            discovery.addKnownNode(nodeD.getNodeAddress());
            middleware.addNode(nodeD);
            nodeD.connectTo(nodeL.getNodeAddress()).join();
            nodeD.connectTo(nodeP.getNodeAddress()).join();

            assertWithinTimeout("the members did not admit the linked newcomer",
                    10, TimeUnit.SECONDS, () ->
                            knownNodeIds(nodeL).contains("nodeD")
                                    && knownNodeIds(nodeP).contains("nodeD")
                                    && Set.of("nodeL", "nodeP", "nodeD").equals(knownNodeIds(nodeD)));

            leader.submit(join("nodeD", nodeD.getNodeAddress())).get(5, TimeUnit.SECONDS);

            final Set<String> members = Set.of("nodeL", "nodeP", "nodeD");
            assertWithinTimeout("the newcomer never learned the post-join cluster",
                    10, TimeUnit.SECONDS, () ->
                            members.equals(knownNodeIds(nodeD))
                                    && nodeDImpl.clusterTopology.getMajorityCount() == 2
                                    && leaderImpl.clusterTopology.getMajorityCount() == 2
                                    && hasConnection(leaderImpl, "nodeD"));

            assertEquals(0L, tailOf(leaderImpl, "nodeD"),
                    "the unstarted newcomer applied nothing, so its witness tail is empty");

            // --- Phase A (the pin): the post-fold cluster is two-of-three; the entry
            // appended now needs the newcomer's count, and the only other witness is
            // the peer, sealed at exactly the join index.
            final long commitAtJoin = leaderImpl.logs.getCommittedTermIndex().getIndex();
            middleware.interrupt(peer.getNodeAddress());
            final CompletableFuture<RaftLog<String>> epilogue = leader.submit("stage4-epilogue");
            assertWithinTimeout("the epilogue was not appended on the leader",
                    5, TimeUnit.SECONDS,
                    () -> leaderImpl.logs.getCurrentTermIndex().getIndex() > commitAtJoin);

            //noinspection BusyWait
            Thread.sleep(1000);

            assertFalse(epilogue.isDone(),
                    "joining a member and counting it immediately must not commit an entry it never applied");
            assertEquals(commitAtJoin, leaderImpl.logs.getCommittedTermIndex().getIndex(),
                    "the commit position is still the join entry");
            assertEquals(0L, tailOf(leaderImpl, "nodeD"),
                    "the sole hold is the newcomer's empty tail -- the registration is present and counted as nothing");
            assertEquals(NodeStates.LEADER, leader.getNodeState().join(),
                    "the hold is the quorum, not a re-election");

            // --- Phase B (the recovery): starting the node is what lets it apply --
            // and only then may its count carry the entry to commit.
            nodeD.start().join();

            assertWithinTimeout("the epilogue did not commit once the newcomer actually applied",
                    15, TimeUnit.SECONDS, epilogue::isDone);
            assertTrue(nodeDImpl.logs.hasStartPointSnapshot(),
                    "the newcomer caught up the install way: it had no append tail, only a snapshot boundary");
            assertEquals(leaderImpl.logs.getCurrentTermIndex().getIndex(),
                    nodeDImpl.logs.getCurrentTermIndex().getIndex(),
                    "the newcomer's tail is at the leader's tail");
            assertEquals(NodeStates.FOLLOWER, nodeD.getNodeState().join(),
                    "the caught-up newcomer is a follower of the same leader");
            assertEquals(commitAtJoin + 1, leaderImpl.logs.getCommittedTermIndex().getIndex(),
                    "the epilogue committed on a real two-of-three -- the other peer is still sealed");

            // The seal lifts and the whole cluster converges to the same tail and map.
            middleware.restore(peer.getNodeAddress());
            final long finalTail = leaderImpl.logs.getCurrentTermIndex().getIndex();
            assertWithinTimeout("the sealed peer did not catch up after the seal lifted",
                    10, TimeUnit.SECONDS, () -> tailOf(leaderImpl, peer.getId()) == finalTail);
            assertWithinTimeout("the newcomer's adopted tail dropped after the epilogue committed",
                    10, TimeUnit.SECONDS, () -> tailOf(leaderImpl, "nodeD") == finalTail);
            for (final RaftNode node : new RaftNode[]{nodeL, nodeP, nodeD}) {
                assertWithinTimeout(node.getId() + " did not settle on the full cluster map",
                        10, TimeUnit.SECONDS, () -> members.equals(knownNodeIds(node)));
            }
        } finally {
            RaftNodeBehaviorLeader.COMPACTION_TRIGGER_ENTRIES = savedCompactionTriggerEntries;
        }
    }

    private static boolean hasConnection(RaftNodeImpl leader, String nodeId) {
        return leader.getActiveConnections().stream()
                .anyMatch(c -> nodeId.equals(c.getRemoteNodeId()));
    }

    private static long tailOf(RaftNodeImpl leader, String nodeId) {
        return leader.getActiveConnections().stream()
                .filter(c -> nodeId.equals(c.getRemoteNodeId()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("the leader holds no connection record for " + nodeId))
                .getTermIndex().getIndex();
    }

    private static ClusterJoinRequest join(String nodeId, NodeAddress nodeAddress) {
        return new ClusterJoinRequest()
                .setNodeId(nodeId)
                .setNodeAddress(nodeAddress)
                .setOperation(ClusterOperation.JOIN);
    }

    private static Set<String> knownNodeIds(RaftNode node) {
        return node.getKnownNodes().join().stream()
                .map(NodeIdentifier::getId)
                .collect(Collectors.toSet());
    }

    private static RaftNode findLeader(PassThruMiddleware middleware) {
        return middleware.getAddressRaftNodeMap().values().stream()
                .filter(node -> NodeStates.LEADER.equals(node.getNodeState().join()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no leader present"));
    }

    private static RaftNode assertElectedOneLeaderOneFollower(PassThruMiddleware middleware) {
        assertWithinTimeout("cluster did not settle with one leader and one follower",
                10, TimeUnit.SECONDS, () -> {
                    final List<RaftNode> nodes = new ArrayList<>(middleware.getAddressRaftNodeMap().values());
                    final long leaders = nodes.stream().filter(n -> NodeStates.LEADER.equals(n.getNodeState().join())).count();
                    final long followers = nodes.stream().filter(n -> NodeStates.FOLLOWER.equals(n.getNodeState().join())).count();
                    return leaders == 1 && followers == 1;
                });
        return findLeader(middleware);
    }

    private static void assertWithinTimeout(String message, long wait, TimeUnit unit, Supplier<Boolean> condition) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        while (System.currentTimeMillis() < deadline) {
            if (Boolean.TRUE.equals(condition.get())) {
                return;
            }
            try {
                //noinspection BusyWait
                Thread.sleep(25);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(ex);
            }
        }
        fail(message);
    }
}
