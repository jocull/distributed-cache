package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import com.github.jocull.raftcache.lib.raft.messages.ClusterOperation;
import com.github.jocull.raftcache.proto.raft.communication.ClusterJoinRequest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * MEMBERSHIP.md stage 6 pin ("election hardening + partition"): split the cluster
 * *immediately after* a join/leave commits; the two sub-clusters must not both advance
 * commits in the same term — N2 under live conditions, discriminated by the
 * term/index divergence that Pre-Vote alone ({@code RaftNodeBehaviorPreVoteTest}) does
 * not exercise across a membership boundary. Every quorum consumer keeps its single
 * current-config math (OQ-1 = (b)) and the leader-lease voter guard is deliberately
 * absent (OQ-7 = deliver-then-sever): what fences the minority across the split is the
 * post-change quorum (1-of-3 cannot reach 2-of-3) plus the up-to-date rule — both live
 * sides hold a strictly longer tail the moment the majority commits one more entry, so
 * the lagging node's pre-votes and votes are always refused and it can never even
 * reach a winning term.
 *
 * <p>Test A (the join side, 2 → 3): newcomer D is admitted, the join commits under the
 * pre-change two-member config, D starts and lands exactly at the join-index commit —
 * and THEN the split seals D alone. The majority carries one more entry (leader + peer
 * = two-of-three, no re-election, same term) while D's commit sits frozen at the join
 * index: that divergence, with the seat never contested, is the N2 answer at a live
 * membership boundary. Restoring D heals it across the same pipeline.
 *
 * <p>Test B (the leave side, 3 → 4 → 3): ex-member D is admitted but never started —
 * applying nothing — so the leave commits under the pre-change FOUR-member config
 * (leader + both live peers) and severs D at the very commit; the split then seals a
 * live, in-config peer Q. One more entry commits on leader + peer — exactly the commit
 * a not-yet-folded four-config (quorum 3, D's link closed) could never carry — and Q's
 * commit sits frozen at the leave index while it bounces Follower ⇄ Candidate without
 * ever winning.
 */
public class MembershipStage6Test {

    @Test
    void aMajoritySideAdvancesCommitsAcrossThePostJoinSplitWhileTheLaggingMemberIsFrozen() throws Exception {
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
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

            final RaftNode leader = assertElectedOneLeader(List.of(nodeL, nodeP), 1);
            final RaftNodeImpl leaderImpl = (RaftNodeImpl) leader;
            final RaftNode peer = middleware.getAddressRaftNodeMap().values().stream()
                    .filter(node -> !node.equals(leader))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("the 2-node cluster has no peer"));

            // The newcomer: created and pre-connected SEQUENTIALLY from the main thread
            // (stage-4 idiom: the manager's post-commit fan-out then finds every pair
            // already registered and no-ops — no concurrent openChannel loop), and never
            // started. In that unstarted state the intro/announce handshakes still run,
            // which is the only way D learns the cluster.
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

            // 2 -> 3: the join commits under the pre-change two-member config (2-of-2);
            // the fold lands AT the commit, into the three-member config (quorum 2-of-3)
            // that the split about to be cut must survive.
            leader.submit(join("nodeD", nodeD.getNodeAddress())).get(5, TimeUnit.SECONDS);
            final Set<String> members = Set.of("nodeL", "nodeP", "nodeD");
            assertWithinTimeout("the cluster did not fold to the three-member post-join map at quorum 2",
                    10, TimeUnit.SECONDS, () ->
                            members.equals(knownNodeIds(nodeD))
                                    && leaderImpl.clusterTopology.getMajorityCount() == 2
                                    && nodeDImpl.clusterTopology.getMajorityCount() == 2);
            // Starting D is what lets it APPLY at all -- its FollowerInitial state has
            // rejected every Raft protocol message throughout the admission. From here
            // it is a full member, and the append path drives it up to the join index.
            nodeD.start().join();
            assertWithinTimeout("the newcomer did not come up as a follower of the leader",
                    5, TimeUnit.SECONDS, () -> NodeStates.FOLLOWER == nodeD.getNodeState().join());
            final long commitAtJoin = leaderImpl.logs.getCommittedTermIndex().getIndex();
            final long tailAtJoin = leaderImpl.logs.getCurrentTermIndex().getIndex();
            final int termAtJoin = leaderTerm(leader);

            // D catches up (append path: it holds an empty log, the leader a one-entry
            // one) and lands exactly AT the join-index commit — from here the split
            // begins, with D a full member on both sides of it.
            assertWithinTimeout("the newcomer never caught up tail- and commit-wise to the join index",
                    15, TimeUnit.SECONDS, () ->
                            nodeDImpl.logs.getCurrentTermIndex().getIndex() == tailAtJoin
                                    && nodeDImpl.logs.getCommittedTermIndex().getIndex() == commitAtJoin);
            // --- Split IMMEDIATELY after the join commit: D alone is sealed, so this is
            // the 2-of-3 (leader + peer) versus 1-of-3 (D) cut.
            middleware.interrupt(nodeD.getNodeAddress());
            try {
                leader.submit("stage6-postjoin-epilogue").get(5, TimeUnit.SECONDS);

                // The pin (stage 6): term/index divergence across a membership boundary.
                assertEquals(commitAtJoin + 1, leaderImpl.logs.getCommittedTermIndex().getIndex(),
                        "the majority side advanced its commit one entry past the join");
                assertEquals(commitAtJoin, nodeDImpl.logs.getCommittedTermIndex().getIndex(),
                        "the lagging member's commit is frozen at the join index -- the divergence");
                assertNotEquals(leaderImpl.logs.getCommittedTermIndex().getIndex(),
                        nodeDImpl.logs.getCommittedTermIndex().getIndex(),
                        "N2 under live conditions: two different commit positions in the same term");
                assertEquals(termAtJoin, leaderTerm(leader),
                        "the commit carried over WITHOUT a re-election, so the term is unchanged");

                // D cannot contest the seat, and the window below proves it under live
                // conditions: one of three votes against a quorum of two, and both live
                // nodes now hold a strictly longer tail, so the up-to-date rule refuses
                // its pre-votes and its votes alike.
                assertNeverLeads(nodeD, 2500);
            } finally {
                middleware.restore(nodeD.getNodeAddress());
            }

            // Heals across the same pipeline: D re-joins the leader's commit position and
            // tail, the maps settle on the full three, and the healthy two-of-three
            // carries one further commit.
            assertWithinTimeout("the restored member did not rejoin the leader's commit position",
                    15, TimeUnit.SECONDS, () ->
                            nodeDImpl.logs.getCommittedTermIndex().getIndex()
                                    == leaderImpl.logs.getCommittedTermIndex().getIndex()
                                    && nodeDImpl.logs.getCurrentTermIndex().getIndex()
                                    == leaderImpl.logs.getCurrentTermIndex().getIndex());
            for (final RaftNode node : new RaftNode[]{leader, peer, nodeD}) {
                assertWithinTimeout(node.getId() + " did not settle on the full cluster map",
                        10, TimeUnit.SECONDS, () -> members.equals(knownNodeIds(node)));
            }
            assertWithinTimeout("the healed three-member cluster did not carry a further commit (2-of-3)",
                    15, TimeUnit.SECONDS, () -> {
                if (NodeStates.LEADER != leader.getNodeState().join()) {
                    return false; // mid re-election; the next poll retries
                }
                try {
                    return leader.submit("stage6-postjoin-final-write").get(5, TimeUnit.SECONDS) != null;
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(ex);
                } catch (Exception ex) {
                    return false; // refused or timed out (transient demotion); retry next poll
                }
            });
            assertElectedOneLeader(List.of(leader, peer, nodeD), 2);
        }
    }

    @Test
    void aMajoritySideAdvancesCommitsAcrossThePostLeaveSplitWhileTheSealedPeerIsFrozen() throws Exception {
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            // 3-node base cluster: the pre-change config is {leader, peer, seal}, quorum 2.
            final RaftNode nodeL = raftManager.newNode("nodeL", new NodeAddress("addressL"));
            final RaftNode nodeP = raftManager.newNode("nodeP", new NodeAddress("addressP"));
            final RaftNode nodeQ = raftManager.newNode("nodeQ", new NodeAddress("addressQ"));
            discovery.addKnownNode(nodeL.getNodeAddress())
                    .addKnownNode(nodeP.getNodeAddress())
                    .addKnownNode(nodeQ.getNodeAddress());
            middleware.addNode(nodeL).addNode(nodeP).addNode(nodeQ);
            middleware.getAddressRaftNodeMap().values().forEach(node -> node.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(node -> node.start().join());

            final RaftNode leader = assertElectedOneLeader(List.of(nodeL, nodeP, nodeQ), 2);
            final RaftNodeImpl leaderImpl = (RaftNodeImpl) leader;
            final List<RaftNode> nonLeaders = new ArrayList<>(middleware.getAddressRaftNodeMap().values());
            nonLeaders.removeIf(node -> node.equals(leader));
            final RaftNode peer = nonLeaders.get(0); // stays live through the partition
            final RaftNode seal = nonLeaders.get(1); // becomes the sealed minority
            final RaftNodeImpl sealImpl = (RaftNodeImpl) seal;

            // The ex-member: created and pre-connected SEQUENTIALLY to EVERY live node
            // (every pair registered before the join's fan-out — no concurrent openChannel
            // loop), and never started, so it applies nothing: this is what makes the
            // leave below commit under the pre-change FOUR-member config.
            final RaftNode nodeD = raftManager.newNode("nodeD", new NodeAddress("addressD"));
            final RaftNodeImpl nodeDImpl = (RaftNodeImpl) nodeD;
            discovery.addKnownNode(nodeD.getNodeAddress());
            middleware.addNode(nodeD);
            for (final RaftNode live : new RaftNode[]{nodeL, nodeP, nodeQ}) {
                nodeD.connectTo(live.getNodeAddress()).join();
            }
            final Set<String> four = Set.of("nodeL", "nodeP", "nodeQ", "nodeD");
            assertWithinTimeout("the members did not admit the linked newcomer",
                    10, TimeUnit.SECONDS, () ->
                            knownNodeIds(nodeL).contains("nodeD")
                                    && knownNodeIds(nodeP).contains("nodeD")
                                    && knownNodeIds(nodeQ).contains("nodeD")
                                    && four.equals(knownNodeIds(nodeD)));

            // 3 -> 4: the join commits under the pre-change three-member config (2-of-3).
            leader.submit(join("nodeD", nodeD.getNodeAddress())).get(5, TimeUnit.SECONDS);
            assertWithinTimeout("the join did not fold to the four-member map at quorum 3",
                    10, TimeUnit.SECONDS, () ->
                            leaderImpl.clusterTopology.getMajorityCount() == 3
                                    && sealImpl.clusterTopology.getMajorityCount() == 3
                                    && nodeDImpl.clusterTopology.getMajorityCount() == 3);

            // 4 -> 3: the leave must commit under the pre-change FOUR-member config —
            // quorum 3, and with D (unstarted) counting as nothing, the only witnesses
            // are leader + BOTH live peers. That commit AND its fold define the
            // post-change three-member config the split about to be cut must survive.
            leader.submit(leave("nodeD", nodeD.getNodeAddress())).get(5, TimeUnit.SECONDS);
            final Set<String> survivors = Set.of("nodeL", "nodeP", "nodeQ");
            assertWithinTimeout("the leader's map did not fold to the post-leave survivors at quorum 2",
                    10, TimeUnit.SECONDS, () ->
                            survivors.equals(knownNodeIds(leader))
                                    && leaderImpl.clusterTopology.getMajorityCount() == 2);
            assertWithinTimeout("the sealed-side peer's map did not fold to the post-leave survivors",
                    10, TimeUnit.SECONDS, () -> survivors.equals(knownNodeIds(seal)));
            assertWithinTimeout("the leader still holds a live link to the departed member",
                    10, TimeUnit.SECONDS, () -> !hasConnection(leaderImpl, "nodeD"));
            assertFalse(discovery.discoverNodes().contains(nodeD.getNodeAddress()),
                    "the departed member was not cut from discovery (it could be re-admitted on reconnect)");
            assertEquals(0L, nodeDImpl.logs.getCommittedTermIndex().getIndex(),
                    "the ex-member applied nothing and never will -- severed before it could catch up");

            final long commitAtLeave = leaderImpl.logs.getCommittedTermIndex().getIndex();
            final int termAtLeave = leaderTerm(leader);
            // The seal-side peer WITNESSED the leave (it is part of the three that
            // carried it): its commit reached the leave index, and it is exactly there
            // that the divergence about to be cut freezes it.
            assertWithinTimeout("the seal-side peer's commit did not reach the leave index it witnessed",
                    15, TimeUnit.SECONDS,
                    () -> sealImpl.logs.getCommittedTermIndex().getIndex() == commitAtLeave);
            // --- Split IMMEDIATELY after the leave commit: the live seal-side peer is
            // sealed, so this is the 2-of-3 (leader + peer) versus 1-of-3 (seal peer) cut.
            middleware.interrupt(seal.getNodeAddress());
            try {
                leader.submit("stage6-postleave-epilogue").get(5, TimeUnit.SECONDS);

                // The pin (stage 6): term/index divergence across a membership boundary,
                // and this commit alone is the quorum-shrink discriminator -- carrying it
                // on leader + peer (TWO of the three post-change members) is impossible
                // under a not-yet-folded four-member config (quorum 3, D's link severed),
                // so the fold at the leave index must have already landed.
                assertEquals(commitAtLeave + 1, leaderImpl.logs.getCommittedTermIndex().getIndex(),
                        "the majority side advanced its commit one entry past the leave");
                assertEquals(commitAtLeave, sealImpl.logs.getCommittedTermIndex().getIndex(),
                        "the sealed peer's commit is frozen at the leave index -- the divergence");
                assertNotEquals(leaderImpl.logs.getCommittedTermIndex().getIndex(),
                        sealImpl.logs.getCommittedTermIndex().getIndex(),
                        "N2 under live conditions: two different commit positions in the same term");
                assertEquals(termAtLeave, leaderTerm(leader),
                        "the commit carried over WITHOUT a re-election, so the term is unchanged");

                // The sealed peer cannot contest the seat: one of three votes against a
                // quorum of two, and both live nodes now hold a strictly longer tail, so
                // the up-to-date rule refuses its pre-votes and its votes alike.
                assertNeverLeads(seal, 2500);
                assertEquals(0L, nodeDImpl.logs.getCommittedTermIndex().getIndex(),
                        "the ex-member applied nothing and stayed frozen across the split");
            } finally {
                middleware.restore(seal.getNodeAddress());
            }

            // Heals across the same pipeline: the peer rejoins the leader's commit
            // position and tail, the surviving maps stay on the post-leave three, and
            // the healthy two-of-three carries one further commit.
            assertWithinTimeout("the restored peer did not rejoin the leader's commit position",
                    15, TimeUnit.SECONDS, () ->
                            sealImpl.logs.getCommittedTermIndex().getIndex()
                                    == leaderImpl.logs.getCommittedTermIndex().getIndex()
                                    && sealImpl.logs.getCurrentTermIndex().getIndex()
                                    == leaderImpl.logs.getCurrentTermIndex().getIndex());
            for (final RaftNode node : new RaftNode[]{leader, peer, seal}) {
                assertWithinTimeout(node.getId() + " did not settle on the post-leave survivor map",
                        10, TimeUnit.SECONDS, () -> survivors.equals(knownNodeIds(node)));
            }
            assertWithinTimeout("the healed three-member cluster did not carry a further commit (2-of-3)",
                    15, TimeUnit.SECONDS, () -> {
                if (NodeStates.LEADER != leader.getNodeState().join()) {
                    return false; // mid re-election; the next poll retries
                }
                try {
                    return leader.submit("stage6-postleave-final-write").get(5, TimeUnit.SECONDS) != null;
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(ex);
                } catch (Exception ex) {
                    return false; // refused or timed out (transient demotion); retry next poll
                }
            });
            assertElectedOneLeader(List.of(leader, peer, seal), 2);
        }
    }

    // region helpers

    /**
     * The term of {@code node} if it is currently a leader, {@code -1} otherwise.
     * {@code getNodeState()} pins the pending leader term/index ONLY for a LEADER sample;
     * the immediately following {@code getCurrentTermIndex()} consumes that pinned triple,
     * so together they snapshot "the same leader, the same term" for the no-re-election pin.
     */
    private static int leaderTerm(RaftNode node) {
        return NodeStates.LEADER == node.getNodeState().join()
                ? node.getCurrentTermIndex().join().getTerm()
                : -1;
    }

    private static void assertNeverLeads(RaftNode node, long windowMillis) {
        final long deadline = System.currentTimeMillis() + windowMillis;
        while (System.currentTimeMillis() < deadline) {
            assertNotEquals(NodeStates.LEADER, node.getNodeState().join(),
                    node.getId() + " (the lagging member across the split) became LEADER");
            try {
                //noinspection BusyWait
                Thread.sleep(25);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(ex);
            }
        }
    }

    private static ClusterJoinRequest join(String nodeId, NodeAddress nodeAddress) {
        return new ClusterJoinRequest()
                .setNodeId(nodeId)
                .setNodeAddress(nodeAddress)
                .setOperation(ClusterOperation.JOIN);
    }

    private static ClusterJoinRequest leave(String nodeId, NodeAddress nodeAddress) {
        return new ClusterJoinRequest()
                .setNodeId(nodeId)
                .setNodeAddress(nodeAddress)
                .setOperation(ClusterOperation.LEAVE);
    }

    private static boolean hasConnection(RaftNodeImpl node, String nodeId) {
        return node.getActiveConnections().stream()
                .anyMatch(c -> nodeId.equals(c.getRemoteNodeId()));
    }

    private static Set<String> knownNodeIds(RaftNode node) {
        return node.getKnownNodes().join().stream()
                .map(NodeIdentifier::getId)
                .collect(Collectors.toSet());
    }

    private static RaftNode assertElectedOneLeader(List<RaftNode> cluster, int expectedFollowers) {
        assertWithinTimeout("the cluster did not settle with one leader and " + expectedFollowers + " follower(s)",
                10, TimeUnit.SECONDS, () -> {
                    final long leaders = cluster.stream().filter(n -> NodeStates.LEADER.equals(n.getNodeState().join())).count();
                    final long followers = cluster.stream().filter(n -> NodeStates.FOLLOWER.equals(n.getNodeState().join())).count();
                    return leaders == 1 && followers == expectedFollowers;
                });
        return cluster.stream()
                .filter(node -> NodeStates.LEADER.equals(node.getNodeState().join()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no leader present"));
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

    // endregion
}
