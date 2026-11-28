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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * MEMBERSHIP.md stage 5 pins (OQ-7 = decide-then-sever): a committed LEAVE removes the
 * leaver from every surviving member's map, cuts it out of the shared discovery (so it can
 * never be re-admitted), and severs the live links to it (so a still-running ex-member with
 * a stale member map has no route left to campaign onto). The whole cut happens AT the
 * commit event and is idempotent.
 *
 * <p>This is the hardened answer to the partition question -- "if one node sees the leave
 * and the other does not, is membership left in a bad state?": membership is the log plus
 * its fold, and the fold runs ONLY on {@code LogsCommitted}. A LEAVE that is merely
 * delivered (appended, replicated) but not yet committed folds nothing, so no member's map
 * changes -- membership is never half-changed. It commits under the PRE-change quorum
 * (counting the leaver itself as a valid witness until the commit), then the fold and the
 * link/discovery cut land together, atomically, at the commit boundary.
 */
public class MembershipStage5Test {

    @Test
    void aCommittedLeaveSeversLinksAndCutsDiscovery() throws Exception {
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeL = raftManager.newNode("nodeL", new NodeAddress("addressL"));
            final RaftNode nodeP = raftManager.newNode("nodeP", new NodeAddress("addressP"));
            final RaftNode nodeD = raftManager.newNode("nodeD", new NodeAddress("addressD"));
            discovery.addKnownNode(nodeL.getNodeAddress())
                    .addKnownNode(nodeP.getNodeAddress())
                    .addKnownNode(nodeD.getNodeAddress());
            middleware.addNode(nodeL).addNode(nodeP).addNode(nodeD);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            assertElectedOneLeaderTwoFollowers(middleware);
            final Roles roles = pickRoles(middleware);
            final Set<String> survivors = Set.of(roles.leader.getId(), roles.peer.getId());

            // Commit a member leaving. The leaver is one of the two non-leaders.
            roles.leader.submit(leave(roles.leaver.getId(), roles.leaver.getNodeAddress()))
                    .get(5, TimeUnit.SECONDS);

            assertLeaveSettled(roles, discovery, survivors);

            // The severed, discovery-cut ex-member never reaches the cluster to campaign.
            assertNeverLeads(roles.leaver, 2500);

            // The surviving two-of-two still carry a commit through.
            roles.leader.submit("after-leave-write").get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void aSecondLeaveOfADepartedMemberIsANoOp() throws Exception {
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeL = raftManager.newNode("nodeL", new NodeAddress("addressL"));
            final RaftNode nodeP = raftManager.newNode("nodeP", new NodeAddress("addressP"));
            final RaftNode nodeD = raftManager.newNode("nodeD", new NodeAddress("addressD"));
            discovery.addKnownNode(nodeL.getNodeAddress())
                    .addKnownNode(nodeP.getNodeAddress())
                    .addKnownNode(nodeD.getNodeAddress());
            middleware.addNode(nodeL).addNode(nodeP).addNode(nodeD);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            assertElectedOneLeaderTwoFollowers(middleware);
            final Roles roles = pickRoles(middleware);
            final Set<String> survivors = Set.of(roles.leader.getId(), roles.peer.getId());

            // First leave: commits and settles.
            roles.leader.submit(leave(roles.leaver.getId(), roles.leaver.getNodeAddress()))
                    .get(5, TimeUnit.SECONDS);
            assertLeaveSettled(roles, discovery, survivors);

            // Second, identical leave: a logged no-op, not an error. The fold is a map
            // remove + departed add (both idempotent); the bridge's discovery cut and
            // link sever are re-runs on already-gone state (both no-ops).
            roles.leader.submit(leave(roles.leaver.getId(), roles.leaver.getNodeAddress()))
                    .get(5, TimeUnit.SECONDS);

            assertLeaveSettled(roles, discovery, survivors);
            roles.leader.submit("after-duplicate-leave-write").get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void aLeaverIsAValidWitnessUnderThePreChangeConfig() throws Exception {
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeL = raftManager.newNode("nodeL", new NodeAddress("addressL"));
            final RaftNode nodeP = raftManager.newNode("nodeP", new NodeAddress("addressP"));
            final RaftNode nodeD = raftManager.newNode("nodeD", new NodeAddress("addressD"));
            discovery.addKnownNode(nodeL.getNodeAddress())
                    .addKnownNode(nodeP.getNodeAddress())
                    .addKnownNode(nodeD.getNodeAddress());
            middleware.addNode(nodeL).addNode(nodeP).addNode(nodeD);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            assertElectedOneLeaderTwoFollowers(middleware);
            final Roles roles = pickRoles(middleware);
            final Set<String> survivors = Set.of(roles.leader.getId(), roles.peer.getId());

            // Seal the SURVIVING peer BEFORE the leave is appended -- so the only second
            // witness the pre-change three could still supply is the leaver itself.
            middleware.interrupt(roles.peer.getNodeAddress());
            try {
                // THIS is the pin: leader + leaver = two-of-three. A post-change
                // (two-of-two survivors) quorum could never commit with the survivor
                // sealed, so the commit succeeding proves the leave counted the leaver
                // under the config it left, not the one it produced.
                roles.leader.submit(leave(roles.leaver.getId(), roles.leaver.getNodeAddress()))
                        .get(5, TimeUnit.SECONDS);
                assertEquals(NodeStates.LEADER, roles.leader.getNodeState().join(),
                        "the commit is the quorum counting the leaver, not a re-election");
            } finally {
                middleware.restore(roles.peer.getNodeAddress());
            }

            // The leaver's own fold removed itself (self-eviction): its map is exactly the
            // two survivors, and it no longer holds a route into the cluster.
            assertLeaveSettled(roles, discovery, survivors);
            assertNeverLeads(roles.leaver, 2500);

            // The surviving two-of-two carry the next commit.
            roles.leader.submit("after-leave-write").get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void aPartiallyDeliveredLeaveLeavesMembershipUntouchedUntilCommit() throws Exception {
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(discovery, middleware)) {
            final RaftNode nodeL = raftManager.newNode("nodeL", new NodeAddress("addressL"));
            final RaftNode nodeP = raftManager.newNode("nodeP", new NodeAddress("addressP"));
            final RaftNode nodeD = raftManager.newNode("nodeD", new NodeAddress("addressD"));
            discovery.addKnownNode(nodeL.getNodeAddress())
                    .addKnownNode(nodeP.getNodeAddress())
                    .addKnownNode(nodeD.getNodeAddress());
            middleware.addNode(nodeL).addNode(nodeP).addNode(nodeD);
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.connectWithTopology().join());
            middleware.getAddressRaftNodeMap().values().forEach(raftNode -> raftNode.start().join());

            assertElectedOneLeaderTwoFollowers(middleware);
            final Roles roles = pickRoles(middleware);
            final Set<String> survivors = Set.of(roles.leader.getId(), roles.peer.getId());
            final RaftNodeImpl leaderImpl = (RaftNodeImpl) roles.leader;

            // Seal BOTH non-leaders so the leader is one-of-three: any leave it appends
            // is delivered-to-no-one and cannot reach the (2-of-3) commit.
            middleware.interrupt(roles.peer.getNodeAddress());
            middleware.interrupt(roles.leaver.getNodeAddress());

            final long commitBefore = leaderImpl.logs.getCommittedTermIndex().getIndex();
            final CompletableFuture<RaftLog<ClusterJoinRequest>> heldLeave =
                    roles.leader.submit(leave(roles.leaver.getId(), roles.leaver.getNodeAddress()));
            assertWithinTimeout("the held leave was not appended on the leader",
                    5, TimeUnit.SECONDS,
                    () -> leaderImpl.logs.getCurrentTermIndex().getIndex() > commitBefore);

            //noinspection BusyWait
            Thread.sleep(1500);

            // The pin for the partition question: delivered-but-not-committed folds
            // nothing. No map changed, nobody was cut from discovery, and the (now
            // channel-sealed) link is still a member of the leader's active set -- so a
            // member reading the cluster still sees the leaver present.
            assertFalse(heldLeave.isDone(),
                    "a leave delivered to no quorum must not commit");
            assertEquals(commitBefore, leaderImpl.logs.getCommittedTermIndex().getIndex(),
                    "the commit position has not advanced -- nothing folded");
            assertTrue(knownNodeIds(roles.leader).contains(roles.leaver.getId()),
                    "no commit, so no fold: the leaver is still in the leader's map");
            assertTrue(discovery.discoverNodes().contains(roles.leaver.getNodeAddress()),
                    "no commit, so no discovery cut: the leaver is still discoverable");
            assertTrue(hasConnection(leaderImpl, roles.leaver.getId()),
                    "no commit, so no sever: the leader still holds the (sealed) link");

            // Break the hold exactly the way the stage-4 recovery does: break it with
            // the minority side (here, the leaver) STILL sealed. That is the only
            // deterministic recovery: the leader's log strictly contains the held leave
            // (the ONLY log entry in the cluster), so under the up-to-date rule
            // (Raft 5.4.2) only the leader can win any re-election race, and it carries
            // the held entry to a two-of-three commit. Restoring the leaver as well
            // would let the two empty-log ex-partners join hands and legitimately steal
            // the seat -- potentially truncating the leader's held (minority) entry,
            // making this flaky.
            middleware.restore(roles.peer.getNodeAddress());
            assertWithinTimeout("the held leave did not commit once the surviving peer was unsealed",
                    15, TimeUnit.SECONDS, heldLeave::isDone);

            // The fold and the cut land exactly here, at the commit -- and they settle
            // even the leaver's own map, off the shared commit event, while it is still
            // channel-sealed.
            assertLeaveSettled(roles, discovery, survivors);

            // Document the fence: the bridge has closed every link to the leaver
            // permanently (the middleware pairs are closed, not merely interrupted), so
            // restoring the leaver's side is a no-op -- the ex-member cannot relink even
            // if it tried, and with one vote in the two-member config it can never
            // campaign its way back either.
            middleware.restore(roles.leaver.getNodeAddress());
            assertNeverLeads(roles.leaver, 2500);

            // The surviving two-of-two carry the next commit -- the cluster is healthy
            // after the cut. Poll until the (only possible) leader is back in place so a
            // transient re-election window between the held commit and this write does
            // not trip a synchronous submit().
            assertWithinTimeout("the surviving pair did not carry the next commit through",
                    15, TimeUnit.SECONDS, () -> {
                if (NodeStates.LEADER != roles.leader.getNodeState().join()) {
                    return false; // mid re-election; the next poll retries
                }
                try {
                    return roles.leader.submit("after-leave-write").get(5, TimeUnit.SECONDS) != null;
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(ex);
                } catch (Exception ex) {
                    return false; // refused or timed out (transient demotion); retry next poll
                }
            });
        }
    }

    // region helpers

    /** The leader plus the two non-leaders, with one of the non-leaders fixed as the leaver
     *  (deterministically: the first in insertion order) and the other as the surviving peer.
     */
    private record Roles(RaftNode leader, RaftNode leaver, RaftNode peer) {
    }

    private static Roles pickRoles(PassThruMiddleware middleware) {
        final RaftNode leader = findLeader(middleware);
        final List<RaftNode> nonLeaders = new ArrayList<>(middleware.getAddressRaftNodeMap().values());
        nonLeaders.removeIf(node -> node.equals(leader));
        if (nonLeaders.size() != 2) {
            throw new AssertionError("expected two non-leaders, found " + nonLeaders.size());
        }
        return new Roles(leader, nonLeaders.get(0), nonLeaders.get(1));
    }

    /** The settled state after a committed LEAVE: every node's map is the two survivors
     *  (the leaver self-evicted), discovery lacks the leaver, and the leader and the
     *  surviving peer hold no live link to the leaver.
     */
    private static void assertLeaveSettled(Roles roles, InMemoryTopologyDiscovery discovery,
                                           Set<String> survivors) {
        for (final RaftNode node : new RaftNode[]{roles.leader, roles.peer, roles.leaver}) {
            assertWithinTimeout(node.getId() + "'s membership map did not settle with the committed leave",
                    10, TimeUnit.SECONDS, () -> survivors.equals(knownNodeIds(node)));
        }
        assertFalse(discovery.discoverNodes().contains(roles.leaver.getNodeAddress()),
                "the departed member was not cut from discovery (it could be re-admitted on reconnect)");
        assertWithinTimeout("the leader still holds a live link to the departed member",
                10, TimeUnit.SECONDS, () -> !hasConnection((RaftNodeImpl) roles.leader, roles.leaver.getId()));
        assertWithinTimeout("the surviving peer still holds a live link to the departed member",
                10, TimeUnit.SECONDS, () -> !hasConnection((RaftNodeImpl) roles.peer, roles.leaver.getId()));
    }

    /** Observes the node for a window and fails the moment it is ever LEADER.
     *  A severed, still-running ex-member may bounce between FOLLOWER and CANDIDATE
     *  (its election timer keeps firing) but, with its channels sealed, can never win.
     */
    private static void assertNeverLeads(RaftNode node, long windowMillis) {
        final long deadline = System.currentTimeMillis() + windowMillis;
        while (System.currentTimeMillis() < deadline) {
            assertNotEquals(NodeStates.LEADER, node.getNodeState().join(),
                    node.getId() + " (a departed member) became LEADER");
            try {
                //noinspection BusyWait
                Thread.sleep(25);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(ex);
            }
        }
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

    private static RaftNode findLeader(PassThruMiddleware middleware) {
        return middleware.getAddressRaftNodeMap().values().stream()
                .filter(node -> NodeStates.LEADER.equals(node.getNodeState().join()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no leader present"));
    }

    private static void assertElectedOneLeaderTwoFollowers(PassThruMiddleware middleware) {
        assertWithinTimeout("cluster did not settle with one leader and two followers",
                10, TimeUnit.SECONDS, () -> {
                    final List<RaftNode> nodes = new ArrayList<>(middleware.getAddressRaftNodeMap().values());
                    final long leaders = nodes.stream().filter(n -> NodeStates.LEADER.equals(n.getNodeState().join())).count();
                    final long followers = nodes.stream().filter(n -> NodeStates.FOLLOWER.equals(n.getNodeState().join())).count();
                    return leaders == 1 && followers == 2;
                });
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