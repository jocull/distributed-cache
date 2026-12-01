package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.core.Role;
import com.github.jocull.raftcache.proto.admin.v1.JoinRequest;
import com.github.jocull.raftcache.proto.admin.v1.MemberStatus;
import com.github.jocull.raftcache.proto.admin.v1.MembersRequest;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.proto.admin.v1.RemoveRequest;
import com.github.jocull.raftcache.proto.admin.v1.RemoveResponse;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsRequest;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsResponse;
import com.github.jocull.raftcache.proto.admin.v1.StatusRequest;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.proto.client.v1.TopologyRequest;
import com.github.jocull.raftcache.proto.client.v1.TopologyResponse;
import com.github.jocull.raftcache.proto.admin.v1.AdminGrpc;
import com.github.jocull.raftcache.transport.AdminClient;
import com.github.jocull.raftcache.transport.TlsConfig;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Clusters that form, grow, shrink and heal the way a deployment does: one node bootstraps,
 * the others join through seeds, nodes leave, dead nodes are removed, and restarted processes
 * come back as new incarnations that replace their old selves. Real nodes, real sockets,
 * mutual TLS, certificates that name each node.
 */
class MembershipIntegrationTest {
    private static final Path TLS = Path.of("src", "test", "resources", "tls");
    private final List<CacheNode> started = new ArrayList<>();
    private final AdminClient admin = new AdminClient(tls("client"));

    static TlsConfig tls(String name) {
        return new TlsConfig(TLS.resolve(name + ".pem"), TLS.resolve(name + "-key.pem"), TLS.resolve("ca.pem"));
    }

    @AfterEach
    void stopAll() {
        admin.close();
        started.forEach(CacheNode::close);
    }

    private CacheNode node(String name) throws Exception {
        final CacheNode n = CacheNode.start(CacheNode.Config.local(NodeIds.newIncarnation(name), "test", List.of(),
                tls(name), tls(name)).withLeaveTimeoutMs(20_000));
        started.add(n);
        return n;
    }

    private CompletableFuture<Void> join(CacheNode n, List<String> seeds, boolean mayBootstrap) {
        return CompletableFuture.runAsync(() -> {
            try {
                Joiner.join(n, seeds, mayBootstrap, admin);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for: " + what);
            }
            Thread.sleep(20);
        }
    }

    /** One bootstrap node and two joiners. */
    private List<CacheNode> formThree() throws Exception {
        final CacheNode n1 = node("n1");
        join(n1, List.of(), true).get(10, TimeUnit.SECONDS);
        final CacheNode n2 = node("n2");
        final CacheNode n3 = node("n3");
        CompletableFuture.allOf(join(n2, List.of(n1.advertisedClient()), false),
                join(n3, List.of(n1.advertisedClient()), false)).get(30, TimeUnit.SECONDS);
        final List<CacheNode> all = List.of(n1, n2, n3);
        await("three voters everywhere", () -> all.stream().allMatch(n -> n.status().voters() == 3
                && n.status().learners() == 0 && n.status().state() == CacheNode.State.MEMBER));
        return all;
    }

    private CacheNode leaderOf(List<CacheNode> nodes) throws InterruptedException {
        await("a leader", () -> nodes.stream().anyMatch(n -> !n.status().stopped() && n.status().role() == Role.LEADER));
        return nodes.stream().filter(n -> !n.status().stopped() && n.status().role() == Role.LEADER).findFirst()
                .orElseThrow();
    }

    private MembersResponse members(CacheNode n) {
        return admin.admin(n.advertisedClient(), 5_000).members(MembersRequest.getDefaultInstance());
    }

    private CacheGrpc.CacheBlockingStub cache(CacheNode n) {
        return admin.cache(n.advertisedClient(), 5_000);
    }

    private static PutRequest put(String key, String value) {
        return PutRequest.newBuilder().setKey(key).setValue(ByteString.copyFrom(value, StandardCharsets.UTF_8)).build();
    }

    private static void assertConverged(List<CacheNode> nodes) throws Exception {
        await("equal commit indexes", () -> nodes.stream().mapToLong(n -> n.status().commitIndex()).distinct().count() == 1);
        final byte[] first = nodes.get(0).stateSnapshot();
        for (CacheNode n : nodes) {
            assertArrayEquals(first, n.stateSnapshot(), n.id() + " diverged");
        }
    }

    @Test
    void oneNodeBootstrapsAndTheOthersJoinThroughSeeds() throws Exception {
        final List<CacheNode> nodes = formThree();
        final CacheNode leader = leaderOf(nodes);
        // Every node has the same address book, with each member's advertised addresses.
        for (CacheNode n : nodes) {
            final MembersResponse m = members(n);
            assertEquals(3, m.getMembersCount());
            for (MemberStatus ms : m.getMembersList()) {
                final CacheNode owner = nodes.stream().filter(x -> x.id().equals(ms.getId())).findFirst().orElseThrow();
                assertTrue(ms.getVoter());
                assertEquals(owner.advertisedPeer(), ms.getPeerAddress());
                assertEquals(owner.advertisedClient(), ms.getClientAddress());
            }
        }
        cache(leader).put(put("k", "v"));
        assertEquals("v", cache(leader).get(GetRequest.newBuilder().setKey("k").build()).getValue().toStringUtf8());
        // Client discovery from any node: members, client addresses, the leader.
        final CacheNode follower = nodes.stream().filter(n -> n != leader).findFirst().orElseThrow();
        final TopologyResponse t = cache(follower).topology(TopologyRequest.getDefaultInstance());
        assertEquals("test", t.getClusterId());
        assertEquals(leader.id(), t.getLeaderId());
        assertEquals(3, t.getMembersCount());
        assertTrue(t.getMembersList().stream().allMatch(m -> !m.getClientAddress().isEmpty() && m.getVoter()));
        assertConverged(nodes);
    }

    @Test
    void aRestartedNodeJoinsAsANewIncarnationAndReplacesItsOldSelf() throws Exception {
        final List<CacheNode> nodes = formThree();
        final CacheNode leader = leaderOf(nodes);
        cache(leader).put(put("k", "before"));
        final CacheNode victim = nodes.stream().filter(n -> n != leader).findFirst().orElseThrow();
        final String name = NodeIds.nameOf(victim.id());
        victim.close(); // kill -9: no leave

        final CacheNode reborn = node(name);
        join(reborn, List.of(leader.advertisedClient()), false).get(30, TimeUnit.SECONDS);
        final List<CacheNode> live = nodes.stream().filter(n -> n != victim).collect(java.util.stream.Collectors.toCollection(ArrayList::new));
        live.add(reborn);
        await("the old incarnation removed", () -> live.stream().allMatch(n -> n.status().voters() == 3
                && n.status().membership().contains(reborn.id()) && !n.status().membership().contains(victim.id())));
        assertEquals("before", cache(leaderOf(live)).get(GetRequest.newBuilder().setKey("k").build())
                .getValue().toStringUtf8());
        assertConverged(live);
    }

    @Test
    void aLeaderThatLeavesHandsOverFirstAndStops() throws Exception {
        final List<CacheNode> nodes = formThree();
        final CacheNode leader = leaderOf(nodes);
        cache(leader).put(put("k", "v"));
        leader.leave().get(30, TimeUnit.SECONDS);
        await("the leaver stopped", () -> leader.status().stopped());
        final List<CacheNode> rest = nodes.stream().filter(n -> n != leader).toList();
        await("two voters", () -> rest.stream().allMatch(n -> n.status().voters() == 2
                && !n.status().membership().contains(leader.id())));
        final CacheNode newLeader = leaderOf(rest);
        cache(newLeader).put(put("k", "after"));
        assertConverged(rest);
    }

    @Test
    void aDeadMemberIsRemovedByAnOperator() throws Exception {
        final List<CacheNode> nodes = formThree();
        final CacheNode leader = leaderOf(nodes);
        final CacheNode dead = nodes.stream().filter(n -> n != leader).findFirst().orElseThrow();
        dead.close();
        final CacheNode other = nodes.stream().filter(n -> n != leader && n != dead).findFirst().orElseThrow();
        // Sent to a follower: the call follows the redirect to the leader.
        final RemoveResponse r = admin.onLeader(other.advertisedClient(), 10_000,
                s -> s.remove(RemoveRequest.newBuilder().setNodeId(dead.id()).build()));
        assertEquals(2, r.getWarningsCount(), "two voters: an even count, and no spare: " + r.getWarningsList());
        final List<CacheNode> rest = List.of(leader, other);
        await("two voters", () -> rest.stream().allMatch(n -> n.status().voters() == 2));
        // Down to one voter (allowed, with warnings), and then the last voter can't be removed.
        final RemoveResponse toOne = admin.onLeader(leader.advertisedClient(), 10_000,
                s -> s.remove(RemoveRequest.newBuilder().setNodeId(other.id()).build()));
        assertEquals(1, toOne.getWarningsCount(), toOne.getWarningsList().toString());
        final StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> admin.onLeader(
                leader.advertisedClient(), 10_000, s -> s.remove(RemoveRequest.newBuilder().setNodeId(leader.id()).build())));
        assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode(), e.toString());
    }

    @Test
    void aLiveMemberThatIsRemovedStopsInsteadOfWaitingForever() throws Exception {
        final List<CacheNode> nodes = formThree();
        final String seed = nodes.get(0).advertisedClient();
        for (CacheNode n : nodes) {
            RemovalWatch.start(n, List.of(seed), tls("client"), 500);
        }
        final CacheNode leader = leaderOf(nodes);
        final CacheNode victim = nodes.stream().filter(n -> n != leader).findFirst().orElseThrow();
        admin.onLeader(leader.advertisedClient(), 10_000,
                s -> s.remove(RemoveRequest.newBuilder().setNodeId(victim.id()).build()));
        // The leader stops replicating to it at once, so it never sees its removal through Raft.
        await("the removed node stopped", () -> victim.status().stopped());
        assertFalse(victim.failed());
        final List<CacheNode> rest = nodes.stream().filter(n -> n != victim).toList();
        Thread.sleep(1_500); // longer than the watch's leaderless wait: the members must stay
        for (CacheNode n : rest) {
            assertEquals(CacheNode.State.MEMBER, n.status().state(), n.id());
            assertEquals(2, n.status().voters(), n.id());
        }

        // A join that can't name a running node is refused before it touches the configuration.
        final StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> admin.onLeader(
                leader.advertisedClient(), 10_000, s -> s.join(JoinRequest.newBuilder().setNodeId("n2")
                        .setPeerAddress("n2").setClientAddress("n2").build())));
        assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode(), e.toString());
        assertEquals(2, members(leader).getMembersCount());
    }

    @Test
    void aRestartedBootstrapNodeJoinsItsClusterInsteadOfStartingAnother() throws Exception {
        final List<CacheNode> nodes = formThree();
        final CacheNode n1 = nodes.get(0);
        cache(leaderOf(nodes)).put(put("k", "v"));
        n1.close();
        final List<CacheNode> rest = List.of(nodes.get(1), nodes.get(2));
        leaderOf(rest);
        final CacheNode again = node("n1");
        join(again, List.of(nodes.get(1).advertisedClient(), nodes.get(2).advertisedClient()), true)
                .get(30, TimeUnit.SECONDS);
        final List<CacheNode> live = List.of(again, nodes.get(1), nodes.get(2));
        await("n1's new incarnation replaced the old", () -> live.stream().allMatch(n -> n.status().voters() == 3
                && !n.status().membership().contains(n1.id())));
        assertConverged(live);
    }

    @Test
    void aBootstrapNodeWaitsUntilEverySeedAnswers() throws Exception {
        final CacheNode lonely = node("n4");
        final CompletableFuture<Void> joining = join(lonely, List.of("127.0.0.1:1"), true);
        Thread.sleep(1_500);
        assertFalse(joining.isDone());
        assertEquals(CacheNode.State.JOINING, lonely.status().state());
        assertEquals(0, lonely.status().voters(), "it must not have started a cluster");
        lonely.close();
        assertThrows(Exception.class, () -> joining.get(10, TimeUnit.SECONDS));
    }

    @Test
    void limitsChangeThroughTheLogOnEveryNode() throws Exception {
        final List<CacheNode> nodes = formThree();
        final SetLimitsResponse r = admin.onLeader(nodes.get(2).advertisedClient(), 10_000,
                s -> s.setLimits(SetLimitsRequest.newBuilder().setMaxSessions(7).build()));
        assertEquals(7, r.getMaxSessions());
        assertConverged(nodes);
    }

    @Test
    void adminCallsNeedAClusterCertificateButClientCallsDoNot() throws Exception {
        final CacheNode n1 = node("n1");
        join(n1, List.of(), true).get(10, TimeUnit.SECONDS);
        final ManagedChannel anonymous = NettyChannelBuilder.forTarget(n1.advertisedClient())
                .sslContext(GrpcSslContexts.forClient().trustManager(TLS.resolve("ca.pem").toFile()).build()).build();
        try {
            final StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> AdminGrpc
                    .newBlockingStub(anonymous).withDeadlineAfter(5, TimeUnit.SECONDS).status(StatusRequest.getDefaultInstance()));
            assertEquals(Status.Code.UNAUTHENTICATED, e.getStatus().getCode());
            assertEquals(1, CacheGrpc.newBlockingStub(anonymous).withDeadlineAfter(5, TimeUnit.SECONDS)
                    .topology(TopologyRequest.getDefaultInstance()).getMembersCount());
        } finally {
            anonymous.shutdownNow();
        }
    }
}
