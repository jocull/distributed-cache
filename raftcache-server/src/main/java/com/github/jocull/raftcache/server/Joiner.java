package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.proto.admin.v1.JoinRequest;
import com.github.jocull.raftcache.proto.admin.v1.MemberStatus;
import com.github.jocull.raftcache.proto.admin.v1.MembersRequest;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.transport.AdminClient;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Gets a freshly started, unformed {@link CacheNode} into a cluster through its seeds.
 *
 * <p>Each round asks every seed for its members (any node answers from its own view). The
 * answers give this node the members' peer addresses, so it can reply to the leader as soon as
 * replication starts. If some seed belongs to a cluster, the node asks it to join; the request
 * follows redirects to the leader, which adds the node as a learner and answers once the node
 * is a promoted voter.
 *
 * <p>Bootstrapping is guarded so a cluster never forms twice by accident. Only a node
 * configured to bootstrap ever does, and only when <i>every</i> seed answered and none belongs
 * to a cluster: a restarted bootstrap node whose old cluster is still running joins it, and one
 * that can't reach all its seeds (say, across a partition) keeps waiting rather than starting
 * a second cluster. A bootstrap node with no seeds bootstraps at once.
 */
public final class Joiner {
    private static final Logger log = LoggerFactory.getLogger(Joiner.class);
    private static final long PROBE_MS = 2_000;
    private static final long JOIN_MS = 60_000;

    private Joiner() {
    }

    /** Joins or bootstraps; returns once the node is a member, or throws if it stopped first. */
    public static void join(CacheNode node, List<String> seeds, boolean mayBootstrap, AdminClient admin)
            throws InterruptedException {
        long backoffMs = 100;
        while (true) {
            if (node.stopped().isDone()) {
                throw new IllegalStateException(node.id() + " stopped before it joined a cluster");
            }
            if (node.status().state() == CacheNode.State.MEMBER) {
                return;
            }
            if (attempt(node, seeds, mayBootstrap, admin)) {
                return;
            }
            Thread.sleep(backoffMs);
            backoffMs = Math.min(2_000, backoffMs * 2);
        }
    }

    private static boolean attempt(CacheNode node, List<String> seeds, boolean mayBootstrap, AdminClient admin)
            throws InterruptedException {
        String memberSeed = null;
        int answered = 0;
        for (String seed : seeds) {
            final MembersResponse members;
            try {
                members = admin.admin(seed, PROBE_MS).members(MembersRequest.getDefaultInstance());
            } catch (StatusRuntimeException e) {
                log.info("{}: seed {} did not answer: {}", node.id(), seed, e.getStatus());
                continue;
            }
            answered++;
            for (MemberStatus m : members.getMembersList()) {
                node.setMember(m.getId(), m.getPeerAddress(), m.getClientAddress());
            }
            if (members.getMembersCount() > 0 && memberSeed == null) {
                memberSeed = seed;
            }
        }
        if (memberSeed != null) {
            try {
                log.info("{} asking to join through {}", node.id(), memberSeed);
                admin.onLeader(memberSeed, JOIN_MS, stub -> stub.join(JoinRequest.newBuilder().setNodeId(node.id())
                        .setPeerAddress(node.advertisedPeer()).setClientAddress(node.advertisedClient()).build()));
                log.info("{} joined the cluster", node.id());
                // The join answers once the promotion commits; wait until this node has seen it too.
                for (int i = 0; i < 100 && node.status().state() != CacheNode.State.MEMBER; i++) {
                    TimeUnit.MILLISECONDS.sleep(50);
                }
                return node.status().state() == CacheNode.State.MEMBER;
            } catch (StatusRuntimeException e) {
                log.info("{}: join not done yet: {}", node.id(), e.getStatus());
                return false;
            }
        }
        if (mayBootstrap && answered == seeds.size()) {
            try {
                if (node.bootstrap().get(10, TimeUnit.SECONDS)) {
                    return true;
                }
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
                log.warn("{}: bootstrap failed", node.id(), e);
            }
            return false;
        }
        if (mayBootstrap) {
            log.info("{}: {} of {} seeds answered; not bootstrapping until all do", node.id(), answered, seeds.size());
        }
        return false;
    }
}
