package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.proto.admin.v1.MemberStatus;
import com.github.jocull.raftcache.proto.admin.v1.MembersRequest;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.proto.admin.v1.StatusRequest;
import com.github.jocull.raftcache.proto.admin.v1.StatusResponse;
import com.github.jocull.raftcache.transport.AdminClient;
import com.github.jocull.raftcache.transport.TlsConfig;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Stops a running node that the cluster removed (`remove` on a live member).
 *
 * <p>The leader stops replicating to a member as soon as it proposes the member's removal, so
 * the removed node usually never sees the entry that removes it. It is left without a leader,
 * trying elections that pre-vote keeps from disturbing anyone, until someone restarts it. So a
 * member that has had no leader for a while asks the members it knows, and its seeds, who leads.
 * If the leader of its own cluster, in a term at least as new as its own, has a committed
 * configuration without it, it was removed: it stops, and the process exits 0, so a restart
 * policy for failures leaves it down. Starting it again joins as a new member.
 *
 * <p>Only the leader's word counts. A follower that is behind, or a deposed leader, could show
 * an older configuration that doesn't have this node yet.
 */
final class RemovalWatch {
    private static final Logger log = LoggerFactory.getLogger(RemovalWatch.class);
    private static final long POLL_MS = 500;
    private static final long CALL_MS = 2_000;

    private RemovalWatch() {
    }

    /**
     * Watches {@code node} on a daemon thread until it stops. It asks around after
     * {@code leaderlessMs} without a leader, and again every {@code leaderlessMs} while that lasts.
     */
    static void start(CacheNode node, List<String> seeds, TlsConfig tls, long leaderlessMs) {
        final Thread t = new Thread(() -> run(node, seeds, tls, leaderlessMs), "raftcache-removal-watch-" + node.id());
        t.setDaemon(true);
        t.start();
    }

    private static void run(CacheNode node, List<String> seeds, TlsConfig tls, long leaderlessMs) {
        try (AdminClient admin = new AdminClient(tls)) {
            long leaderSeen = System.nanoTime();
            while (true) {
                final CacheNode.Status s = node.status();
                if (s.stopped() || s.state() == CacheNode.State.LEAVING) {
                    return;
                }
                if (s.leaderId() != null) {
                    leaderSeen = System.nanoTime();
                } else if ((System.nanoTime() - leaderSeen) / 1_000_000 >= leaderlessMs) {
                    final String leader = removedBy(node, seeds, admin, s.term());
                    if (leader != null) {
                        log.warn("{} was removed from cluster {} ({} leads without it); stopping. Start it again to"
                                + " rejoin as a new member", node.id(), node.config().clusterId(), leader);
                        node.close();
                        return;
                    }
                    leaderSeen = System.nanoTime();
                }
                Thread.sleep(POLL_MS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            log.warn("{}: removal watch failed", node.id(), e);
        }
    }

    /** The id of a leader whose configuration doesn't have {@code node}, or null if none says so. */
    private static String removedBy(CacheNode node, List<String> seeds, AdminClient admin, long term) {
        final Set<String> addresses = new LinkedHashSet<>(node.otherMemberAddresses());
        addresses.addAll(seeds);
        addresses.remove(node.advertisedClient());
        for (String address : addresses) {
            try {
                final StatusResponse who = admin.admin(address, CALL_MS).status(StatusRequest.getDefaultInstance());
                if (!who.getClusterId().equals(node.config().clusterId())) {
                    continue;
                }
                final MembersResponse m = admin.admin(address, CALL_MS).members(MembersRequest.getDefaultInstance());
                if (removed(node.id(), term, who.getNodeId(), m)) {
                    return who.getNodeId();
                }
            } catch (StatusRuntimeException e) {
                // Down or unreachable: ask the next one.
            }
        }
        return null;
    }

    /**
     * Whether {@code members}, answered by {@code responder}, shows that {@code self} (in
     * {@code term}) was removed: the responder leads in a term at least {@code term}, its
     * configuration is committed, and {@code self} isn't in it.
     */
    static boolean removed(String self, long term, String responder, MembersResponse members) {
        if (responder.isEmpty() || !responder.equals(members.getLeaderId()) || members.getTerm() < term
                || !members.getCommitted() || members.getMembersCount() == 0) {
            return false;
        }
        for (MemberStatus m : members.getMembersList()) {
            if (m.getId().equals(self)) {
                return false;
            }
        }
        return true;
    }
}
