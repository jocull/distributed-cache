package com.github.jocull.raftcache.bench;

import com.github.jocull.raftcache.proto.admin.v1.MemberStatus;
import com.github.jocull.raftcache.proto.admin.v1.MembersRequest;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.proto.admin.v1.StatusRequest;
import com.github.jocull.raftcache.proto.admin.v1.StatusResponse;
import com.github.jocull.raftcache.transport.AdminClient;
import com.github.jocull.raftcache.transport.TlsConfig;
import io.grpc.StatusRuntimeException;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Looks at a running cluster through the admin API, for the chaos and soak scripts
 * (docs/RUNBOOKS.md). Every node in {@code --nodes} is asked at once, so the answers describe
 * one moment.
 *
 * <pre>
 * ClusterProbe leader    --nodes n1:7001,n2:7001,n3:7001 --tls ca.pem admin.pem admin-key.pem
 * ClusterProbe member-id NAME ...      the current id (name#incarnation) of the member called NAME
 * ClusterProbe healthy   --voters 3 [--timeout 120] ...
 * ClusterProbe converged [--timeout 60] ...
 * </pre>
 *
 * <ul>
 *   <li>{@code leader} prints the leader's node name.</li>
 *   <li>{@code healthy} waits until every listed node is a member that knows the same leader,
 *       and the leader's configuration is committed with exactly {@code --voters} voters, no
 *       learners, every voter caught up to within 1,000 entries, and no two voters of one name
 *       (an old incarnation not yet replaced). It prints how long that took.</li>
 *   <li>{@code converged} waits until every listed node has applied the same index, then
 *       compares their state digests: every replica must hold identical state. Run it with the
 *       load held, or the applied indexes rarely line up.</li>
 * </ul>
 *
 * The exit status is 0 on success, 1 on a timeout or mismatch.
 */
public final class ClusterProbe {
    private static final long CALL_MS = 2_000;

    private final AdminClient admin;
    private final List<String> nodes;
    private final ExecutorService pool = Executors.newCachedThreadPool(r -> {
        final Thread t = new Thread(r, "probe");
        t.setDaemon(true);
        return t;
    });

    private ClusterProbe(AdminClient admin, List<String> nodes) {
        this.admin = admin;
        this.nodes = nodes;
    }

    public static void main(String[] args) throws Exception {
        final List<String> positional = new ArrayList<>();
        List<String> nodes = List.of("n1:7001", "n2:7001", "n3:7001");
        TlsConfig tls = null;
        int voters = 3;
        long timeoutS = 120;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--nodes" -> nodes = List.of(args[++i].split(","));
                case "--tls" -> {
                    tls = new TlsConfig(Path.of(args[i + 2]), Path.of(args[i + 3]), Path.of(args[i + 1]));
                    i += 3;
                }
                case "--voters" -> voters = Integer.parseInt(args[++i]);
                case "--timeout" -> timeoutS = Long.parseLong(args[++i]);
                default -> positional.add(args[i]);
            }
        }
        if (positional.isEmpty()) {
            System.err.println("usage: ClusterProbe leader|member-id NAME|healthy|converged [--nodes A,B,C]"
                    + " [--tls CA CERT KEY] [--voters N] [--timeout S]");
            System.exit(2);
        }
        final int status;
        try (AdminClient admin = new AdminClient(tls)) {
            final ClusterProbe probe = new ClusterProbe(admin, nodes);
            final long deadline = System.nanoTime() + timeoutS * 1_000_000_000L;
            status = switch (positional.get(0)) {
                case "leader" -> probe.leader();
                case "member-id" -> probe.memberId(positional.get(1));
                case "healthy" -> probe.healthy(voters, deadline);
                case "converged" -> probe.converged(deadline);
                default -> {
                    System.err.println("unknown command " + positional.get(0));
                    yield 2;
                }
            };
        }
        System.exit(status);
    }

    /** Every node's status, asked at once; null for a node that didn't answer. */
    private List<StatusResponse> statuses(boolean digest) {
        final List<CompletableFuture<StatusResponse>> calls = new ArrayList<>();
        for (String node : nodes) {
            calls.add(CompletableFuture.supplyAsync(() -> {
                try {
                    return admin.admin(node, CALL_MS).status(StatusRequest.newBuilder()
                            .setIncludeStateDigest(digest).build());
                } catch (StatusRuntimeException e) {
                    return null;
                }
            }, pool));
        }
        return calls.stream().map(CompletableFuture::join).toList();
    }

    /**
     * The configuration as the leader sees it (only the leader knows match indexes), or null if
     * no listed node leads right now.
     */
    private MembersResponse members() {
        final List<StatusResponse> statuses = statuses(false);
        for (int i = 0; i < nodes.size(); i++) {
            if (statuses.get(i) != null && statuses.get(i).getRole().equals("LEADER")) {
                try {
                    final MembersResponse m = admin.admin(nodes.get(i), CALL_MS)
                            .members(MembersRequest.getDefaultInstance());
                    if (m.getLeaderId().equals(statuses.get(i).getNodeId())) {
                        return m;
                    }
                } catch (StatusRuntimeException e) {
                    return null;
                }
            }
        }
        return null;
    }

    private static String name(String nodeId) {
        final int hash = nodeId.indexOf('#');
        return hash < 0 ? nodeId : nodeId.substring(0, hash);
    }

    private int leader() {
        StatusResponse best = null;
        for (StatusResponse s : statuses(false)) {
            if (s != null && s.getRole().equals("LEADER") && (best == null || s.getTerm() > best.getTerm())) {
                best = s;
            }
        }
        if (best == null) {
            System.err.println("no leader");
            return 1;
        }
        System.out.println(name(best.getNodeId()));
        return 0;
    }

    private int memberId(String name) {
        final MembersResponse m = members();
        if (m != null) {
            for (MemberStatus s : m.getMembersList()) {
                if (name(s.getId()).equals(name)) {
                    System.out.println(s.getId());
                    return 0;
                }
            }
        }
        System.err.println("no member named " + name);
        return 1;
    }

    private int healthy(int voters, long deadline) throws InterruptedException {
        final long start = System.nanoTime();
        String why;
        do {
            why = unhealthy(voters);
            if (why == null) {
                System.out.printf("healthy after %.1f s%n", (System.nanoTime() - start) / 1e9);
                return 0;
            }
            Thread.sleep(250);
        } while (System.nanoTime() < deadline);
        System.out.println("NOT HEALTHY: " + why);
        return 1;
    }

    /** Why the cluster isn't healthy, or null if it is. */
    private String unhealthy(int voters) {
        final List<StatusResponse> statuses = statuses(false);
        String leader = null;
        for (int i = 0; i < nodes.size(); i++) {
            final StatusResponse s = statuses.get(i);
            if (s == null) {
                return nodes.get(i) + " doesn't answer";
            }
            if (!s.getState().equals("MEMBER")) {
                return nodes.get(i) + " is " + s.getState();
            }
            if (s.getLeaderId().isEmpty() || (leader != null && !leader.equals(s.getLeaderId()))) {
                return "the nodes don't agree on a leader";
            }
            leader = s.getLeaderId();
        }
        final MembersResponse m = members();
        if (m == null) {
            return "no leader answers";
        }
        if (!m.getCommitted()) {
            return "a configuration change is in flight";
        }
        final List<String> names = new ArrayList<>();
        int v = 0;
        for (MemberStatus s : m.getMembersList()) {
            if (!s.getVoter()) {
                return s.getId() + " is still a learner";
            }
            v++;
            if (names.contains(name(s.getId()))) {
                return "two incarnations of " + name(s.getId()) + " are voters";
            }
            names.add(name(s.getId()));
            if (m.getCommitIndex() - s.getMatchIndex() > 1_000) {
                return s.getId() + " is " + (m.getCommitIndex() - s.getMatchIndex()) + " entries behind";
            }
        }
        return v == voters ? null : v + " voters, not " + voters;
    }

    private int converged(long deadline) throws InterruptedException {
        List<StatusResponse> statuses;
        do {
            statuses = statuses(true);
            final StatusResponse first = statuses.get(0);
            if (first != null && statuses.stream().allMatch(s -> s != null
                    && s.getAppliedIndex() == first.getAppliedIndex())) {
                final String digest = hex(first);
                final boolean same = statuses.stream().allMatch(s -> hex(s).equals(digest));
                print(statuses);
                if (same) {
                    System.out.printf("converged: %d replicas identical at index %d%n", statuses.size(),
                            statuses.get(0).getAppliedIndex());
                    return 0;
                }
                System.out.println("DIVERGED: replicas at the same applied index hold different state");
                return 1;
            }
            Thread.sleep(100);
        } while (System.nanoTime() < deadline);
        print(statuses);
        System.out.println("NOT CONVERGED: the replicas never reached the same applied index");
        return 1;
    }

    private void print(List<StatusResponse> statuses) {
        for (int i = 0; i < nodes.size(); i++) {
            final StatusResponse s = statuses.get(i);
            System.out.println(s == null ? "  " + nodes.get(i) + ": no answer"
                    : String.format("  %-24s %-9s applied %-9d keys %-7d digest %s", s.getNodeId(), s.getRole(),
                            s.getAppliedIndex(), s.getCacheKeys(), hex(s).substring(0, Math.min(16, hex(s).length()))));
        }
    }

    private static String hex(StatusResponse s) {
        return s == null ? "" : HexFormat.of().formatHex(s.getStateDigest().toByteArray());
    }
}
