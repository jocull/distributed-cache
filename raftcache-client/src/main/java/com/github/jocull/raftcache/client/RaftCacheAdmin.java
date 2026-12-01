package com.github.jocull.raftcache.client;

import com.github.jocull.raftcache.proto.admin.v1.AdminGrpc;
import com.github.jocull.raftcache.proto.admin.v1.JoinRequest;
import com.github.jocull.raftcache.proto.admin.v1.JoinResponse;
import com.github.jocull.raftcache.proto.admin.v1.LeaveRequest;
import com.github.jocull.raftcache.proto.admin.v1.LeaveResponse;
import com.github.jocull.raftcache.proto.admin.v1.MembersRequest;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.proto.admin.v1.RemoveRequest;
import com.github.jocull.raftcache.proto.admin.v1.RemoveResponse;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsRequest;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsResponse;
import com.github.jocull.raftcache.proto.admin.v1.SnapshotRequest;
import com.github.jocull.raftcache.proto.admin.v1.SnapshotResponse;
import com.github.jocull.raftcache.proto.admin.v1.StatusRequest;
import com.github.jocull.raftcache.proto.admin.v1.StatusResponse;
import com.github.jocull.raftcache.proto.admin.v1.TransferLeadershipRequest;
import com.github.jocull.raftcache.proto.admin.v1.TransferLeadershipResponse;
import com.github.jocull.raftcache.proto.client.v1.ClusterMember;
import com.github.jocull.raftcache.proto.client.v1.TopologyResponse;
import com.google.common.util.concurrent.ListenableFuture;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * The admin API (docs/PROTOCOL.md, Admin API) with the failure handling of docs/CLI.md §5.
 * Get one from {@link RaftCacheClient#admin()}; it shares that client's connections, discovery
 * and settings. Every call except {@link #topology()} needs a client certificate from the
 * cluster CA (configure it with {@link RaftCacheClient.Builder#tls(java.nio.file.Path,
 * java.nio.file.Path, java.nio.file.Path)}); without one they fail as INVALID_REQUEST
 * ({@code UNAUTHENTICATED}).
 *
 * <ul>
 *   <li><b>Leader-only calls</b> ({@link #transferLeadership}, {@link #remove}, {@link #join},
 *       {@link #setLimits}) go to the leader guess, follow NOT_LEADER redirects and rediscover,
 *       like the data operations.</li>
 *   <li><b>Calls to a named node</b> ({@link #status}, {@link #snapshot}, {@link #leave}) never
 *       redirect; they retry a failed connection to that node until the request timeout.</li>
 *   <li><b>When an attempt may have applied</b> and its answer was lost, calls that are safe to
 *       repeat retry ({@code status}, {@code members}, {@code snapshot}, {@code setLimits}, and
 *       {@code join}, which the server makes idempotent). {@code transferLeadership},
 *       {@code remove} and {@code leave} are not: they end as OUTCOME_UNKNOWN at once.</li>
 * </ul>
 *
 * Every method throws {@link RaftCacheException} on failure, with the kinds of
 * docs/CLIENT.md §8.
 */
public final class RaftCacheAdmin {
    private final ClientCore core;

    RaftCacheAdmin(ClientCore core) {
        this.core = core;
    }

    // region Results

    /** One node's own view ({@code Status}). */
    public record NodeStatus(String nodeId, String clusterId, String role, long term, String leaderId, long commitIndex,
                             long appliedIndex, long lastIndex, long snapshotIndex, String state, long cacheBytes,
                             long cacheKeys, byte[] stateDigest) {
        public NodeStatus {
            stateDigest = stateDigest.clone();
        }

        @Override
        public byte[] stateDigest() {
            return stateDigest.clone();
        }

        public boolean leads() {
            return role.equals("LEADER");
        }

        static NodeStatus of(StatusResponse r) {
            return new NodeStatus(r.getNodeId(), r.getClusterId(), r.getRole(), r.getTerm(), r.getLeaderId(),
                    r.getCommitIndex(), r.getAppliedIndex(), r.getLastIndex(), r.getSnapshotIndex(), r.getState(),
                    r.getCacheBytes(), r.getCacheKeys(), r.getStateDigest().toByteArray());
        }
    }

    /** A member's {@link NodeStatus}, or why it couldn't be had. */
    public record NodeReport(Member member, Optional<NodeStatus> status, String error) {
    }

    /** The configuration as one node sees it ({@code Members}); match indexes only from the leader. */
    public record Membership(String leaderId, long term, long commitIndex, boolean committed,
                             List<MemberStatus> members) {
        public Membership {
            members = List.copyOf(members);
        }

        static Membership of(MembersResponse r) {
            final List<MemberStatus> list = new ArrayList<>();
            r.getMembersList().forEach(m -> list.add(new MemberStatus(m.getId(), m.getVoter(), m.getPeerAddress(),
                    m.getClientAddress(), m.getAddedAt(), m.getMatchIndex())));
            return new Membership(r.getLeaderId(), r.getTerm(), r.getCommitIndex(), r.getCommitted(), list);
        }
    }

    public record MemberStatus(String id, boolean voter, String peerAddress, String clientAddress, long addedAt,
                               long matchIndex) {
    }

    /** The cache limits in force ({@code SetLimits}). */
    public record Limits(long maxBytes, long sessionTimeoutMs, int maxSessions, long maxClockStepMs) {
    }

    /** Which limits to change; empty fields stay as they are. */
    public record LimitsChange(OptionalLong maxBytes, OptionalLong sessionTimeoutMs, OptionalInt maxSessions,
                               OptionalLong maxClockStepMs) {
        public static final LimitsChange NONE = new LimitsChange(OptionalLong.empty(), OptionalLong.empty(),
                OptionalInt.empty(), OptionalLong.empty());

        public boolean isEmpty() {
            return maxBytes.isEmpty() && sessionTimeoutMs.isEmpty() && maxSessions.isEmpty()
                    && maxClockStepMs.isEmpty();
        }
    }

    /** A compaction's result ({@code Snapshot}). */
    public record SnapshotInfo(long snapshotIndex, long snapshotBytes) {
    }

    // endregion

    // region Cluster views

    /**
     * Asks every known address for its topology and returns the answer discovery believes,
     * retrying until one answers or the request timeout passes. Needs no client certificate.
     */
    public Topology topology() {
        final long deadline = core.newDeadline();
        int n = 0;
        while (true) {
            final long asked = System.nanoTime();
            core.router().refresh(true).join();
            final Topology t = core.router().topology();
            if (t != null && core.router().topologyAtNanos() - asked >= 0) {
                return t;
            }
            final long left = deadline - System.nanoTime();
            if (left <= 0) {
                throw new RaftCacheException(RaftCacheException.Kind.UNAVAILABLE,
                        "no member answered a topology query within the request timeout", null);
            }
            sleep(Math.min(core.backoff().delayNanos(++n), left));
        }
    }

    /** One node's status. */
    public NodeStatus status(String node, boolean digest) {
        final StatusRequest request = StatusRequest.newBuilder().setIncludeStateDigest(digest).build();
        return NodeStatus.of(join(new AdminCall<>(core, core.newDeadline(), "Status", node, false, true,
                s -> s.status(request)).start()));
    }

    /**
     * Every member's status, asked at once, each within one attempt timeout so that a node that
     * is down shows quickly. The members come from {@link #topology()}. A node that doesn't
     * answer is reported with its error; a refusal (INVALID_REQUEST, such as a missing client
     * certificate) is thrown instead, since it applies to every node.
     */
    public List<NodeReport> statusAll(boolean digest) {
        final Topology t = topology();
        final StatusRequest request = StatusRequest.newBuilder().setIncludeStateDigest(digest).build();
        final long deadline = System.nanoTime() + core.attemptTimeoutNanos();
        final List<CompletableFuture<NodeReport>> calls = new ArrayList<>();
        final List<RaftCacheException> refusals = new java.util.concurrent.CopyOnWriteArrayList<>();
        for (Member m : t.members()) {
            calls.add(new AdminCall<>(core, deadline, "Status", m.address(), false, true, s -> s.status(request)).start()
                    .handle((r, e) -> {
                        if (e == null) {
                            return new NodeReport(m, Optional.of(NodeStatus.of(r)), "");
                        }
                        final Throwable c = e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
                        if (c instanceof RaftCacheException x && x.kind() == RaftCacheException.Kind.INVALID_REQUEST) {
                            refusals.add(x);
                        }
                        return new NodeReport(m, Optional.empty(), message(e));
                    }));
        }
        final List<NodeReport> reports = calls.stream().map(CompletableFuture::join).toList();
        if (!refusals.isEmpty()) {
            // Refused, not unreachable: no client certificate, say. That isn't one node's problem.
            final RaftCacheException r = refusals.get(0);
            throw new RaftCacheException(r.kind(), r.getMessage().substring(r.kind().name().length() + 2), r);
        }
        return reports;
    }

    /**
     * The configuration as the leader sees it, with match indexes. Asks the leader guess; if the
     * node that answers says another node leads, asks that one instead.
     */
    public Membership members() {
        final long deadline = core.newDeadline();
        AdminCall<MembersResponse> call = new AdminCall<>(core, deadline, "Members", null, false, true,
                s -> s.members(MembersRequest.getDefaultInstance()));
        MembersResponse r = join(call.start());
        for (int i = 0; i < 3; i++) {
            final String leaderAddress = clientAddressOf(r, r.getLeaderId());
            if (leaderAddress == null || leaderAddress.equals(call.lastTarget)) {
                break;
            }
            call = new AdminCall<>(core, deadline, "Members", leaderAddress, false, true,
                    s -> s.members(MembersRequest.getDefaultInstance()));
            r = join(call.start());
        }
        return Membership.of(r);
    }

    private static String clientAddressOf(MembersResponse r, String id) {
        return r.getMembersList().stream().filter(m -> m.getId().equals(id)).map(m -> m.getClientAddress())
                .filter(a -> !a.isEmpty()).findFirst().orElse(null);
    }

    // endregion

    // region Maintenance

    /** Hands leadership to {@code targetId}, or with an empty id to the most caught-up voter. Returns the new leader's id. */
    public String transferLeadership(String targetId) {
        final TransferLeadershipRequest request = TransferLeadershipRequest.newBuilder()
                .setTargetId(targetId == null ? "" : targetId).build();
        final TransferLeadershipResponse r = join(new AdminCall<>(core, core.newDeadline(), "TransferLeadership",
                null, true, false, s -> s.transferLeadership(request)).start());
        core.router().refresh(true);
        return r.getNewLeaderId();
    }

    /** Removes a member that can't leave by itself. Returns the server's warnings. */
    public List<String> remove(String memberId) {
        final RemoveRequest request = RemoveRequest.newBuilder().setNodeId(memberId).build();
        final RemoveResponse r = join(new AdminCall<>(core, core.newDeadline(), "Remove", null, true, false,
                s -> s.remove(request)).start());
        return List.copyOf(r.getWarningsList());
    }

    /** Adds a node by hand; returns once it is a voter. */
    public Topology join(String nodeId, String peerAddress, String clientAddress) {
        final JoinRequest request = JoinRequest.newBuilder().setNodeId(nodeId).setPeerAddress(peerAddress)
                .setClientAddress(clientAddress).build();
        final JoinResponse r = join(new AdminCall<>(core, core.newDeadline(), "Join", null, true, true,
                s -> s.join(request)).start());
        return topologyOf(r.getTopology());
    }

    /** Changes cache limits through the log. Returns the limits in force afterwards. */
    public Limits setLimits(LimitsChange change) {
        final SetLimitsRequest.Builder request = SetLimitsRequest.newBuilder();
        change.maxBytes().ifPresent(request::setMaxBytes);
        change.sessionTimeoutMs().ifPresent(request::setSessionTimeoutMs);
        change.maxSessions().ifPresent(request::setMaxSessions);
        change.maxClockStepMs().ifPresent(request::setMaxClockStepMs);
        final SetLimitsRequest built = request.build();
        final SetLimitsResponse r = join(new AdminCall<>(core, core.newDeadline(), "SetLimits", null, true, true,
                s -> s.setLimits(built)).start());
        return new Limits(r.getMaxBytes(), r.getSessionTimeoutMs(), r.getMaxSessions(), r.getMaxClockStepMs());
    }

    /** The node at {@code address} leaves the cluster and stops. */
    public void leave(String address) {
        join(new AdminCall<LeaveResponse>(core, core.newDeadline(), "Leave", address, true, false,
                s -> s.leave(LeaveRequest.getDefaultInstance())).start());
        core.router().refresh(true);
    }

    /** The node at {@code address} compacts its log now. */
    public SnapshotInfo snapshot(String address) {
        final SnapshotResponse r = join(new AdminCall<>(core, core.newDeadline(), "Snapshot", address, false, true,
                s -> s.snapshot(SnapshotRequest.getDefaultInstance())).start());
        return new SnapshotInfo(r.getSnapshotIndex(), r.getSnapshotBytes());
    }

    // endregion

    private static Topology topologyOf(TopologyResponse r) {
        final List<Member> members = new ArrayList<>();
        for (ClusterMember m : r.getMembersList()) {
            members.add(new Member(m.getId(), m.getClientAddress(), m.getVoter()));
        }
        return new Topology(r.getClusterId(), r.getLeaderId(), r.getTerm(), members);
    }

    private static String message(Throwable e) {
        final Throwable c = e instanceof CompletionException && e.getCause() != null ? e.getCause() : e;
        return c instanceof RaftCacheException r ? r.getMessage() : String.valueOf(c);
    }

    private static void sleep(long nanos) {
        try {
            TimeUnit.NANOSECONDS.sleep(nanos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RaftCacheException(RaftCacheException.Kind.CLOSED, "interrupted", e);
        }
    }

    private static <T> T join(CompletableFuture<T> f) {
        try {
            return f.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RaftCacheException r) {
                throw new RaftCacheException(r.kind(), r.getMessage().substring(r.kind().name().length() + 2), r);
            }
            throw e;
        }
    }

    /** One admin call, with the routing and retry rules of the class comment. */
    private static final class AdminCall<R> extends Operation<R, R> {
        private final String name;
        private final String node;
        private final boolean repeatable;
        private final Function<AdminGrpc.AdminFutureStub, ListenableFuture<R>> call;

        /**
         * @param node       the node to ask, or null for the leader
         * @param mutates    the call changes the cluster: a lost answer at the deadline is OUTCOME_UNKNOWN
         * @param repeatable safe to send again after an attempt that may have applied
         */
        AdminCall(ClientCore core, long deadlineNanos, String name, String node, boolean mutates, boolean repeatable,
                  Function<AdminGrpc.AdminFutureStub, ListenableFuture<R>> call) {
            super(core, mutates, deadlineNanos);
            this.name = name;
            this.node = node;
            this.repeatable = repeatable;
            this.call = call;
        }

        @Override
        ListenableFuture<R> sendTo(String target, long timeoutNanos) {
            return call.apply(AdminGrpc.newFutureStub(core.channel(target)).withDeadlineAfter(timeoutNanos,
                    TimeUnit.NANOSECONDS));
        }

        @Override
        String target() {
            return node != null ? node : super.target();
        }

        @Override
        boolean followsLeader() {
            return node == null;
        }

        @Override
        boolean stopWhenMaybeApplied() {
            return !repeatable;
        }

        @Override
        String name() {
            return name;
        }

        @Override
        void handle(R response) {
            succeed(response);
        }
    }
}
