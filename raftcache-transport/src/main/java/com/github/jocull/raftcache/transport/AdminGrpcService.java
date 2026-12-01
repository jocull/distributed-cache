package com.github.jocull.raftcache.transport;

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
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import com.github.jocull.raftcache.transport.PeerCodec.InvalidMessageException;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import javax.net.ssl.SSLSession;
import java.util.Objects;

/**
 * The admin API (raftcache.admin.v1.Admin) over an {@link AdminBackend}, served on the client
 * port. With TLS, every call must present a client certificate that the port's trust store
 * verifies (the cluster CA): an admin holds the same kind of certificate a peer does. There are
 * no finer-grained roles (a documented limitation). Without TLS (tests only) anyone may call.
 */
public final class AdminGrpcService extends AdminGrpc.AdminImplBase {
    private final AdminBackend backend;
    private final long maxRequestMs;

    public AdminGrpcService(AdminBackend backend, long maxRequestMs) {
        this.backend = Objects.requireNonNull(backend);
        this.maxRequestMs = maxRequestMs;
    }

    /** The service with its authorization check. */
    public static ServerServiceDefinition authorized(AdminBackend backend, long maxRequestMs, boolean tls) {
        final ServerServiceDefinition service = new AdminGrpcService(backend, maxRequestMs).bindService();
        if (!tls) {
            return service;
        }
        return ServerInterceptors.intercept(service, new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
                                                               ServerCallHandler<Q, R> next) {
                final SSLSession session = call.getAttributes().get(io.grpc.Grpc.TRANSPORT_ATTR_SSL_SESSION);
                if (session == null || !TlsIdentity.hasVerifiedClientCertificate(session)) {
                    call.close(Status.UNAUTHENTICATED.withDescription(
                            "admin calls need a client certificate from the cluster CA"), new Metadata());
                    return new ServerCall.Listener<>() {
                    };
                }
                return next.startCall(call, headers);
            }
        });
    }

    @Override
    public void status(StatusRequest request, StreamObserver<StatusResponse> out) {
        CacheGrpcService.respond(out, backend.nodeStatus(request.getIncludeStateDigest()), r -> r, maxRequestMs);
    }

    @Override
    public void members(MembersRequest request, StreamObserver<MembersResponse> out) {
        CacheGrpcService.respond(out, backend.members(), r -> r, maxRequestMs);
    }

    @Override
    public void join(JoinRequest request, StreamObserver<JoinResponse> out) {
        try {
            PeerCodec.checkMemberId(request.getNodeId());
            PeerCodec.checkAddress("peer address", request.getPeerAddress());
            PeerCodec.checkAddress("client address", request.getClientAddress());
        } catch (InvalidMessageException e) {
            CacheGrpcService.fail(out, CacheGrpcService.status(Status.INVALID_ARGUMENT, ErrorDetail.Code.INVALID_REQUEST,
                    e.getMessage(), null, null));
            return;
        }
        CacheGrpcService.respond(out, backend.join(request.getNodeId(), request.getPeerAddress(),
                request.getClientAddress()), r -> r, maxRequestMs);
    }

    @Override
    public void leave(LeaveRequest request, StreamObserver<LeaveResponse> out) {
        CacheGrpcService.respond(out, backend.leave(), r -> LeaveResponse.getDefaultInstance(), maxRequestMs);
    }

    @Override
    public void remove(RemoveRequest request, StreamObserver<RemoveResponse> out) {
        CacheGrpcService.respond(out, backend.remove(request.getNodeId()), r -> r, maxRequestMs);
    }

    @Override
    public void transferLeadership(TransferLeadershipRequest request, StreamObserver<TransferLeadershipResponse> out) {
        CacheGrpcService.respond(out, backend.handOverLeadership(request.getTargetId()), r -> r, maxRequestMs);
    }

    @Override
    public void snapshot(SnapshotRequest request, StreamObserver<SnapshotResponse> out) {
        CacheGrpcService.respond(out, backend.snapshot(), r -> r, maxRequestMs);
    }

    @Override
    public void setLimits(SetLimitsRequest request, StreamObserver<SetLimitsResponse> out) {
        CacheGrpcService.respond(out, backend.setLimits(request), r -> r, maxRequestMs);
    }
}
