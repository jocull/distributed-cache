package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.cache.CacheCommand;
import com.github.jocull.raftcache.cache.CacheResult;
import com.github.jocull.raftcache.cache.CacheValue;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.ConditionFailed;
import com.github.jocull.raftcache.proto.client.v1.DeleteRequest;
import com.github.jocull.raftcache.proto.client.v1.DeleteResponse;
import com.github.jocull.raftcache.proto.client.v1.Deleted;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.GetResponse;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.proto.client.v1.PutResponse;
import com.github.jocull.raftcache.proto.client.v1.RegisterSessionRequest;
import com.github.jocull.raftcache.proto.client.v1.RegisterSessionResponse;
import com.github.jocull.raftcache.proto.client.v1.SessionExpired;
import com.github.jocull.raftcache.proto.client.v1.StaleRequest;
import com.github.jocull.raftcache.proto.client.v1.TooLarge;
import com.github.jocull.raftcache.proto.client.v1.TopologyRequest;
import com.github.jocull.raftcache.proto.client.v1.TopologyResponse;
import com.github.jocull.raftcache.proto.client.v1.Written;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import javax.net.ssl.SSLException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/**
 * The client API (raftcache.client.v1.Cache) over a {@link CacheBackend}. Translates requests
 * into cache commands, results into responses, and failures into gRPC statuses with an
 * {@link ErrorDetail} trailer (docs/PROTOCOL.md).
 *
 * <p>Every call gets a deadline: the client's, capped at {@code maxRequestMs}, so a request
 * that can't complete (say, on a partitioned leader) never holds resources forever.
 */
public final class CacheGrpcService extends CacheGrpc.CacheImplBase {
    public static final Metadata.Key<ErrorDetail> ERROR_DETAIL =
            Metadata.Key.of("raftcache-error-bin", ProtoUtils.metadataMarshaller(ErrorDetail.getDefaultInstance()));

    private final CacheBackend backend;
    private final long maxRequestMs;

    public CacheGrpcService(CacheBackend backend, long maxRequestMs) {
        this.backend = Objects.requireNonNull(backend);
        if (maxRequestMs < 1) {
            throw new IllegalArgumentException("maxRequestMs must be >= 1");
        }
        this.maxRequestMs = maxRequestMs;
    }

    /**
     * Starts a client API server.
     *
     * @param tls              server TLS; null for plaintext (tests only)
     * @param requireClientTls with TLS, also require client certificates (mutual TLS)
     * @param maxFrameBytes    largest request accepted; size it for the largest value plus headroom
     */
    public static Server start(CacheBackend backend, String bindHost, int port, TlsConfig tls, boolean requireClientTls,
                               int maxFrameBytes, long maxRequestMs) throws IOException {
        return start(backend, null, bindHost, port, tls, requireClientTls, maxFrameBytes, maxRequestMs, maxRequestMs);
    }

    /**
     * Starts the client port: the client API, and the admin API if {@code admin} isn't null
     * (admin calls need a cluster certificate whenever {@code tls} is set).
     *
     * @param maxAdminMs longest an admin call may wait (joins and leaves take a while)
     */
    public static Server start(CacheBackend backend, AdminBackend admin, String bindHost, int port, TlsConfig tls,
                               boolean requireClientTls, int maxFrameBytes, long maxRequestMs, long maxAdminMs)
            throws IOException {
        return start(backend, admin, bindHost, port, tls, requireClientTls, maxFrameBytes, maxRequestMs, maxAdminMs,
                null);
    }

    /** As above, counting open connections in {@code connections} if it isn't null. */
    public static Server start(CacheBackend backend, AdminBackend admin, String bindHost, int port, TlsConfig tls,
                               boolean requireClientTls, int maxFrameBytes, long maxRequestMs, long maxAdminMs,
                               ConnectionCounter connections) throws IOException {
        final NettyServerBuilder sb = NettyServerBuilder.forAddress(new InetSocketAddress(bindHost, port))
                .maxInboundMessageSize(maxFrameBytes)
                .addService(new CacheGrpcService(backend, maxRequestMs));
        if (connections != null) {
            sb.addTransportFilter(connections);
        }
        if (admin != null) {
            sb.addService(AdminGrpcService.authorized(admin, maxAdminMs, tls != null));
        }
        if (tls != null) {
            try {
                sb.sslContext(tls.serverContext(requireClientTls));
            } catch (SSLException e) {
                throw new IOException("bad TLS configuration", e);
            }
        }
        return sb.build().start();
    }

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> out) {
        try {
            CacheCommand.validateKey(request.getKey());
        } catch (IllegalArgumentException e) {
            fail(out, invalid(e));
            return;
        }
        respond(out, backend.read(request.getKey()), CacheGrpcService::toGetResponse, maxRequestMs);
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> out) {
        final CacheCommand.Put command;
        try {
            command = new CacheCommand.Put(sessionId(request.getSession()), sequence(request.getSession()),
                    request.getKey(), request.getValue().toByteArray(), new TreeMap<>(request.getMetadataMap()),
                    unsigned("ttl_ms", request.getTtlMs()),
                    request.hasIfVersion() ? unsigned("if_version", request.getIfVersion()) : CacheCommand.ANY_VERSION);
        } catch (IllegalArgumentException e) {
            fail(out, invalid(e));
            return;
        }
        respond(out, backend.write(command), CacheGrpcService::toPutResponse, maxRequestMs);
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> out) {
        final CacheCommand.Delete command;
        try {
            command = new CacheCommand.Delete(sessionId(request.getSession()), sequence(request.getSession()),
                    request.getKey(),
                    request.hasIfVersion() ? unsigned("if_version", request.getIfVersion()) : CacheCommand.ANY_VERSION);
        } catch (IllegalArgumentException e) {
            fail(out, invalid(e));
            return;
        }
        respond(out, backend.write(command), CacheGrpcService::toDeleteResponse, maxRequestMs);
    }

    @Override
    public void registerSession(RegisterSessionRequest request, StreamObserver<RegisterSessionResponse> out) {
        respond(out, backend.write(new CacheCommand.RegisterSession()), r -> {
            if (r instanceof CacheResult.SessionRegistered s) {
                return RegisterSessionResponse.newBuilder().setSessionId(s.sessionId()).build();
            }
            throw unexpected(r);
        }, maxRequestMs);
    }

    @Override
    public void topology(TopologyRequest request, StreamObserver<TopologyResponse> out) {
        respond(out, backend.topology(), r -> r, maxRequestMs);
    }

    // region Translation

    private static long sessionId(com.github.jocull.raftcache.proto.client.v1.WriteSession s) {
        return unsigned("session_id", s.getSessionId());
    }

    private static long sequence(com.github.jocull.raftcache.proto.client.v1.WriteSession s) {
        return unsigned("sequence", s.getSequence());
    }

    private static long unsigned(String field, long value) {
        if (value < 0) {
            throw new IllegalArgumentException(field + " " + Long.toUnsignedString(value) + " is out of range");
        }
        return value;
    }

    private static GetResponse toGetResponse(Optional<CacheValue> value) {
        if (value.isEmpty()) {
            return GetResponse.getDefaultInstance();
        }
        final CacheValue v = value.get();
        return GetResponse.newBuilder().setFound(true).setValue(ByteString.copyFrom(v.value()))
                .putAllMetadata(v.metadata()).setVersion(v.version()).build();
    }

    private static PutResponse toPutResponse(CacheResult r) {
        final PutResponse.Builder b = PutResponse.newBuilder();
        if (r instanceof CacheResult.Written w) {
            b.setWritten(Written.newBuilder().setVersion(w.version()));
        } else if (r instanceof CacheResult.ConditionFailed c) {
            b.setConditionFailed(ConditionFailed.newBuilder().setCurrentVersion(c.currentVersion()));
        } else if (r instanceof CacheResult.TooLarge t) {
            b.setTooLarge(TooLarge.newBuilder().setSize(t.size()).setLimit(t.limit()));
        } else if (r instanceof CacheResult.SessionExpired) {
            b.setSessionExpired(SessionExpired.getDefaultInstance());
        } else if (r instanceof CacheResult.StaleRequest s) {
            b.setStaleRequest(StaleRequest.newBuilder().setLatestSequence(s.latestSeq()));
        } else {
            throw unexpected(r);
        }
        return b.build();
    }

    private static DeleteResponse toDeleteResponse(CacheResult r) {
        final DeleteResponse.Builder b = DeleteResponse.newBuilder();
        if (r instanceof CacheResult.Deleted d) {
            b.setDeleted(Deleted.newBuilder().setExisted(d.existed()));
        } else if (r instanceof CacheResult.ConditionFailed c) {
            b.setConditionFailed(ConditionFailed.newBuilder().setCurrentVersion(c.currentVersion()));
        } else if (r instanceof CacheResult.SessionExpired) {
            b.setSessionExpired(SessionExpired.getDefaultInstance());
        } else if (r instanceof CacheResult.StaleRequest s) {
            b.setStaleRequest(StaleRequest.newBuilder().setLatestSequence(s.latestSeq()));
        } else {
            throw unexpected(r);
        }
        return b.build();
    }

    private static IllegalStateException unexpected(CacheResult r) {
        return new IllegalStateException("unexpected result " + r);
    }

    // endregion

    // region Completion and errors

    static <T, R> void respond(StreamObserver<R> out, CompletableFuture<T> future, Function<T, R> toResponse,
                               long maxRequestMs) {
        final Deadline clientDeadline = Context.current().getDeadline();
        final long budgetMs = clientDeadline == null ? maxRequestMs
                : Math.max(0, Math.min(maxRequestMs, clientDeadline.timeRemaining(TimeUnit.MILLISECONDS)));
        future.orTimeout(budgetMs, TimeUnit.MILLISECONDS).whenComplete((value, error) -> {
            if (out instanceof ServerCallStreamObserver<R> call && call.isCancelled()) {
                return; // the client gave up or its deadline passed
            }
            if (error == null) {
                final R response;
                try {
                    response = toResponse.apply(value);
                } catch (RuntimeException e) {
                    fail(out, Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
                    return;
                }
                out.onNext(response);
                out.onCompleted();
            } else {
                fail(out, toStatus(error));
            }
        });
    }

    static void fail(StreamObserver<?> out, RuntimeException error) {
        try {
            out.onError(error);
        } catch (IllegalStateException alreadyClosed) {
            // the call was cancelled concurrently
        }
    }

    private static RuntimeException invalid(IllegalArgumentException e) {
        return status(Status.INVALID_ARGUMENT, ErrorDetail.Code.INVALID_REQUEST, e.getMessage(), null, null);
    }

    static RuntimeException toStatus(Throwable error) {
        final Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (cause instanceof TimeoutException) {
            return Status.DEADLINE_EXCEEDED.withDescription("no outcome within the deadline; a write may have applied")
                    .asRuntimeException();
        }
        if (cause instanceof CacheUnavailableException u) {
            return switch (u.code()) {
                case NOT_LEADER -> status(Status.FAILED_PRECONDITION, ErrorDetail.Code.NOT_LEADER, u.getMessage(),
                        u.leaderId(), u.leaderAddress());
                case NO_LEADER -> status(Status.UNAVAILABLE, ErrorDetail.Code.NO_LEADER, u.getMessage(), null, null);
                case OVERLOADED -> status(Status.RESOURCE_EXHAUSTED, ErrorDetail.Code.OVERLOADED, u.getMessage(), null, null);
                case INVALID_REQUEST -> status(Status.INVALID_ARGUMENT, ErrorDetail.Code.INVALID_REQUEST, u.getMessage(),
                        null, null);
                case SHUTTING_DOWN -> status(Status.UNAVAILABLE, ErrorDetail.Code.SHUTTING_DOWN, u.getMessage(), null, null);
                case OUTCOME_UNKNOWN -> status(Status.UNAVAILABLE, ErrorDetail.Code.OUTCOME_UNKNOWN, u.getMessage(),
                        null, null);
            };
        }
        return Status.INTERNAL.withDescription(String.valueOf(cause.getMessage())).asRuntimeException();
    }

    static RuntimeException status(Status status, ErrorDetail.Code code, String message, String leaderId,
                                           String leaderAddress) {
        final ErrorDetail.Builder detail = ErrorDetail.newBuilder().setCode(code).setMessage(String.valueOf(message));
        if (leaderId != null) {
            detail.setLeaderId(leaderId);
        }
        if (leaderAddress != null) {
            detail.setLeaderAddress(leaderAddress);
        }
        final Metadata trailers = new Metadata();
        trailers.put(ERROR_DETAIL, detail.build());
        return status.withDescription(message).asRuntimeException(trailers);
    }

    // endregion
}
