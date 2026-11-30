package com.github.jocull.raftcache.conformance;

import com.github.jocull.raftcache.client.ConditionFailed;
import com.github.jocull.raftcache.client.DeleteResult;
import com.github.jocull.raftcache.client.Entry;
import com.github.jocull.raftcache.client.PutOptions;
import com.github.jocull.raftcache.client.PutResult;
import com.github.jocull.raftcache.client.RaftCacheClient;
import com.github.jocull.raftcache.client.RaftCacheException;
import com.github.jocull.raftcache.proto.client.v1.Deleted;
import com.github.jocull.raftcache.proto.client.v1.TooLarge;
import com.github.jocull.raftcache.proto.client.v1.Written;
import com.github.jocull.raftcache.proto.conformance.v1.CloseRequest;
import com.github.jocull.raftcache.proto.conformance.v1.CloseResponse;
import com.github.jocull.raftcache.proto.conformance.v1.DeleteCall;
import com.github.jocull.raftcache.proto.conformance.v1.DriverGrpc;
import com.github.jocull.raftcache.proto.conformance.v1.Error;
import com.github.jocull.raftcache.proto.conformance.v1.Found;
import com.github.jocull.raftcache.proto.conformance.v1.GetCall;
import com.github.jocull.raftcache.proto.conformance.v1.NotFound;
import com.github.jocull.raftcache.proto.conformance.v1.OpenRequest;
import com.github.jocull.raftcache.proto.conformance.v1.OpenResponse;
import com.github.jocull.raftcache.proto.conformance.v1.Outcome;
import com.github.jocull.raftcache.proto.conformance.v1.PutCall;
import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The Java client's conformance driver (docs/CLIENT.md §10): the Driver service around
 * {@link RaftCacheClient}. Every operation is the client's async API, so concurrent calls run
 * concurrently.
 *
 * <p>Run standalone, it listens on a free port of 127.0.0.1, prints {@code DRIVER_PORT=<port>},
 * and exits when its standard input closes.
 */
public final class JavaDriver extends DriverGrpc.DriverImplBase {
    private final Map<String, RaftCacheClient> clients = new ConcurrentHashMap<>();
    private final AtomicLong ids = new AtomicLong();

    /** Starts the driver on a free port of 127.0.0.1. */
    public static Server start() throws IOException {
        return NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0)).addService(new JavaDriver()).build()
                .start();
    }

    public static void main(String[] args) throws Exception {
        final Server server = start();
        System.out.println("DRIVER_PORT=" + server.getPort());
        System.out.flush();
        final InputStream in = System.in;
        while (in.read() >= 0) {
            // run until the suite closes our input
        }
        server.shutdownNow();
    }

    @Override
    public void open(OpenRequest r, StreamObserver<OpenResponse> out) {
        final RaftCacheClient.Builder b = RaftCacheClient.builder().seeds(r.getSeedsList());
        if (r.getAttemptTimeoutMs() > 0) {
            b.attemptTimeout(Duration.ofMillis(r.getAttemptTimeoutMs()));
        }
        if (r.getRequestTimeoutMs() > 0) {
            b.requestTimeout(Duration.ofMillis(r.getRequestTimeoutMs()));
        }
        if (r.getMaxSessions() > 0) {
            b.maxSessions(r.getMaxSessions());
        }
        final String id = "java-" + ids.incrementAndGet();
        clients.put(id, b.build());
        out.onNext(OpenResponse.newBuilder().setClientId(id).build());
        out.onCompleted();
    }

    @Override
    public void close(CloseRequest r, StreamObserver<CloseResponse> out) {
        final RaftCacheClient c = clients.remove(r.getClientId());
        if (c != null) {
            c.close();
        }
        out.onNext(CloseResponse.getDefaultInstance());
        out.onCompleted();
    }

    private RaftCacheClient client(String id, StreamObserver<?> out) {
        final RaftCacheClient c = clients.get(id);
        if (c == null) {
            out.onError(Status.NOT_FOUND.withDescription("no client " + id).asRuntimeException());
        }
        return c;
    }

    @Override
    public void get(GetCall r, StreamObserver<Outcome> out) {
        final RaftCacheClient c = client(r.getClientId(), out);
        if (c != null) {
            reply(out, c.getAsync(r.getKey()), JavaDriver::fromGet);
        }
    }

    @Override
    public void put(PutCall r, StreamObserver<Outcome> out) {
        final RaftCacheClient c = client(r.getClientId(), out);
        if (c == null) {
            return;
        }
        PutOptions options = PutOptions.NONE;
        for (Map.Entry<String, String> m : r.getMetadataMap().entrySet()) {
            options = options.withMetadata(m.getKey(), m.getValue());
        }
        if (r.getTtlMs() > 0) {
            options = options.withTtl(Duration.ofMillis(r.getTtlMs()));
        }
        if (r.hasIfVersion()) {
            options = options.ifVersion(r.getIfVersion());
        }
        reply(out, c.putAsync(r.getKey(), r.getValue().toByteArray(), options), JavaDriver::fromPut);
    }

    @Override
    public void delete(DeleteCall r, StreamObserver<Outcome> out) {
        final RaftCacheClient c = client(r.getClientId(), out);
        if (c != null) {
            reply(out, c.deleteAsync(r.getKey(), r.hasIfVersion() ? r.getIfVersion() : -1), JavaDriver::fromDelete);
        }
    }

    private interface ToOutcome<T> {
        Outcome apply(T value);
    }

    private static <T> void reply(StreamObserver<Outcome> out, CompletableFuture<T> f, ToOutcome<T> map) {
        f.whenComplete((value, error) -> {
            final Outcome o;
            if (error == null) {
                o = map.apply(value);
            } else {
                final Throwable cause = error instanceof CompletionException && error.getCause() != null
                        ? error.getCause() : error;
                final Error.Kind kind = cause instanceof RaftCacheException r ? switch (r.kind()) {
                    case INVALID_REQUEST -> Error.Kind.INVALID_REQUEST;
                    case UNAVAILABLE -> Error.Kind.UNAVAILABLE;
                    case OUTCOME_UNKNOWN -> Error.Kind.OUTCOME_UNKNOWN;
                    case CLOSED -> Error.Kind.CLOSED;
                } : Error.Kind.KIND_UNSPECIFIED;
                o = Outcome.newBuilder().setError(Error.newBuilder().setKind(kind)
                        .setMessage(String.valueOf(cause.getMessage()))).build();
            }
            out.onNext(o);
            out.onCompleted();
        });
    }

    private static Outcome fromGet(Optional<Entry> e) {
        if (e.isEmpty()) {
            return Outcome.newBuilder().setNotFound(NotFound.getDefaultInstance()).build();
        }
        return Outcome.newBuilder().setFound(Found.newBuilder().setValue(ByteString.copyFrom(e.get().value()))
                .putAllMetadata(e.get().metadata()).setVersion(e.get().version())).build();
    }

    private static Outcome fromPut(PutResult r) {
        final Outcome.Builder o = Outcome.newBuilder();
        if (r instanceof PutResult.Written w) {
            o.setWritten(Written.newBuilder().setVersion(w.version()));
        } else if (r instanceof ConditionFailed c) {
            o.setConditionFailed(com.github.jocull.raftcache.proto.client.v1.ConditionFailed.newBuilder()
                    .setCurrentVersion(c.currentVersion()));
        } else if (r instanceof PutResult.TooLarge t) {
            o.setTooLarge(TooLarge.newBuilder().setSize(t.size()).setLimit(t.limit()));
        }
        return o.build();
    }

    private static Outcome fromDelete(DeleteResult r) {
        final Outcome.Builder o = Outcome.newBuilder();
        if (r instanceof DeleteResult.Deleted d) {
            o.setDeleted(Deleted.newBuilder().setExisted(d.existed()));
        } else if (r instanceof ConditionFailed c) {
            o.setConditionFailed(com.github.jocull.raftcache.proto.client.v1.ConditionFailed.newBuilder()
                    .setCurrentVersion(c.currentVersion()));
        }
        return o.build();
    }
}
