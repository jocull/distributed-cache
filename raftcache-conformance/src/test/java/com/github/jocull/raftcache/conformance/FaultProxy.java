package com.github.jocull.raftcache.conformance;

import com.github.jocull.raftcache.proto.client.v1.DeleteRequest;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.proto.client.v1.WriteSession;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.CallOptions;
import io.grpc.Context;
import io.grpc.HandlerRegistry;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerMethodDefinition;
import io.grpc.Status;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * A gRPC proxy in front of one node's client port. It forwards every call as raw bytes, records
 * the client API calls it sees, and applies fault rules: fail a call before forwarding it, lose
 * its answer after forwarding it, delay the answer, or replace it.
 *
 * <p>Forwarded calls are detached from the caller: a client that gives up doesn't cancel the
 * node's work, just as a request already on the wire would still arrive.
 */
final class FaultProxy implements AutoCloseable {
    static final Metadata.Key<ErrorDetail> ERROR_DETAIL =
            Metadata.Key.of("raftcache-error-bin", ProtoUtils.metadataMarshaller(ErrorDetail.getDefaultInstance()));
    private static final String CACHE = "raftcache.client.v1.Cache/";
    /** Admin calls are recorded and matched as {@code Admin/Status}, {@code Admin/Remove} and so on. */
    private static final String ADMIN = "raftcache.admin.v1.Admin/";
    private static final MethodDescriptor.Marshaller<byte[]> BYTES = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
    };

    /** One call the proxy saw. {@code session} and {@code seq} are 0 for calls without them. */
    record Call(String proxy, String method, String key, long session, long seq, byte[] request, long atNanos) {
        boolean isWrite() {
            return method.equals("Put") || method.equals("Delete");
        }

        @Override
        public String toString() {
            return proxy + " " + method + (key.isEmpty() ? "" : " " + key)
                    + (session == 0 ? "" : " session " + session + " seq " + seq);
        }
    }

    /** What to do with a matching call. */
    sealed interface Action permits Fail, ForwardThenFail, ForwardThenDelay, Respond {
    }

    /** Answer with this status without forwarding. */
    record Fail(Status status, ErrorDetail detail) implements Action {
    }

    /** Forward, wait for the node's answer, then answer with this status instead (a lost answer). */
    record ForwardThenFail(Status status, ErrorDetail detail) implements Action {
    }

    /** Forward, and hold the node's answer this long before passing it on. */
    record ForwardThenDelay(long delayMs) implements Action {
    }

    /** Answer with these bytes; with {@code forwardFirst}, after the node has handled the call. */
    record Respond(byte[] response, boolean forwardFirst) implements Action {
    }

    private static final class Rule {
        final String method;
        final Predicate<Call> when;
        final Action action;
        int remaining;

        Rule(String method, Predicate<Call> when, Action action, int times) {
            this.method = method;
            this.when = when;
            this.action = action;
            this.remaining = times;
        }
    }

    final String name;
    private final Server server;
    private final List<Call> calls = new ArrayList<>();
    private final List<Rule> rules = new ArrayList<>();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, "proxy-timer");
        t.setDaemon(true);
        return t;
    });
    private volatile ManagedChannel backend;

    FaultProxy(String name) throws IOException {
        this.name = name;
        this.server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .maxInboundMessageSize(32 * 1024 * 1024)
                .fallbackHandlerRegistry(new HandlerRegistry() {
                    @Override
                    public ServerMethodDefinition<?, ?> lookupMethod(String fullMethodName, String authority) {
                        return definition(fullMethodName);
                    }
                }).build().start();
    }

    String address() {
        return "127.0.0.1:" + server.getPort();
    }

    void connect(String nodeAddress) {
        final ManagedChannel old = backend;
        backend = NettyChannelBuilder.forTarget(nodeAddress).usePlaintext().maxInboundMessageSize(32 * 1024 * 1024)
                .build();
        if (old != null) {
            old.shutdownNow();
        }
    }

    /** Applies {@code action} to the next {@code times} calls of {@code method} that match. */
    void rule(String method, int times, Predicate<Call> when, Action action) {
        synchronized (rules) {
            rules.add(new Rule(method, when, action, times));
        }
    }

    void rule(String method, int times, Action action) {
        rule(method, times, c -> true, action);
    }

    void clearRules() {
        synchronized (rules) {
            rules.clear();
        }
    }

    List<Call> calls() {
        synchronized (calls) {
            return new ArrayList<>(calls);
        }
    }

    void clearCalls() {
        synchronized (calls) {
            calls.clear();
        }
    }

    static Fail fail(Status status, ErrorDetail.Code code) {
        return new Fail(status, code == null ? null : ErrorDetail.newBuilder().setCode(code).setMessage("injected").build());
    }

    static ForwardThenFail lose(Status status, ErrorDetail.Code code) {
        return new ForwardThenFail(status,
                code == null ? null : ErrorDetail.newBuilder().setCode(code).setMessage("injected").build());
    }

    private ServerMethodDefinition<byte[], byte[]> definition(String fullMethodName) {
        final MethodDescriptor<byte[], byte[]> method = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName(fullMethodName)
                .setRequestMarshaller(BYTES).setResponseMarshaller(BYTES).build();
        return ServerMethodDefinition.create(method,
                ServerCalls.asyncUnaryCall((request, out) -> handle(method, request, out)));
    }

    private void handle(MethodDescriptor<byte[], byte[]> method, byte[] request, StreamObserver<byte[]> out) {
        final Action action;
        final String full = method.getFullMethodName();
        if (full.startsWith(CACHE)) {
            final Call call = record(full.substring(CACHE.length()), request);
            action = match(call);
        } else if (full.startsWith(ADMIN)) {
            final Call call = record("Admin/" + full.substring(ADMIN.length()), request);
            action = match(call);
        } else {
            action = null;
        }
        if (action instanceof Fail f) {
            out.onError(error(f.status(), f.detail()));
            return;
        }
        if (action instanceof Respond r && !r.forwardFirst()) {
            out.onNext(r.response());
            out.onCompleted();
            return;
        }
        final long timeoutMs = Context.current().getDeadline() == null ? 30_000
                : Math.max(1, Context.current().getDeadline().timeRemaining(TimeUnit.MILLISECONDS));
        final ManagedChannel channel = backend;
        Context.ROOT.run(() -> {
            final io.grpc.ClientCall<byte[], byte[]> forwarded = channel.newCall(method,
                    CallOptions.DEFAULT.withDeadlineAfter(Math.max(timeoutMs, 10_000), TimeUnit.MILLISECONDS));
            ClientCalls.asyncUnaryCall(forwarded, request, new StreamObserver<>() {
                private byte[] response;

                @Override
                public void onNext(byte[] value) {
                    response = value;
                }

                @Override
                public void onError(Throwable t) {
                    if (action instanceof ForwardThenFail f) {
                        answerError(out, error(f.status(), f.detail()));
                    } else {
                        answerError(out, t);
                    }
                }

                @Override
                public void onCompleted() {
                    if (action instanceof ForwardThenFail f) {
                        answerError(out, error(f.status(), f.detail()));
                    } else if (action instanceof Respond r) {
                        answer(out, r.response());
                    } else if (action instanceof ForwardThenDelay d) {
                        final byte[] held = response;
                        timer.schedule(() -> answer(out, held), d.delayMs(), TimeUnit.MILLISECONDS);
                    } else {
                        answer(out, response);
                    }
                }
            });
        });
    }

    private static void answer(StreamObserver<byte[]> out, byte[] response) {
        try {
            out.onNext(response);
            out.onCompleted();
        } catch (IllegalStateException | io.grpc.StatusRuntimeException cancelled) {
            // the caller is gone
        }
    }

    private static void answerError(StreamObserver<byte[]> out, Throwable t) {
        try {
            out.onError(t instanceof io.grpc.StatusRuntimeException || t instanceof io.grpc.StatusException ? t
                    : Status.fromThrowable(t).asRuntimeException(Status.trailersFromThrowable(t)));
        } catch (IllegalStateException | io.grpc.StatusRuntimeException cancelled) {
            // the caller is gone
        }
    }

    private static io.grpc.StatusRuntimeException error(Status status, ErrorDetail detail) {
        final Metadata trailers = new Metadata();
        if (detail != null) {
            trailers.put(ERROR_DETAIL, detail);
        }
        return status.withDescription("injected by the conformance proxy").asRuntimeException(trailers);
    }

    private Call record(String method, byte[] request) {
        String key = "";
        WriteSession session = WriteSession.getDefaultInstance();
        try {
            switch (method) {
                case "Get" -> key = GetRequest.parseFrom(request).getKey();
                case "Put" -> {
                    final PutRequest p = PutRequest.parseFrom(request);
                    key = p.getKey();
                    session = p.getSession();
                }
                case "Delete" -> {
                    final DeleteRequest d = DeleteRequest.parseFrom(request);
                    key = d.getKey();
                    session = d.getSession();
                }
                default -> {
                }
            }
        } catch (InvalidProtocolBufferException e) {
            key = "<unparseable>";
        }
        final Call call = new Call(name, method, key, session.getSessionId(), session.getSequence(),
                Arrays.copyOf(request, request.length), System.nanoTime());
        synchronized (calls) {
            calls.add(call);
        }
        return call;
    }

    private Action match(Call call) {
        synchronized (rules) {
            for (Iterator<Rule> it = rules.iterator(); it.hasNext(); ) {
                final Rule r = it.next();
                if (r.method.equals(call.method()) && r.when.test(call)) {
                    if (--r.remaining <= 0) {
                        it.remove();
                    }
                    return r.action;
                }
            }
        }
        return null;
    }

    @Override
    public void close() {
        server.shutdownNow();
        final ManagedChannel b = backend;
        if (b != null) {
            b.shutdownNow();
        }
        timer.shutdownNow();
    }
}
