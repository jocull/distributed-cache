package com.github.jocull.raftcache.client;

import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.netty.handler.ssl.SslContext;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

/** What the operations share: settings, channels, the router, the session pool, timers. */
final class ClientCore {
    static final Metadata.Key<ErrorDetail> ERROR_DETAIL =
            Metadata.Key.of("raftcache-error-bin", ProtoUtils.metadataMarshaller(ErrorDetail.getDefaultInstance()));

    private final long attemptTimeoutNanos;
    private final long requestTimeoutNanos;
    private final Backoff backoff;
    private final SslContext tls;
    private final int maxMessageBytes;
    private final UnaryOperator<String> addressMapper;
    private final ClientListener listener;
    private final Router router;
    private final SessionPool sessions;
    private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();
    private final Set<Operation<?, ?>> live = ConcurrentHashMap.newKeySet();
    private final ScheduledThreadPoolExecutor timers;
    private final ExecutorService executor;
    private volatile boolean closed;

    ClientCore(List<String> seeds, long attemptTimeoutNanos, long requestTimeoutNanos, Backoff backoff, int maxSessions,
               long sessionIdleNanos, SslContext tls, int maxMessageBytes, UnaryOperator<String> addressMapper,
               ClientListener listener) {
        this.attemptTimeoutNanos = attemptTimeoutNanos;
        this.requestTimeoutNanos = requestTimeoutNanos;
        this.backoff = backoff;
        this.tls = tls;
        this.maxMessageBytes = maxMessageBytes;
        this.addressMapper = addressMapper;
        this.listener = listener;
        this.timers = new ScheduledThreadPoolExecutor(1, daemon("raftcache-client-timer"));
        this.timers.setRemoveOnCancelPolicy(true);
        this.executor = Executors.newCachedThreadPool(daemon("raftcache-client"));
        this.router = new Router(this, seeds);
        this.sessions = new SessionPool(maxSessions, requestTimeoutNanos, sessionIdleNanos, System::nanoTime,
                deadline -> new Operations.RegisterSession(this, deadline).start().thenApply(id -> {
                    emit(new ClientEvent.SessionOpened(id));
                    return id;
                }));
    }

    private static ThreadFactory daemon(String prefix) {
        final AtomicInteger n = new AtomicInteger();
        return r -> {
            final Thread t = new Thread(r, prefix + "-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }

    long attemptTimeoutNanos() {
        return attemptTimeoutNanos;
    }

    long newDeadline() {
        return System.nanoTime() + requestTimeoutNanos;
    }

    Backoff backoff() {
        return backoff;
    }

    Router router() {
        return router;
    }

    SessionPool sessions() {
        return sessions;
    }

    boolean closed() {
        return closed;
    }

    CacheGrpc.CacheFutureStub stub(String address) {
        return CacheGrpc.newFutureStub(channel(address));
    }

    /** The channel to {@code address} (as advertised; the address mapper decides what is dialed). */
    Channel channel(String address) {
        if (closed) {
            throw new RaftCacheException(RaftCacheException.Kind.CLOSED, "the client is closed", null);
        }
        return channels.computeIfAbsent(address, this::open);
    }

    /** Tells the listener, if any; a listener's failure never reaches the client. */
    void emit(ClientEvent event) {
        if (listener != null) {
            try {
                listener.onEvent(event);
            } catch (RuntimeException ignored) {
                // a listener only observes
            }
        }
    }

    private ManagedChannel open(String address) {
        final String dialed = addressMapper.apply(address);
        final NettyChannelBuilder b = NettyChannelBuilder.forTarget(dialed == null || dialed.isBlank() ? address : dialed)
                .executor(executor)
                .maxInboundMessageSize(maxMessageBytes);
        if (tls == null) {
            b.usePlaintext();
        } else {
            b.sslContext(tls);
        }
        return b.build();
    }

    /** Closes channels to addresses no longer in use. */
    void retainChannels(Set<String> keep) {
        for (String address : new ArrayList<>(channels.keySet())) {
            if (!keep.contains(address)) {
                final ManagedChannel c = channels.remove(address);
                if (c != null) {
                    c.shutdown(); // calls in flight finish
                }
            }
        }
    }

    /** Runs {@code task} after {@code delayNanos}; nothing runs once the client is closed. */
    Future<?> schedule(Runnable task, long delayNanos) {
        try {
            return timers.schedule(task, Math.max(0, delayNanos), TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException e) {
            executeQuietly(task);
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }
    }

    void scheduleRefresh(long periodNanos) {
        timers.scheduleWithFixedDelay(() -> router.refresh(false), periodNanos, periodNanos, TimeUnit.NANOSECONDS);
    }

    /** Completes an application's future off the client's timer and I/O paths. */
    void complete(Runnable completion) {
        executeQuietly(completion);
    }

    private void executeQuietly(Runnable task) {
        try {
            executor.execute(task);
        } catch (RejectedExecutionException e) {
            task.run();
        }
    }

    void track(Operation<?, ?> op) {
        live.add(op);
        if (closed) {
            op.giveUp();
        }
    }

    void untrack(Operation<?, ?> op) {
        live.remove(op);
    }

    int liveOperations() {
        return live.size();
    }

    /** Ends every operation in flight (a write that may have applied as OUTCOME_UNKNOWN), then stops. */
    void close() {
        if (closed) {
            return;
        }
        closed = true;
        sessions.close();
        for (Operation<?, ?> op : new ArrayList<>(live)) {
            op.giveUp();
        }
        timers.shutdownNow();
        channels.values().forEach(ManagedChannel::shutdownNow);
        for (ManagedChannel c : channels.values()) {
            try {
                c.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        channels.clear();
        executor.shutdown();
    }
}
