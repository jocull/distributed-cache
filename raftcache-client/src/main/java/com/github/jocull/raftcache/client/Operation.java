package com.github.jocull.raftcache.client;

import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import io.grpc.Metadata;
import io.grpc.Status;

import java.net.ConnectException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One operation and its attempts: routing (docs/CLIENT.md §4), backoff and the deadline (§5),
 * and the classification of failures (§7, §8). Attempts run one at a time; a subclass sends the
 * request and interprets the response.
 *
 * @param <R> the response message
 * @param <T> what the application gets
 */
abstract class Operation<R, T> {
    /** Consecutive redirects followed without a pause; more than this and the client backs off. */
    static final int FREE_REDIRECTS = 3;

    final ClientCore core;
    final long deadlineNanos;
    final CompletableFuture<T> result = new CompletableFuture<>();
    private final boolean write;
    private final AtomicBoolean finished = new AtomicBoolean();
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicInteger backoffs = new AtomicInteger();
    private final AtomicInteger redirects = new AtomicInteger();
    /** Some attempt of this write may have applied (§7). */
    volatile boolean maybeApplied;
    private volatile String lastFailure = "no attempt completed";
    private volatile Throwable lastCause;
    /** The address that answered the latest successful attempt. */
    volatile String lastTarget;

    Operation(ClientCore core, boolean write, long deadlineNanos) {
        this.core = core;
        this.write = write;
        this.deadlineNanos = deadlineNanos;
    }

    final CompletableFuture<T> start() {
        core.track(this);
        attempt();
        return result;
    }

    boolean finished() {
        return finished.get();
    }

    /** Sends the request through {@code stub}. */
    ListenableFuture<R> send(CacheGrpc.CacheFutureStub stub) {
        throw new UnsupportedOperationException("override send or sendTo");
    }

    /** Sends one attempt to {@code target}; by default through the cache service. */
    ListenableFuture<R> sendTo(String target, long timeoutNanos) {
        return send(core.stub(target).withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS));
    }

    /** Where the next attempt goes: the leader guess, or null to discover one first. */
    String target() {
        return core.router().leader();
    }

    /** False for a call aimed at one named node: it never redirects or rediscovers. */
    boolean followsLeader() {
        return true;
    }

    /**
     * True for a call no session protects that isn't safe to repeat: once an attempt may have
     * applied, it ends as OUTCOME_UNKNOWN instead of retrying.
     */
    boolean stopWhenMaybeApplied() {
        return false;
    }

    /** The operation's name in {@link ClientEvent}s. */
    String name() {
        return getClass().getSimpleName();
    }

    /** Interprets a response: calls {@link #succeed}, {@link #fail} or {@link #attempt}. */
    abstract void handle(R response);

    /**
     * Gets the operation ready to send (a write takes a session). Returns false if it isn't
     * ready yet, having arranged to call {@link #attempt} later.
     */
    boolean prepare(long leftNanos) {
        return true;
    }

    /** Called once when the operation ends, before the application hears of it. */
    void onFinish(boolean succeeded) {
    }

    void attempt() {
        if (finished.get()) {
            return;
        }
        final long left = deadlineNanos - System.nanoTime();
        if (core.closed() || left <= 0) {
            giveUp();
            return;
        }
        if (!prepare(left)) {
            return;
        }
        final String target = target();
        if (target == null) {
            awaitDiscovery(left);
            return;
        }
        attempts.incrementAndGet();
        final long started = System.nanoTime();
        final ListenableFuture<R> call;
        try {
            call = sendTo(target, Math.min(core.attemptTimeoutNanos(), left));
        } catch (RuntimeException e) {
            failed(target, e, started);
            return;
        }
        Futures.addCallback(call, new FutureCallback<>() {
            @Override
            public void onSuccess(R response) {
                core.emit(new ClientEvent.Attempt(name(), target, "ok", (System.nanoTime() - started) / 1_000));
                redirects.set(0);
                lastTarget = target;
                handle(response);
            }

            @Override
            public void onFailure(Throwable t) {
                failed(target, t, started);
            }
        }, MoreExecutors.directExecutor());
    }

    private void awaitDiscovery(long leftNanos) {
        final AtomicBoolean resumed = new AtomicBoolean();
        final AtomicReference<Future<?>> timer = new AtomicReference<>();
        final Runnable resume = () -> {
            if (!resumed.compareAndSet(false, true)) {
                return;
            }
            final Future<?> t = timer.get();
            if (t != null) {
                t.cancel(false);
            }
            if (core.router().leader() != null) {
                attempt();
            } else {
                lastFailure = core.router().lastAnswered() == 0 ? "no seed or member answered a topology query"
                        : "no member named a leader";
                backOff();
            }
        };
        timer.set(core.schedule(resume, leftNanos));
        core.router().discover().whenComplete((v, e) -> resume.run());
    }

    /** Classifies a failed attempt (§4, §7) and retries, or ends the operation. */
    private void failed(String target, Throwable t, long startedNanos) {
        final Status status = Status.fromThrowable(t);
        final Metadata trailers = Status.trailersFromThrowable(t);
        final ErrorDetail detail = trailers == null ? null : trailers.get(ClientCore.ERROR_DETAIL);
        final ErrorDetail.Code code = detail == null ? null : detail.getCode();
        lastFailure = target + ": " + status.getCode() + (code == null ? "" : " " + code)
                + (status.getDescription() == null ? "" : " (" + status.getDescription() + ")");
        lastCause = t;
        core.emit(new ClientEvent.Attempt(name(), target, lastFailure.substring(target.length() + 2),
                (System.nanoTime() - startedNanos) / 1_000));
        switch (status.getCode()) {
            case INVALID_ARGUMENT, UNAUTHENTICATED, PERMISSION_DENIED, UNIMPLEMENTED -> {
                fail(write && maybeApplied ? RaftCacheException.Kind.OUTCOME_UNKNOWN : RaftCacheException.Kind.INVALID_REQUEST,
                        lastFailure);
                return;
            }
            default -> {
            }
        }
        final boolean definitelyNotApplied = code == ErrorDetail.Code.NOT_LEADER || code == ErrorDetail.Code.NO_LEADER
                || code == ErrorDetail.Code.OVERLOADED || code == ErrorDetail.Code.SHUTTING_DOWN || neverSent(t);
        if (!definitelyNotApplied) {
            maybeApplied = true;
            if (stopWhenMaybeApplied()) {
                fail(RaftCacheException.Kind.OUTCOME_UNKNOWN, "an attempt may have applied, and repeating this "
                        + "call isn't safe; last: " + lastFailure);
                return;
            }
        }
        if (!followsLeader()) {
            backOff();
            return;
        }
        if (code == ErrorDetail.Code.NOT_LEADER && !detail.getLeaderAddress().isEmpty()) {
            core.emit(new ClientEvent.Redirected(name(), target, detail.getLeaderId(), detail.getLeaderAddress()));
            core.router().redirect(detail.getLeaderId(), detail.getLeaderAddress());
            if (redirects.incrementAndGet() <= FREE_REDIRECTS) {
                attempt();
            } else {
                backOff();
            }
            return;
        }
        redirects.set(0);
        if (code != ErrorDetail.Code.OVERLOADED) {
            core.router().lost(target, lastFailure);
        }
        backOff();
    }

    /** True only when the transport failed before the request left: a refused connection, an unknown host. */
    private static boolean neverSent(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof ConnectException || c instanceof java.net.UnknownHostException) {
                return true;
            }
        }
        return false;
    }

    void backOff() {
        final long left = deadlineNanos - System.nanoTime();
        final long delay = Math.max(0, Math.min(core.backoff().delayNanos(backoffs.incrementAndGet()), left));
        core.emit(new ClientEvent.BackingOff(name(), TimeUnit.NANOSECONDS.toMillis(delay), lastFailure));
        core.schedule(this::attempt, delay);
    }

    /** The deadline passed or the client closed (§8). */
    void giveUp() {
        final RaftCacheException.Kind kind;
        if (write && maybeApplied) {
            kind = RaftCacheException.Kind.OUTCOME_UNKNOWN;
        } else if (core.closed()) {
            kind = RaftCacheException.Kind.CLOSED;
        } else {
            kind = RaftCacheException.Kind.UNAVAILABLE;
        }
        fail(kind, (core.closed() ? "the client closed" : "no outcome within the request timeout") + " after "
                + attempts.get() + " attempt(s); last: " + lastFailure);
    }

    final void succeed(T value) {
        if (finished.compareAndSet(false, true)) {
            onFinish(true);
            core.untrack(this);
            core.complete(() -> result.complete(value));
        }
    }

    final void fail(RaftCacheException.Kind kind, String message) {
        fail(new RaftCacheException(kind, message, lastCause));
    }

    final void fail(RaftCacheException e) {
        if (finished.compareAndSet(false, true)) {
            onFinish(false);
            core.untrack(this);
            core.complete(() -> result.completeExceptionally(e));
        }
    }
}
