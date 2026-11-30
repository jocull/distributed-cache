package com.github.jocull.raftcache.client;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongFunction;

/**
 * Up to {@code max} sessions, each used by one write at a time (docs/CLIENT.md §6). A write takes
 * an idle session, or registers a new one while the pool is below its size, or waits.
 */
final class SessionPool {
    /** A registered session. Owned by one operation at a time, which numbers its requests. */
    static final class Session {
        final long id;
        long lastSeq;

        Session(long id) {
            this.id = id;
        }
    }

    private final int max;
    private final long replacementTimeoutNanos;
    /** Registers a session for a caller whose deadline is the argument (System.nanoTime). */
    private final LongFunction<CompletableFuture<Long>> register;
    private final ArrayDeque<Session> idle = new ArrayDeque<>();
    private final ArrayDeque<CompletableFuture<Session>> waiters = new ArrayDeque<>();
    private int total;
    private int registered;
    private boolean closed;

    /** @param replacementTimeoutNanos how long registering a replacement for a waiter may take */
    SessionPool(int max, long replacementTimeoutNanos, LongFunction<CompletableFuture<Long>> register) {
        if (max < 1) {
            throw new IllegalArgumentException("max sessions must be >= 1");
        }
        this.max = max;
        this.replacementTimeoutNanos = replacementTimeoutNanos;
        this.register = register;
    }

    /** A session for a caller with this deadline; may complete after the caller gave up (release it then). */
    CompletableFuture<Session> acquire(long deadlineNanos) {
        synchronized (this) {
            if (closed) {
                return CompletableFuture.failedFuture(closedError());
            }
            if (!idle.isEmpty()) {
                return CompletableFuture.completedFuture(idle.pop());
            }
            if (total >= max) {
                final CompletableFuture<Session> waiter = new CompletableFuture<>();
                waiters.add(waiter);
                return waiter;
            }
            total++;
        }
        return registerNew(deadlineNanos);
    }

    private CompletableFuture<Session> registerNew(long deadlineNanos) {
        return register.apply(deadlineNanos).handle((id, error) -> {
            if (error != null) {
                synchronized (this) {
                    total--;
                }
                throw error instanceof RuntimeException r ? r : new IllegalStateException(error);
            }
            synchronized (this) {
                registered++;
            }
            return new Session(id);
        });
    }

    /** Back to the pool, or to the first live waiter. */
    void release(Session s) {
        CompletableFuture<Session> next;
        synchronized (this) {
            while ((next = waiters.poll()) != null && next.isDone()) {
                // that waiter gave up
            }
            if (next == null) {
                if (closed) {
                    total--;
                } else {
                    idle.push(s);
                }
                return;
            }
        }
        if (!next.complete(s)) {
            release(s);
        }
    }

    /** The session is gone (expired, or its state is unknown): forget it, and register a replacement for a waiter. */
    void discard(Session s) {
        CompletableFuture<Session> next;
        synchronized (this) {
            total--;
            while ((next = waiters.poll()) != null && next.isDone()) {
                // gave up
            }
            if (next == null) {
                return;
            }
            total++;
        }
        final CompletableFuture<Session> waiter = next;
        registerNew(System.nanoTime() + replacementTimeoutNanos).whenComplete((session, error) -> {
            if (error != null) {
                waiter.completeExceptionally(error);
            } else if (!waiter.complete(session)) {
                release(session);
            }
        });
    }

    /** Fails every waiter; sessions released from now on are dropped. */
    void close() {
        final List<CompletableFuture<Session>> failed;
        synchronized (this) {
            closed = true;
            failed = new ArrayList<>(waiters);
            waiters.clear();
            total -= idle.size();
            idle.clear();
        }
        failed.forEach(w -> w.completeExceptionally(closedError()));
    }

    private static RaftCacheException closedError() {
        return new RaftCacheException(RaftCacheException.Kind.CLOSED, "the client is closed", null);
    }

    /** Sessions held now, idle or in use. */
    synchronized int size() {
        return total;
    }

    /** Sessions registered so far. */
    synchronized int registeredCount() {
        return registered;
    }
}
