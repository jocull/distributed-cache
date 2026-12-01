package com.github.jocull.raftcache.client;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SessionPoolTest {
    private final AtomicLong ids = new AtomicLong();
    private final List<CompletableFuture<Long>> registrations = new ArrayList<>();

    private final AtomicLong now = new AtomicLong();

    private SessionPool pool(int max) {
        return new SessionPool(max, 1_000_000_000L, 30_000_000_000L, now::get, deadline -> {
            final CompletableFuture<Long> f = new CompletableFuture<>();
            registrations.add(f);
            return f;
        });
    }

    private void registerAll() {
        registrations.forEach(f -> f.complete(ids.incrementAndGet()));
        registrations.clear();
    }

    @Test
    void registersUpToTheLimitThenQueuesAndHandsReleasedSessionsOn() {
        final SessionPool pool = pool(2);
        final CompletableFuture<SessionPool.Session> a = pool.acquire(0);
        final CompletableFuture<SessionPool.Session> b = pool.acquire(0);
        final CompletableFuture<SessionPool.Session> c = pool.acquire(0);
        assertEquals(2, registrations.size(), "only two registrations");
        registerAll();
        assertFalse(c.isDone(), "the third waits");
        pool.release(a.join());
        assertSame(a.join(), c.join(), "the released session goes to the waiter");
        pool.release(b.join());
        assertSame(b.join(), pool.acquire(0).join(), "an idle session is reused");
        assertEquals(2, pool.size());
        assertEquals(2, pool.registeredCount());
    }

    @Test
    void aWaiterThatGaveUpIsSkipped() {
        final SessionPool pool = pool(1);
        final CompletableFuture<SessionPool.Session> a = pool.acquire(0);
        registerAll();
        final CompletableFuture<SessionPool.Session> gaveUp = pool.acquire(0);
        final CompletableFuture<SessionPool.Session> waiting = pool.acquire(0);
        gaveUp.cancel(false);
        pool.release(a.join());
        assertSame(a.join(), waiting.join());
    }

    @Test
    void aDiscardedSessionIsReplacedForAWaiter() {
        final SessionPool pool = pool(1);
        final CompletableFuture<SessionPool.Session> a = pool.acquire(0);
        registerAll();
        final CompletableFuture<SessionPool.Session> waiting = pool.acquire(0);
        pool.discard(a.join());
        assertEquals(1, registrations.size(), "a replacement is registered");
        registerAll();
        assertEquals(2, waiting.join().id);
        assertEquals(1, pool.size());
    }

    @Test
    void aFailedRegistrationFreesItsPlace() {
        final SessionPool pool = pool(1);
        final CompletableFuture<SessionPool.Session> a = pool.acquire(0);
        registrations.remove(0).completeExceptionally(new RaftCacheException(RaftCacheException.Kind.UNAVAILABLE, "x", null));
        assertTrue(a.isCompletedExceptionally());
        assertEquals(0, pool.size());
        pool.acquire(0);
        assertEquals(1, registrations.size());
    }

    @Test
    void closingFailsWaiters() {
        final SessionPool pool = pool(1);
        pool.acquire(0);
        registerAll();
        final CompletableFuture<SessionPool.Session> waiting = pool.acquire(0);
        pool.close();
        assertTrue(waiting.isCompletedExceptionally());
        assertTrue(pool.acquire(0).isCompletedExceptionally());
    }

    @Test
    void aSessionIdleTooLongIsDroppedInsteadOfReused() {
        final SessionPool pool = pool(4);
        final CompletableFuture<SessionPool.Session> a = pool.acquire(0);
        final CompletableFuture<SessionPool.Session> b = pool.acquire(0);
        registerAll();
        pool.release(a.join()); // idle since 0
        now.set(20_000_000_000L);
        pool.release(b.join()); // idle since 20 s
        now.set(40_000_000_000L); // a has been idle 40 s, b 20 s
        assertSame(b.join(), pool.acquire(0).join(), "the fresh session is reused");
        assertEquals(2, pool.size());
        pool.release(b.join());
        now.set(80_000_000_000L); // both too old
        final CompletableFuture<SessionPool.Session> c = pool.acquire(0);
        assertEquals(1, registrations.size(), "a new session is registered");
        assertEquals(1, pool.size(), "the stale ones are gone");
        registerAll();
        assertNotSame(a.join(), c.join());
        assertNotSame(b.join(), c.join());
    }
}
