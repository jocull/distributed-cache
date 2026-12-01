package com.github.jocull.raftcache.client;

import com.github.jocull.raftcache.proto.client.v1.WriteSession;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A write under a session (docs/CLIENT.md §6): it takes a session from the pool, numbers the
 * request, and sends that identical request on every retry. Responses about the session
 * itself (§7) are handled here; the subclass maps the rest.
 */
abstract class WriteOperation<R, T> extends Operation<R, T> {
    private final AtomicReference<SessionPool.Session> session = new AtomicReference<>();
    private volatile boolean acquiring;
    /** The session and sequence the request was built for; null until a session is held. */
    private volatile WriteSession numbered;

    WriteOperation(ClientCore core, long deadlineNanos) {
        super(core, true, deadlineNanos);
    }

    /** This request's session and sequence number. */
    WriteSession numbered() {
        return numbered;
    }

    @Override
    boolean prepare(long leftNanos) {
        if (session.get() != null) {
            return true;
        }
        if (acquiring) {
            return false;
        }
        acquiring = true;
        final CompletableFuture<SessionPool.Session> f = core.sessions().acquire(deadlineNanos);
        final Future<?> timer = f.isDone() ? null : core.schedule(() -> {
            if (session.get() == null) {
                attempt(); // past the deadline: gives up
            }
        }, leftNanos);
        f.whenComplete((s, error) -> {
            if (timer != null) {
                timer.cancel(false);
            }
            acquiring = false;
            if (error != null) {
                if (!finished()) {
                    final Throwable cause = error.getCause() != null && !(error instanceof RaftCacheException)
                            ? error.getCause() : error;
                    final RaftCacheException.Kind kind = maybeApplied ? RaftCacheException.Kind.OUTCOME_UNKNOWN
                            : cause instanceof RaftCacheException r ? r.kind() : RaftCacheException.Kind.UNAVAILABLE;
                    fail(kind, "no session: " + cause.getMessage());
                }
                return;
            }
            numbered = WriteSession.newBuilder().setSessionId(s.id).setSequence(++s.lastSeq).build();
            session.set(s);
            if (finished()) {
                final SessionPool.Session mine = session.getAndSet(null);
                if (mine != null) {
                    core.sessions().release(mine);
                }
                return;
            }
            attempt();
        });
        return false;
    }

    @Override
    void onFinish(boolean succeeded) {
        final SessionPool.Session s = session.getAndSet(null);
        if (s != null) {
            // Usable even after a failure: an abandoned sequence number is either applied before
            // the next one or refused as stale (§6).
            core.sessions().release(s);
        }
    }

    /** The cluster no longer knows the session (§7). */
    void sessionExpired() {
        final SessionPool.Session s = session.getAndSet(null);
        if (s != null) {
            core.emit(new ClientEvent.SessionDropped(s.id, "the cluster expired it"));
            core.sessions().discard(s);
        }
        if (maybeApplied) {
            fail(RaftCacheException.Kind.OUTCOME_UNKNOWN,
                    "the session expired after an attempt that may have applied");
        } else {
            attempt(); // never applied: take another session and number the request there
        }
    }

    /** The answer can't be trusted to describe this request: the outcome is unknown, and the session is dropped. */
    void unknownOutcome(String why) {
        final SessionPool.Session s = session.getAndSet(null);
        if (s != null) {
            core.emit(new ClientEvent.SessionDropped(s.id, why));
            core.sessions().discard(s);
        }
        fail(RaftCacheException.Kind.OUTCOME_UNKNOWN, why);
    }
}
