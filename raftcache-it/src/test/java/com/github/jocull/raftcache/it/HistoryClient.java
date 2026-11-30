package com.github.jocull.raftcache.it;

import com.github.jocull.raftcache.core.MembershipPolicy;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.GetResponse;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.proto.client.v1.PutResponse;
import com.github.jocull.raftcache.proto.client.v1.RegisterSessionRequest;
import com.github.jocull.raftcache.proto.client.v1.WriteSession;
import com.github.jocull.raftcache.sim.Op;
import com.github.jocull.raftcache.transport.CacheGrpcService;
import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A client that records every operation it makes into a shared history, for the
 * linearizability checker. Reads, writes and compare-and-sets on a few keys, against whichever
 * node it believes leads, following redirects.
 *
 * <p>Writes run under a session and are retried with the same sequence number until they get
 * a definite answer, so the cache applies each at most once and the history holds its real
 * outcome and version (an unknown outcome would make the history uncheckable). A failed read
 * observed nothing and is recorded as FAIL.
 */
public final class HistoryClient implements Runnable {
    private static final long ATTEMPT_MS = 1_000;
    private static final long GIVE_UP_MS = 30_000;

    private final int id;
    private final Map<String, CacheGrpc.CacheBlockingStub> stubs;
    private final List<String> nodeIds;
    private final List<Op> history;
    private final AtomicInteger opIds;
    private final Random random;
    private final List<String> keys;
    private volatile boolean running = true;
    private String leaderGuess;
    private long session;
    private long seq;
    private int counter;

    /**
     * @param stubs   one per node, by node <i>name</i> (a redirect to {@code name#incarnation}
     *                goes to {@code name}'s stub)
     * @param history shared by all clients: guarded by synchronizing on it
     */
    public HistoryClient(int id, Map<String, CacheGrpc.CacheBlockingStub> stubs, List<Op> history,
                         AtomicInteger opIds, List<String> keys) {
        this.id = id;
        this.stubs = stubs;
        this.nodeIds = List.copyOf(stubs.keySet());
        this.history = history;
        this.opIds = opIds;
        this.random = new Random(id);
        this.keys = keys;
        this.leaderGuess = nodeIds.get(id % nodeIds.size());
    }

    public void stop() {
        running = false;
    }

    private static long nowMicros() {
        return System.nanoTime() / 1_000;
    }

    private CacheGrpc.CacheBlockingStub stub() {
        return stubs.get(leaderGuess).withDeadlineAfter(ATTEMPT_MS, TimeUnit.MILLISECONDS);
    }

    /** After a failure: follow a redirect if there is one, otherwise try another node. */
    private void reroute(StatusRuntimeException e) {
        final ErrorDetail detail = e.getTrailers() == null ? null : e.getTrailers().get(CacheGrpcService.ERROR_DETAIL);
        final String leaderName = detail == null ? null : MembershipPolicy.nameOf(detail.getLeaderId());
        if (detail != null && detail.getCode() == ErrorDetail.Code.NOT_LEADER && stubs.containsKey(leaderName)) {
            leaderGuess = leaderName;
        } else {
            leaderGuess = nodeIds.get(random.nextInt(nodeIds.size()));
            pause();
        }
    }

    private void pause() {
        try {
            Thread.sleep(10 + random.nextInt(40));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void run() {
        while (running && session == 0) {
            try {
                session = stub().registerSession(RegisterSessionRequest.getDefaultInstance()).getSessionId();
            } catch (StatusRuntimeException e) {
                reroute(e);
            }
        }
        while (running) {
            final String key = keys.get(random.nextInt(keys.size()));
            final int roll = random.nextInt(10);
            if (roll < 4) {
                read(key);
            } else {
                write(key, roll < 8 ? CacheWriteKind.PUT : CacheWriteKind.CAS);
            }
        }
    }

    private enum CacheWriteKind { PUT, CAS }

    private Op begin(Op.Type type, String key, String value, long expectedVersion) {
        final Op op = new Op(opIds.getAndIncrement(), id, type, key, value, 0, expectedVersion);
        op.session = type == Op.Type.READ ? 0 : session;
        op.invokeMs = nowMicros();
        return op;
    }

    private void finish(Op op, Op.Status status) {
        op.completeMs = nowMicros();
        op.status = status;
        synchronized (history) {
            history.add(op);
        }
    }

    private void read(String key) {
        final Op op = begin(Op.Type.READ, key, null, 0);
        try {
            final GetResponse r = stub().get(GetRequest.newBuilder().setKey(key).build());
            op.readValue = r.getFound() ? r.getValue().toStringUtf8() : null;
            op.readVersion = r.getFound() ? r.getVersion() : 0;
            finish(op, Op.Status.OK);
        } catch (StatusRuntimeException e) {
            finish(op, Op.Status.FAIL);
            reroute(e);
        }
    }

    private long lastSeenVersion(String key) {
        synchronized (history) {
            for (int i = history.size() - 1; i >= 0; i--) {
                final Op o = history.get(i);
                if (o.client == id && o.key.equals(key) && o.status == Op.Status.OK) {
                    switch (o.type) {
                        case READ:
                            return o.readVersion;
                        case WRITE:
                            return o.writtenVersion;
                        case CAS:
                            return o.casResult ? o.writtenVersion : o.observedVersion;
                        default:
                            break;
                    }
                }
            }
        }
        return 0;
    }

    private void write(String key, CacheWriteKind kind) {
        final String value = "c" + id + "-" + (++counter);
        final long expected = kind == CacheWriteKind.CAS ? lastSeenVersion(key) : 0;
        final Op op = begin(kind == CacheWriteKind.CAS ? Op.Type.CAS : Op.Type.WRITE, key, value, expected);
        op.seq = ++seq;
        final PutRequest.Builder request = PutRequest.newBuilder()
                .setSession(WriteSession.newBuilder().setSessionId(session).setSequence(op.seq))
                .setKey(key).setValue(ByteString.copyFrom(value, StandardCharsets.UTF_8));
        if (kind == CacheWriteKind.CAS) {
            request.setIfVersion(expected);
        }
        final long giveUpAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(GIVE_UP_MS);
        while (System.nanoTime() < giveUpAt) {
            final PutResponse r;
            try {
                r = stub().put(request.build());
            } catch (StatusRuntimeException e) {
                reroute(e);
                continue; // same session and sequence: applies at most once
            }
            if (r.hasWritten()) {
                op.writtenVersion = r.getWritten().getVersion();
                op.casResult = true;
                finish(op, Op.Status.OK);
            } else if (r.hasConditionFailed()) {
                op.casResult = false;
                op.observedVersion = r.getConditionFailed().getCurrentVersion();
                finish(op, Op.Status.OK);
            } else {
                finish(op, Op.Status.INFO); // session expired or stale: the outcome can't be known
            }
            return;
        }
        finish(op, Op.Status.INFO);
    }
}
