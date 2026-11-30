package com.github.jocull.raftcache.client;

import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.DeleteRequest;
import com.github.jocull.raftcache.proto.client.v1.DeleteResponse;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.GetResponse;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.proto.client.v1.PutResponse;
import com.github.jocull.raftcache.proto.client.v1.RegisterSessionRequest;
import com.github.jocull.raftcache.proto.client.v1.RegisterSessionResponse;
import com.google.common.util.concurrent.ListenableFuture;

import java.util.Optional;

/** The concrete operations of the client API. */
final class Operations {
    private Operations() {
    }

    static final class Get extends Operation<GetResponse, Optional<Entry>> {
        private final GetRequest request;

        Get(ClientCore core, long deadlineNanos, String key) {
            super(core, false, deadlineNanos);
            this.request = GetRequest.newBuilder().setKey(key).build();
        }

        @Override
        ListenableFuture<GetResponse> send(CacheGrpc.CacheFutureStub stub) {
            return stub.get(request);
        }

        @Override
        void handle(GetResponse r) {
            succeed(r.getFound() ? Optional.of(Entry.of(r.getValue().toByteArray(), r.getMetadataMap(), r.getVersion()))
                    : Optional.empty());
        }
    }

    /** Registers a session: a write without one, so a retry may leave an unused session behind (harmless). */
    static final class RegisterSession extends Operation<RegisterSessionResponse, Long> {
        RegisterSession(ClientCore core, long deadlineNanos) {
            super(core, false, deadlineNanos);
        }

        @Override
        ListenableFuture<RegisterSessionResponse> send(CacheGrpc.CacheFutureStub stub) {
            return stub.registerSession(RegisterSessionRequest.getDefaultInstance());
        }

        @Override
        void handle(RegisterSessionResponse r) {
            if (r.getSessionId() > 0) {
                succeed(r.getSessionId());
            } else {
                fail(RaftCacheException.Kind.UNAVAILABLE, "the cluster answered a registration without a session id");
            }
        }
    }

    static final class Put extends WriteOperation<PutResponse, PutResult> {
        private final PutRequest unnumbered;
        private PutRequest request;

        Put(ClientCore core, long deadlineNanos, PutRequest unnumbered) {
            super(core, deadlineNanos);
            this.unnumbered = unnumbered;
        }

        @Override
        ListenableFuture<PutResponse> send(CacheGrpc.CacheFutureStub stub) {
            if (request == null || !request.getSession().equals(numbered())) {
                request = unnumbered.toBuilder().setSession(numbered()).build();
            }
            return stub.put(request);
        }

        @Override
        void handle(PutResponse r) {
            switch (r.getResultCase()) {
                case WRITTEN -> succeed(new PutResult.Written(r.getWritten().getVersion()));
                case CONDITION_FAILED -> succeed(new ConditionFailed(r.getConditionFailed().getCurrentVersion()));
                case TOO_LARGE -> succeed(new PutResult.TooLarge(r.getTooLarge().getSize(), r.getTooLarge().getLimit()));
                case SESSION_EXPIRED -> sessionExpired();
                case STALE_REQUEST -> unknownOutcome("the session already completed sequence "
                        + r.getStaleRequest().getLatestSequence() + ", past this request's");
                default -> unknownOutcome("a response this client doesn't understand");
            }
        }
    }

    static final class Delete extends WriteOperation<DeleteResponse, DeleteResult> {
        private final DeleteRequest unnumbered;
        private DeleteRequest request;

        Delete(ClientCore core, long deadlineNanos, DeleteRequest unnumbered) {
            super(core, deadlineNanos);
            this.unnumbered = unnumbered;
        }

        @Override
        ListenableFuture<DeleteResponse> send(CacheGrpc.CacheFutureStub stub) {
            if (request == null || !request.getSession().equals(numbered())) {
                request = unnumbered.toBuilder().setSession(numbered()).build();
            }
            return stub.delete(request);
        }

        @Override
        void handle(DeleteResponse r) {
            switch (r.getResultCase()) {
                case DELETED -> succeed(new DeleteResult.Deleted(r.getDeleted().getExisted()));
                case CONDITION_FAILED -> succeed(new ConditionFailed(r.getConditionFailed().getCurrentVersion()));
                case SESSION_EXPIRED -> sessionExpired();
                case STALE_REQUEST -> unknownOutcome("the session already completed sequence "
                        + r.getStaleRequest().getLatestSequence() + ", past this request's");
                default -> unknownOutcome("a response this client doesn't understand");
            }
        }
    }
}
