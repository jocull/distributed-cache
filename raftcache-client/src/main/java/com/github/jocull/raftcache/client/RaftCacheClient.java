package com.github.jocull.raftcache.client;

import com.github.jocull.raftcache.proto.client.v1.DeleteRequest;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.google.protobuf.ByteString;
import io.grpc.netty.GrpcSslContexts;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;

import javax.net.ssl.SSLException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.UnaryOperator;

/**
 * The RaftCache client: linearizable reads, and writes that apply at most once however often
 * they are retried. It finds the leader from any seed, follows it as leadership moves, and
 * retries within a request timeout (docs/CLIENT.md).
 *
 * <pre>{@code
 * try (RaftCacheClient cache = RaftCacheClient.builder().seeds("cache-1:7001", "cache-2:7001").build()) {
 *     cache.put("greeting", "hello".getBytes(UTF_8));
 *     Optional<Entry> e = cache.get("greeting");
 * }
 * }</pre>
 *
 * <p>Thread-safe; meant to be shared. Up to {@code maxSessions} writes run at once, the rest
 * wait for a session (within their timeout); reads don't need one. Every operation either
 * returns a result or throws a {@link RaftCacheException} whose kind says whether a write may
 * have applied. The {@code *Async} methods return futures that complete on client threads:
 * don't block in their callbacks.
 */
public final class RaftCacheClient implements AutoCloseable {
    /** Keys are 1 to this many UTF-8 bytes. */
    public static final int MAX_KEY_BYTES = 1024;

    private final ClientCore core;

    private RaftCacheClient(ClientCore core) {
        this.core = core;
    }

    public static Builder builder() {
        return new Builder();
    }

    // region Reads

    /** A linearizable read: sees every write that completed before it started. */
    public Optional<Entry> get(String key) {
        return join(getAsync(key));
    }

    public CompletableFuture<Optional<Entry>> getAsync(String key) {
        final RaftCacheException invalid = checkKey(key);
        if (invalid != null) {
            return CompletableFuture.failedFuture(invalid);
        }
        return new Operations.Get(core, core.newDeadline(), key).start();
    }

    // endregion

    // region Writes

    public PutResult put(String key, byte[] value) {
        return put(key, value, PutOptions.NONE);
    }

    public PutResult put(String key, String value) {
        return put(key, value.getBytes(StandardCharsets.UTF_8), PutOptions.NONE);
    }

    public PutResult put(String key, byte[] value, PutOptions options) {
        return join(putAsync(key, value, options));
    }

    /** Writes {@code value} only if the key's version is {@code expectedVersion} (0: only if absent). */
    public PutResult compareAndSet(String key, long expectedVersion, byte[] value) {
        return put(key, value, PutOptions.NONE.ifVersion(expectedVersion));
    }

    public CompletableFuture<PutResult> putAsync(String key, byte[] value, PutOptions options) {
        final RaftCacheException invalid = checkKey(key);
        if (invalid != null) {
            return CompletableFuture.failedFuture(invalid);
        }
        final PutRequest.Builder request = PutRequest.newBuilder().setKey(key).setValue(ByteString.copyFrom(value))
                .putAllMetadata(options.metadata()).setTtlMs(options.ttlMs());
        options.ifVersion().ifPresent(request::setIfVersion);
        return new Operations.Put(core, core.newDeadline(), request.build()).start();
    }

    public DeleteResult delete(String key) {
        return join(deleteAsync(key, -1));
    }

    /** Deletes only if the key's version is {@code expectedVersion}. */
    public DeleteResult delete(String key, long expectedVersion) {
        if (expectedVersion < 0) {
            throw new IllegalArgumentException("version must be >= 0");
        }
        return join(deleteAsync(key, expectedVersion));
    }

    /** @param expectedVersion the version the key must have, or -1 for an unconditional delete */
    public CompletableFuture<DeleteResult> deleteAsync(String key, long expectedVersion) {
        final RaftCacheException invalid = checkKey(key);
        if (invalid != null) {
            return CompletableFuture.failedFuture(invalid);
        }
        final DeleteRequest.Builder request = DeleteRequest.newBuilder().setKey(key);
        if (expectedVersion >= 0) {
            request.setIfVersion(expectedVersion);
        }
        return new Operations.Delete(core, core.newDeadline(), request.build()).start();
    }

    // endregion

    /** The members this client knows, from its latest topology answer. */
    public List<Member> members() {
        return core.router().members();
    }

    /**
     * The cluster's topology, freshly asked of every known address (docs/CLIENT.md §3): its id,
     * term, leader and members. Retries within the request timeout until some member answers.
     */
    public Topology topology() {
        return admin().topology();
    }

    /**
     * The admin API over this client's connections and settings. Calls other than
     * {@link RaftCacheAdmin#topology()} need a client certificate ({@link Builder#tls(Path, Path, Path)}).
     */
    public RaftCacheAdmin admin() {
        return new RaftCacheAdmin(core);
    }

    /** Sessions this client holds (for monitoring). */
    public int sessions() {
        return core.sessions().size();
    }

    /** Ends every operation in flight and closes all connections. */
    @Override
    public void close() {
        core.close();
    }

    private static RaftCacheException checkKey(String key) {
        Objects.requireNonNull(key, "key");
        final int len = key.getBytes(StandardCharsets.UTF_8).length;
        if (len == 0 || len > MAX_KEY_BYTES) {
            return new RaftCacheException(RaftCacheException.Kind.INVALID_REQUEST,
                    "a key must be 1.." + MAX_KEY_BYTES + " UTF-8 bytes, was " + len, null);
        }
        return null;
    }

    private static <T> T join(CompletableFuture<T> f) {
        try {
            return f.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RaftCacheException r) {
                // Rethrow with this thread's stack, keeping the kind.
                throw new RaftCacheException(r.kind(), r.getMessage().substring(r.kind().name().length() + 2), r);
            }
            throw e;
        }
    }

    /** Settings (docs/CLIENT.md §2). Only the seeds are required. */
    public static final class Builder {
        private final List<String> seeds = new ArrayList<>();
        private Duration attemptTimeout = Duration.ofSeconds(5);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private Duration backoffBase = Duration.ofMillis(20);
        private Duration backoffCap = Duration.ofSeconds(1);
        private Duration topologyRefresh = Duration.ofSeconds(30);
        private int maxSessions = 32;
        private Duration sessionIdleTimeout = Duration.ofSeconds(30);
        private int maxMessageBytes = 16 * 1024 * 1024 + 1024;
        private SslContext tls;
        private UnaryOperator<String> addressMapper = UnaryOperator.identity();
        private ClientListener listener;

        private Builder() {
        }

        /** Client addresses, {@code host:port}; any member will do. */
        public Builder seeds(String... addresses) {
            return seeds(List.of(addresses));
        }

        public Builder seeds(List<String> addresses) {
            for (String a : addresses) {
                if (a == null || a.isBlank()) {
                    throw new IllegalArgumentException("blank seed address");
                }
                seeds.add(a.trim());
            }
            return this;
        }

        /** The deadline of one RPC. Default 5 s. */
        public Builder attemptTimeout(Duration d) {
            attemptTimeout = positive(d);
            return this;
        }

        /** Everything one operation may take, retries included. Default 30 s. */
        public Builder requestTimeout(Duration d) {
            requestTimeout = positive(d);
            return this;
        }

        /** Pauses between retries start at {@code base} and double up to {@code cap}. Default 20 ms and 1 s. */
        public Builder backoff(Duration base, Duration cap) {
            backoffBase = positive(base);
            backoffCap = positive(cap);
            return this;
        }

        /** How often to re-read the member list while all is well. Default 30 s. */
        public Builder topologyRefresh(Duration d) {
            topologyRefresh = positive(d);
            return this;
        }

        /** The most writes in flight at once (one session each). Default 32. */
        public Builder maxSessions(int n) {
            if (n < 1) {
                throw new IllegalArgumentException("maxSessions must be >= 1");
            }
            maxSessions = n;
            return this;
        }

        /**
         * How long a pooled session may sit idle before it is dropped instead of reused. Keep it
         * below the cluster's session timeout ({@code cache.session-timeout-ms}, 60 s by
         * default). Default 30 s.
         */
        public Builder sessionIdleTimeout(Duration d) {
            sessionIdleTimeout = positive(d);
            return this;
        }

        /** The largest response accepted. Default 16 MiB plus headroom. */
        public Builder maxMessageBytes(int n) {
            if (n < 1024) {
                throw new IllegalArgumentException("maxMessageBytes must be >= 1024");
            }
            maxMessageBytes = n;
            return this;
        }

        /**
         * Translates every address before the client dials it: seeds, topology answers and
         * redirects. For port forwarding and container networks, where the addresses members
         * advertise aren't reachable as they are. Members are still identified by id; a mapped
         * address is used only for dialing, so with TLS it must still match the node's
         * certificate. Default: unchanged.
         */
        public Builder addressMapper(UnaryOperator<String> mapper) {
            addressMapper = Objects.requireNonNull(mapper);
            return this;
        }

        /** Observes discovery, attempts, redirects, backoffs and sessions. Default: none. */
        public Builder listener(ClientListener l) {
            listener = Objects.requireNonNull(l);
            return this;
        }

        /** TLS, verifying servers against these CA certificates (PEM). */
        public Builder tls(Path trustedCertificates) {
            tls = build(GrpcSslContexts.forClient().trustManager(trustedCertificates.toFile()));
            return this;
        }

        /** Mutual TLS: also present this certificate chain and PKCS#8 key (PEM). */
        public Builder tls(Path trustedCertificates, Path certificateChain, Path privateKey) {
            tls = build(GrpcSslContexts.forClient().trustManager(trustedCertificates.toFile())
                    .keyManager(certificateChain.toFile(), privateKey.toFile()));
            return this;
        }

        /** TLS with a context built elsewhere (it must be configured for gRPC: ALPN h2). */
        public Builder tls(SslContext context) {
            tls = Objects.requireNonNull(context);
            return this;
        }

        private static SslContext build(SslContextBuilder b) {
            try {
                return b.build();
            } catch (SSLException e) {
                throw new UncheckedIOException(e);
            }
        }

        private static Duration positive(Duration d) {
            if (d.isNegative() || d.isZero()) {
                throw new IllegalArgumentException("durations must be positive");
            }
            return d;
        }

        public RaftCacheClient build() {
            if (seeds.isEmpty()) {
                throw new IllegalArgumentException("at least one seed address is needed");
            }
            if (backoffCap.compareTo(backoffBase) < 0) {
                throw new IllegalArgumentException("the backoff cap must be >= its base");
            }
            final ClientCore core = new ClientCore(seeds, attemptTimeout.toNanos(), requestTimeout.toNanos(),
                    new Backoff(backoffBase.toNanos(), backoffCap.toNanos()), maxSessions,
                    sessionIdleTimeout.toNanos(), tls, maxMessageBytes, addressMapper, listener);
            core.scheduleRefresh(topologyRefresh.toNanos());
            return new RaftCacheClient(core);
        }
    }
}
