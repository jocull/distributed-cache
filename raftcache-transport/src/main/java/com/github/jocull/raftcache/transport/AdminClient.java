package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.proto.admin.v1.AdminGrpc;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyChannelBuilder;

import javax.net.ssl.SSLException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Calls the admin and client APIs of cluster nodes, for the CLI and for nodes themselves
 * (joining, leaving). With TLS it presents a cluster certificate, which admin calls require,
 * and verifies each node's certificate against the host name it was reached at.
 *
 * <p>{@link #onLeader} follows NOT_LEADER redirects, so a call can start at any member.
 */
public final class AdminClient implements AutoCloseable {
    private static final int MAX_REDIRECTS = 5;

    private final TlsConfig tls;
    private final java.util.function.UnaryOperator<String> addresses;
    private final Map<String, ManagedChannel> channels = new HashMap<>();

    /** @param tls a cluster certificate (a node's peer certificate will do); null for plaintext */
    public AdminClient(TlsConfig tls) {
        this(tls, java.util.function.UnaryOperator.identity());
    }

    /**
     * @param addresses translates the addresses nodes advertise into ones this client can
     *                  reach (from outside a container network, say)
     */
    public AdminClient(TlsConfig tls, java.util.function.UnaryOperator<String> addresses) {
        this.tls = tls;
        this.addresses = addresses;
    }

    private synchronized ManagedChannel channel(String advertised) {
        return channels.computeIfAbsent(addresses.apply(advertised), a -> {
            final NettyChannelBuilder b = NettyChannelBuilder.forTarget(a)
                    // A seed may be a DNS name for several nodes: spread calls across them.
                    .defaultLoadBalancingPolicy("round_robin")
                    .maxInboundMessageSize(16 * 1024 * 1024);
            if (tls == null) {
                b.usePlaintext();
            } else {
                try {
                    b.sslContext(tls.clientContext());
                } catch (SSLException e) {
                    throw new UncheckedIOException(e);
                }
            }
            return b.build();
        });
    }

    public AdminGrpc.AdminBlockingStub admin(String address, long timeoutMs) {
        return AdminGrpc.newBlockingStub(channel(address)).withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS);
    }

    public CacheGrpc.CacheBlockingStub cache(String address, long timeoutMs) {
        return CacheGrpc.newBlockingStub(channel(address)).withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Calls {@code call} at {@code address}, and at the leader it names if that node isn't the
     * leader. Throws the last failure if redirects run out or a node knows no leader.
     */
    public <T> T onLeader(String address, long timeoutMs, Function<AdminGrpc.AdminBlockingStub, T> call) {
        String target = address;
        for (int i = 0; ; i++) {
            try {
                return call.apply(admin(target, timeoutMs));
            } catch (StatusRuntimeException e) {
                final ErrorDetail d = detail(e);
                if (i < MAX_REDIRECTS && d != null && d.getCode() == ErrorDetail.Code.NOT_LEADER
                        && !d.getLeaderAddress().isEmpty() && !d.getLeaderAddress().equals(target)) {
                    target = d.getLeaderAddress();
                    continue;
                }
                throw e;
            }
        }
    }

    /** The ErrorDetail trailer of a failed call, or null. */
    public static ErrorDetail detail(StatusRuntimeException e) {
        return e.getTrailers() == null ? null : e.getTrailers().get(CacheGrpcService.ERROR_DETAIL);
    }

    /** True for failures worth retrying later: no leader, overload, unreachable, timeouts. */
    public static boolean isRetryable(StatusRuntimeException e) {
        final Status.Code c = e.getStatus().getCode();
        return c == Status.Code.UNAVAILABLE || c == Status.Code.RESOURCE_EXHAUSTED || c == Status.Code.DEADLINE_EXCEEDED
                || c == Status.Code.FAILED_PRECONDITION;
    }

    @Override
    public synchronized void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
        for (ManagedChannel c : channels.values()) {
            try {
                c.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        channels.clear();
    }
}
