package com.github.jocull.raftcache.client;

import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.proto.client.v1.ClusterMember;
import com.github.jocull.raftcache.proto.client.v1.GetRequest;
import com.github.jocull.raftcache.proto.client.v1.GetResponse;
import com.github.jocull.raftcache.proto.client.v1.TopologyRequest;
import com.github.jocull.raftcache.proto.client.v1.TopologyResponse;
import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The address mapper decides what is dialed; the listener sees discovery and attempts. */
class AddressMapperTest {
    /** One node that says it leads, advertising an address nobody can resolve. */
    private static final class FakeNode extends CacheGrpc.CacheImplBase {
        @Override
        public void topology(TopologyRequest request, StreamObserver<TopologyResponse> out) {
            out.onNext(TopologyResponse.newBuilder().setClusterId("fake").setLeaderId("n1#1").setTerm(7)
                    .addMembers(ClusterMember.newBuilder().setId("n1#1").setClientAddress("n1.invalid:7001")
                            .setVoter(true)).build());
            out.onCompleted();
        }

        @Override
        public void get(GetRequest request, StreamObserver<GetResponse> out) {
            out.onNext(GetResponse.newBuilder().setFound(false).build());
            out.onCompleted();
        }
    }

    @Test
    void advertisedAddressesAreDialedThroughTheMapper() throws Exception {
        final Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new FakeNode()).build().start();
        final String real = "127.0.0.1:" + server.getPort();
        final List<ClientEvent> events = new CopyOnWriteArrayList<>();
        try (RaftCacheClient client = RaftCacheClient.builder().seeds("n1.invalid:7001")
                .addressMapper(a -> a.equals("n1.invalid:7001") ? real : a).listener(events::add)
                .requestTimeout(java.time.Duration.ofSeconds(5)).build()) {
            final Topology t = client.topology();
            assertEquals("fake", t.clusterId());
            assertEquals("n1.invalid:7001", t.leader().orElseThrow().address(), "members keep their advertised address");
            assertTrue(client.get("k").isEmpty());
        } finally {
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        assertTrue(events.stream().anyMatch(e -> e instanceof ClientEvent.Discovered d && d.leaderId().equals("n1#1")
                && d.answered() == 1), events::toString);
        assertTrue(events.stream().anyMatch(e -> e instanceof ClientEvent.Attempt a && a.operation().equals("Get")
                && a.target().equals("n1.invalid:7001") && a.outcome().equals("ok")), events::toString);
    }

    @Test
    void aThrowingListenerDoesNotHurtTheClient() throws Exception {
        final Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new FakeNode()).build().start();
        final String real = "127.0.0.1:" + server.getPort();
        try (RaftCacheClient client = RaftCacheClient.builder().seeds(real).addressMapper(a -> real)
                .listener(e -> {
                    throw new IllegalStateException("boom");
                }).build()) {
            assertTrue(client.get("k").isEmpty());
        } finally {
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
