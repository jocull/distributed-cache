package com.github.jocull.raftcache.containers;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.model.ContainerNetwork;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.github.dockerjava.api.model.RestartPolicy;
import com.github.jocull.raftcache.core.MembershipPolicy;
import com.github.jocull.raftcache.proto.admin.v1.MemberStatus;
import com.github.jocull.raftcache.proto.admin.v1.MembersRequest;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import com.github.jocull.raftcache.proto.admin.v1.StatusRequest;
import com.github.jocull.raftcache.proto.admin.v1.StatusResponse;
import com.github.jocull.raftcache.proto.client.v1.CacheGrpc;
import com.github.jocull.raftcache.transport.AdminClient;
import com.github.jocull.raftcache.transport.TlsConfig;
import io.grpc.StatusRuntimeException;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * A cluster of real raftcache containers from the Docker image, on their own network, each
 * reachable from the test on fixed host ports (so they survive container restarts). Nodes
 * advertise their in-network addresses ({@code n1:7001}); the admin client translates those
 * to the host ports.
 */
final class ContainerCluster implements AutoCloseable {
    static final Path TLS = Path.of("..", "raftcache-transport", "src", "test", "resources", "tls");
    private static final String IMAGE = System.getProperty("raftcache.image", "raftcache:containers-test");

    private final Network network = Network.newNetwork();
    private final DockerClient docker = DockerClientFactory.instance().client();
    private final List<String> seeds;
    final Map<String, GenericContainer<?>> containers = new TreeMap<>();
    final Map<String, Integer> clientPorts = new TreeMap<>();
    final AdminClient admin;

    /** @param seedNames the nodes every node is told to try first */
    ContainerCluster(List<String> seedNames) {
        this.seeds = List.copyOf(seedNames);
        this.admin = new AdminClient(tls("client"), address -> {
            final String host = address.substring(0, address.lastIndexOf(':'));
            final Integer port = clientPorts.get(host);
            return port == null ? address : "localhost:" + port;
        });
    }

    static TlsConfig tls(String name) {
        return new TlsConfig(TLS.resolve(name + ".pem"), TLS.resolve(name + "-key.pem"), TLS.resolve("ca.pem"));
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    /** Creates and starts node {@code name}; with {@code bootstrap} it may start the cluster. */
    GenericContainer<?> start(String name, boolean bootstrap) throws IOException {
        final int clientPort = freePort();
        final int httpPort = freePort();
        clientPorts.put(name, clientPort);
        final List<String> seedAddresses = seeds.stream().map(s -> s + ":7001").toList();
        final GenericContainer<?> c = new GenericContainer<>(DockerImageName.parse(IMAGE))
                .withNetwork(network)
                .withNetworkAliases(name)
                .withEnv("RAFTCACHE_NODE_NAME", name)
                .withEnv("RAFTCACHE_CLUSTER_ID", "containers")
                .withEnv("RAFTCACHE_CLUSTER_SEEDS", String.join(",", seedAddresses))
                .withEnv("RAFTCACHE_CLUSTER_BOOTSTRAP", String.valueOf(bootstrap))
                .withEnv("RAFTCACHE_TLS_CERT", "/certs/node.pem")
                .withEnv("RAFTCACHE_TLS_KEY", "/certs/node-key.pem")
                .withEnv("RAFTCACHE_TLS_CA", "/certs/ca.pem")
                .withEnv("RAFTCACHE_LEAVE_TIMEOUT_MS", "20000")
                .withEnv("RAFTCACHE_LOG_LEVEL", "INFO")
                .withCopyFileToContainer(MountableFile.forHostPath(TLS.resolve(name + ".pem"), 0644), "/certs/node.pem")
                .withCopyFileToContainer(MountableFile.forHostPath(TLS.resolve(name + "-key.pem"), 0644),
                        "/certs/node-key.pem")
                .withCopyFileToContainer(MountableFile.forHostPath(TLS.resolve("ca.pem"), 0644), "/certs/ca.pem")
                .withCreateContainerCmdModifier(cmd -> {
                    cmd.withHostName(name);
                    cmd.getHostConfig()
                            // tini as PID 1, and Docker restarts a JVM that dies (a crash)
                            .withInit(true)
                            .withRestartPolicy(RestartPolicy.onFailureRestart(20))
                            .withPortBindings(
                                    new PortBinding(Ports.Binding.bindPort(clientPort), ExposedPort.tcp(7001)),
                                    new PortBinding(Ports.Binding.bindPort(httpPort), ExposedPort.tcp(7002)));
                })
                .withLogConsumer(new Slf4jLogConsumer(LoggerFactory.getLogger("container." + name)).withSeparateOutputStreams())
                .waitingFor(Wait.forLogMessage(".*started: peers.*", 1).withStartupTimeout(Duration.ofSeconds(60)));
        c.start();
        containers.put(name, c);
        return c;
    }

    String address(String name) {
        return name + ":7001";
    }

    CacheGrpc.CacheBlockingStub cache(String name) {
        return admin.cache(address(name), 1_000);
    }

    // region Faults

    /** The JVM dies (SIGKILL); Docker's restart policy starts the container again. */
    void crash(String name) throws Exception {
        containers.get(name).execInContainer("pkill", "-9", "java");
    }

    /** SIGTERM, as docker stop sends: the node leaves the cluster, then exits. */
    void stopGracefully(String name) {
        docker.stopContainerCmd(containers.get(name).getContainerId()).withTimeout(45).exec();
    }

    /** Starts a stopped container again: a new process, so a new incarnation. */
    void startAgain(String name) {
        docker.startContainerCmd(containers.get(name).getContainerId()).exec();
    }

    /** Kills the container for good: an API kill is never restarted by Docker. */
    void killForGood(String name) {
        docker.killContainerCmd(containers.get(name).getContainerId()).exec();
    }

    void isolate(String name) {
        docker.disconnectFromNetworkCmd().withNetworkId(network.getId())
                .withContainerId(containers.get(name).getContainerId()).withForce(true).exec();
    }

    void reconnect(String name) {
        docker.connectToNetworkCmd().withNetworkId(network.getId()).withContainerId(containers.get(name).getContainerId())
                .withContainerNetwork(new ContainerNetwork().withAliases(name)).exec();
    }

    // endregion

    // region Observation

    Optional<MembersResponse> members(String name) {
        try {
            return Optional.of(admin.admin(address(name), 2_000).members(MembersRequest.getDefaultInstance()));
        } catch (StatusRuntimeException e) {
            return Optional.empty();
        }
    }

    Optional<StatusResponse> status(String name, boolean digest) {
        try {
            return Optional.of(admin.admin(address(name), 5_000).status(StatusRequest.newBuilder()
                    .setIncludeStateDigest(digest).build()));
        } catch (StatusRuntimeException e) {
            return Optional.empty();
        }
    }

    /** The leader's committed view, asked of any of {@code names} that answers. */
    Optional<MembersResponse> leaderView(List<String> names) {
        for (String n : names) {
            final Optional<MembersResponse> m = members(n);
            if (m.isPresent() && !m.get().getLeaderId().isEmpty()) {
                final String leaderName = MembershipPolicy.nameOf(m.get().getLeaderId());
                final Optional<MembersResponse> fromLeader = members(leaderName);
                if (fromLeader.isPresent() && fromLeader.get().getCommitted()
                        && fromLeader.get().getLeaderId().equals(m.get().getLeaderId())) {
                    return fromLeader;
                }
            }
        }
        return Optional.empty();
    }

    /** Voter ids in the leader's committed configuration. */
    static List<String> voters(MembersResponse m) {
        final List<String> ids = new ArrayList<>();
        for (MemberStatus s : m.getMembersList()) {
            if (s.getVoter()) {
                ids.add(s.getId());
            }
        }
        return ids;
    }

    MembersResponse await(String what, List<String> askNames, Predicate<MembersResponse> condition, long timeoutMs)
            throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        MembersResponse last = null;
        while (System.nanoTime() < deadline) {
            final Optional<MembersResponse> m = leaderView(askNames);
            if (m.isPresent()) {
                last = m.get();
                if (condition.test(last)) {
                    return last;
                }
            }
            Thread.sleep(200);
        }
        throw new AssertionError("timed out waiting for " + what + "; last view: " + last);
    }

    /**
     * Waits until every one of {@code names} reports the same applied index, then requires
     * their state machines to be byte-identical (same SHA-256 of the snapshot).
     */
    void assertIdenticalState(List<String> names) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        String last = "";
        while (System.nanoTime() < deadline) {
            final List<StatusResponse> all = new ArrayList<>();
            for (String n : names) {
                status(n, true).ifPresent(all::add);
            }
            if (all.size() == names.size()
                    && all.stream().mapToLong(StatusResponse::getAppliedIndex).distinct().count() == 1) {
                final long digests = all.stream().map(StatusResponse::getStateDigest).distinct().count();
                if (digests != 1) {
                    throw new AssertionError("replicas at index " + all.get(0).getAppliedIndex()
                            + " have different state: " + all);
                }
                return;
            }
            last = all.stream().map(s -> s.getNodeId() + "@" + s.getAppliedIndex()).toList().toString();
            Thread.sleep(50);
        }
        throw new AssertionError("replicas never reached the same applied index: " + last);
    }

    // endregion

    @Override
    public void close() {
        admin.close();
        containers.values().forEach(c -> {
            try {
                c.stop();
            } catch (RuntimeException ignored) {
                // already gone
            }
        });
        network.close();
    }
}
