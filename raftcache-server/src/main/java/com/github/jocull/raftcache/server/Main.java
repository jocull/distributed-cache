package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.proto.admin.v1.JoinRequest;
import com.github.jocull.raftcache.proto.admin.v1.LeaveRequest;
import com.github.jocull.raftcache.proto.admin.v1.MembersRequest;
import com.github.jocull.raftcache.proto.admin.v1.RemoveRequest;
import com.github.jocull.raftcache.proto.admin.v1.SetLimitsRequest;
import com.github.jocull.raftcache.proto.admin.v1.SnapshotRequest;
import com.github.jocull.raftcache.proto.admin.v1.StatusRequest;
import com.github.jocull.raftcache.proto.admin.v1.TransferLeadershipRequest;
import com.github.jocull.raftcache.proto.client.v1.TopologyRequest;
import com.github.jocull.raftcache.transport.AdminClient;
import com.github.jocull.raftcache.transport.TlsConfig;
import com.google.protobuf.MessageOrBuilder;
import com.google.protobuf.TextFormat;
import io.grpc.StatusRuntimeException;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;

import java.io.PrintStream;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * The {@code raftcache} command: runs a server, or sends one admin command to a running node.
 *
 * <pre>
 * raftcache [server] [--config FILE]           run a node (settings: file, then RAFTCACHE_* environment)
 * raftcache status [--digest] | members | topology   this node's state (and a hash of its cache)
 *                                              / the members it knows / client discovery
 * raftcache leave                              make the node leave the cluster and exit
 * raftcache remove ID                          remove a member that can't leave by itself (crashed)
 * raftcache join ID PEER_ADDRESS CLIENT_ADDRESS   add a node by hand (nodes normally join on their own)
 * raftcache transfer-leadership [ID]           hand leadership to ID, or the most caught-up voter
 * raftcache snapshot                           compact the node's log now
 * raftcache set-limits [--max-bytes N] [--session-timeout-ms N] [--max-sessions N] [--max-clock-step-ms N]
 *
 * admin options: --node HOST:PORT   the node to ask (default RAFTCACHE_ADMIN_NODE, else localhost:7001)
 *                --cert F --key F --ca F   a cluster certificate (default RAFTCACHE_TLS_CERT/KEY/CA)
 *                --plaintext        no TLS (test clusters only; default RAFTCACHE_TLS_DISABLED)
 * </pre>
 * Leader-only commands (join, remove, transfer-leadership, set-limits) follow redirects, so
 * {@code --node} can be any member.
 */
public final class Main {
    private static final long ADMIN_MS = 60_000;

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        final Deque<String> rest = new ArrayDeque<>(Arrays.asList(args));
        final String command = rest.isEmpty() || rest.peekFirst().startsWith("--") ? "server" : rest.removeFirst();
        if (command.equals("server")) {
            System.exit(runServer(rest));
        }
        // Commands talk to stdout; keep the logs quiet and off it.
        System.setProperty("logback.configurationFile", "logback-cli.xml");
        System.exit(runCommand(command, rest, System.getenv(), System.out, System.err));
    }

    // region Server

    private static int runServer(Deque<String> args) throws Exception {
        Path file = null;
        while (!args.isEmpty()) {
            final String a = args.removeFirst();
            if (a.equals("--config") && !args.isEmpty()) {
                file = Path.of(args.removeFirst());
            } else {
                System.err.println("unknown server option " + a);
                return 2;
            }
        }
        final ServerConfig cfg;
        try {
            cfg = ServerConfig.load(file, System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println("bad configuration: " + e.getMessage());
            return 2;
        }
        final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(Main.class);
        final String id = NodeIds.newIncarnation(cfg.name());
        if (!cfg.raftMutations().isEmpty() || !cfg.cacheMutations().isEmpty()) {
            log.warn("TESTING ONLY: running with deliberately reintroduced bugs {} {}", cfg.raftMutations(),
                    cfg.cacheMutations());
        }
        final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        registry.config().commonTags("node", cfg.name(), "cluster", cfg.clusterId());
        bindJvmMetrics(registry);
        final OpenTelemetry telemetry = cfg.tracing()
                ? AutoConfiguredOpenTelemetrySdk.builder().addResourceCustomizer((r, c) -> r.merge(
                        io.opentelemetry.sdk.resources.Resource.create(io.opentelemetry.api.common.Attributes.of(
                                io.opentelemetry.api.common.AttributeKey.stringKey("service.name"), "raftcache",
                                io.opentelemetry.api.common.AttributeKey.stringKey("service.instance.id"), id))))
                .build().getOpenTelemetrySdk()
                : OpenTelemetry.noop();
        final CacheNode node = CacheNode.start(cfg.nodeConfig(id), registry, telemetry);
        final HttpEndpoints http = new HttpEndpoints(cfg.listenHost(), cfg.httpPort(), registry, node);
        log.info("{} serving metrics and health checks on port {}", id, http.port());

        // SIGTERM (docker stop) leaves the cluster first: with in-memory state a stopped node
        // can't come back as itself, so stopping means leaving. The leave timeout bounds it.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (!node.status().stopped()) {
                log.info("{} received a stop signal: leaving the cluster", id);
                try {
                    node.leave().get(cfg.leaveTimeoutMs() + 5_000, TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    log.warn("{} leave did not finish: {}", id, e.toString());
                }
                node.close();
            }
            http.close();
            if (telemetry instanceof OpenTelemetrySdk sdk) {
                sdk.shutdown().join(5, TimeUnit.SECONDS);
            }
        }, "raftcache-shutdown"));

        try (AdminClient admin = new AdminClient(cfg.tls())) {
            Joiner.join(node, cfg.seeds(), cfg.bootstrap(), admin);
            log.info("{} is a member of cluster {}", id, cfg.clusterId());
            // A member removed while it runs never hears of it; this notices and stops it.
            RemovalWatch.start(node, cfg.seeds(), cfg.tls(),
                    Math.max(3_000, 10 * cfg.tickMs() * cfg.raft().electionTicks()));
        } catch (IllegalStateException e) {
            log.warn(e.getMessage());
        }
        node.stopped().join();
        return node.failed() ? 1 : 0;
    }

    // endregion

    // region Commands

    /** Runs one admin command; returns the exit code. */
    static int runCommand(String command, Deque<String> args, Map<String, String> env, PrintStream out,
                          PrintStream err) {
        String node = env.getOrDefault("RAFTCACHE_ADMIN_NODE", "localhost:7001");
        String cert = env.getOrDefault("RAFTCACHE_TLS_CERT", "");
        String key = env.getOrDefault("RAFTCACHE_TLS_KEY", "");
        String ca = env.getOrDefault("RAFTCACHE_TLS_CA", "");
        boolean plaintext = Boolean.parseBoolean(env.getOrDefault("RAFTCACHE_TLS_DISABLED", "false"));
        final Deque<String> positional = new ArrayDeque<>();
        final SetLimitsRequest.Builder limits = SetLimitsRequest.newBuilder();
        boolean digest = false;
        try {
            while (!args.isEmpty()) {
                final String a = args.removeFirst();
                switch (a) {
                    case "--node" -> node = value(a, args);
                    case "--cert" -> cert = value(a, args);
                    case "--key" -> key = value(a, args);
                    case "--ca" -> ca = value(a, args);
                    case "--plaintext" -> plaintext = true;
                    case "--digest" -> digest = true;
                    case "--max-bytes" -> limits.setMaxBytes(Long.parseLong(value(a, args)));
                    case "--session-timeout-ms" -> limits.setSessionTimeoutMs(Long.parseLong(value(a, args)));
                    case "--max-sessions" -> limits.setMaxSessions(Integer.parseInt(value(a, args)));
                    case "--max-clock-step-ms" -> limits.setMaxClockStepMs(Long.parseLong(value(a, args)));
                    default -> {
                        if (a.startsWith("--")) {
                            throw new IllegalArgumentException("unknown option " + a);
                        }
                        positional.add(a);
                    }
                }
            }
        } catch (IllegalArgumentException e) {
            err.println(e.getMessage());
            return 2;
        }
        if (!plaintext && (cert.isEmpty() || key.isEmpty() || ca.isEmpty())) {
            err.println("admin commands need a cluster certificate: --cert, --key and --ca (or RAFTCACHE_TLS_*)");
            return 2;
        }
        final TlsConfig tls = plaintext ? null : new TlsConfig(Path.of(cert), Path.of(key), Path.of(ca));
        final String target = node;
        final boolean withDigest = digest;
        try (AdminClient admin = new AdminClient(tls)) {
            final MessageOrBuilder result = switch (command) {
                case "status" -> admin.admin(target, ADMIN_MS).status(StatusRequest.newBuilder()
                        .setIncludeStateDigest(withDigest).build());
                case "members" -> admin.admin(target, ADMIN_MS).members(MembersRequest.getDefaultInstance());
                case "topology" -> admin.cache(target, ADMIN_MS).topology(TopologyRequest.getDefaultInstance());
                case "leave" -> admin.admin(target, ADMIN_MS).leave(LeaveRequest.getDefaultInstance());
                case "snapshot" -> admin.admin(target, ADMIN_MS).snapshot(SnapshotRequest.getDefaultInstance());
                case "remove" -> admin.onLeader(target, ADMIN_MS, s -> s.remove(RemoveRequest.newBuilder()
                        .setNodeId(one(positional, "remove ID")).build()));
                case "join" -> {
                    if (positional.size() != 3) {
                        throw new IllegalArgumentException("usage: join ID PEER_ADDRESS CLIENT_ADDRESS");
                    }
                    yield admin.onLeader(target, ADMIN_MS, s -> s.join(JoinRequest.newBuilder()
                            .setNodeId(positional.removeFirst()).setPeerAddress(positional.removeFirst())
                            .setClientAddress(positional.removeFirst()).build()));
                }
                case "transfer-leadership" -> admin.onLeader(target, ADMIN_MS, s -> s.transferLeadership(
                        TransferLeadershipRequest.newBuilder().setTargetId(positional.isEmpty() ? ""
                                : positional.removeFirst()).build()));
                case "set-limits" -> admin.onLeader(target, ADMIN_MS, s -> s.setLimits(limits.build()));
                default -> throw new IllegalArgumentException("unknown command " + command
                        + "; try status, members, topology, leave, remove, join, transfer-leadership, snapshot,"
                        + " set-limits or server");
            };
            out.print(TextFormat.printer().printToString(result));
            out.flush();
            return 0;
        } catch (IllegalArgumentException e) {
            err.println(e.getMessage());
            return 2;
        } catch (StatusRuntimeException e) {
            err.println(command + " failed: " + e.getStatus().getCode() + ": " + e.getStatus().getDescription());
            return 1;
        }
    }

    private static String value(String option, Deque<String> args) {
        if (args.isEmpty()) {
            throw new IllegalArgumentException(option + " needs a value");
        }
        return args.removeFirst();
    }

    private static String one(Deque<String> positional, String usage) {
        if (positional.size() != 1) {
            throw new IllegalArgumentException("usage: " + usage);
        }
        return positional.removeFirst();
    }

    // endregion

    /** Heap and other memory pools, GC pauses, threads, CPU and uptime: what a soak watches for drift. */
    private static void bindJvmMetrics(PrometheusMeterRegistry registry) {
        new io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics().bindTo(registry);
        new io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics().bindTo(registry);
        new io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics().bindTo(registry);
        new io.micrometer.core.instrument.binder.system.ProcessorMetrics().bindTo(registry);
        new io.micrometer.core.instrument.binder.system.UptimeMetrics().bindTo(registry);
        new io.micrometer.core.instrument.binder.system.FileDescriptorMetrics().bindTo(registry);
        @SuppressWarnings("resource") // lives as long as the process
        final io.micrometer.core.instrument.binder.jvm.JvmGcMetrics gc =
                new io.micrometer.core.instrument.binder.jvm.JvmGcMetrics();
        gc.bindTo(registry);
    }
}
