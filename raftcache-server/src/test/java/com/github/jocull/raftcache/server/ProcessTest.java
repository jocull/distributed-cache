package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.cache.CacheLimits;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The process around a node: configuration, the admin CLI, health checks and metrics. */
class ProcessTest {
    @TempDir
    Path dir;

    @Test
    void configComesFromTheFileWithTheEnvironmentWinning() throws Exception {
        final Path file = dir.resolve("raftcache.yaml");
        Files.writeString(file, """
                node:
                  name: web-1
                cluster:
                  id: prod
                  seeds: [web-2:7001, web-3:7001]
                listen:
                  client-port: 9001
                tls:
                  cert: /certs/web-1.pem
                  key: /certs/web-1-key.pem
                  ca: /certs/ca.pem
                cache:
                  max-bytes: 1000000
                """);
        final ServerConfig c = ServerConfig.load(file, Map.of("RAFTCACHE_LISTEN_CLIENT_PORT", "9101",
                "RAFTCACHE_ADVERTISE_CLIENT", "10.0.0.7:9101", "PATH", "/bin"));
        assertEquals("web-1", c.name());
        assertEquals("prod", c.clusterId());
        assertEquals(List.of("web-2:7001", "web-3:7001"), c.seeds());
        assertEquals(9101, c.clientPort(), "the environment wins");
        assertEquals("10.0.0.7:9101", c.advertiseClient());
        assertEquals("web-1:7000", c.advertisePeer(), "advertised addresses default to name:port");
        assertEquals(1_000_000, c.initialLimits().maxBytes());
        assertEquals(CacheLimits.DEFAULTS.maxSessions(), c.initialLimits().maxSessions());
        assertEquals(Path.of("/certs/ca.pem"), c.tls().trustedCertificates());
        assertEquals("RAFTCACHE_CLUSTER_SEEDS", ServerConfig.envName("cluster.seeds"));
    }

    @Test
    void badConfigIsRefusedRatherThanDefaulted() throws Exception {
        final Map<String, String> ok = Map.of("RAFTCACHE_NODE_NAME", "n1", "RAFTCACHE_CLUSTER_BOOTSTRAP", "true",
                "RAFTCACHE_TLS_DISABLED", "true");
        assertNull(ServerConfig.load(null, ok).tls());
        final Path typo = dir.resolve("typo.yaml");
        Files.writeString(typo, "cluster:\n  sedes: [a:1]\n");
        assertThrows(IllegalArgumentException.class, () -> ServerConfig.load(typo, ok));
        assertThrows(IllegalArgumentException.class, () -> ServerConfig.load(null, Map.of("RAFTCACHE_NODE_NAME", "n1",
                "RAFTCACHE_CLUSTER_BOOTSTRAP", "true", "RAFTCACHE_TLS_DISABLED", "true", "RAFTCACHE_CLUSTR_ID", "x")));
        assertThrows(IllegalArgumentException.class, () -> ServerConfig.load(null, Map.of("RAFTCACHE_NODE_NAME", "n1",
                "RAFTCACHE_TLS_DISABLED", "true")), "neither seeds nor bootstrap");
        assertThrows(IllegalArgumentException.class, () -> ServerConfig.load(null, Map.of("RAFTCACHE_NODE_NAME", "n1",
                "RAFTCACHE_CLUSTER_BOOTSTRAP", "true")), "no TLS files and TLS not disabled");
        assertThrows(IllegalArgumentException.class, () -> ServerConfig.load(null, Map.of("RAFTCACHE_NODE_NAME", "n#1",
                "RAFTCACHE_CLUSTER_BOOTSTRAP", "true", "RAFTCACHE_TLS_DISABLED", "true")), "'#' separates incarnations");
        assertThrows(IllegalArgumentException.class, () -> ServerConfig.load(null, Map.of("RAFTCACHE_NODE_NAME", "n1",
                "RAFTCACHE_CLUSTER_BOOTSTRAP", "yes", "RAFTCACHE_TLS_DISABLED", "true")));
    }

    private static String run(String command, Map<String, String> env, String... args) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final int code = Main.runCommand(command, new ArrayDeque<>(List.of(args)), env,
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8));
        return code + "\n" + out.toString(StandardCharsets.UTF_8) + err.toString(StandardCharsets.UTF_8);
    }

    @Test
    void theCliTalksToANodeAndItsHealthAndMetricsAreServed() throws Exception {
        final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try (CacheNode node = CacheNode.start(CacheNode.Config.local(NodeIds.newIncarnation("solo"), "cli", List.of(),
                null, null), registry, OpenTelemetry.noop());
             HttpEndpoints http = new HttpEndpoints("127.0.0.1", 0, registry, node)) {
            final HttpClient client = HttpClient.newHttpClient();
            final String base = "http://127.0.0.1:" + http.port();
            assertEquals(503, get(client, base + "/health/ready").statusCode(), "not a member yet");
            assertEquals(200, get(client, base + "/health/live").statusCode());

            final Map<String, String> env = Map.of("RAFTCACHE_ADMIN_NODE", node.advertisedClient(),
                    "RAFTCACHE_TLS_DISABLED", "true");
            assertTrue(run("status", env).contains("state: \"JOINING\""));
            assertTrue(node.bootstrap().get());
            for (int i = 0; i < 200 && get(client, base + "/health/ready").statusCode() != 200; i++) {
                Thread.sleep(20);
            }
            assertEquals(200, get(client, base + "/health/ready").statusCode());

            final String members = run("members", env);
            assertTrue(members.startsWith("0\n") && members.contains(node.id()), members);
            final String limits = run("set-limits", env, "--max-sessions", "9");
            assertTrue(limits.startsWith("0\n") && limits.contains("max_sessions: 9"), limits);
            assertTrue(run("snapshot", env).startsWith("0\n"));
            assertTrue(run("topology", env).contains("leader_id: \"" + node.id() + "\""));
            final String last = run("remove", env, node.id());
            assertTrue(last.startsWith("1\n") && last.contains("last voter"), last);
            assertTrue(run("frobnicate", env).startsWith("2\n"));
            assertTrue(run("status", Map.of()).startsWith("2\n"), "no certificate and not plaintext");

            final String metrics = get(client, base + "/metrics").body();
            assertTrue(metrics.contains("raftcache_raft_leader 1.0"), metrics);
            assertTrue(metrics.contains("raftcache_requests_seconds_count{op=\"write\",outcome=\"ok\"}"), metrics);
            assertTrue(metrics.contains("raftcache_transport_sent_total"), metrics);
        }
    }

    @Test
    void writesAndReadsAreTracedThroughProposeAndApply() throws Exception {
        final java.util.List<io.opentelemetry.sdk.trace.data.SpanData> spans =
                java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        final io.opentelemetry.sdk.trace.export.SpanExporter collect = new io.opentelemetry.sdk.trace.export.SpanExporter() {
            @Override
            public io.opentelemetry.sdk.common.CompletableResultCode export(
                    java.util.Collection<io.opentelemetry.sdk.trace.data.SpanData> batch) {
                spans.addAll(batch);
                return io.opentelemetry.sdk.common.CompletableResultCode.ofSuccess();
            }

            @Override
            public io.opentelemetry.sdk.common.CompletableResultCode flush() {
                return io.opentelemetry.sdk.common.CompletableResultCode.ofSuccess();
            }

            @Override
            public io.opentelemetry.sdk.common.CompletableResultCode shutdown() {
                return io.opentelemetry.sdk.common.CompletableResultCode.ofSuccess();
            }
        };
        try (io.opentelemetry.sdk.OpenTelemetrySdk otel = io.opentelemetry.sdk.OpenTelemetrySdk.builder()
                .setTracerProvider(io.opentelemetry.sdk.trace.SdkTracerProvider.builder().addSpanProcessor(
                        io.opentelemetry.sdk.trace.export.SimpleSpanProcessor.create(collect)).build()).build();
             CacheNode node = CacheNode.start(CacheNode.Config.local(NodeIds.newIncarnation("solo"), "trace", List.of(),
                     null, null), new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), otel)) {
            assertTrue(node.bootstrap().get());
            for (int i = 0; i < 200 && node.status().role() != com.github.jocull.raftcache.core.Role.LEADER; i++) {
                Thread.sleep(10);
            }
            node.write(new com.github.jocull.raftcache.cache.CacheCommand.Put(0, 0, "k", new byte[]{1})).get();
            node.read("k").get();
            final var write = spans.stream().filter(sp -> sp.getName().equals("raftcache.write")).findFirst().orElseThrow();
            assertEquals("ok", write.getAttributes().get(io.opentelemetry.api.common.AttributeKey.stringKey("raftcache.outcome")));
            assertTrue(write.getEvents().stream().anyMatch(e -> e.getName().equals("proposed")));
            assertTrue(spans.stream().anyMatch(sp -> sp.getName().equals("raftcache.read")));
        }
    }

    private static HttpResponse<String> get(HttpClient client, String url) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
    }
}
