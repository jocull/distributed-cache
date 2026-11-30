package com.github.jocull.raftcache.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;

/**
 * Plain HTTP for monitoring, on its own port:
 * <ul>
 *   <li>{@code /metrics}: Prometheus text format.
 *   <li>{@code /health/live}: 200 while the process serves (it hasn't stopped).
 *   <li>{@code /health/ready}: 200 when the node is a voting member that knows a leader, so it
 *   can route requests; 503 while it is joining, leaving or cut off from a leader.
 * </ul>
 * A follower applies everything its leader tells it has committed as soon as it hears it, so
 * "knows a leader" also bounds how far behind it can be.
 */
final class HttpEndpoints implements AutoCloseable {
    private final HttpServer server;

    HttpEndpoints(String host, int port, PrometheusMeterRegistry registry, CacheNode node) throws IOException {
        server = HttpServer.create(new InetSocketAddress(host, port), 16);
        server.setExecutor(Executors.newSingleThreadExecutor(r -> {
            final Thread t = new Thread(r, "raftcache-http");
            t.setDaemon(true);
            return t;
        }));
        server.createContext("/metrics", ex -> send(ex, 200, "text/plain; version=0.0.4", registry.scrape()));
        server.createContext("/health/live", ex -> {
            final boolean live = !node.status().stopped();
            send(ex, live ? 200 : 503, "text/plain", live ? "live\n" : "stopped\n");
        });
        server.createContext("/health/ready", ex -> {
            final CacheNode.Status s = node.status();
            final boolean ready = !s.stopped() && s.state() == CacheNode.State.MEMBER && s.leaderId() != null;
            send(ex, ready ? 200 : 503, "text/plain", (ready ? "ready" : "not ready") + ": state=" + s.state()
                    + " role=" + s.role() + " leader=" + s.leaderId() + " commit=" + s.commitIndex() + "\n");
        });
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    private static void send(HttpExchange ex, int code, String type, String body) throws IOException {
        final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.sendResponseHeaders(code, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
