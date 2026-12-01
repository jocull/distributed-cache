package com.github.jocull.raftcache.containers;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * docs/CLI.md's host workflow: raftcache-cli.jar on the host against a cluster of containers
 * whose advertised addresses ({@code n1:7001}) only resolve inside Docker, through
 * {@code --address-map}.
 */
class CliContainerTest {
    private static final Path JAR = Path.of("..", "raftcache-client", "target", "raftcache-cli.jar");
    private static final List<String> THREE = List.of("n1", "n2", "n3");
    private ContainerCluster cluster;

    @AfterEach
    void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    record Run(int code, String out, String err) {
    }

    private Run cli(String... args) throws IOException, InterruptedException {
        return cli(true, args);
    }

    private Run cli(boolean adminCertificate, String... args) throws IOException, InterruptedException {
        final String map = THREE.stream().map(n -> n + ":7001=localhost:" + cluster.clientPorts.get(n))
                .collect(Collectors.joining(","));
        final List<String> command = new ArrayList<>(List.of(
                ProcessHandle.current().info().command().orElse("java"), "-jar", JAR.toString(),
                "--seeds", "localhost:" + cluster.clientPorts.get("n1"), "--address-map", map,
                "--ca", ContainerCluster.TLS.resolve("ca.pem").toString()));
        if (adminCertificate) {
            command.addAll(List.of("--cert", ContainerCluster.TLS.resolve("client.pem").toString(),
                    "--key", ContainerCluster.TLS.resolve("client-key.pem").toString()));
        }
        command.addAll(List.of(args));
        final Path out = Files.createTempFile("cli", ".out");
        final Path err = Files.createTempFile("cli", ".err");
        try {
            final Process p = new ProcessBuilder(command).redirectOutput(out.toFile()).redirectError(err.toFile())
                    .start();
            assertTrue(p.waitFor(120, TimeUnit.SECONDS), "raftcache-cli finished");
            return new Run(p.exitValue(), Files.readString(out, StandardCharsets.UTF_8),
                    Files.readString(err, StandardCharsets.UTF_8));
        } finally {
            Files.deleteIfExists(out);
            Files.deleteIfExists(err);
        }
    }

    @Test
    void theCliWorksFromTheHostThroughTheAddressMap() throws Exception {
        assertTrue(Files.exists(JAR), "build raftcache-client first: " + JAR.toAbsolutePath());
        cluster = new ContainerCluster(THREE);
        for (String n : THREE) {
            cluster.start(n, n.equals("n1"));
        }
        final Run healthy = cli("check", "--voters", "3", "--wait", "60s");
        assertEquals(0, healthy.code(), healthy::toString);

        assertEquals(0, cli("put", "greeting", "hello").code());
        final Run get = cli("get", "greeting");
        assertEquals("hello", get.out(), get::toString);

        final Run status = cli("--no-raw", "status");
        assertEquals(0, status.code(), status::toString);
        assertEquals(4, status.out().strip().split("\n").length, status::toString);

        // Without a client certificate, data commands work and admin commands are refused (exit 5).
        assertEquals("hello", cli(false, "get", "greeting").out());
        final Run refused = cli(false, "status");
        assertEquals(5, refused.code(), refused::toString);
        assertTrue(refused.err().contains("UNAUTHENTICATED"), refused::toString);
        assertEquals(5, cli(false, "check").code());

        // The leader crashes; Docker restarts it as a new incarnation, and the CLI follows the new leader.
        final String leader = cli("leader").out().split("#")[0];
        cluster.crash(leader);
        final Run after = cli("-t", "30s", "get", "greeting");
        assertEquals("hello", after.out(), after::toString);
        final Run back = cli("check", "--voters", "3", "--wait", "90s");
        assertEquals(0, back.code(), back::toString);
    }
}
