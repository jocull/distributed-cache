package com.github.jocull.raftcache;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * REMOTE-CLIENT-D §4 stage 3 — D4 {@link ClientMain} as <b>one-shot OS processes</b>
 * against <b>in-JVM</b> {@link NodeMain} clusters: the client runs in a separate JVM
 * (real process boundary, real loopback ports, no shared state), the cluster in this test JVM.
 *
 * <p>Port ownership (spec §4 fixed-port policy — distinct blocks per test class):
 * the verb journey uses {@code 127.0.0.1:42941} (one node); the bench smoke uses the
 * {@code 42951–42953} block (three nodes), both disjoint from the stage-2 block 42901–42903.
 *
 * <p>Coverage against the stage-3 acceptance row:
 * <ul>
 *   <li>{@code put k hello} → exit 0; {@code get k} → stdout contains {@code hello}, exit 0;</li>
 *   <li>{@code get missing} → exit 3 ({@code key absent} on stderr);</li>
 *   <li>{@code expire k PT2S} → exit 0, still served, ~2.5 s later {@code get k} → exit 3;</li>
 *   <li>{@code put k2 @file} (file source) round-trips (text and a binary→hex case);</li>
 *   <li>{@code --servers 127.0.0.1:9999} (nothing listening) → exit 1 with exception context on stderr;</li>
 *   <li>silent server (accepts, never answers) + {@code --timeout PT2S} → the verb join is
 *       budgeted: the invocation terminates within the budget and exits 1 instead of hanging;</li>
 *   <li>unknown flag / malformed config → exit 2;</li>
 *   <li>bench: {@code bench --duration 5 --rate 20 --mix 6:2:1:1 --seed 42} against three nodes —
 *       exit 0, a {@code BenchReport} printed, and the run's failure counters at zero
 *       ({@code abandoned=0} = no op errored through all its attempts, {@code rawViolations=0});</li>
 *   <li>TLS + static password: a node started with {@code --tls true --password …} serves a
 *       {@code put}/{@code get} carrying the same flags (self-signed cert accepted), and
 *       rejects a wrong password and a plaintext client; a bad {@code --tls} value is exit 2.</li>
 *   <li>{@code delete} completes the D4 verb surface (exit 0, then the key is absent).</li>
 * </ul>
 */
@Timeout(240)
class ClientMainTest {
    private static final int VERB_PORT = 42941;
    private static final int BENCH_BASE_PORT = 42951;
    private static final int TLS_PORT = 42961;

    private static NodeMain verbNode;

    // Cluster lifecycle (in-JVM NodeMains)

    @BeforeAll
    static void startVerbNode() throws Exception {
        verbNode = new NodeMain(NodeConfig.parse(List.of(
                "--port", String.valueOf(VERB_PORT),
                "--id", "node-" + VERB_PORT)));
        verbNode.start();
        awaitLeader(new NodeMain[]{verbNode}, Duration.ofSeconds(15));
    }

    @AfterAll
    static void stopVerbNode() {
        if (verbNode != null) {
            verbNode.shutdown();
        }
    }

    // The stage-3 acceptance row

    @Test
    void oneShotJourney() throws Exception {
        final String servers = "127.0.0.1:" + VERB_PORT;

        // (1) put k hello → 0 (also exercises the global --timeout ISO grammar on the happy path)
        final Invocation put = client("--servers", servers, "--timeout", "PT5S", "put", "k", "hello");
        assertEquals(0, put.exit, () -> "put exit " + put.exit + "; stderr: " + put.stderr);

        // (2) get k → 0, stdout carries the value (field "value")
        final Invocation get = client("--servers", servers, "get", "k");
        assertEquals(0, get.exit, () -> "get exit " + get.exit + "; stderr: " + get.stderr);
        assertTrue(get.stdout.contains("hello"), "expected 'hello' on stdout; was: " + get.stdout);

        // (3) get missing → 3, "key absent" on stderr
        final Invocation miss = client("--servers", servers, "get", "missing");
        assertEquals(3, miss.exit, () -> "expected exit 3, was " + miss.exit + "; stderr: " + miss.stderr);
        assertTrue(miss.stderr.contains("key absent"), "expected 'key absent' on stderr; was: " + miss.stderr);

        // (4) expire k PT2S → 0; still served right after; absent ~2.5 s later
        final Invocation expire = client("--servers", servers, "expire", "k", "PT2S");
        assertEquals(0, expire.exit, () -> "expire exit " + expire.exit + "; stderr: " + expire.stderr);
        final Invocation stillServed = client("--servers", servers, "get", "k");
        assertEquals(0, stillServed.exit, () -> "key must still be served within its TTL; stderr: " + stillServed.stderr);
        TimeUnit.MILLISECONDS.sleep(2_500);
        final Invocation gone = client("--servers", servers, "get", "k");
        assertEquals(3, gone.exit, () -> "key must be absent after its TTL; stderr: " + gone.stderr);

        // (5) put k2 @file round-trips — printable text …
        final Path text = Files.createTempFile("clientmain-put", ".txt");
        final byte[] payload = "file-sourced-value-0123456789".getBytes(StandardCharsets.UTF_8);
        Files.write(text, payload);
        final Invocation putFile = client("--servers", servers, "put", "k2", "@" + text);
        assertEquals(0, putFile.exit, () -> "put @file exit " + putFile.exit + "; stderr: " + putFile.stderr);
        final Invocation getFile = client("--servers", servers, "get", "k2");
        assertEquals(0, getFile.exit, () -> "get k2 exit " + getFile.exit + "; stderr: " + getFile.stderr);
        assertTrue(getFile.stdout.contains("file-sourced-value-0123456789"),
                "expected the file bytes on stdout; was: " + getFile.stdout);

        // … and binary content renders as lowercase hex
        final Path bin = Files.createTempFile("clientmain-put", ".bin");
        Files.write(bin, new byte[]{(byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF});
        final Invocation putBin = client("--servers", servers, "put", "k3", "@" + bin);
        assertEquals(0, putBin.exit, () -> "put @bin exit " + putBin.exit + "; stderr: " + putBin.stderr);
        final Invocation getBin = client("--servers", servers, "get", "k3");
        assertEquals(0, getBin.exit, () -> "get k3 exit " + getBin.exit + "; stderr: " + getBin.stderr);
        assertTrue(getBin.stdout.contains("deadbeef"),
                "expected hex rendering of the binary value; was: " + getBin.stdout);

        // (6) delete completes the verb surface: exit 0, then the key is absent
        final Invocation del = client("--servers", servers, "delete", "k2");
        assertEquals(0, del.exit, () -> "delete exit " + del.exit + "; stderr: " + del.stderr);
        final Invocation delGone = client("--servers", servers, "get", "k2");
        assertEquals(3, delGone.exit, () -> "key must be absent after delete; stderr: " + delGone.stderr);
    }

    @Test
    void newVerbsJourney() throws Exception {
        final String servers = "127.0.0.1:" + VERB_PORT;
        assertEquals(0, client("--servers", servers, "put", "verbs:a", "v1").exit);
        assertEquals(0, client("--servers", servers, "put", "verbs:b", "v2").exit);
        assertEquals(0, client("--servers", servers, "put", "other:x", "v3").exit);

        // exists: 1 for present, 0 for absent (data, not an error — exit 0 either way)
        final Invocation present = client("--servers", servers, "exists", "verbs:a");
        assertEquals(0, present.exit, () -> "exists exit " + present.exit + "; stderr: " + present.stderr);
        assertEquals("1", present.stdout.strip(), "exists of a present key must print 1");
        final Invocation absent = client("--servers", servers, "exists", "verbs:missing");
        assertEquals(0, absent.exit, () -> "exists exit " + absent.exit + "; stderr: " + absent.stderr);
        assertEquals("0", absent.stdout.strip(), "exists of an absent key must print 0");

        // ttl/pttl: -1 with no expiration, -2 when absent
        assertEquals("-1", client("--servers", servers, "ttl", "verbs:a").stdout.strip());
        assertEquals("-2", client("--servers", servers, "ttl", "verbs:missing").stdout.strip());
        assertEquals("-2", client("--servers", servers, "pttl", "verbs:missing").stdout.strip());

        // expire then pttl/ttl report the remaining time; persist clears it again
        assertEquals(0, client("--servers", servers, "expire", "verbs:a", "PT30S").exit);
        final long pttl = Long.parseLong(client("--servers", servers, "pttl", "verbs:a").stdout.strip());
        assertTrue(pttl > 0 && pttl <= 30_000, "pttl after PT30S must be in (0, 30000], was " + pttl);
        final long ttl = Long.parseLong(client("--servers", servers, "ttl", "verbs:a").stdout.strip());
        // Two fresh JVMs (pttl, then ttl) run between expire and this read — allow slack.
        assertTrue(ttl >= 25 && ttl <= 30, "ttl after PT30S must be in [25, 30], was " + ttl);
        assertEquals(0, client("--servers", servers, "persist", "verbs:a").exit);
        assertEquals("-1", client("--servers", servers, "pttl", "verbs:a").stdout.strip());
        // persist on an absent key is a silent no-op, still exit 0
        assertEquals(0, client("--servers", servers, "persist", "verbs:missing").exit);

        // keys: glob-filtered, sorted, one per line; empty match is exit 0 with no output
        final Invocation keys = client("--servers", servers, "keys", "verbs:*");
        assertEquals(0, keys.exit, () -> "keys exit " + keys.exit + "; stderr: " + keys.stderr);
        assertTrue(keys.stdout.contains("verbs:a") && keys.stdout.contains("verbs:b"),
                "keys must list both matches; was: " + keys.stdout);
        assertTrue(!keys.stdout.contains("other:x"), "keys must not leak non-matches; was: " + keys.stdout);
        assertTrue(keys.stdout.indexOf("verbs:a") < keys.stdout.indexOf("verbs:b"),
                "keys must be sorted ascending; was: " + keys.stdout);
        final Invocation noMatch = client("--servers", servers, "keys", "nomatch:*");
        assertEquals(0, noMatch.exit, () -> "keys exit " + noMatch.exit + "; stderr: " + noMatch.stderr);
        assertTrue(noMatch.stdout.isBlank(), "empty keys result must print nothing; was: " + noMatch.stdout);

        // scan: cursor line first, then the page; walk the verbs:* set in two pages
        final Invocation firstPage = client("--servers", servers, "scan", "0", "verbs:*", "1");
        assertEquals(0, firstPage.exit, () -> "scan exit " + firstPage.exit + "; stderr: " + firstPage.stderr);
        assertTrue(firstPage.stdout.contains("cursor: 1"), "first page must advance the cursor; was: " + firstPage.stdout);
        assertTrue(firstPage.stdout.contains("verbs:a") && !firstPage.stdout.contains("verbs:b"),
                "first page must hold only verbs:a; was: " + firstPage.stdout);
        final Invocation secondPage = client("--servers", servers, "scan", "1", "verbs:*", "10");
        assertEquals(0, secondPage.exit, () -> "scan exit " + secondPage.exit + "; stderr: " + secondPage.stderr);
        assertTrue(secondPage.stdout.contains("cursor: 0"), "last page must return cursor 0; was: " + secondPage.stdout);
        assertTrue(secondPage.stdout.contains("verbs:b"), "second page must hold verbs:b; was: " + secondPage.stdout);

        // arity / value errors are config errors (exit 2), before any client is built
        assertEquals(2, client("--servers", servers, "scan").exit);
        assertEquals(2, client("--servers", servers, "scan", "0", "*", "0").exit);
        assertEquals(2, client("--servers", servers, "scan", "0", "*", "xyz").exit);
        assertEquals(2, client("--servers", servers, "ttl").exit);
        assertEquals(2, client("--servers", servers, "keys", "a", "b").exit);
        assertEquals(2, client("--servers", servers, "persist").exit);
    }

    @Test
    void deadBootstrapExits1WithExceptionContext() throws Exception {
        // Nothing listens on 127.0.0.1:9999 — the verb must fail (not hang), exit 1,
        // with the exception context and the bootstrap list on stderr.
        final Invocation put = client("--servers", "127.0.0.1:9999", "put", "k", "hello");
        assertEquals(1, put.exit, () -> "expected exit 1, was " + put.exit
                + "; stdout: " + put.stdout + "; stderr: " + put.stderr);
        assertTrue(put.stderr.contains("127.0.0.1:9999"),
                "expected the bootstrap list on stderr; was: " + put.stderr);
        assertTrue(put.stderr.contains("failed"),
                "expected the failure context on stderr; was: " + put.stderr);
    }

    @Test
    void silentServerTerminatesWithinBudgetInsteadOfHanging() throws Exception {
        // A server socket that accepts and then says nothing: the verb's future can never
        // complete on its own. With the bounded join the invocation must give up at the
        // budget and exit 1 (retryable); an unbounded .join() would hang here forever —
        // the stage-4 readiness loop's exact failure mode.
        final List<Socket> held = new CopyOnWriteArrayList<>();
        final ServerSocket acceptor = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
        final Thread acceptorLoop = new Thread(() -> {
            while (true) {
                try {
                    held.add(acceptor.accept()); // hold the connection open; never write
                } catch (IOException serverClosed) {
                    return;
                }
            }
        });
        acceptorLoop.setDaemon(true);
        acceptorLoop.start();
        try {
            final long startNanos = System.nanoTime();
            final Invocation put = client("--servers", "127.0.0.1:" + acceptor.getLocalPort(),
                    "--timeout", "PT2S", "put", "k", "hello");
            final long elapsedSeconds = Duration.ofNanos(System.nanoTime() - startNanos).toSeconds();
            assertEquals(1, put.exit, () -> "expected exit 1, was " + put.exit
                    + "; stdout: " + put.stdout + "; stderr: " + put.stderr);
            assertTrue(put.stderr.contains("failed"),
                    "expected the failure context on stderr; was: " + put.stderr);
            assertTrue(elapsedSeconds < 30,
                    "A budgeted invocation must finish in seconds, not hang; took " + elapsedSeconds + " s");
        } finally {
            for (final Socket s : held) {
                try {
                    s.close();
                } catch (IOException alreadyDead) {
                    // closing a socket the client already dropped
                }
            }
            acceptor.close();
        }
    }

    @Test
    void configErrorsExit2() throws Exception {
        final String servers = "127.0.0.1:" + VERB_PORT;

        final Invocation unknownFlag = client("--bogus", "x", "put", "k", "hello");
        assertEquals(2, unknownFlag.exit, () -> "stderr: " + unknownFlag.stderr);
        assertTrue(unknownFlag.stderr.contains("unknown flag"), "stderr was: " + unknownFlag.stderr);

        final Invocation noServers = client("put", "k", "hello");
        assertEquals(2, noServers.exit, () -> "stderr: " + noServers.stderr);
        assertTrue(noServers.stderr.contains("--servers"), "stderr was: " + noServers.stderr);

        final Invocation badTimeout = client("--servers", servers, "--timeout", "15s", "put", "k", "hello");
        assertEquals(2, badTimeout.exit, () -> "stderr: " + badTimeout.stderr);
        assertTrue(badTimeout.stderr.contains("ISO-8601"), "stderr was: " + badTimeout.stderr);

        final Invocation unknownVerb = client("--servers", servers, "frobnicate");
        assertEquals(2, unknownVerb.exit, () -> "stderr: " + unknownVerb.stderr);
        assertTrue(unknownVerb.stderr.contains("unknown verb"), "stderr was: " + unknownVerb.stderr);

        final Invocation badServers = client("--servers", "nothostport", "put", "k", "hello");
        assertEquals(2, badServers.exit, () -> "stderr: " + badServers.stderr);
    }

    @Test
    void benchSmokeAgainstThreeNodeMains() throws Exception {
        final NodeMain[] nodes = new NodeMain[3];
        try {
            for (int i = 0; i < 3; i++) {
                final int port = BENCH_BASE_PORT + i;
                final List<String> peers = new ArrayList<>();
                for (int j = 0; j < 3; j++) {
                    if (j != i) {
                        peers.add("127.0.0.1:" + (BENCH_BASE_PORT + j));
                    }
                }
                nodes[i] = new NodeMain(NodeConfig.parse(List.of(
                        "--port", String.valueOf(port),
                        "--peers", String.join(",", peers),
                        "--id", "node-" + port)));
                nodes[i].start();
            }
            awaitLeader(nodes, Duration.ofSeconds(15));

            // The shared WorkloadDriver's own flags come after the verb; --duration is required
            // by DriverOptions.fromFlags. On loopback no op may error through all its attempts
            // (abandoned=0) and no impossible value may be observed (rawViolations=0).
            final Invocation bench = client(
                    "--servers",
                    "127.0.0.1:42951,127.0.0.1:42952,127.0.0.1:42953",
                    "bench", "--duration", "5", "--rate", "20", "--mix", "6:2:1:1", "--seed", "42");
            assertEquals(0, bench.exit, () -> "bench exit " + bench.exit
                    + "; stdout: " + bench.stdout + "; stderr: " + bench.stderr);
            assertTrue(bench.stdout.contains("BenchReport"), "expected the report on stdout; was: " + bench.stdout);
            assertTrue(bench.stdout.contains("abandoned=0"), "expected zero abandoned writes; was: " + bench.stdout);
            assertTrue(bench.stdout.contains("rawViolations=0"), "expected zero raw violations; was: " + bench.stdout);
        } finally {
            for (int i = nodes.length - 1; i >= 0; i--) {
                if (nodes[i] != null) {
                    nodes[i].shutdown();
                }
            }
        }
    }

    @Test
    void tlsAndPasswordJourney() throws Exception {
        final NodeMain tlsNode = new NodeMain(NodeConfig.parse(List.of(
                "--port", String.valueOf(TLS_PORT),
                "--id", "node-" + TLS_PORT,
                "--tls", "true",
                "--password", "s3cret")));
        try {
            tlsNode.start();
            awaitLeader(new NodeMain[]{tlsNode}, Duration.ofSeconds(15));
            final String servers = "127.0.0.1:" + TLS_PORT;

            final Invocation put = client("--servers", servers, "--tls", "true",
                    "--password", "s3cret", "put", "tls-key", "tls-value");
            assertEquals(0, put.exit, () -> "tls put exit " + put.exit + "; stderr: " + put.stderr);

            final Invocation get = client("--servers", servers, "--tls", "true",
                    "--password", "s3cret", "get", "tls-key");
            assertEquals(0, get.exit, () -> "tls get exit " + get.exit + "; stderr: " + get.stderr);
            assertTrue(get.stdout.contains("tls-value"),
                    "expected 'tls-value' on stdout; was: " + get.stdout);

            final Invocation wrongPassword = client("--servers", servers, "--tls", "true",
                    "--password", "wrong", "get", "tls-key");
            assertEquals(1, wrongPassword.exit, () -> "wrong password must fail; stderr: "
                    + wrongPassword.stderr);

            final Invocation plaintext = client("--servers", servers, "get", "tls-key");
            assertEquals(1, plaintext.exit, () -> "plaintext client must fail against a TLS "
                    + "server; stderr: " + plaintext.stderr);

            final Invocation badTls = client("--servers", servers, "--tls", "yes",
                    "get", "tls-key");
            assertEquals(2, badTls.exit, () -> "bad --tls value must be exit 2; stderr: "
                    + badTls.stderr);
        } finally {
            tlsNode.shutdown();
        }
    }

    // Helpers

    private static void awaitLeader(NodeMain[] nodes, Duration deadline) throws InterruptedException {
        final long limit = System.nanoTime() + deadline.toNanos();
        while (System.nanoTime() < limit) {
            for (final NodeMain node : nodes) {
                if (node != null && node.isLeader()) {
                    return;
                }
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
        fail("no node reported leadership within " + deadline);
    }

    /**
     * The exact classpath the launched one-shot JVM needs: this test JVM's {@code java.class.path}
     * expanded — under Surefire that is the manifest-only booter jar, whose {@code Class-Path}
     * attribute carries the real entries.
     */
    private static String buildClasspath() throws IOException {
        final List<String> entries = new ArrayList<>();
        final LinkedHashSet<String> seen = new LinkedHashSet<>();
        for (final String entry : System.getProperty("java.class.path", "").split(File.pathSeparator)) {
            if (!entry.isEmpty()) {
                expand(entry, seen, entries);
            }
        }
        return String.join(File.pathSeparator, entries);
    }

    private static void expand(String entry, LinkedHashSet<String> seen, List<String> entries) throws IOException {
        if (!seen.add(entry)) {
            return;
        }
        final Path path = Path.of(entry);
        if (entry.endsWith(".jar") && Files.isRegularFile(path)) {
            try (final JarFile jar = new JarFile(path.toFile())) {
                final Manifest manifest = jar.getManifest();
                if (manifest != null) {
                    final String classPath = manifest.getMainAttributes().getValue("Class-Path");
                    if (classPath != null) {
                        for (final String cp : classPath.split("\\s+")) {
                            if (cp.isEmpty()) {
                                continue;
                            }
                            String decoded = cp;
                            try {
                                decoded = URLDecoder.decode(cp, StandardCharsets.UTF_8);
                            } catch (IllegalArgumentException notEncoded) {
                                // not URL-encoded — use verbatim
                            }
                            expand(decoded, seen, entries);
                        }
                    }
                }
            }
        }
        entries.add(entry);
    }

    private static String javaExe() {
        return System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    }

    /**
     * Launches one one-shot {@code ClientMain} invocation in a fresh JVM and waits for it.
     * Both streams are drained concurrently so a chatty log can never deadlock the wait.
     */
    private static Invocation client(String... args) throws Exception {
        final List<String> command = new ArrayList<>(
                List.of(javaExe(), "-cp", buildClasspath(), "com.github.jocull.raftcache.ClientMain"));
        command.addAll(List.of(args));
        final Process process = new ProcessBuilder(command).redirectErrorStream(false).start();
        final StreamBox stdout = new StreamBox(process.getInputStream());
        final StreamBox stderr = new StreamBox(process.getErrorStream());
        if (!process.waitFor(90, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("ClientMain did not exit within 90 s: " + String.join(" ", args));
        }
        return new Invocation(process.exitValue(), stdout.text(), stderr.text());
    }

    private record Invocation(int exit, String stdout, String stderr) {
    }

    /** Drains one process stream into a buffer, on a daemon thread. */
    private static final class StreamBox {
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private final Thread thread;

        StreamBox(InputStream in) {
            this.thread = new Thread(() -> {
                try (in) {
                    in.transferTo(buffer);
                } catch (IOException alreadyDead) {
                    // the process exited; whatever was drained is the content
                }
            });
            this.thread.setDaemon(true);
            this.thread.start();
        }

        String text() throws InterruptedException {
            thread.join(TimeUnit.SECONDS.toMillis(60));
            return buffer.toString(StandardCharsets.UTF_8);
        }
    }
}
