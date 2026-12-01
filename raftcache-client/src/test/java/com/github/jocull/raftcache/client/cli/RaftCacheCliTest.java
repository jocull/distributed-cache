package com.github.jocull.raftcache.client.cli;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What the CLI does before it reaches a cluster; the rest is tested against real nodes in raftcache-conformance. */
class RaftCacheCliTest {
    record Run(int code, String out, String err) {
    }

    private static Run run(Map<String, String> env, String... args) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final int code = RaftCacheCli.run(args, env, new ByteArrayInputStream(new byte[0]),
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8),
                false, false);
        return new Run(code, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    private static Run run(String... args) {
        return run(Map.of(), args);
    }

    @Test
    void helpListsEveryCommand() {
        final Run r = run("--help");
        assertEquals(0, r.code());
        for (String c : new String[] {"get KEY", "put KEY VALUE", "cas KEY", "delete KEY", "topology", "leader",
                "members", "status", "check", "transfer-leadership", "remove ID", "join ID", "set-limits", "leave --node",
                "snapshot", "loop"}) {
            assertTrue(r.out().contains(c), c);
        }
        assertTrue(run("help", "cas").out().startsWith("cas KEY VERSION VALUE"));
    }

    @Test
    void usageErrorsExitWithTwo() {
        assertEquals(2, run("--frob").code());
        assertEquals(2, run("-s").code());
        assertEquals(2, run("--plaintext", "-r", "0", "get", "k").code());
        assertEquals(2, run("--plaintext", "-x").code());
        assertEquals(2, run("--plaintext", "-t", "soon", "get", "k").code());
        final Run noCa = run("get", "k");
        assertEquals(2, noCa.code());
        assertTrue(noCa.err().contains("--ca"), noCa.err());
        assertEquals(2, run("--ca", "ca.pem", "--cert", "c.pem", "get", "k").code());
        assertEquals(2, run("--ca", "does-not-exist.pem", "get", "k").code());
        assertEquals(2, run("--plaintext", "--seeds=localhost:1", "-t", "1s", "get").code());
    }

    @Test
    void anUnreachableClusterIsUnavailable() {
        final Run r = run(Map.of("RAFTCACHE_SEEDS", "localhost:1", "RAFTCACHE_TLS_DISABLED", "true"), "-t", "1s",
                "get", "k");
        assertEquals(3, r.code(), r.err());
        assertTrue(r.err().startsWith("(error) unavailable: "), r.err());
        assertTrue(r.err().contains("no seed or member answered"), r.err());
        final Run json = run("--plaintext", "-s", "localhost:1", "-t", "1s", "--json", "get", "k");
        assertTrue(json.out().startsWith("{\"command\":\"get\",\"error\":\"unavailable\""), json.out());
    }

    @Test
    void ctrlCAtThePromptStopsTheRunningCommandAndKeepsThePrompt() throws Exception {
        final java.io.PipedOutputStream typed = new java.io.PipedOutputStream();
        final java.io.PipedInputStream in = new java.io.PipedInputStream(typed);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final RaftCacheCli cli = new RaftCacheCli(Map.of(), in, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8), true, false, false);
        final java.util.concurrent.CompletableFuture<Integer> code = java.util.concurrent.CompletableFuture.supplyAsync(
                () -> cli.run(new String[] {"--plaintext", "-s", "127.0.0.1:1", "-t", "1s"}));
        // Runs until stopped, counting every failed operation against a cluster that isn't there.
        typed.write("loop\n".getBytes(StandardCharsets.UTF_8));
        typed.flush();
        final long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        while (!cli.runningCommand()) {
            assertTrue(System.nanoTime() < deadline, "the command never started");
            Thread.sleep(20);
        }
        Thread.sleep(300);
        final long interrupted = System.nanoTime();
        cli.interruptCommand();
        while (cli.runningCommand()) {
            Thread.sleep(20);
        }
        final double took = (System.nanoTime() - interrupted) / 1e9;
        assertTrue(took < 2.5, "the prompt came back after " + took + " s");
        assertTrue(err.toString(StandardCharsets.UTF_8).contains("(interrupted)"), err.toString(StandardCharsets.UTF_8));
        assertTrue(out.toString(StandardCharsets.UTF_8).contains("ops in"), "loop's summary: " + out);

        // Still at the prompt: it takes the next command.
        typed.write("quit\n".getBytes(StandardCharsets.UTF_8));
        typed.flush();
        assertEquals(0, code.get(10, java.util.concurrent.TimeUnit.SECONDS));
    }
}
