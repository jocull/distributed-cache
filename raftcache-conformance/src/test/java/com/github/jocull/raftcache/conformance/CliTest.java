package com.github.jocull.raftcache.conformance;

import com.github.jocull.raftcache.client.cli.RaftCacheCli;
import com.github.jocull.raftcache.proto.client.v1.ErrorDetail;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * raftcache-cli (docs/CLI.md §9) end to end against three real nodes behind fault proxies, run
 * in process through {@link RaftCacheCli#run}.
 */
@Timeout(value = 3, unit = TimeUnit.MINUTES)
class CliTest {
    private ConformanceCluster cluster;

    @BeforeEach
    void start() throws Exception {
        cluster = ConformanceCluster.start();
        cluster.clearCalls();
    }

    @AfterEach
    void stop() {
        if (cluster != null) {
            cluster.close();
        }
    }

    /** One run of the CLI: its exit code and what it printed. */
    record Run(int code, byte[] stdout, String stderr) {
        String out() {
            return new String(stdout, StandardCharsets.UTF_8);
        }

        @Override
        public String toString() {
            return "exit " + code + "\n--- stdout\n" + out() + "--- stderr\n" + stderr;
        }
    }

    private Run cli(byte[] stdin, boolean terminalOut, String... args) {
        return cli(new ByteArrayInputStream(stdin), terminalOut, args);
    }

    private Run cli(InputStream stdin, boolean terminalOut, String... args) {
        final List<String> all = new ArrayList<>(List.of("--plaintext", "-s", String.join(",", cluster.addresses())));
        all.addAll(List.of(args));
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final int code = RaftCacheCli.run(all.toArray(String[]::new), Map.of(), stdin,
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8),
                false, terminalOut);
        return new Run(code, out.toByteArray(), err.toString(StandardCharsets.UTF_8));
    }

    private Run cli(String... args) {
        return cli(new byte[0], false, args);
    }

    private Run terminal(String... args) {
        return cli(new byte[0], true, args);
    }

    private long calls(String method) {
        return cluster.calls().stream().filter(c -> c.method().equals(method)).count();
    }

    // region Data commands

    @Test
    void dataCommandsPrintAndExitAsSpecified() {
        final Run put = cli("put", "greeting", "hello");
        assertEquals(0, put.code(), put::toString);
        final long version = Long.parseLong(put.out().strip());

        final Run get = cli("get", "greeting");
        assertEquals(0, get.code(), get::toString);
        assertEquals("hello", get.out(), "one raw get prints exactly the value");
        final Run pretty = terminal("get", "greeting");
        assertEquals("\"hello\"  (version " + version + ")\n", pretty.out());

        final Run missing = terminal("get", "nothing-here");
        assertEquals(1, missing.code(), missing::toString);
        assertEquals("(nil)\n", missing.out());

        final Run stale = terminal("cas", "greeting", String.valueOf(version + 100), "x");
        assertEquals(1, stale.code(), stale::toString);
        assertTrue(stale.out().startsWith("(condition failed) current version " + version), stale::toString);
        final Run cas = cli("cas", "greeting", String.valueOf(version), "hi");
        assertEquals(0, cas.code(), cas::toString);

        final Run json = cli("--json", "get", "greeting");
        assertTrue(json.out().startsWith("{\"command\":\"get\",\"key\":\"greeting\",\"found\":true,\"version\":"),
                json::toString);
        assertTrue(json.out().contains("\"value\":\"hi\""), json::toString);

        final Run withOptions = cli("put", "session:1", "alice", "--ttl", "30m", "--meta", "owner=web");
        assertEquals(0, withOptions.code(), withOptions::toString);
        assertTrue(terminal("get", "session:1").out().contains("owner=web"));

        assertEquals("(deleted)\n", terminal("del", "greeting").out());
        assertEquals("(did not exist)\n", terminal("delete", "greeting").out());

        final Run usage = cli("get");
        assertEquals(2, usage.code(), usage::toString);
        assertTrue(usage.stderr().contains("get KEY"), usage::toString);
        assertEquals(2, cli("frobnicate").code());
    }

    @Test
    void aValueFromStdinIsKeptByteForByte() {
        final byte[] binary = {0, 1, 2, (byte) 0xff, '\n', 'x'};
        final Run put = cli(binary, false, "-x", "put", "blob");
        assertEquals(0, put.code(), put::toString);
        final Run get = cli("get", "blob");
        assertArrayEquals(binary, get.stdout());
        assertTrue(terminal("get", "blob").out().startsWith("0x000102ff0a78"), "binary shows as hex on a terminal");
        final Run json = cli("--json", "get", "blob");
        assertTrue(json.out().contains("\"encoding\":\"base64\""), json::toString);
    }

    @Test
    void commandsFromStdinShareOneSessionAndTheWorstExitCodeWins() {
        final Run run = cli("put a 1\n# a comment\nput b \"two words\"\nget missing\nget b\n"
                .getBytes(StandardCharsets.UTF_8), false);
        assertEquals(1, run.code(), run::toString);
        final String[] lines = run.out().split("\n");
        assertEquals(3, lines.length, run::toString);
        assertEquals("two words", lines[2]);
        assertEquals(1, calls("RegisterSession"), "every write ran on one session");
    }

    @Test
    void repeatRunsTheCommandAgain() {
        cli("put", "a", "1");
        cluster.clearCalls();
        final Run run = cli("-r", "3", "-i", "50ms", "get", "a");
        assertEquals(0, run.code(), run::toString);
        assertEquals("1\n1\n1\n", run.out());
        assertEquals(3, calls("Get"));
    }

    // endregion

    // region Failures

    @Test
    void aRedirectIsFollowedAndShownWithVerbose() throws Exception {
        // The prompt's long-lived client learns the leader, then leadership moves: the next
        // write goes to the old leader, which redirects.
        final PipedOutputStream commands = new PipedOutputStream();
        final PipedInputStream stdin = new PipedInputStream(commands);
        final CompletableFuture<Run> run = CompletableFuture.supplyAsync(() -> cli(stdin, false, "-v"));
        write(commands, "put k 1\n");
        ConformanceCluster.await("the first put", 30_000, () -> calls("Put") >= 1);
        Thread.sleep(200);
        cluster.transferLeadership();
        write(commands, "put k 2\nget k\n");
        commands.close();
        final Run r = run.get(60, TimeUnit.SECONDS);
        assertEquals(0, r.code(), r::toString);
        assertTrue(r.out().endsWith("2\n"), r::toString);
        assertTrue(r.stderr().contains("redirect Put: "), r::toString);
    }

    @Test
    void loopRidesThroughTheLossOfTheLeader() throws Exception {
        final CompletableFuture<Run> run = CompletableFuture.supplyAsync(() -> terminal("loop", "--every", "20ms",
                "--count", "150"));
        ConformanceCluster.await("some loop traffic", 30_000, () -> calls("Put") >= 20);
        final String leader = cluster.leader();
        cluster.nodes.get(leader).close();
        final Run r = run.get(120, TimeUnit.SECONDS);
        assertEquals(0, r.code(), r::toString);
        assertTrue(r.out().contains("300 ok, 0 unavailable, 0 outcome unknown, 0 lost"), r::toString);
        assertTrue(!cluster.leader().equals(leader));
    }

    @Test
    void noLeaderAtAllIsUnavailableWithinTheTimeout() {
        for (FaultProxy p : cluster.proxies.values()) {
            p.rule("Get", 10_000, FaultProxy.fail(Status.UNAVAILABLE, ErrorDetail.Code.NO_LEADER));
        }
        final long start = System.nanoTime();
        final Run r = cli("-t", "1s", "get", "k");
        assertEquals(3, r.code(), r::toString);
        assertTrue(r.stderr().contains("unavailable"), r::toString);
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));
    }

    @Test
    void aLeaderOnlyAdminCallWaitsOutAnElection() throws Exception {
        final String leader = cluster.leader();
        cluster.proxies.get(leader).rule("Admin/SetLimits", 3,
                FaultProxy.fail(Status.UNAVAILABLE, ErrorDetail.Code.NO_LEADER));
        final Run r = cli("set-limits", "--max-sessions", "5000");
        assertEquals(0, r.code(), r::toString);
        assertTrue(r.out().contains("max_sessions") && r.out().contains("5000"), r::toString);
        assertEquals(4, calls("Admin/SetLimits"));
    }

    @Test
    void aLostAnswerIsRetriedOnlyWhenTheCallIsSafeToRepeat() throws Exception {
        final String leader = cluster.leader();
        final FaultProxy proxy = cluster.proxies.get(leader);
        proxy.rule("Admin/SetLimits", 1, FaultProxy.lose(Status.UNAVAILABLE, null));
        final Run limits = cli("set-limits", "--max-sessions", "6000");
        assertEquals(0, limits.code(), limits::toString);
        assertEquals(2, calls("Admin/SetLimits"), "set-limits sets absolute values, so it is repeated");

        final String follower = cluster.follower();
        proxy.rule("Admin/Remove", 1, FaultProxy.lose(Status.UNAVAILABLE, null));
        final Run remove = cli("-y", "remove", follower);
        assertEquals(4, remove.code(), remove::toString);
        assertTrue(remove.stderr().contains("outcome unknown"), remove::toString);
        assertEquals(1, calls("Admin/Remove"), "remove is not repeated after an answer was lost");
    }

    // endregion

    // region Cluster views and maintenance

    @Test
    void clusterViewsAndMaintenance() throws Exception {
        final Run topology = terminal("topology");
        assertEquals(0, topology.code(), topology::toString);
        assertTrue(topology.out().startsWith("cluster conformance, term "), topology::toString);

        final Run leader = cli("leader");
        assertTrue(leader.out().startsWith(cluster.leader() + "#"), leader::toString);

        final Run members = terminal("members");
        assertEquals(0, members.code(), members::toString);
        assertEquals(5, members.out().split("\n").length, members::toString);

        cli("put", "k", "v");
        final Run status = terminal("status", "--digest");
        assertEquals(0, status.code(), status::toString);
        assertTrue(status.out().contains("LEADER"), status::toString);

        final Run healthy = terminal("check", "--voters", "3", "--digest");
        assertEquals(0, healthy.code(), healthy::toString);
        assertTrue(healthy.out().contains("replicas identical"), healthy::toString);
        assertEquals(3, cli("check", "--voters", "4").code());

        final Run snapshots = cli("snapshot", "--all");
        assertEquals(0, snapshots.code(), snapshots::toString);
        assertEquals(3, snapshots.out().split("\n").length, snapshots::toString);

        final String target = cluster.follower();
        final Run transfer = cli("transfer-leadership", target);
        assertEquals(0, transfer.code(), transfer::toString);
        assertTrue(transfer.out().startsWith(target + "#"), transfer::toString);
        assertEquals(target, cluster.leader());

        final String other = cluster.follower();
        final Run leave = cli("leave", "--node", cluster.address(other));
        assertEquals(0, leave.code(), leave::toString);
        final Run unhealthy = cli("check", "--voters", "3");
        assertEquals(3, unhealthy.code(), unhealthy::toString);
        assertTrue(cli("check", "--voters", "2", "--wait", "30s").code() == 0, "two voters remain and agree");
        assertEquals(5, cli("remove", "nobody").code(), "an unknown member is refused");
    }

    // endregion

    private static void write(OutputStream out, String text) throws IOException {
        out.write(text.getBytes(StandardCharsets.UTF_8));
        out.flush();
    }
}
