package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.messages.Request;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.TermIndex;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * REDIS-CLI §6 — the redis-cli-shaped CLI against an in-JVM three-node cluster:
 * one-shot commands run <b>in-process</b> through {@link RedisCliMain#run(String...)}
 * (captured stdout/stderr pin the D4-shaped contract: stdout is data only, exit codes
 * carry 0/1/2/3); the interactive REPL runs as a <b>separate JVM with piped stdin</b>
 * (the prompt must not leak into captured output, the session must survive failures,
 * and its exit code must be 0 no matter what lines failed).
 *
 * <p>Port ownership (spec §4 fixed-port policy — distinct blocks per test class): the
 * shared cluster uses the {@code 42961–42963} block, disjoint from the 42901–42903,
 * 42941, and 42951–42953 blocks.
 *
 * <p>Coverage against the acceptance row:
 * <ul>
 *   <li>one-shot: {@code SET} → {@code (status) OK}, {@code GET} hit → bare value,
 *       {@code GET} miss → {@code (nil)} + exit 3, {@code PING} → {@code (status) PONG},
 *       {@code ECHO} bare, {@code EXPIRE} + 2.5 s → absent, {@code DEL} → OK then absent,
 *       {@code FLUSHALL} → {@code (status) OK}, every key gone, a post-flush {@code SET}
 *       survives (and a stray argument → exit 2);</li>
 *   <li>{@code INFO} / {@code CLUSTER INFO} / {@code CLUSTER NODES} render the state
 *       probe's view; exactly one LEADER across the three nodes;</li>
 *   <li>command words are case-insensitive ({@code ping} ≡ {@code PING}, {@code cluster info}
 *       ≡ {@code CLUSTER INFO});</li>
 *   <li>dead bootstrap → exit 1 with context + the bootstrap list on stderr;</li>
 *   <li>malformed invocations (missing {@code --servers}, unknown flag, bad {@code --timeout},
 *       unknown command, wrong arity, unparseable {@code EXPIRE} seconds, a {@code BENCH}
 *       without {@code --duration}, a one-shot {@code QUIT}) → exit 2;</li>
 *   <li>{@code BENCH} against the three nodes — exit 0, a {@code BenchReport}, zero
 *       abandoned writes, zero raw violations;</li>
 *   <li>REPL: PING/SET/GET/miss/ECHO/EXPIRE/DEL/FLUSHALL/INFO/CLUSTER/HELP/QUIT in one
 *       session — redis-style lines on stdout, an unknown command reported as
 *       {@code (error)} and the session continuing, exit 0, no prompt in the piped output.</li>
 * </ul>
 */
@Timeout(240)
class RedisCliMainTest {
    private static final int BASE_PORT = 42961;
    /**
     * The bootstrap list, LEADER FIRST (assigned once {@link #startCluster} has waited for
     * one). A fresh client's read path targets {@code --servers[0]} first — reads are
     * leader-committed (read-index by default, {@code design/READ-INDEX-SPEC.md}; a
     * non-leader answers NOT_LEADER and the client rotates), so the leader first makes
     * one-shot {@code GET} a direct hit; a follower-first list would simply take one
     * NOT_LEADER rotation hop before resolving the same committed value.
     */
    private static String servers;

    private static NodeMain[] cluster;

    static {
        // Force the slf4j binding to activate while System.out is still the original
        // console. logback.xml (src/main/resources) already targets stderr at INFO, so
        // this no longer matters — but if activation still happened inside a captured
        // window (our one-shot runs swap System.out), an appender bound to the swapped
        // stream would leak cluster log lines into the stream the D4 contract asserts
        // on. Belt-and-suspenders: activate here, where the streams are guaranteed
        // original.
        org.slf4j.LoggerFactory.getLogger(RedisCliMainTest.class).info("test bootstrap");
    }

    // Cluster lifecycle (in-JVM NodeMains, one shared cluster)

    @BeforeAll
    static void startCluster() throws Exception {
        cluster = new NodeMain[3];
        for (int i = 0; i < 3; i++) {
            final List<String> peers = new ArrayList<>();
            for (int j = 0; j < 3; j++) {
                if (j != i) {
                    peers.add("127.0.0.1:" + (BASE_PORT + j));
                }
            }
            cluster[i] = new NodeMain(NodeConfig.parse(List.of(
                    "--port", String.valueOf(BASE_PORT + i),
                    "--peers", String.join(",", peers),
                    "--id", "node-" + (BASE_PORT + i))));
            cluster[i].start();
        }
        final int leader = awaitLeader(Duration.ofSeconds(15));
        final StringBuilder sb = new StringBuilder("127.0.0.1:" + (BASE_PORT + leader));
        for (int i = 0; i < cluster.length; i++) {
            if (i != leader) {
                sb.append(",127.0.0.1:").append(BASE_PORT + i);
            }
        }
        servers = sb.toString();
    }

    @AfterAll
    static void stopCluster() {
        if (cluster != null) {
            for (int i = cluster.length - 1; i >= 0; i--) {
                if (cluster[i] != null) {
                    cluster[i].shutdown();
                }
            }
        }
    }

    /** @return the index of the node reporting leadership */
    private static int awaitLeader(Duration deadline) throws InterruptedException {
        final long limit = System.nanoTime() + deadline.toNanos();
        while (System.nanoTime() < limit) {
            for (int i = 0; i < cluster.length; i++) {
                if (cluster[i] != null && cluster[i].isLeader()) {
                    return i;
                }
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
        fail("no node reported leadership within " + deadline);
        throw new IllegalStateException("unreachable — fail() already aborted");
    }

    // One-shot (in-process): the scripting contract — stdout data only, exit 0/1/2/3

    @Test
    void oneShotJourney() {
        // SET → (status) OK; GET hit → the bare value (the "value" field, redis-style)
        Result set = run("--servers", servers, "SET", "cli-k", "hello");
        assertEquals(0, set.exit, () -> "SET exit " + set.exit + "; stderr: " + set.stderr);
        assertEquals("(status) OK\n", set.stdout, "expected exactly '(status) OK' on stdout");

        Result get = run("--servers", servers, "GET", "cli-k");
        assertEquals(0, get.exit, () -> "GET exit " + get.exit + "; stderr: " + get.stderr);
        assertEquals("hello\n", get.stdout, "expected the bare value on stdout; was: " + get.stdout);

        // GET miss → (nil) on stdout, exit 3 (the D4 contract, redis-styled)
        Result miss = run("--servers", servers, "GET", "cli-absent");
        assertEquals(3, miss.exit, () -> "expected exit 3, was " + miss.exit + "; stderr: " + miss.stderr);
        assertEquals("(nil)\n", miss.stdout, "expected exactly '(nil)' on stdout; was: " + miss.stdout);

        // PING → (status) PONG
        Result ping = run("--servers", servers, "PING");
        assertEquals(0, ping.exit, () -> "PING exit " + ping.exit + "; stderr: " + ping.stderr);
        assertEquals("(status) PONG\n", ping.stdout);

        // ECHO is client-side: joins the arguments, no network
        Result echo = run("--servers", servers, "ECHO", "hello", "world");
        assertEquals(0, echo.exit, () -> "ECHO exit " + echo.exit + "; stderr: " + echo.stderr);
        assertEquals("hello world\n", echo.stdout);

        // EXPIRE k 2 → OK; served inside the TTL; absent ~2.5 s later
        Result expire = run("--servers", servers, "SET", "cli-ttl", "ttl-value");
        assertEquals(0, expire.exit, () -> "SET cli-ttl; stderr: " + expire.stderr);
        Result ttl = run("--servers", servers, "EXPIRE", "cli-ttl", "2");
        assertEquals(0, ttl.exit, () -> "EXPIRE exit " + ttl.exit + "; stderr: " + ttl.stderr);
        assertEquals("(status) OK\n", ttl.stdout);
        assertEquals(0, run("--servers", servers, "GET", "cli-ttl").exit,
                "key must still be served within its TTL");
        try {
            TimeUnit.MILLISECONDS.sleep(2_500);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        Result gone = run("--servers", servers, "GET", "cli-ttl");
        assertEquals(3, gone.exit, () -> "key must be absent after its TTL; stderr: " + gone.stderr);

        // DEL → OK, then the key is absent
        Result del = run("--servers", servers, "DEL", "cli-k");
        assertEquals(0, del.exit, () -> "DEL exit " + del.exit + "; stderr: " + del.stderr);
        assertEquals("(status) OK\n", del.stdout);
        assertEquals(3, run("--servers", servers, "GET", "cli-k").exit,
                "key must be absent after DEL");

        // PERSIST → OK, and the key then outlives its former TTL
        Result persistSet = run("--servers", servers, "SET", "cli-persist", "persist-value");
        assertEquals(0, persistSet.exit, () -> "SET cli-persist; stderr: " + persistSet.stderr);
        Result persistExpire = run("--servers", servers, "EXPIRE", "cli-persist", "2");
        assertEquals(0, persistExpire.exit, () -> "EXPIRE cli-persist; stderr: " + persistExpire.stderr);
        Result persist = run("--servers", servers, "PERSIST", "cli-persist");
        assertEquals(0, persist.exit, () -> "PERSIST exit " + persist.exit + "; stderr: " + persist.stderr);
        assertEquals("(status) OK\n", persist.stdout);
        try {
            TimeUnit.MILLISECONDS.sleep(2_500);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        Result survived = run("--servers", servers, "GET", "cli-persist");
        assertEquals(0, survived.exit,
                () -> "persisted key must survive its former TTL; stderr: " + survived.stderr);
        assertEquals("persist-value\n", survived.stdout);

        // TTL/PTTL/EXISTS: server-computed against the leader's clock
        Result ttlSet = run("--servers", servers, "SET", "cli-ttlq", "ttlq-value");
        assertEquals(0, ttlSet.exit, () -> "SET cli-ttlq; stderr: " + ttlSet.stderr);
        assertEquals("(integer) -1\n", run("--servers", servers, "TTL", "cli-ttlq").stdout,
                "a fresh key has no TTL");
        Result ttlExpire = run("--servers", servers, "EXPIRE", "cli-ttlq", "30");
        assertEquals(0, ttlExpire.exit, () -> "EXPIRE cli-ttlq; stderr: " + ttlExpire.stderr);
        Result ttlQuery = run("--servers", servers, "TTL", "cli-ttlq");
        assertEquals(0, ttlQuery.exit, () -> "TTL exit " + ttlQuery.exit + "; stderr: " + ttlQuery.stderr);
        final long ttlSeconds = Long.parseLong(ttlQuery.stdout.replace("(integer) ", "").trim());
        assertTrue(ttlSeconds >= 29 && ttlSeconds <= 30, "TTL just after EXPIRE 30 must be 29..30, was " + ttlSeconds);
        Result pttl = run("--servers", servers, "PTTL", "cli-ttlq");
        final long pttlMillis = Long.parseLong(pttl.stdout.replace("(integer) ", "").trim());
        assertTrue(pttlMillis >= 29_000 && pttlMillis <= 30_000,
                "PTTL just after EXPIRE 30 must be 29000..30000, was " + pttlMillis);
        assertEquals("(integer) 1\n", run("--servers", servers, "EXISTS", "cli-ttlq").stdout);
        assertEquals("(integer) 0\n", run("--servers", servers, "EXISTS", "cli-absent-ttl").stdout);
        assertEquals("(integer) -2\n", run("--servers", servers, "TTL", "cli-absent-ttl").stdout);

        // KEYS/SCAN: sorted glob enumeration, paged by opaque cursor
        for (final String key : List.of("cli-scan-a", "cli-scan-b", "cli-scan-c")) {
            assertEquals(0, run("--servers", servers, "SET", key, "v").exit, "SET " + key);
        }
        Result keys = run("--servers", servers, "KEYS", "cli-scan-*");
        assertEquals(0, keys.exit, () -> "KEYS exit " + keys.exit + "; stderr: " + keys.stderr);
        assertEquals("cli-scan-a\ncli-scan-b\ncli-scan-c\n", keys.stdout);
        Result scanFirst = run("--servers", servers, "SCAN", "0", "MATCH", "cli-scan-*", "COUNT", "2");
        assertEquals(0, scanFirst.exit, () -> "SCAN exit " + scanFirst.exit + "; stderr: " + scanFirst.stderr);
        assertEquals("cursor: 2\ncli-scan-a\ncli-scan-b\n", scanFirst.stdout);
        Result scanLast = run("--servers", servers, "SCAN", "2", "MATCH", "cli-scan-*", "COUNT", "2");
        assertEquals("cursor: 0\ncli-scan-c\n", scanLast.stdout);
        assertEquals("(empty array)\n", run("--servers", servers, "KEYS", "cli-nothing-*").stdout);

        // HELP lists the surface
        Result help = run("--servers", servers, "HELP");
        assertEquals(0, help.exit, () -> "HELP exit " + help.exit + "; stderr: " + help.stderr);
        for (final String expected : List.of("PING", "ECHO", "SET", "GET", "DEL", "EXPIRE", "PERSIST",
                "TTL", "PTTL", "EXISTS", "KEYS", "SCAN", "FLUSHALL",
                "INFO", "CLUSTER INFO", "CLUSTER NODES", "BENCH", "HELP", "QUIT / EXIT")) {
            assertTrue(help.stdout.contains(expected), "HELP must name '" + expected + "'; was: " + help.stdout);
        }
    }

    @Test
    void oneShotFlushAllClearsEverythingAndPostFlushPutSurvives() {
        // FLUSHALL (design/FLUSHALL.md §6): the reply implies majority-commit and
        // leader-local apply — every key is gone by the time it prints, and a put after
        // the flush then lands normally.
        final Result set1 = run("--servers", servers, "SET", "flush-k1", "v1");
        assertEquals(0, set1.exit, () -> "SET flush-k1; stderr: " + set1.stderr);
        final Result set2 = run("--servers", servers, "SET", "flush-k2", "v2");
        assertEquals(0, set2.exit, () -> "SET flush-k2; stderr: " + set2.stderr);
        assertEquals("v1\n", run("--servers", servers, "GET", "flush-k1").stdout, "Setup: flush-k1 present");
        assertEquals("v2\n", run("--servers", servers, "GET", "flush-k2").stdout, "Setup: flush-k2 present");

        final Result flush = run("--servers", servers, "FLUSHALL");
        assertEquals(0, flush.exit, () -> "FLUSHALL exit " + flush.exit + "; stderr: " + flush.stderr);
        assertEquals("(status) OK\n", flush.stdout, "expected exactly '(status) OK' on stdout");

        final Result gone1 = run("--servers", servers, "GET", "flush-k1");
        assertEquals(3, gone1.exit, () -> "flush-k1 must be gone after FLUSHALL; stderr: " + gone1.stderr);
        assertEquals("(nil)\n", gone1.stdout, "expected exactly '(nil)' on stdout; was: " + gone1.stdout);
        final Result gone2 = run("--servers", servers, "GET", "flush-k2");
        assertEquals(3, gone2.exit, () -> "flush-k2 must be gone after FLUSHALL; stderr: " + gone2.stderr);

        final Result set3 = run("--servers", servers, "SET", "flush-k1", "post-flush");
        assertEquals(0, set3.exit, () -> "SET after FLUSHALL; stderr: " + set3.stderr);
        final Result represent = run("--servers", servers, "GET", "flush-k1");
        assertEquals("post-flush\n", represent.stdout,
                "the put after the flush must survive; was: " + represent.stdout);
    }

    @Test
    void commandWordsAreCaseInsensitive() {
        // redis parity: `ping` ≡ `PING`, `cluster info` ≡ `CLUSTER INFO`
        Result ping = run("--servers", servers, "ping");
        assertEquals(0, ping.exit, () -> "ping exit " + ping.exit + "; stderr: " + ping.stderr);
        assertEquals("(status) PONG\n", ping.stdout);

        Result cluster = run("--servers", servers, "cluster", "info");
        assertEquals(0, cluster.exit, () -> "cluster info exit " + cluster.exit + "; stderr: " + cluster.stderr);
        assertTrue(cluster.stdout.contains("cluster_known_nodes: 3"),
                "expected the three-node cluster summary; was: " + cluster.stdout);
    }

    @Test
    void infoRendersTheProbedNodesView() {
        final Result info = run("--servers", servers, "INFO");
        assertEquals(0, info.exit, () -> "INFO exit " + info.exit + "; stderr: " + info.stderr);
        final String[] lines = info.stdout.stripTrailing().split("\n");
        assertEquals("# node", lines[0], "INFO must open with its # section; was: " + info.stdout);
        assertTrue(info.stdout.contains("state: LEADER") || info.stdout.contains("state: FOLLOWER")
                        || info.stdout.contains("state: CANDIDATE"),
                "expected a raft state; was: " + info.stdout);
        assertTrue(info.stdout.contains("term: "), "expected a term line; was: " + info.stdout);
        assertTrue(info.stdout.contains("cluster_size: 3"),
                "the node must report all three cluster members; was: " + info.stdout);
        final String clusterLine = firstLineStartingWith(info.stdout, "cluster: ");
        for (int i = 0; i < 3; i++) {
            assertTrue(clusterLine.contains("127.0.0.1:" + (BASE_PORT + i)),
                    "the cluster view must name 127.0.0.1:" + (BASE_PORT + i) + "; was: " + clusterLine);
        }
    }

    @Test
    void clusterInfoAndNodesDescribeTheThreeNodeCluster() {
        final Result summary = run("--servers", servers, "CLUSTER", "INFO");
        assertEquals(0, summary.exit, () -> "CLUSTER INFO exit " + summary.exit + "; stderr: " + summary.stderr);
        assertTrue(summary.stdout.contains("cluster_known_nodes: 3"), "was: " + summary.stdout);
        assertTrue(summary.stdout.contains("cluster_state: ok"),
                "a healthy cluster reports ok; was: " + summary.stdout);
        final String leaderLine = firstLineStartingWith(summary.stdout, "cluster_leader: ");
        assertTrue(leaderLine.matches("cluster_leader: 127\\.0\\.0\\.1:4296[123] \\(term \\d+\\)"),
                "expected the leader's address + term; was: " + leaderLine);

        final Result nodes = run("--servers", servers, "CLUSTER", "NODES");
        assertEquals(0, nodes.exit, () -> "CLUSTER NODES exit " + nodes.exit + "; stderr: " + nodes.stderr);
        final String[] lines = nodes.stdout.stripTrailing().split("\n");
        assertEquals(3, lines.length, "one line per known node; was: " + nodes.stdout);
        final List<String> leaders = new ArrayList<>();
        for (final String line : lines) {
            final String address = line.split(" ")[0];
            assertTrue(address.startsWith("127.0.0.1:4296"), "each line starts with its address; was: " + line);
            assertTrue(line.contains("term="), "each line carries the term; was: " + line);
            if (line.contains(" LEADER ")) {
                leaders.add(address);
            }
        }
        assertEquals(1, leaders.size(), "exactly one leader across the cluster; was: " + nodes.stdout);
    }

    @Test
    void dedupeMembersCollapsesTwoSpellingsOfOneNode() {
        // The compose host-REPL bug: the SAME physical member reached under two spellings —
        // the published-port bootstrap (127.0.0.1:9101) and the node's advertised identity
        // (node1:9101). Both answers carry the node's self-identity, so they are ONE known
        // node, not two; counting them as two inflated cluster_known_nodes to 6 and
        // double-counted the leader, flipping a healthy cluster to cluster_state: fail.
        final List<RedisCliMain.Probe> probes = List.of(
                new RedisCliMain.Probe(new NodeAddress("127.0.0.1:9101"),
                        Optional.of(stateReply("node1:9101", NodeStates.LEADER))),
                new RedisCliMain.Probe(new NodeAddress("node1:9101"),
                        Optional.of(stateReply("node1:9101", NodeStates.LEADER))),
                new RedisCliMain.Probe(new NodeAddress("node2:9102"),
                        Optional.of(stateReply("node2:9102", NodeStates.FOLLOWER))));

        final List<RedisCliMain.Probe> members = RedisCliMain.dedupeMembers(probes);
        assertEquals(2, members.size(),
                "two spellings of one member must collapse to one known node; was: " + members);
        final List<String> identities = members.stream()
                .map(p -> RedisCliMain.memberKey(p.state().get()))
                .toList();
        assertEquals(List.of("node1:9101", "node2:9102"), identities,
                "the surviving members are the distinct self-identities; was: " + identities);
    }

    @Test
    void dedupeMembersKeepsAnUnreachableMemberOnce() {
        // A probe that never answers has no self-identity to collapse against, so it is
        // kept under its dialed address — still reported, but exactly once.
        final List<RedisCliMain.Probe> probes = List.of(
                new RedisCliMain.Probe(new NodeAddress("127.0.0.1:9101"),
                        Optional.of(stateReply("node1:9101", NodeStates.LEADER))),
                new RedisCliMain.Probe(new NodeAddress("127.0.0.1:9199"), Optional.empty()));

        final List<RedisCliMain.Probe> members = RedisCliMain.dedupeMembers(probes);
        assertEquals(2, members.size(),
                "an unreachable member is still reported, once; was: " + members);
    }

    @Test
    void dedupeMembersCollapsesTwoSpellingsOfAStoppedMember() {
        // The compose stop-node case: node1 is DOWN, so it cannot report its own identity.
        // It is probed under TWO spellings — the bootstrap spelling (127.0.0.1:9101) and the
        // advertised spelling (node1:9101) that a live peer's cluster view names it by.
        // Both spellings must collapse to ONE known node, reported under the canonical name
        // the cluster itself uses, not double-counted.
        final List<RedisCliMain.Probe> probes = List.of(
                new RedisCliMain.Probe(new NodeAddress("127.0.0.1:9101"), Optional.empty()),
                new RedisCliMain.Probe(new NodeAddress("node2:9102"),
                        Optional.of(stateReplyWithView("node2:9102", NodeStates.LEADER,
                                List.of("node1:9101", "node2:9102")))),
                new RedisCliMain.Probe(new NodeAddress("node1:9101"), Optional.empty()));

        final List<RedisCliMain.Probe> members = RedisCliMain.dedupeMembers(probes);
        assertEquals(2, members.size(),
                "two spellings of one stopped member must collapse to one known node; was: " + members);
        final List<String> addresses = members.stream().map(p -> p.address().getAddress()).toList();
        assertTrue(addresses.contains("node1:9101"),
                "the stopped member is reported under its canonical name; was: " + addresses);
        assertEquals(1, count(addresses.toString(), "9101"),
                "node1 appears exactly once; was: " + addresses);
    }

    private static StateResponse stateReply(String selfIdentity, NodeStates state) {
        return new StateResponse(new Request(), "id", new NodeAddress(selfIdentity), state, 1,
                new TermIndex(1, 0), new TermIndex(1, 0), List.of(new NodeAddress(selfIdentity)));
    }

    private static StateResponse stateReplyWithView(String selfIdentity, NodeStates state, List<String> clusterView) {
        return new StateResponse(new Request(), "id", new NodeAddress(selfIdentity), state, 1,
                new TermIndex(1, 0), new TermIndex(1, 0),
                clusterView.stream().map(NodeAddress::new).toList());
    }

    private static RedisCliMain.Probe reachable(String address, NodeStates state) {
        return new RedisCliMain.Probe(new NodeAddress(address), Optional.of(stateReply(address, state)));
    }

    private static RedisCliMain.Probe down(String address) {
        return new RedisCliMain.Probe(new NodeAddress(address), Optional.empty());
    }

    private static String clusterStateLine(List<String> info) {
        return info.stream().filter(l -> l.startsWith("cluster_state: ")).findFirst().orElse("<none>");
    }

    @Test
    void clusterInfoIsOkWhenExactlyOneLeader() {
        // A healthy 3-node cluster: one leader, two followers, all reachable.
        final List<RedisCliMain.Probe> probes = List.of(
                reachable("127.0.0.1:9101", NodeStates.LEADER),
                reachable("127.0.0.1:9102", NodeStates.FOLLOWER),
                reachable("127.0.0.1:9103", NodeStates.FOLLOWER));

        final List<String> info = RedisCliMain.renderClusterInfo(probes);
        assertEquals("cluster_state: ok", clusterStateLine(info), "was: " + info);
        assertTrue(info.contains("cluster_known_nodes: 3"), "was: " + info);
        assertEquals(1, count(info.toString(), "cluster_leader: "), "exactly one leader line; was: " + info);
    }

    @Test
    void clusterInfoIsElectingWhenNoLeaderButAQuorumIsUp() {
        // The post-full-restart window: all three nodes are up and answering, but the
        // election has not resolved yet — every node reports FOLLOWER (or CANDIDATE), none
        // reports LEADER. A quorum (2 of 3) is reachable, so a leader WILL be elected; this
        // is transient, NOT a failure. It must not be reported as `fail`.
        final List<RedisCliMain.Probe> probes = List.of(
                reachable("127.0.0.1:9101", NodeStates.FOLLOWER),
                reachable("127.0.0.1:9102", NodeStates.CANDIDATE),
                reachable("127.0.0.1:9103", NodeStates.FOLLOWER));

        final List<String> info = RedisCliMain.renderClusterInfo(probes);
        assertEquals("cluster_state: electing", clusterStateLine(info), "was: " + info);
        assertEquals(0, count(info.toString(), "cluster_leader: "), "no leader line yet; was: " + info);
    }

    @Test
    void clusterInfoIsElectingWhenTwoOfThreeAreUpWithNoLeader() {
        // One member is still down (unreachable), the other two are up but no leader yet.
        // 2 of 3 is a quorum, so the cluster can still elect — this is `electing`, not `fail`.
        final List<RedisCliMain.Probe> probes = List.of(
                down("127.0.0.1:9101"),
                reachable("127.0.0.1:9102", NodeStates.FOLLOWER),
                reachable("127.0.0.1:9103", NodeStates.CANDIDATE));

        final List<String> info = RedisCliMain.renderClusterInfo(probes);
        assertEquals("cluster_state: electing", clusterStateLine(info), "was: " + info);
    }

    @Test
    void clusterInfoIsFailWhenNoQuorumIsReachable() {
        // Only one of three members is reachable — no quorum, so the cluster CANNOT elect a
        // leader. No leader + no quorum is a genuine fault: `fail`.
        final List<RedisCliMain.Probe> probes = List.of(
                down("127.0.0.1:9101"),
                reachable("127.0.0.1:9102", NodeStates.FOLLOWER),
                down("127.0.0.1:9103"));

        final List<String> info = RedisCliMain.renderClusterInfo(probes);
        assertEquals("cluster_state: fail", clusterStateLine(info), "was: " + info);
    }

    @Test
    void clusterInfoIsFailOnSplitBrain() {
        // More than one leader reporting is a genuine fault regardless of quorum: `fail`.
        final List<RedisCliMain.Probe> probes = List.of(
                reachable("127.0.0.1:9101", NodeStates.LEADER),
                reachable("127.0.0.1:9102", NodeStates.LEADER),
                reachable("127.0.0.1:9103", NodeStates.FOLLOWER));

        final List<String> info = RedisCliMain.renderClusterInfo(probes);
        assertEquals("cluster_state: fail", clusterStateLine(info), "was: " + info);
        assertEquals(2, count(info.toString(), "cluster_leader: "), "two leader lines; was: " + info);
    }

    @Test
    void deadBootstrapExits1WithExceptionContext() {
        // Nothing listens on 127.0.0.1:9999 — the probe must fail (not hang), exit 1,
        // with the failure context and the bootstrap list on stderr.
        final Result ping = run("--servers", "127.0.0.1:9999", "PING");
        assertEquals(1, ping.exit, () -> "expected exit 1, was " + ping.exit
                + "; stdout: " + ping.stdout + "; stderr: " + ping.stderr);
        assertTrue(ping.stderr.contains("127.0.0.1:9999"),
                "expected the bootstrap list on stderr; was: " + ping.stderr);
        assertTrue(ping.stderr.contains("failed"),
                "expected the failure context on stderr; was: " + ping.stderr);
    }

    @Test
    void clusterWithADeadMemberStillReportsAHealthyCluster() {
        // Regression: a dead bootstrap member used to abort the WHOLE CLUSTER fan-out.
        // A dial can fail EAGERLY (the transport throws before a future exists), and that
        // throw escaped the per-node "report the gap, do not abstain" path — so one stopped
        // member turned a healthy 2-of-3 cluster into `command CLUSTER failed: Could not
        // connect to …` (rc=1). The contract is the opposite: an unreachable node is
        // rendered, not fatal, and the rest of the cluster is reported as-is.
        final String withDead = "127.0.0.1:9999," + servers; // one dead + all three healthy

        final Result summary = run("--servers", withDead, "CLUSTER", "INFO");
        assertEquals(0, summary.exit, () -> "CLUSTER INFO must not fail on a dead member; "
                + "stdout: " + summary.stdout + "; stderr: " + summary.stderr);
        assertTrue(summary.stdout.contains("cluster_known_nodes: 4"),
                "one dead + three healthy = four known nodes; was: " + summary.stdout);
        assertTrue(summary.stdout.contains("cluster_state: ok"),
                "a cluster with exactly one leader is healthy; was: " + summary.stdout);
        assertEquals(1, count(summary.stdout, "cluster_leader: "),
                "exactly one leader; was: " + summary.stdout);

        final Result nodes = run("--servers", withDead, "CLUSTER", "NODES");
        assertEquals(0, nodes.exit, () -> "CLUSTER NODES must not fail on a dead member; "
                + "stdout: " + nodes.stdout + "; stderr: " + nodes.stderr);
        final String[] lines = nodes.stdout.stripTrailing().split("\n");
        assertEquals(4, lines.length,
                "one line per known node, the dead one included; was: " + nodes.stdout);
        assertEquals(1, count(nodes.stdout, "(unreachable)"),
                "the dead member is reported unreachable, once; was: " + nodes.stdout);
    }

    @Test
    void configErrorsExit2() {
        final Result noServers = run("PING");
        assertEquals(2, noServers.exit, () -> "stderr: " + noServers.stderr);
        assertTrue(noServers.stderr.contains("--servers is required"), "stderr was: " + noServers.stderr);

        final Result unknownFlag = run("--bogus", "x", "PING");
        assertEquals(2, unknownFlag.exit, () -> "stderr: " + unknownFlag.stderr);
        assertTrue(unknownFlag.stderr.contains("unknown flag"), "stderr was: " + unknownFlag.stderr);

        final Result badTimeout = run("--servers", servers, "--timeout", "15s", "PING");
        assertEquals(2, badTimeout.exit, () -> "stderr: " + badTimeout.stderr);
        assertTrue(badTimeout.stderr.contains("ISO-8601"), "stderr was: " + badTimeout.stderr);

        final Result badServers = run("--servers", "nothostport", "PING");
        assertEquals(2, badServers.exit, () -> "stderr: " + badServers.stderr);

        final Result unknownCommand = run("--servers", servers, "FROBNICATE");
        assertEquals(2, unknownCommand.exit, () -> "stderr: " + unknownCommand.stderr);
        assertTrue(unknownCommand.stderr.contains("unknown command"), "stderr was: " + unknownCommand.stderr);

        final Result badArity = run("--servers", servers, "SET", "onlykey");
        assertEquals(2, badArity.exit, () -> "stderr: " + badArity.stderr);
        assertTrue(badArity.stderr.contains("SET needs"), "stderr was: " + badArity.stderr);

        final Result badSeconds = run("--servers", servers, "EXPIRE", "k", "abc");
        assertEquals(2, badSeconds.exit, () -> "stderr: " + badSeconds.stderr);
        assertTrue(badSeconds.stderr.contains("EXPIRE seconds must be an integer"),
                "stderr was: " + badSeconds.stderr);

        // FLUSHALL takes no arguments (the clear is cluster-wide; there is no per-key form)
        final Result flushArity = run("--servers", servers, "FLUSHALL", "somekey");
        assertEquals(2, flushArity.exit, () -> "stderr: " + flushArity.stderr);
        assertTrue(flushArity.stderr.contains("FLUSHALL takes no arguments"),
                "stderr was: " + flushArity.stderr);

        // BENCH delegates to the shared DriverOptions parser: --duration is required
        final Result benchNoDuration = run("--servers", servers, "BENCH");
        assertEquals(2, benchNoDuration.exit, () -> "stderr: " + benchNoDuration.stderr);

        // QUIT/EXIT are REPL-only verbs
        final Result quit = run("--servers", servers, "QUIT");
        assertEquals(2, quit.exit, () -> "stderr: " + quit.stderr);
        assertTrue(quit.stderr.contains("interactive session only"), "stderr was: " + quit.stderr);
    }

    @Test
    void benchSmokeAgainstTheCluster() {
        // The shared WorkloadDriver's own flags come after the command; --duration is
        // required by DriverOptions.fromFlags. On loopback no op may error through all
        // its attempts (abandoned=0) and no impossible value may be observed (rawViolations=0).
        final Result bench = run("--servers", servers, "BENCH",
                "--duration", "2", "--rate", "20", "--mix", "6:2:1:1", "--seed", "42");
        assertEquals(0, bench.exit, () -> "bench exit " + bench.exit
                + "; stdout: " + bench.stdout + "; stderr: " + bench.stderr);
        assertTrue(bench.stdout.contains("BenchReport"), "expected the report on stdout; was: " + bench.stdout);
        assertTrue(bench.stdout.contains("abandoned=0"), "expected zero abandoned writes; was: " + bench.stdout);
        assertTrue(bench.stdout.contains("rawViolations=0"), "expected zero raw violations; was: " + bench.stdout);
    }

    @Test
    void benchCtrlCMidRunExits130WithPartialReportAndTheClusterStaysQuorate() throws Exception {
        // Ctrl+C mid-BENCH (one-shot): the signal hook records the interrupt and wakes the
        // command thread; the driver unwinds (writers unblocked, bounded reap) and returns
        // its PARTIAL report; runBench maps the flag to the ERROR detail and runOneShot
        // exits 130 (128 + SIGINT) with the detail on stderr — never a data line on stdout,
        // and the cluster left quorate and answering.
        final List<String> command = new ArrayList<>(List.of(
                javaExe(), "-cp", buildClasspath(),
                "com.github.jocull.raftcache.RedisCliMain",
                "--servers", servers,
                "BENCH", "--duration", "60", "--rate", "20", "--mix", "6:2:1:1", "--seed", "42"));
        final Process process = new ProcessBuilder(command).redirectErrorStream(false).start();
        final StreamBox stdout = new StreamBox(process.getInputStream());
        final StreamBox stderr = new StreamBox(process.getErrorStream());

        // Let the run settle into its phase (preflight probe + ramp start are well under
        // this on loopback); 60 s of duration means it CANNOT finish before the interrupt.
        Thread.sleep(4000L);

        // A child that has exited but not yet been reaped by us is a ZOMBIE: isAlive()
        // still reads true and /proc/<pid> still exists, yet a signal to it fails with
        // ESRCH. The /proc/<pid>/stat state letter is the unambiguous discriminator:
        // Z = zombie (already dead), R/S/D = alive. Check it before delivering.
        final long pid = process.pid();
        final String state = procState(pid);
        if ("Z".equals(state) || "(gone)".equals(state)) {
            fail("the BENCH JVM exited before the interrupt (4 s in); procState=" + state
                    + "; stderr: " + stderr.text());
        }
        assertTrue(process.isAlive(),
                "the BENCH JVM must be mid-run at the interrupt; procState=" + state
                        + "; stderr so far: " + stderr.snapshot());

        // Ctrl+C: deliver a real SIGINT — exactly what a terminal sends to the foreground
        // process. (ProcessHandle#destroy is SIGTERM on Unix and would exercise the
        // JVM's fast-kill path, not our hook; the kill binary is the faithful carrier.)
        // Absolute path: no PATH-resolution ambiguity in the surefire-forked JVM.
        final Process kill = new ProcessBuilder("/usr/bin/kill", "-INT", String.valueOf(pid))
                .redirectErrorStream(true).start();
        final boolean killDone = kill.waitFor(5, TimeUnit.SECONDS);
        final String killOutput = new String(kill.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
        final int killRc = killDone ? kill.exitValue() : -1;
        if (!killDone) {
            kill.destroyForcibly();
        }
        assertEquals(0, killRc,
                "SIGINT delivery to the running BENCH JVM must succeed; pid=" + pid + "; procState=" + state
                        + "; kill output: [" + killOutput + "]; stderr so far: " + stderr.snapshot());

        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("the interrupted BENCH JVM did not exit within 30 s — the interrupt unwind hung");
        }
        final int exit = process.exitValue();
        final String out = stdout.text();
        final String err = stderr.text();
        assertEquals(130, exit,
                "an operator Ctrl+C must exit 130 (128 + SIGINT), not a fault code; "
                        + "exit " + exit + "; stdout: " + out + "; stderr: " + err);
        assertTrue(err.contains("BENCH interrupted (Ctrl+C)"),
                "the interrupt detail must ride stderr; was: " + err);
        assertTrue(err.contains("RunReport{"),
                "the partial run's report must ride the detail; was: " + err);
        assertFalse(out.contains("BenchReport"),
                "a partial run must not be reported as a completed data line on stdout; was: " + out);

        // The shared cluster is in this JVM: it must still be quorate and answering.
        final Result ping = run("--servers", servers, "PING");
        assertEquals(0, ping.exit, () -> "PING after the interrupted BENCH; stderr: " + ping.stderr);
        assertTrue(ping.stdout.contains("(status) PONG"),
                "the cluster must answer after the interrupt; stdout: " + ping.stdout);
    }

    // REPL (separate JVM, piped stdin): redis-style lines, survives failures, exits 0

    @Test
    void replSessionSurvivesFailuresAndExits0() throws Exception {
        final String script = String.join("\n",
                "PING",
                "SET greet hello-from-repl",
                "GET greet",
                "GET missing-key",
                "ECHO hello world",
                "EXPIRE greet 2",
                "DEL greet",
                "INFO",
                "CLUSTER NODES",
                "CLUSTER INFO",
                "HELP",
                "bogus-verb",      // a failed line — the session must continue past it
                "PING",            // … and answer again
                "QUIT");

        final Repl repl = replJvm(script);
        assertEquals(0, repl.exit,
                () -> "the REPL exits 0 even with a failed line; exit " + repl.exit + "; stdout: " + repl.stdout);

        // redis-style results, in script order
        assertTrue(repl.stdout.contains("(status) PONG"), "expected (status) PONG; was: " + repl.stdout);
        assertTrue(repl.stdout.contains("(status) OK"), "expected (status) OK; was: " + repl.stdout);
        assertTrue(repl.stdout.contains("hello-from-repl"), "expected the bare value; was: " + repl.stdout);
        assertTrue(repl.stdout.contains("(nil)"), "expected (nil) for the absent key; was: " + repl.stdout);
        assertTrue(repl.stdout.contains("hello world"), "expected the echo; was: " + repl.stdout);
        assertTrue(repl.stdout.contains("# node"), "expected the INFO section; was: " + repl.stdout);
        assertTrue(repl.stdout.contains("cluster_known_nodes: 3"), "expected the CLUSTER INFO summary; was: "
                + repl.stdout);
        assertTrue(repl.stdout.contains(" LEADER "), "expected the leader in CLUSTER NODES; was: " + repl.stdout);
        assertTrue(repl.stdout.contains("Commands (command words are case-insensitive"),
                "expected the HELP list; was: " + repl.stdout);

        // the failed line is reported and the session continues (a later PING answers)
        final int errorLine = repl.stdout.indexOf("(error) unknown command: bogus-verb");
        assertTrue(errorLine >= 0, "expected an (error) line for the unknown command; was: " + repl.stdout);
        assertTrue(repl.stdout.lastIndexOf("(status) PONG") > errorLine,
                "the session must answer after a failed line; was: " + repl.stdout);

        // piped stdin has no System.console(): the prompt must not leak into the output
        assertFalse(repl.stdout.contains("127.0.0.1:" + BASE_PORT + ">"),
                "the prompt must not appear in piped output; was: " + repl.stdout);
    }

    @Test
    void replFlushAllClearsEverythingAndTheSessionContinues() throws Exception {
        // FLUSHALL in the REPL (design/FLUSHALL.md §6): the same Raft-committed clear,
        // redis-styled — (status) OK, the key reads (nil) after it, the post-flush put
        // survives, and the session goes on answering.
        final String script = String.join("\n",
                "SET repl-flush before-flush",
                "FLUSHALL",
                "GET repl-flush",
                "SET repl-flush after-flush",
                "GET repl-flush",
                "PING",
                "QUIT");

        final Repl repl = replJvm(script);
        assertEquals(0, repl.exit,
                () -> "the REPL exits 0 after a FLUSHALL; exit " + repl.exit + "; stdout: " + repl.stdout);

        // REPL contract: SET prints only "(status) OK" (the value is not echoed in
        // interactive mode), so the flush is the second OK and the GET after it reads (nil)
        final int nil = repl.stdout.indexOf("(nil)");
        final int after = repl.stdout.indexOf("after-flush");
        assertTrue(nil >= 0, "the GET after the flush must read (nil); was: " + repl.stdout);
        assertTrue(after > nil, "the post-flush SET/GET must land after the (nil); was: " + repl.stdout);
        assertTrue(count(repl.stdout, "(status) OK") >= 3,
                "expected the two SETs' and the FLUSHALL's (status) OK lines; was: " + repl.stdout);
        assertTrue(repl.stdout.lastIndexOf("(status) PONG") > after,
                "the session must answer after the post-flush exchange; was: " + repl.stdout);
    }

    // Helpers

    private static String firstLineStartingWith(String text, String prefix) {
        for (final String line : text.split("\n")) {
            if (line.startsWith(prefix)) {
                return line;
            }
        }
        fail("no line starting with '" + prefix + "' in: " + text);
        return null;
    }

    /** Number of (non-overlapping) occurrences of {@code needle} in {@code haystack}. */
    private static int count(String haystack, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = haystack.indexOf(needle, idx)) != -1) {
            count++;
            idx += needle.length();
        }
        return count;
    }

    /**
     * Runs {@link RedisCliMain#run(String...)} in-process with {@code System.out}/{@code
     * System.err} captured: the D4 contract is pinned on the captured streams — stdout is
     * the command's data only, context goes to stderr, the return value is the exit code.
     */
    private static Result run(String... argv) {
        final PrintStream realOut = System.out;
        final PrintStream realErr = System.err;
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(out, true, StandardCharsets.UTF_8));
            System.setErr(new PrintStream(err, true, StandardCharsets.UTF_8));
            try {
                final int exit = RedisCliMain.run(argv);
                return new Result(exit, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
            } finally {
                System.setOut(realOut);
                System.setErr(realErr);
            }
        } catch (RuntimeException e) {
            System.setOut(realOut);
            System.setErr(realErr);
            throw e;
        }
    }

    private record Result(int exit, String stdout, String stderr) {
    }

    /** Runs one REPL session in a fresh JVM with the given script piped to stdin. */
    private static Repl replJvm(String script) throws Exception {
        final List<String> command = new ArrayList<>(List.of(
                javaExe(), "-cp", buildClasspath(),
                "com.github.jocull.raftcache.RedisCliMain",
                "--servers", servers));
        final Process process = new ProcessBuilder(command).redirectErrorStream(false).start();
        final StreamBox stdout = new StreamBox(process.getInputStream());
        final StreamBox stderr = new StreamBox(process.getErrorStream());
        final OutputStream stdin = process.getOutputStream();
        stdin.write(script.getBytes(StandardCharsets.UTF_8));
        stdin.flush();
        stdin.close(); // EOF ends the session
        if (!process.waitFor(90, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("the REPL did not exit within 90 s");
        }
        return new Repl(process.exitValue(), stdout.text(), stderr.text());
    }

    private record Repl(int exit, String stdout, String stderr) {
    }

    // --- the same process-boundary machinery as ClientMainTest (surefire's
    // manifest-only booter jar carries the real classpath in its Class-Path) -------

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

    /** The /proc/<pid>/stat state letter (R/S/D/Z/T), or "(gone)" if no such process. */
    private static String procState(long pid) {
        try {
            final String line = Files.readString(Path.of("/proc/" + pid + "/stat"));
            final int close = line.lastIndexOf(')'); // comm may contain spaces/parens
            return close >= 0 && close + 2 <= line.length() ? line.substring(close + 2, close + 3) : "?";
        } catch (IOException gone) {
            return "(gone)";
        }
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

        /** Non-blocking: whatever the drain thread has buffered so far (pipe may still be open). */
        String snapshot() {
            return buffer.toString(StandardCharsets.UTF_8);
        }
    }
}
