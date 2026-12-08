package com.github.jocull.raftcache;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Test-scope out-of-process cluster harness for the {@code STRESS-CHAOS.md} §9 matrix:
 * drives <em>real OS processes</em> — one JVM per node ({@link NodeMain}), one-shot JVMs
 * for the workload ({@link ClientMain}) — over loopback TCP, exactly the shape
 * {@code bin/demo3nodes.sh} proves by hand.
 *
 * <p>Why this exists: the in-JVM S0–S6 scenarios ({@code lib/cache/StressScenario*Test})
 * share one JVM and one classloader; §9 asks for the same bars against separate
 * processes, where the interesting failure modes are the OS boundary itself (orphaned
 * sockets, port reuse after an unclean death, a restarted node rejoining from a live
 * quorum). {@code NodeMain}/{@code ClientMain} are the D-track entry points
 * ({@code REMOTE-CLIENT-D-PROCESS-BOUNDARY.md}); this class is only the glue — launch,
 * wait, verb, signal, read logs — so each scenario test can stay focused on its bars.
 *
 * <p>Launch/readiness/leader identification mirror {@code bin/demo3nodes.sh} step by step:
 * <ul>
 *   <li>node: {@code java -cp CP com.github.jocull.raftcache.NodeMain --port P --peers … --id node-P},
 *       stdout+stderr to {@code target/chaos-<scenario>/node-P-<n>.log};</li>
 *   <li>readiness: the first {@code put} exits 0 (0.5 s poll, deadline — the demo's rule);</li>
 *   <li>leader: the newest {@code Became leader of term T} / {@code node up: … state=LEADER}
 *       line across the node logs;</li>
 *   <li>client verbs: one {@code java -cp CP com.github.jocull.raftcache.ClientMain --servers …}
 *       JVM per invocation, rc/stdout/stderr captured into the forensic transcript.</li>
 * </ul>
 *
 * <p>Classpath for the spawned JVMs: the surefire fork's own {@code java.class.path}
 * (sanity-checked — it must resolve {@code NodeMain.class}), with the demo's §5.1
 * six-jar {@code ~/.m2} closure as the offline fallback, prefixed by {@code target/classes}.
 *
 * <p>Signals (the §6 seal family and H1's unclean death): {@link #sigterm(int)} = JVM
 * shutdown hook (the graceful path, {@code demo3nodes.sh}'s teardown),
 * {@link #kill9(int)} = {@code SIGKILL} (bypasses the hook — H1), {@link #stop(int)}/{@link #cont(int)}
 * = {@code SIGSTOP}/{@code SIGCONT} via the {@code kill(1)} binary (S3–S5, Linux-portable).
 *
 * <p>Every client invocation is appended to an immutable-on-read transcript; node logs
 * live under {@code target/chaos-<scenario>/}; and {@link OutProcessVerifier} writes
 * {@code target/chaos-dump-<scenario>.txt} on any bar miss — the same forensics contract
 * as the in-JVM {@code StressVerifier}.
 */
public final class ProcessCluster implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(ProcessCluster.class);

    /** The class the spawned JVMs must be able to load — the classpath sanity check. */
    private static final String NODE_MAIN_ENTRY = "com/github/jocull/raftcache/NodeMain.class";

    /** Log line head — {@code HH:mm:ss.SSS [thread] LEVEL logger - msg} (BasicConfigurator pattern). */
    private static final Pattern LINE_TS =
            Pattern.compile("^(\\d{2}):(\\d{2}):(\\d{2})\\.(\\d{3})\\b");

    /** The election-won line ({@code RaftNodeBehaviorCandidate}) — the one leadership transition log. */
    private static final Pattern BECAME_LEADER =
            Pattern.compile("\\b(\\S+) Became leader of term (\\d+) with \\d+/\\d+ votes");

    /** The settle-time report ({@code NodeMain}) — names the startup leader. */
    private static final Pattern NODE_UP_LEADER =
            Pattern.compile("node up: (\\S+)@\\S+ \\(state=LEADER, term (\\d+)\\)");

    // -- BenchReport line (ClientMain prints "BenchReport RunReport{…}") —
    //    shapes fixed by WorkloadDriver.RunReport.toString().
    private static final Pattern RESOLVED =
            Pattern.compile("resolved=put:(\\d+) get:(\\d+) delete:(\\d+) expire:(\\d+)");
    private static final Pattern ABANDONED = Pattern.compile("abandoned=(\\d+)");
    private static final Pattern RAW_VIOLATIONS = Pattern.compile("rawViolations=(\\d+)");
    private static final Pattern P50 = Pattern.compile("p50=([\\d.]+) ms");
    private static final Pattern P99 = Pattern.compile("p99=([\\d.]+) ms");
    private static final Pattern BENCH_REPORT_LINE = Pattern.compile("^BenchReport .*\\}$");

    // -- WorkloadDriver progress heartbeat (phase P4) — "WorkloadDriver: progress
    //    elapsedMs=… put=… get=N del=… exp=… abandoned=… rawViolations=…". The cumulative
    //    resolved-GET count is the P4 overlap signal; the line's log timestamp positions it.
    private static final Pattern PROGRESS_LINE = Pattern.compile("\\bprogress\\b .*\\bget=(\\d+)\\b");

    /** One node JVM: the live handle plus its forensics identity (the verifier's dump reads it). */
    public static final class NodeProc {
        final int port;
        final long pid;
        final Process process;
        final Path log;

        NodeProc(int port, long pid, Process process, Path log) {
            this.port = port;
            this.pid = pid;
            this.process = process;
            this.log = log;
        }
    }

    /** A captured one-shot {@code ClientMain} invocation (the forensic transcript row). */
    public record ClientInvocation(String tag, int rc, long elapsedMs, boolean hardTimeout,
                                   String stdout, String stderr) {
        public boolean ok() {
            return rc == 0;
        }
    }

    /** Parsed {@code BenchReport} (the run's own bars: abandoned / rawViolations / resolved). */
    public record BenchReport(long resolvedPut, long resolvedGet, long resolvedDelete, long resolvedExpire,
                              long abandoned, long rawViolations, double p50Ms, double p99Ms, String line) {
        public long resolvedTotal() {
            return resolvedPut + resolvedGet + resolvedDelete + resolvedExpire;
        }
    }

    /** One leadership acquisition, in log time (ms since local midnight — time-only stamps). */
    public record LeaderEvent(long tsMs, int port, String nodeId, int term, String raw) { }

    /**
     * A {@code get} outcome. Exactly one of the three states holds:
     * {@code ok} (exit 0, {@code payload} = the raw rendered value line — compare it against
     * {@link ClientMain#renderValue(byte[])} of the expected bytes), {@code absent} (exit 3,
     * a live node answered "no such key"), or {@code hardFailure} (exit 1/2 or a hang —
     * retryable; the node may be dead). Never throws: chaos probes must branch on the
     * outcome, not on exceptions.
     */
    public record GetResult(boolean ok, boolean absent, boolean hardFailure, String payload, int rc) { }

    private final String scenario;
    private final List<Integer> ports;
    private final Path dir;
    private final String javaExe;
    private final String classpath;
    private final String serversCsv;

    /** Live node per port (the most recent instance). */
    private final Map<Integer, NodeProc> live = new LinkedHashMap<>();
    /** Every node instance ever started (forensics — a restarted victim keeps its first corpse). */
    private final List<NodeProc> instances = new CopyOnWriteArrayList<>();
    /** Per-port instance counter for the log file names. */
    private final Map<Integer, Integer> seq = new ConcurrentHashMap<>();

    /** The captured one-shot client invocations, in order. */
    private final List<ClientInvocation> transcript = new CopyOnWriteArrayList<>();

    /**
     * @param scenario the §6 scenario name — {@code target/chaos-<scenario>/} holds the node
     *                 logs and {@link OutProcessVerifier} writes {@code target/chaos-dump-<scenario>.txt}
     * @param ports    the cluster's fixed ports (reserved per scenario, e.g. 9301–9303 for the §9 matrix)
     */
    public ProcessCluster(String scenario, int... ports) {
        if (ports.length == 0) {
            throw new IllegalArgumentException("at least one port");
        }
        this.scenario = scenario;
        final List<Integer> portsList = new ArrayList<>(ports.length);
        for (int p : ports) {
            portsList.add(p);
        }
        this.ports = List.copyOf(portsList);
        this.dir = Path.of("target", "chaos-" + scenario);
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new IllegalStateException(scenario + ": cannot create " + dir, e);
        }
        this.javaExe = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        if (!Files.isExecutable(Path.of(javaExe))) {
            throw new IllegalStateException(scenario + ": no java executable at " + javaExe);
        }
        this.classpath = resolveClasspath(scenario);
        this.serversCsv = this.ports.stream().map(p -> "127.0.0.1:" + p).collect(Collectors.joining(","));
    }

    /**
     * An N-node cluster on the consecutive ports {@code portBase}…{@code portBase+N-1}
     * (phase P6 — the matrix default is N=3 on 9301–9303, the opt-in leg N=5).
     */
    public static ProcessCluster ofNodeCount(String scenario, int portBase, int n) {
        if (n < 2) {
            throw new IllegalArgumentException("a raft cluster needs at least 2 nodes, got " + n);
        }
        final int[] ports = new int[n];
        for (int i = 0; i < n; i++) {
            ports[i] = portBase + i;
        }
        return new ProcessCluster(scenario, ports);
    }

    public String scenario() {
        return scenario;
    }

    /** The cluster's fixed ports in start order — N-node runs (P6) iterate this. */
    public List<Integer> ports() {
        return ports;
    }

    /** The node-log / scratch directory ({@code target/chaos-<scenario>/}). */
    public Path dir() {
        return dir;
    }

    // -----------------------------------------------------------------------
    // Classpath — the spawned JVMs must see NodeMain + ClientMain + their runtime closure
    // -----------------------------------------------------------------------

    private static String resolveClasspath(String scenario) {
        final String cp = System.getProperty("java.class.path");
        if (cp != null && classpathResolves(cp, NODE_MAIN_ENTRY)) {
            return cp;
        }
        // The demo's §5.1 offline fallback: the complete src/main runtime closure, hardcoded,
        // under this machine's local repository — plus the four modules' target/classes
        // (the working directory is raftcache-server, so the sibling modules are ../…).
        final String home = System.getProperty("user.home");
        final List<String> jars = List.of(
                "ch/qos/logback/logback-classic/1.2.3/logback-classic-1.2.3.jar",
                "ch/qos/logback/logback-core/1.2.3/logback-core-1.2.3.jar",
                "org/slf4j/slf4j-api/1.7.30/slf4j-api-1.7.30.jar",
                "org/apache/commons/commons-lang3/3.12.0/commons-lang3-3.12.0.jar",
                "com/google/protobuf/protobuf-java/4.35.0/protobuf-java-4.35.0.jar",
                "commons-codec/commons-codec/1.15/commons-codec-1.15.jar");
        for (String jar : jars) {
            final Path p = Path.of(home, ".m2", "repository", jar);
            if (!Files.isRegularFile(p)) {
                throw new IllegalStateException(scenario + ": the surefire classpath does not resolve "
                        + NODE_MAIN_ENTRY + " and the §5.1 fallback jar is missing: " + p
                        + " — run the gate as `mvn -o -B test` from the repository root");
            }
        }
        LOGGER.warn("{}: surefire classpath unusable for spawned JVMs — using the §5.1 six-jar closure", scenario);
        final String classes = String.join(File.pathSeparator,
                "target/classes",
                "../raftcache-core/target/classes",
                "../raftcache-client/target/classes",
                "../raftcache-cli/target/classes");
        return classes + File.pathSeparator + jars.stream().map(j -> Path.of(home, ".m2", "repository", j).toString())
                .collect(Collectors.joining(File.pathSeparator));
    }

    private static boolean classpathResolves(String cp, String className) {
        for (String entry : cp.split(File.pathSeparator)) {
            if (entry.isEmpty()) {
                continue;
            }
            final Path p = Path.of(entry);
            if (Files.isDirectory(p)) {
                if (Files.exists(p.resolve(className))) {
                    return true;
                }
            } else if (entry.endsWith(".jar") && Files.isRegularFile(p)) {
                try (JarFile jar = new JarFile(p.toFile())) {
                    if (jar.getEntry(className) != null) {
                        return true;
                    }
                } catch (IOException ignored) {
                    // unreadable jar — not the one we need
                }
            }
        }
        return false;
    }

    // -----------------------------------------------------------------------
    // Node lifecycle
    // -----------------------------------------------------------------------

    /**
     * Starts (or re-starts, after a death) the node on {@code port} with the same fixed
     * identity and peers — H1's restart and the S-scenario rejoins. The log goes to a
     * new per-instance file ({@code node-P-2.log} …) so the corpse and the rebirth are both
     * in the forensics.
     */
    public NodeProc startNode(int port) {
        final String peers = ports.stream()
                .filter(p -> p != port)
                .map(p -> "127.0.0.1:" + p)
                .collect(Collectors.joining(","));
        final int n = seq.merge(port, 1, Integer::sum);
        final Path log = dir.resolve("node-" + port + "-" + n + ".log");
        final List<String> cmd = List.of(javaExe,
                // Test-harness opt-in (default OFF in production): defer node.start() until
                // this node's topology names every peer, so the first election never sees a
                // 1-of-1 self-majority — the split-brain startup window (a node that starts
                // before its peers connect self-elects a lone leader, then its peers form a
                // second quorum around it). See NodeMain.awaitPeersInTopology().
                "-Dnode.awaitPeersBeforeStart=true",
                "-cp", classpath,
                "com.github.jocull.raftcache.NodeMain",
                "--port", String.valueOf(port), "--peers", peers, "--id", "node-" + port);
        try {
            final Process process = new ProcessBuilder(cmd)
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.to(log.toFile()))
                    .start();
            final NodeProc node = new NodeProc(port, process.pid(), process, log);
            instances.add(node);
            live.put(port, node);
            LOGGER.info("{}: started node-{} (pid {}, instance {}, log {})", scenario, port, node.pid, n, log);
            return node;
        } catch (IOException e) {
            throw new AssertionError(scenario + ": could not launch NodeMain on port " + port + ": " + e, e);
        }
    }

    /** All N nodes up — the scenarios' bring-up. */
    public void startAll() {
        ports.forEach(this::startNode);
    }

    /**
     * Readiness the demo's way: the first {@code put} resolves (a write needs a leader and a
     * quorum — the strongest "the cluster is actually serving" signal).
     *
     * @throws AssertionError if no write resolves within the deadline (node log tails included)
     */
    public void awaitReady(long deadlineSeconds) {
        final long deadline = System.nanoTime() + deadlineSeconds * 1_000_000_000L;
        while (true) {
            final ClientInvocation inv = runClient("readiness", "put", "readiness", "ping");
            if (inv.ok()) {
                LOGGER.info("{}: cluster ready (first put accepted)", scenario);
                return;
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(scenario + ": cluster not ready within " + deadlineSeconds
                        + " s (readiness put rc=" + inv.rc() + "; stderr: " + inv.stderr() + ")\n"
                        + nodeLogTails(15));
            }
            sleepMillis(500);
        }
    }

    public boolean isAlive(int port) {
        final NodeProc n = live.get(port);
        return n != null && n.process.isAlive();
    }

    /**
     * Waits for the node's JVM to actually exit (after a {@code kill} — SIGKILL is near-instant
     * but the wait makes the state explicit, and a still-alive "killed" node is a harness fault,
     * not a scenario outcome).
     *
     * @return {@code true} when the process exited within the deadline
     */
    public boolean awaitDeath(int port, long deadlineSeconds) {
        final NodeProc n = live.get(port);
        if (n == null || !n.process.isAlive()) {
            return true;
        }
        try {
            return n.process.waitFor(deadlineSeconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** Graceful: JVM shutdown hook (the demo's teardown, {@code kill(2)}). */
    public void sigterm(int port) {
        requireLive(port).process.destroy();
    }

    /** Unclean: {@code SIGKILL} — bypasses the shutdown hook (H1's death mode). */
    public void kill9(int port) {
        requireLive(port).process.destroyForcibly();
    }

    /**
     * Seal evidence (S3–S5): is the node's OS process in the <em>stopped</em> state
     * (Linux state {@code T} in {@code /proc/<pid>/stat})? This is the harness's
     * "the seal action fired" witness — the kernel state bit, not the node's log.
     * The state char is parsed after the <em>last</em> {@code )} of the comm field,
     * so a parenthesized comm can't break the parse.
     *
     * @return {@code true} only when the live process entry exists and its state is
     *         {@code T}; false for a dead, unknown, or readable-but-runnable process
     */
    public boolean isStopped(int port) {
        final NodeProc n = live.get(port);
        if (n == null || !n.process.isAlive()) {
            return false;
        }
        try {
            final String stat = new String(
                    Files.readAllBytes(Path.of("/proc", String.valueOf(n.pid), "stat")),
                    StandardCharsets.UTF_8);
            final int closeParen = stat.lastIndexOf(')');
            if (closeParen < 0 || closeParen + 2 >= stat.length()) {
                return false;
            }
            return stat.charAt(closeParen + 2) == 'T';
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Polling variant of {@link #isStopped}: {@code SIGSTOP}/{@code SIGCONT} cannot be lost,
     * but there is a kernel scheduling window between {@code kill} returning rc=0 and the
     * target's state bit actually flipping — a single probe inside that window is a spurious
     * miss. Poll (50 ms) until the state is visible or the budget is spent.
     *
     * @param port       the sealed/unsealed node
     * @param deadlineMs the poll budget (generous for the state transition, small enough
     *                   that a genuine seal/restore failure is still a fast bar miss)
     * @return {@code true} only when the process is in the {@code T} state within the budget
     */
    public boolean awaitStopped(int port, long deadlineMs) {
        final long deadline = System.currentTimeMillis() + deadlineMs;
        for (;;) {
            if (isStopped(port)) {
                return true;
            }
            if (System.currentTimeMillis() >= deadline) {
                return false;
            }
            sleepMillis(50);
        }
    }

    /** Seal: {@code SIGSTOP} (S3–S5) — the whole JVM freezes mid-syscall, sockets stay open. */
    public void stop(int port) {
        signal(port, "-STOP");
    }

    /** Unseal: {@code SIGCONT} (S3–S5). */
    public void cont(int port) {
        signal(port, "-CONT");
    }

    private void signal(int port, String sig) {
        final NodeProc n = requireLive(port);
        try {
            final Process kill = new ProcessBuilder("kill", sig, String.valueOf(n.pid))
                    .redirectErrorStream(true)
                    .start();
            boolean done = false;
            try {
                done = kill.waitFor(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            final int rc = exitValueOrMinusOne(kill, done);
            if (!done || rc != 0) {
                throw new AssertionError(scenario + ": kill " + sig + " node-" + port
                        + " (pid " + n.pid + ") failed rc=" + rc);
            }
        } catch (IOException e) {
            throw new AssertionError(scenario + ": kill " + sig + " node-" + port + " unavailable: " + e, e);
        }
    }

    private NodeProc requireLive(int port) {
        final NodeProc n = live.get(port);
        if (n == null || !n.process.isAlive()) {
            throw new AssertionError(scenario + ": node-" + port + " is not running");
        }
        return n;
    }

    /**
     * Tears every live node down gracefully, then forces out any survivor — and reaps every
     * instance so no JVM leaks past the test. Idempotent.
     */
    public void teardown() {
        for (NodeProc n : new ArrayList<>(live.values())) {
            if (n.process.isAlive()) {
                n.process.destroy();
            }
        }
        for (NodeProc n : instances) {
            if (n.process.isAlive()) {
                boolean exited = false;
                try {
                    exited = n.process.waitFor(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (!exited) {
                    n.process.destroyForcibly();
                }
            }
        }
        LOGGER.info("{}: teardown complete ({} node instance(s))", scenario, instances.size());
    }

    @Override
    public void close() {
        teardown();
    }

    // -----------------------------------------------------------------------
    // One-shot ClientMain verbs — one JVM per invocation, captured into the transcript
    // -----------------------------------------------------------------------

    /**
     * Runs one one-shot {@code ClientMain} against the full bootstrap list. The hard cap
     * guarantees the test thread always regains control (§7's premise — a hung client
     * must fail CI, not freeze it); the process is force-killed and the row recorded
     * with {@code rc=-1, hardTimeout=true}.
     */
    public ClientInvocation runClient(String tag, String... args) {
        return runClient(serversCsv, 20, tag, args);
    }

    /**
     * A running one-shot {@code ClientMain} — the chaos actions fire at the cluster while the
     * bench is still flowing; {@link #join(int)} reaps it under the hard cap.
     */
    public final class ClientHandle {
        private final Process process;
        private final String tag;
        private final long t0 = System.nanoTime();
        private final StringBuilder out;
        private final StringBuilder err;
        private final Thread outPump;
        private final Thread errPump;
        private ClientInvocation joined;

        private ClientHandle(Process process, String tag, StringBuilder out, StringBuilder err,
                             Thread outPump, Thread errPump) {
            this.process = process;
            this.tag = tag;
            this.out = out;
            this.err = err;
            this.outPump = outPump;
            this.errPump = errPump;
        }

        /** The captured stdout so far (truncated) — the chaos-anchor polling window. */
        public String outSnapshot(int maxChars) {
            return cap(out, maxChars);
        }

        /** The captured stderr so far (truncated) — failure forensics. */
        public String errSnapshot(int maxChars) {
            return cap(err, maxChars);
        }

        /**
         * Waits for the process under the hard cap (§7 — a hung client fails CI, not freezes
         * it): on the cap the process is force-killed and the row is recorded with
         * {@code rc=-1, hardTimeout=true}. Idempotent.
         */
        public ClientInvocation join(int hardCapSeconds) {
            if (joined != null) {
                return joined;
            }
            boolean done;
            try {
                done = process.waitFor(hardCapSeconds, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
                throw new AssertionError(scenario + ": interrupted while waiting for client " + tag, e);
            }
            if (!done) {
                process.destroyForcibly();
                try {
                    process.waitFor(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            try {
                outPump.join(1000);
                errPump.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            closeQuietly(process.getInputStream());
            closeQuietly(process.getErrorStream());
            closeQuietly(process.getOutputStream());
            final int rc = exitValueOrMinusOne(process, done);
            final long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            joined = new ClientInvocation(tag, rc, elapsedMs, !done,
                    cap(out, 16_000), cap(err, 16_000));
            transcript.add(joined);
            LOGGER.info("{}: client [{}] rc={} in {} ms{}", scenario, tag, rc, elapsedMs, !done ? " (HARD TIMEOUT)" : "");
            return joined;
        }
    }

    /**
     * Launches a one-shot {@code ClientMain} against the full bootstrap list <em>without waiting</em>
     * — the bench the mid-run chaos actions fire at. The hard cap is applied at
     * {@link ClientHandle#join(int)}.
     */
    public ClientHandle startClient(String tag, String... args) {
        return startClientAt(serversCsv, tag, args);
    }

    /** {@link #startClient(String, String...)} with an explicit bootstrap list (the single-node reads' form). */
    public ClientHandle startClientAt(String servers, String tag, String... args) {
        return launchOneShot("com.github.jocull.raftcache.ClientMain", servers, tag, args);
    }

    /**
     * A one-shot operator {@code RedisCliMain} verb ({@code D15}'s {@code FAILOVER}) against
     * the full bootstrap list — the CLI's exit code carries the contract (0 = the verb
     * completed, 1 = retryable cluster fault, 2 = config error), stdout is its data channel.
     * The hard cap sits well past the client's own failover budget (3×10 s: fan-out,
     * trigger, leadership poll), so a miss is a clean {@code rc≠0}, not a hard-killed
     * {@code rc=-1}.
     */
    public ClientInvocation runCli(String tag, String... args) {
        return runCli(serversCsv, 90, tag, args);
    }

    /** {@link #runCli(String, String...)} with an explicit bootstrap list and hard cap. */
    public ClientInvocation runCli(String servers, int hardCapSeconds, String tag, String... args) {
        return launchOneShot("com.github.jocull.raftcache.RedisCliMain", servers, tag, args)
                .join(hardCapSeconds);
    }

    /** Shared one-shot launcher: {@code java -cp CP <mainClass> --servers <servers> <args>}. */
    private ClientHandle launchOneShot(String mainClass, String servers, String tag, String... args) {
        final List<String> cmd = new ArrayList<>(List.of(javaExe, "-cp", classpath,
                mainClass, "--servers", servers));
        cmd.addAll(List.of(args));
        final Process p;
        try {
            p = new ProcessBuilder(cmd).redirectErrorStream(false).start();
        } catch (IOException e) {
            throw new AssertionError(scenario + ": could not launch " + mainClass + " (" + tag + "): " + e, e);
        }
        final StringBuilder out = new StringBuilder();
        final StringBuilder err = new StringBuilder();
        final Thread outPump = pump(p.getInputStream(), out, "out-pump-" + tag);
        final Thread errPump = pump(p.getErrorStream(), err, "err-pump-" + tag);
        return new ClientHandle(p, tag, out, err, outPump, errPump);
    }

    /**
     * Same as {@link #runClient(String, String...)} with an explicit bootstrap list and hard cap —
     * the single-node bootstrap reads ({@code 127.0.0.1:<port>}) that prove <em>which</em> node
     * holds the state.
     */
    public ClientInvocation runClient(String servers, int hardCapSeconds, String tag, String... args) {
        return startClientAt(servers, tag, args).join(hardCapSeconds);
    }

    /**
     * Same as {@link #runClient(String, String...)} with an explicit hard cap — the in-window
     * bars derive their cap from the chaos anchor. The cap must outlive the client's own
     * 3×2 s retry budget, so a miss is a clean {@code rc≠0}, not a hard-killed {@code rc=-1}.
     */
    public ClientInvocation runClient(int hardCapSeconds, String tag, String... args) {
        return runClient(serversCsv, hardCapSeconds, tag, args);
    }

    /** {@code put <key> <value>} — must exit 0 (a resolved write, quorum-committed). */
    public void put(String tag, String key, String value) {
        final ClientInvocation inv = runClient(tag, "put", key, value);
        if (!inv.ok()) {
            throw new AssertionError(scenario + ": put " + key + " rc=" + inv.rc() + " — stderr: " + inv.stderr());
        }
    }

    /** {@code put <key> @<file>} — the byte-exact canary path (the value is the file's bytes). */
    public void putFile(String tag, String key, Path file) {
        final ClientInvocation inv = runClient(tag, "put", key, "@" + file.toAbsolutePath());
        if (!inv.ok()) {
            throw new AssertionError(scenario + ": put @file " + key + " rc=" + inv.rc() + " — stderr: " + inv.stderr());
        }
    }

    /** {@code expire <key> <ttl>} — must exit 0. */
    public void expire(String tag, String key, String isoTtl) {
        final ClientInvocation inv = runClient(tag, "expire", key, isoTtl);
        if (!inv.ok()) {
            throw new AssertionError(scenario + ": expire " + key + " rc=" + inv.rc() + " — stderr: " + inv.stderr());
        }
    }

    /** {@code get <key>} against the full bootstrap list. See {@link GetResult}. */
    public GetResult get(String tag, String key) {
        return getAt(serversCsv, tag, key);
    }

    /** {@code get} against one node only — the "does <em>this</em> node hold the state" read. */
    public GetResult getAt(String servers, String tag, String key) {
        final ClientInvocation inv = runClient(servers, 20, tag, "get", key);
        if (inv.rc == 3) {
            return new GetResult(false, true, false, null, 3);
        }
        if (inv.rc != 0) {
            return new GetResult(false, false, true, null, inv.rc);
        }
        for (String line : inv.stdout.split("\n", -1)) {
            if (line.startsWith("value:")) {
                String payload = line.substring("value:".length());
                if (payload.startsWith("\t")) {
                    payload = payload.substring(1);
                }
                return new GetResult(true, false, false, payload, 0);
            }
        }
        return new GetResult(false, false, true, null, 0); // exit 0 with no value line — treat as a fault
    }

    /**
     * The workload: {@code bench --duration … --rate … --mix … --seed …} — the blocking form.
     * The cap is the run's own duration plus JVM bring-up/teardown slack.
     *
     * @throws AssertionError on a non-zero exit or a missing/malformed {@code BenchReport} line
     */
    public BenchReport bench(long durationSeconds, String tag, String... flags) {
        final List<String> args = new ArrayList<>(List.of("bench", "--duration", String.valueOf(durationSeconds)));
        args.addAll(List.of(flags));
        final ClientInvocation inv = runClient(serversCsv, (int) (durationSeconds + 40), tag, args.toArray(new String[0]));
        return benchReportFrom(inv);
    }

    /**
     * The same {@code bench} bars over an already-reaped {@link ClientHandle} — the mid-run
     * chaos form: the test chose the hard cap (and fired the chaos before the join), the
     * funnel is identical.
     *
     * @throws AssertionError on a non-zero exit (or a hard timeout) or a missing/malformed
     *         {@code BenchReport} line
     */
    public BenchReport benchReportFrom(ClientInvocation inv) {
        if (!inv.ok()) {
            throw new AssertionError(scenario + ": bench rc=" + inv.rc() + " — stdout: " + inv.stdout()
                    + "\nstderr: " + inv.stderr());
        }
        String line = null;
        for (String l : inv.stdout().split("\n", -1)) {
            if (BENCH_REPORT_LINE.matcher(l.trim()).matches()) {
                line = l;
            }
        }
        if (line == null) {
            throw new AssertionError(scenario + ": bench exited 0 but printed no BenchReport line — stdout: " + inv.stdout());
        }
        return parseBenchReport(line);
    }

    /** One mined progress-heartbeat line: its log stamp plus the cumulative resolved-GET count. */
    public record ProgressSample(long tsMs, long resolvedGet) { }

    /**
     * The driver's progress heartbeats ({@code WorkloadDriver: progress … get=<n> …}) mined from
     * the client's <em>live</em> log stream — both stdout and stderr, merged in log order (both
     * stamps are wall-clock, so a timestamp sort is the merge). Under the log-channel contract
     * ({@code src/main/resources/logback.xml} routes slf4j to stderr, data to stdout) the
     * heartbeats land on stderr; scanning both keeps this channel-agnostic. The phase-P4 overlap
     * bar counts the resolved GETs between the last sample at-or-before the kill and the first
     * sample at least 1 s past it (that gap brackets the kill, so a positive delta is "reads
     * resolved while the cluster was being killed"). Snapshot cap generous: the live buffer holds
     * the whole run, and a healthy 30 s bench is far under it even at DEBUG volume.
     */
    public List<ProgressSample> progressSamples(ClientHandle handle) {
        final List<ProgressSample> samples = new ArrayList<>();
        for (String line : (handle.outSnapshot(8_000_000) + "\n" + handle.errSnapshot(8_000_000)).split("\n", -1)) {
            final Matcher m = PROGRESS_LINE.matcher(line);
            if (m.find()) {
                final long ts = timestampOf(line);
                if (ts >= 0) {
                    samples.add(new ProgressSample(ts, Long.parseLong(m.group(1))));
                }
            }
        }
        samples.sort(Comparator.comparingLong(ProgressSample::tsMs));
        return samples;
    }

    /**
     * Waits until the first {@code HH:mm:ss.SSS} timestamped line appears in the client's live
     * log stream — scanning both stdout and stderr and returning the earliest stamp — the
     * chaos-timing anchor: the bench client's slf4j logs begin the moment the driver dispatches
     * (the first {@code WorkloadDriver: progress} heartbeat at ~500 ms, the {@code WorkloadDriver}
     * itself logs no start marker), so the anchor is the first heartbeat. JVM startup skew is
     * therefore irrelevant: the kill fires relative to what the client actually logged, not to
     * when its JVM was spawned. (Under the log-channel contract — {@code logback.xml} routes
     * slf4j to stderr — the anchor lives on stderr; scanning both streams keeps this
     * channel-agnostic.)
     *
     * @throws AssertionError if no timestamped line appears within {@code deadlineMillis}
     */
    public long awaitFirstLogTimestamp(ClientHandle handle, long deadlineMillis) {
        final long deadline = System.nanoTime() + deadlineMillis * 1_000_000L;
        while (true) {
            long first = -1;
            for (String line : (handle.outSnapshot(64_000) + "\n" + handle.errSnapshot(64_000)).split("\n", -1)) {
                final long ts = timestampOf(line);
                if (ts >= 0 && (first < 0 || ts < first)) {
                    first = ts;
                }
            }
            if (first >= 0) {
                return first;
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(scenario + ": no timestamped log line from client " + handle.tag
                        + " within " + deadlineMillis + " ms — stdout: " + handle.outSnapshot(2_000)
                        + " — stderr: " + handle.errSnapshot(2_000));
            }
            sleepMillis(100);
        }
    }

    private static BenchReport parseBenchReport(String line) {
        final Matcher resolved = RESOLVED.matcher(line);
        final Matcher abandoned = ABANDONED.matcher(line);
        final Matcher violations = RAW_VIOLATIONS.matcher(line);
        final Matcher p50 = P50.matcher(line);
        final Matcher p99 = P99.matcher(line);
        if (!resolved.find() || !abandoned.find() || !violations.find() || !p50.find() || !p99.find()) {
            throw new AssertionError("unparseable BenchReport line: " + line);
        }
        return new BenchReport(
                Long.parseLong(resolved.group(1)), Long.parseLong(resolved.group(2)),
                Long.parseLong(resolved.group(3)), Long.parseLong(resolved.group(4)),
                Long.parseLong(abandoned.group(1)), Long.parseLong(violations.group(1)),
                Double.parseDouble(p50.group(1)), Double.parseDouble(p99.group(1)), line);
    }

    // -----------------------------------------------------------------------
    // Leadership forensics — the at-most-one-leader-per-term bar and the ≤ 5 s election bar
    // -----------------------------------------------------------------------

    // Incremental leadership mining: per-log byte offsets, so each call only reads the
    // bytes APPENDED since the previous scan. The old full Files.readAllLines per poll
    // was fine while node logs were small, but a DEBUG-level log can grow to GB scale
    // (STRESS-CHAOS.md §9 S6, 2026-12-02: 2.7 GB in 5 min) — awaitLeader's 500 ms
    // polls then spent 44 s to 4+ min per read on a 2.7 GB file and burned the JUnit
    // budget while the cluster itself was healthy. The first scan of a file still
    // reads it whole (unavoidable: it must mine history); subsequent polls are O(append).
    private final Object leaderScanLock = new Object();
    private final Map<Path, Long> leaderScanOffsets = new LinkedHashMap<>();
    private final Map<Path, String> leaderScanRemainders = new LinkedHashMap<>();
    private final List<LeaderEvent> leaderEventCache = new ArrayList<>();

    /**
     * Every leadership acquisition across every node instance's log, in log time:
     * each {@code Became leader of term T} win plus each {@code node up: … state=LEADER}
     * report (deduplicated on (node, term) — a startup leader logs both).
     *
     * <p>Timestamps are local ms-since-midnight ({@code HH:mm:ss.SSS} — time only, no
     * date): fine for runs that do not cross midnight, which is guaranteed by the
     * scenarios' budgets.
     */
    public List<LeaderEvent> leaderEvents() {
        synchronized (leaderScanLock) {
            for (NodeProc n : instances) {
                final FileInputStream in;
                try {
                    in = new FileInputStream(n.log.toFile());
                } catch (IOException e) {
                    continue; // log missing/unreadable — nothing to mine
                }
                try {
                    final long size = in.getChannel().size();
                    long offset = leaderScanOffsets.getOrDefault(n.log, 0L);
                    if (size < offset) {
                        // File replaced (truncated/rotated): rescan from the top.
                        offset = 0;
                        leaderScanRemainders.put(n.log, "");
                    }
                    if (size == offset) {
                        continue; // nothing appended since the last scan
                    }
                    long skipped = 0;
                    while (skipped < offset) {
                        skipped += in.skip(offset - skipped);
                    }
                    final StringBuilder appended = new StringBuilder();
                    final String prior = leaderScanRemainders.get(n.log);
                    if (prior != null) {
                        appended.append(prior);
                    }
                    final byte[] chunk = new byte[64 * 1024];
                    while (true) {
                        final int r = in.read(chunk);
                        if (r < 0) {
                            break;
                        }
                        appended.append(new String(chunk, 0, r, StandardCharsets.UTF_8));
                    }
                    leaderScanOffsets.put(n.log, in.getChannel().position());

                    // Split into complete lines; a trailing partial line (a log write
                    // torn mid-line) waits in the remainder until the next poll completes
                    // it.
                    final String buffer = appended.toString();
                    final int lastNewline = buffer.lastIndexOf('\n');
                    final String complete = lastNewline >= 0 ? buffer.substring(0, lastNewline) : "";
                    leaderScanRemainders.put(n.log, lastNewline >= 0 ? buffer.substring(lastNewline + 1) : buffer);
                    if (complete.isEmpty()) {
                        continue;
                    }
                    for (String line : complete.split("\n")) {
                        final long ts = timestampOf(line);
                        LeaderEvent ev = null;
                        final Matcher became = BECAME_LEADER.matcher(line);
                        if (became.find()) {
                            ev = new LeaderEvent(ts, n.port, became.group(1), Integer.parseInt(became.group(2)), line.trim());
                        } else {
                            final Matcher up = NODE_UP_LEADER.matcher(line);
                            if (up.find()) {
                                ev = new LeaderEvent(ts, n.port, up.group(1), Integer.parseInt(up.group(2)), line.trim());
                            }
                        }
                        if (ev != null) {
                            leaderEventCache.add(ev);
                        }
                    }
                } catch (IOException e) {
                    continue; // torn/unreadable append since the last scan — rescan next poll
                } finally {
                    try {
                        in.close();
                    } catch (IOException ignored) {
                        // best-effort close on the scan path
                    }
                }
            }

            final Map<String, LeaderEvent> dedup = new LinkedHashMap<>();
            for (LeaderEvent ev : leaderEventCache) {
                dedup.putIfAbsent(ev.nodeId() + "@" + ev.term(), ev);
            }
            final List<LeaderEvent> sorted = new ArrayList<>(dedup.values());
            sorted.sort(Comparator.comparingLong(LeaderEvent::tsMs).thenComparingInt(LeaderEvent::term)
                    .thenComparing(LeaderEvent::nodeId));
            return List.copyOf(sorted);
        }
    }

    /**
     * The at-most-one-leader-per-term bar over every process instance's log — empty when
     * the bar holds, one line per violating term otherwise.
     */
    public List<String> leaderPerTermViolations() {
        final Map<Integer, Set<String>> perTerm = new LinkedHashMap<>();
        for (LeaderEvent e : leaderEvents()) {
            perTerm.computeIfAbsent(e.term(), t -> new LinkedHashSet<>()).add(e.nodeId());
        }
        final List<String> bad = new ArrayList<>();
        perTerm.forEach((term, leaders) -> {
            if (leaders.size() > 1) {
                bad.add("term " + term + ": " + leaders.size() + " distinct leaders " + leaders
                        + " (at-most-one-leader-per-term violated)");
            }
        });
        return bad;
    }

    /**
     * The current leader — the newest leadership event (highest term, then newest log time).
     *
     * @throws AssertionError until one exists within the deadline (node log tails included)
     */
    public LeaderEvent awaitLeader(long deadlineSeconds) {
        final long deadline = System.nanoTime() + deadlineSeconds * 1_000_000_000L;
        while (true) {
            final List<LeaderEvent> events = leaderEvents();
            if (!events.isEmpty()) {
                return events.get(events.size() - 1);
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(scenario + ": no leader elected within " + deadlineSeconds
                        + " s\n" + nodeLogTails(15));
            }
            sleepMillis(500);
        }
    }

    /**
     * The first leadership event strictly above {@code minTerm} (the §8 new-leader probe
     * after a kill: the winner's term must supersede the victim's). Empty until the
     * election lands in a log.
     */
    public Optional<LeaderEvent> newLeaderAfterTerm(int minTerm) {
        return leaderEvents().stream().filter(e -> e.term() > minTerm).findFirst();
    }

    private static long timestampOf(String line) {
        final Matcher m = LINE_TS.matcher(line);
        if (!m.find()) {
            return -1;
        }
        return (Long.parseLong(m.group(1)) * 3600L + Long.parseLong(m.group(2)) * 60L
                + Long.parseLong(m.group(3))) * 1000L + Long.parseLong(m.group(4));
    }

    /**
     * Local ms-since-midnight for "now" — the clock base of the log stamps, so a kill
     * issued at wall time T compares directly with a {@code HH:mm:ss.SSS} event stamp.
     */
    public static long wallMsOfDay() {
        final Instant now = Instant.now();
        final ZoneOffset offset = ZoneId.systemDefault().getRules().getOffset(now);
        return Math.floorMod(now.toEpochMilli() + offset.getTotalSeconds() * 1000L, 86_400_000L);
    }

    // -----------------------------------------------------------------------
    // Forensics access (the verifier's dump sources)
    // -----------------------------------------------------------------------

    public List<ClientInvocation> transcript() {
        return List.copyOf(transcript);
    }

    public List<NodeProc> nodeInstances() {
        return List.copyOf(instances);
    }

    public boolean nodeAlive(NodeProc n) {
        return n.process.isAlive();
    }

    public Path nodeLog(NodeProc n) {
        return n.log;
    }

    /** Bounded node-log tails for failure messages (random-access tail — never a full read). */
    public String nodeLogTails(int lines) {
        final StringBuilder sb = new StringBuilder();
        for (NodeProc n : instances) {
            sb.append("--- node-").append(n.port).append(" (").append(n.log).append(") ---\n");
            try {
                for (String line : tailLines(n.log, lines)) {
                    sb.append(line).append('\n');
                }
            } catch (IOException e) {
                sb.append("(unreadable: ").append(e).append(")\n");
            }
        }
        return sb.toString();
    }

    /**
     * The last {@code maxLines} lines of a file, read BACKWARDS in 64 KiB chunks:
     * {@link Files#readAllLines} on a GB-scale node log (the S6 storm produced 2.7 GB)
     * took minutes and would allocate the whole file as strings to throw most of it
     * away. Returns fewer lines than requested only when the file is shorter, or when
     * the top of the window sits inside a line longer than the whole read window
     * (that head fragment is dropped).
     */
    private static List<String> tailLines(Path file, int maxLines) throws IOException {
        final List<String> lines = new ArrayList<>();
        final byte[] buf = new byte[64 * 1024];
        String carry = "";
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "r")) {
            final long len = raf.length();
            long pos = len;
            while (pos > 0 && lines.size() < maxLines) {
                final int size = (int) Math.min(buf.length, pos);
                pos -= size;
                raf.seek(pos);
                raf.readFully(buf, 0, size);
                carry = new String(buf, 0, size, StandardCharsets.UTF_8) + carry;
                final int firstNewline = carry.indexOf('\n');
                if (firstNewline < 0) {
                    // Every line so far is still partial (continues into the earlier
                    // chunk) — keep accumulating backwards.
                    continue;
                }
                // Everything after the first newline is one or more COMPLETE lines
                // (the head fragment before it continues into an earlier chunk and is
                // dropped; split's default limit also drops a trailing empty cell left
                // by a file-final newline).
                for (String line : carry.substring(firstNewline + 1).split("\n")) {
                    lines.add(line);
                }
                carry = "";
            }
        }
        while (lines.size() > maxLines) {
            lines.remove(0);
        }
        return lines;
    }

    // -----------------------------------------------------------------------
    // Small utilities
    // -----------------------------------------------------------------------

    /** The exit code, or {@code -1} when the process was still running (a hard timeout). */
    private static int exitValueOrMinusOne(Process p, boolean done) {
        return done ? p.exitValue() : -1;
    }

    private static Thread pump(InputStream in, StringBuilder sink, String name) {
        final Thread t = new Thread(() -> {
            try (in) {
                final byte[] buf = new byte[8192];
                int read;
                while ((read = in.read(buf)) != -1) {
                    synchronized (sink) {
                        sink.append(new String(buf, 0, read, StandardCharsets.UTF_8));
                    }
                }
            } catch (IOException ignored) {
                // stream closed on process exit
            }
        }, name);
        t.setDaemon(true);
        t.start();
        return t;
    }

    /**
     * Keeps BOTH ends of a (possibly huge) stream: the very first timestamped line is the
     * chaos anchor, and the FINAL line of a bench run is its {@code BenchReport} — a head-only
     * cap drops the report exactly when the run is long enough to outgrow it (the S4 red run:
     * 30 s @ 100 ops/s of DEBUG-to-stdout lost the last line). The middle is where the
     * diagnostic value is lowest.
     */
    private static String cap(StringBuilder sb, int max) {
        synchronized (sb) {
            final String s = sb.toString();
            if (s.length() <= max) {
                return s;
            }
            final int head = max / 2;
            final int tail = max - head;
            return s.substring(0, head)
                    + "\n…[" + (s.length() - max) + " chars truncated mid-stream]…\n"
                    + s.substring(s.length() - tail);
        }
    }

    private static void closeQuietly(InputStream in) {
        try {
            in.close();
        } catch (IOException ignored) {
            // process already reaped
        }
    }

    private static void closeQuietly(java.io.OutputStream out) {
        try {
            out.close();
        } catch (IOException ignored) {
            // process already reaped
        }
    }

    private static void sleepMillis(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while polling", e);
        }
    }
}
