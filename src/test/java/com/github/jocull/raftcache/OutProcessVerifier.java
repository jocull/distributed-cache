package com.github.jocull.raftcache;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

/**
 * Failure funnel for the out-of-process matrix ({@code STRESS-CHAOS.md} §9) — the same
 * contract as the in-JVM {@code lib/cache/StressVerifier#fail}: on any bar miss a
 * structured dump lands in {@code target/chaos-dump-<scenario>.txt}, a WARN is logged,
 * and an {@link AssertionError} carries the first five failure lines so the JUnit output
 * is self-contained.
 *
 * <p>The dump is the OOP twin of the in-JVM forensics ({@code STRESS-CHAOS.md} §5): the
 * node instances (port, pid, liveness, log file) with bounded log tails, the captured
 * {@code ClientMain} transcript (rc + bounded stdout/stderr per invocation), the
 * {@code BenchReport} line when the workload ran, and the failure lines. A flake that
 * cannot be read in 30 seconds is not a flake, it's a harness bug.
 */
public final class OutProcessVerifier {
    private static final Logger LOGGER = LoggerFactory.getLogger(OutProcessVerifier.class);

    /** Failure lines carried in the dump (first N) and the message. */
    private static final int FAILURE_CAP = 50;

    /** Bounded node-log tails inside the dump. */
    private static final int LOG_TAIL_LINES = 30;

    /**
     * Bounded stdout/stderr per transcript row. The bound must be large enough that a
     * once-per-run forensic line (e.g. the driver's "impossible value" WARN, which fires
     * mid-run beneath ~60 heartbeat lines) survives the dump — a forensics file that
     * truncates the one line it exists to preserve is a harness bug.
     */
    private static final int TRANSCRIPT_FIELD_CAP = 20_000;

    private final Path dumpDir;

    /** Dumps land next to the Maven build output ({@code target/}). */
    public OutProcessVerifier() {
        this(Path.of("target"));
    }

    public OutProcessVerifier(Path dumpDir) {
        this.dumpDir = dumpDir;
    }

    /**
     * Fails a scenario on bar violations: writes {@code chaos-dump-<scenario>.txt} and throws.
     *
     * @param scenario the §6 scenario name (the dump file is {@code chaos-dump-<scenario>.txt})
     * @param cluster  the cluster whose logs/transcript are dumped
     * @param report   the workload's {@code BenchReport} (or {@code null} when the workload did not run)
     * @param failures the bar failures, in the order they were found (first 5 shown later)
     * @throws AssertionError always, after the dump has been written
     */
    public void fail(String scenario, ProcessCluster cluster, ProcessCluster.BenchReport report,
                     List<String> failures) {
        fail(scenario, cluster, report, failures, null);
    }

    /**
     * {@link #fail(String, ProcessCluster, ProcessCluster.BenchReport, List)} with an extra
     * pre-built evidence section (e.g. the LK test's progress heartbeats bracketing the kill)
     * slotted between the client transcript and the bar failures — a complete
     * {@code --- section ---} block, {@code null} for the plain form.
     */
    public void fail(String scenario, ProcessCluster cluster, ProcessCluster.BenchReport report,
                     List<String> failures, String extraEvidence) {
        final String dump = dump(scenario, cluster, report, failures, extraEvidence);
        try {
            Files.createDirectories(dumpDir);
        } catch (IOException e) {
            LOGGER.warn("{}: could not create dump dir {}: {}", scenario, dumpDir, e);
        }
        Path dumpPath = dumpDir.resolve("chaos-dump-" + scenario + ".txt");
        try {
            Files.writeString(dumpPath, dump, StandardCharsets.UTF_8);
        } catch (IOException e) {
            LOGGER.warn("{}: could not write failure dump {}: {}", scenario, dumpPath, e);
            dumpPath = Path.of("(write failed: " + e.getMessage() + ")");
        }
        LOGGER.warn("{} FAILED the bars — {} failure(s), first {} shown; dump: {}",
                scenario, failures.size(), Math.min(failures.size(), FAILURE_CAP), dumpPath);
        final String head = String.join("\n", failures.subList(0, Math.min(5, failures.size())));
        throw new AssertionError(scenario + " failed the bars (" + failures.size()
                + " failure(s); first 5:\n" + head + "\nfull dump: " + dumpPath);
    }

    private String dump(String scenario, ProcessCluster cluster, ProcessCluster.BenchReport report,
                        List<String> failures, String extraEvidence) {
        final StringBuilder sb = new StringBuilder(4096);
        sb.append("OUT-OF-PROCESS chaos failure dump — scenario ").append(scenario)
                .append(" @ ").append(Instant.now()).append('\n');
        if (report != null) {
            sb.append("--- bench report ---\n  ").append(report.line()).append('\n');
        }
        sb.append("--- node instances ---\n");
        for (ProcessCluster.NodeProc n : cluster.nodeInstances()) {
            sb.append("  port=").append(n.port)
                    .append(" pid=").append(n.pid)
                    .append(" alive=").append(cluster.nodeAlive(n))
                    .append(" log=").append(n.log)
                    .append('\n');
        }
        sb.append("--- node log tails (last ").append(LOG_TAIL_LINES).append(" lines) ---\n");
        for (ProcessCluster.NodeProc n : cluster.nodeInstances()) {
            sb.append("== node-").append(n.port).append(" (").append(n.log).append(") ==\n");
            try {
                final List<String> lines = Files.readAllLines(n.log, StandardCharsets.UTF_8);
                final int from = Math.max(0, lines.size() - LOG_TAIL_LINES);
                for (int i = from; i < lines.size(); i++) {
                    sb.append("  ").append(lines.get(i)).append('\n');
                }
            } catch (IOException e) {
                sb.append("  (unreadable: ").append(e).append(")\n");
            }
        }
        sb.append("--- client transcript ---\n");
        for (ProcessCluster.ClientInvocation inv : cluster.transcript()) {
            sb.append("  [").append(inv.tag()).append("] rc=").append(inv.rc())
                    .append(" elapsed=").append(inv.elapsedMs()).append(" ms")
                    .append(inv.hardTimeout() ? " HARD-TIMEOUT" : "")
                    .append("\n    stdout: ").append(cap(inv.stdout()))
                    .append("\n    stderr: ").append(cap(inv.stderr()))
                    .append('\n');
        }
        if (extraEvidence != null && !extraEvidence.isEmpty()) {
            sb.append(extraEvidence);
        }
        sb.append("--- bar failures (").append(failures.size()).append(") ---\n");
        failures.stream().limit(FAILURE_CAP).forEach(s -> sb.append("  ").append(s).append('\n'));
        return sb.toString();
    }

    private static String cap(String text) {
        if (text == null) {
            return "(empty)";
        }
        text = text.strip().replace('\n', ' ').replace('\r', ' ');
        return text.length() <= TRANSCRIPT_FIELD_CAP ? text : text.substring(0, TRANSCRIPT_FIELD_CAP) + " …[truncated]";
    }
}
