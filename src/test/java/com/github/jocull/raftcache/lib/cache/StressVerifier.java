package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Test-scope post-scenario verifier of {@code STRESS-CHAOS.md} §5 — the hard bars every
 * scenario must pass (SLOs stay reported, never gated, {@code SCOPE.md} #4):
 *
 * <ol>
 *   <li><b>at-most-one-leader-per-term</b> — re-asserted on the cluster's current node
 *       states ({@link StressCluster#assertAtMostOneLeaderPerTerm()});</li>
 *   <li><b>convergence</b> — wait for a single leader, take its applied index, and wait
 *       Raft commit position to reach the leader's ({@link StressCluster#awaitCommittedAll(long,
 *       String, long, TimeUnit)}): the applied-index counter cannot serve as the
 *       post-restart signal (a rebuilt facade's bridge starts counting at 0 again),
 *       while the commit position moves only with the full log and is never reset by a
 *       facade swap. The state machine's data itself is bar 3's fold.</li>
 *   <li><b>durability + correctness</b> — the <em>sound</em> invariant per key over the
 *       <b>entire key space</b> ({@code k-0} .. {@code k-K-1}), no sampling: (a)
 *       <em>convergence</em> — every live node agrees on (present, value); (b)
 *       <em>no impossible value</em> — a present value is one this run's resolved PUTs
 *       established; (c) <em>direction</em> — a resolved PUT with no resolved DELETE implies
 *       presence. (b) and (c) are gated on the key having <em>no abandoned</em> op, because an
 *       abandoned write may still have committed and the client cannot recover the cluster's
 *       commit order. The old byte-exact last-ACK-wins fold was unsound under concurrent
 *       same-key writes (the leader dispatches ACKs asynchronously, so ACK order is not commit
 *       order) and is retired; these bars catch every true violation it did and drop the
 *       false failures.</li>
 *   <li><b>committed-value safety</b> — an ACKed write must not disappear or regress to a
 *       pre-commit state. The driver fires this only in the single-key/single-writer context
 *       ({@code STRESS-CHAOS.md} §4.5), so it is 0 in every multi-writer scenario (vacuously
 *       green) and is the hard bar in the chaos scenario.</li>
 * </ol>
 *
 * <p>On any bar failure — whether inside {@link #verify} or reported from a scenario via
 * {@link #fail(String, DriverOptions, WorkloadDriver.RunReport, DurabilityLedger, List)}
 * (bars that are measured mid-run, like S1's ≤ 5 s re-election, which cannot be re-checked
 * after the run ends), or {@link #fail(String, List)} (bars a scenario measured with no
 * driver at all, like P1's cross-client read-your-writes) — a structured dump lands in
 * {@code target/chaos-dump-&lt;scenario&gt;.txt} (scenario, options/report, ledger counters +
 * bounded samples of abandons and impossible values, the failure lines), a WARN is logged,
 * and an {@link AssertionError} carries the first few failure lines so the JUnit output is
 * self-contained.
 */
public final class StressVerifier {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressVerifier.class);

    /** Leader/convergence wait budget: generous — this is verification, not the scenario's clock. */
    private static final long WAIT_SECONDS = 30;

    /** Mismatch lines carried in the AssertionError and the dump (first N). */
    private static final int FAILURE_CAP = 50;

    private final Path dumpDir;

    /** Dumps land next to the Maven build output ({@code target/}). */
    public StressVerifier() {
        this(Path.of("target"));
    }

    public StressVerifier(Path dumpDir) {
        this.dumpDir = dumpDir;
    }

    /**
     * Runs the §5 bars against a scenario that just finished.
     *
     * @throws AssertionError on any bar failure (after the dump is written) — including one
     *         thrown from within {@link StressCluster} on a split-brain sample
     */
    public void verify(StressCluster cluster, DurabilityLedger ledger,
                       DriverOptions options, WorkloadDriver.RunReport report, String scenario) {
        // Bar 1 — Raft safety, on the cluster's current states (throw on the bad sample).
        cluster.assertAtMostOneLeaderPerTerm();

        // Bar 2 — convergence: one live leader, every live slot's Raft commit position reached it.
        // The commit position — not the facade's applied-index counter — is the signal that
        // survives restarts: a rebuilt survivor facade's bridge counts only post-rebuild
        // applies (it starts at 0 with nothing left to apply), while the commit position on
        // the node log is never reset by a facade swap and moves only when the full log is
        // in place. The state machine's data itself is bar 3's fold on the PartitionMap.
        final RaftNode leader = cluster.awaitLeader(
                scenario + ": no leader elected before verification", WAIT_SECONDS, TimeUnit.SECONDS);
        final long committedIndex = leader.getCommittedTermIndex().join().getIndex();
        cluster.awaitCommittedAll(committedIndex,
                scenario + ": cluster not converged to leader's committed index " + committedIndex,
                WAIT_SECONDS, TimeUnit.SECONDS);

        // Bar 3 — the sound per-key invariant across the whole key space (a hard-stopped
        // slot has no state machine left to read — S1's killed leader). Convergence —
        // every live node agrees on (present, value) — is demanded of every key. For a key
        // with at least one <em>abandoned</em> op that is all the client can demand: an
        // abandoned write may still have committed last, so the value and direction bars
        // below are unsound for it (the S6 posture: report abandons, do not gate on them).
        final List<String> failures = new ArrayList<>();
        final List<Integer> live = cluster.liveNodes();
        final int keys = options.keySpace();
        final int first = live.get(0);
        outer:
        for (int k = 0; k < keys; k++) {
            final String key = "k-" + k;

            // Convergence, whatever the value: all live nodes must agree with node `first`.
            final boolean present = cluster.localHas(first, key);
            byte[] ref = null;
            if (present) {
                ref = valueOf(cluster.localViewOf(first, key));
                if (ref == null) {
                    failures.add("node " + first + ": key " + key + " present but has no '"
                            + WorkloadDriver.VALUE_FIELD + "' field");
                    if (failures.size() >= FAILURE_CAP) {
                        break outer;
                    }
                    continue;
                }
            }
            for (int i = 1; i < live.size(); i++) {
                final int node = live.get(i);
                final boolean p = cluster.localHas(node, key);
                if (p != present) {
                    failures.add("key " + key + " split across live nodes — node " + first
                            + (present ? " present" : " absent") + ", node " + node + (p ? " present" : " absent"));
                    continue;
                }
                if (p) {
                    final byte[] v = valueOf(cluster.localViewOf(node, key));
                    if (v == null) {
                        failures.add("node " + node + ": key " + key + " present but has no '"
                                + WorkloadDriver.VALUE_FIELD + "' field");
                    } else if (!Arrays.equals(v, ref)) {
                        failures.add("key " + key + " torn value across live nodes — node " + first + " has '"
                                + hex(ref) + "' (seq " + seqOf(key, ref) + "), node " + node + " has '"
                                + hex(v) + "' (seq " + seqOf(key, v) + ")");
                    }
                }
            }
            if (failures.size() >= FAILURE_CAP) {
                break outer;
            }
            if (ledger.hasAbandoned(key)) {
                continue;
            }

            // No impossible value — a present value must be one this run's resolved PUTs set
            // (zero abandons on the key ⇒ the client's journal holds every PUT it made to it,
            // whichever the cluster committed last — ACK order is not commit order).
            final Set<ByteBuffer> legit = ledger.resolvedPutValues(key);
            if (present && !legit.contains(ByteBuffer.wrap(ref))) {
                failures.add("key " + key + " present with an impossible value — not among the "
                        + legit.size() + " value(s) this run's resolved PUTs set: '" + hex(ref)
                        + "' (seq " + seqOf(key, ref) + ")");
                if (failures.size() >= FAILURE_CAP) {
                    break outer;
                }
                continue;
            }
            // Direction — a resolved PUT with no resolved DELETE implies presence
            // (EXPIRE is a state no-op here: the driver's TTL is run + 60 s).
            if (!present && !legit.isEmpty() && !ledger.hasResolvedDelete(key)) {
                failures.add("key " + key + " absent, but the journal resolved " + legit.size()
                        + " PUT(s) and no DELETE on it");
            }
            if (failures.size() >= FAILURE_CAP) {
                break outer;
            }
        }

        // Bar 4 — committed-value safety: an ACKed write must not disappear or regress to a
        // pre-commit state. The driver fires this only in the single-key/single-writer context
        // (STRESS-CHAOS.md §4.5), so the ledger count is 0 in every multi-writer scenario and
        // the bar is vacuously green there; in the chaos scenario it is the hard bar the test
        // exists to pin. Distinct from rawViolations — a committed value is a real value this
        // run wrote (or absence), not an impossible one.
        if (ledger.committedValueLoss() > 0) {
            failures.add("committed-value safety: " + ledger.committedValueLoss()
                    + " ACKed write(s) disappeared or regressed to a pre-commit state (see the "
                    + "committed-value-loss samples below)");
        }

        if (failures.isEmpty()) {
            LOGGER.info("{} VERIFIED — {} keys sound on all {} live nodes (convergence, no impossible value, "
                            + "direction, committed-value safety); {} resolved writes, {} retries, {} abandoned, "
                            + "{} impossible values, {} committed-value losses; leader committed index {}",
                    scenario, keys, live.size(), ledger.resolvedWrites(), ledger.retries(),
                    ledger.abandoned(), ledger.rawViolations(), ledger.committedValueLoss(), committedIndex);
            return;
        }

        fail(scenario, options, report, ledger, failures);
    }

    /**
     * Fails a scenario on bar violations a test itself recorded (e.g. S1's mid-run chaos
     * bars, measured while the workload was still flowing — not re-checkable after the run):
     * writes the same structured dump {@link #verify} would and throws.
     *
     * @param scenario the scenario name (the dump file is {@code chaos-dump-<scenario>.txt})
     * @param failures the bar failures, in the order they were found (first 5 shown later)
     * @throws AssertionError always, after the dump has been written
     */
    public void fail(String scenario, DriverOptions options, WorkloadDriver.RunReport report,
                     DurabilityLedger ledger, List<String> failures) {
        failWithDump(scenario, dump(scenario, options, report, ledger, failures), failures,
                "abandoned=" + ledger.abandoned() + ", rawViolations=" + ledger.rawViolations()
                        + ", committedValueLoss=" + ledger.committedValueLoss());
    }

    /**
     * {@link #fail(String, DriverOptions, WorkloadDriver.RunReport, DurabilityLedger, List)}
     * for bars the scenario measured itself and which carry no workload driver at all — the
     * cross-client read-your-writes bars (P1): same dump file, WARN, and AssertionError,
     * without the options/report/ledger sections those bars have nothing to report.
     *
     * @param scenario the scenario name (the dump file is {@code chaos-dump-<scenario>.txt})
     * @param failures the bar failures, in the order they were found (first 5 shown later)
     * @throws AssertionError always, after the dump has been written
     */
    public void fail(String scenario, List<String> failures) {
        failWithDump(scenario, dump(scenario, failures), failures,
                "(cross-client bars — no driver report)");
    }

    private void failWithDump(String scenario, String dump, List<String> failures, String context) {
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
        LOGGER.warn("{} FAILED the bars — {} failure(s), first {} shown; {}; dump: {}",
                scenario, failures.size(), Math.min(failures.size(), FAILURE_CAP), context, dumpPath);
        final String head = String.join("\n", failures.subList(0, Math.min(5, failures.size())));
        throw new AssertionError(scenario + " failed the bars (" + failures.size()
                + " failure(s); first 5:\n" + head + "\nfull dump: " + dumpPath);
    }

    private String dump(String scenario, DriverOptions options, WorkloadDriver.RunReport report,
                        DurabilityLedger ledger, List<String> failures) {
        final StringBuilder sb = new StringBuilder(4096);
        sb.append("STRESS-CHAOS failure dump — scenario ").append(scenario)
                .append(" @ ").append(Instant.now()).append('\n');
        sb.append("--- options ---\n").append(options).append('\n');
        if (report != null) {
            sb.append("--- report ---\n").append(report).append('\n');
        }
        sb.append("--- ledger ---\n")
                .append("resolvedWrites=").append(ledger.resolvedWrites())
                .append(" retries=").append(ledger.retries())
                .append(" abandoned=").append(ledger.abandoned())
                .append(" rawViolations=").append(ledger.rawViolations())
                .append(" committedValueLoss=").append(ledger.committedValueLoss())
                .append(" distinctKeys=").append(ledger.distinctKeys())
                .append('\n');
        if (!ledger.violationSamples().isEmpty()) {
            sb.append("impossible-value samples (bounded):\n");
            ledger.violationSamples().forEach(s -> sb.append("  ").append(s).append('\n'));
        }
        if (!ledger.committedValueLossSamples().isEmpty()) {
            sb.append("committed-value-loss samples (bounded):\n");
            ledger.committedValueLossSamples().forEach(s -> sb.append("  ").append(s).append('\n'));
        }
        if (!ledger.abandonedSamples().isEmpty()) {
            sb.append("abandoned-write samples (bounded):\n");
            ledger.abandonedSamples().forEach(s -> sb.append("  ").append(s).append('\n'));
        }
        sb.append("--- local-view mismatches (bounded to ").append(Math.min(failures.size(), FAILURE_CAP))
                .append(" of ").append(failures.size()).append(") ---\n");
        failures.stream().limit(FAILURE_CAP).forEach(s -> sb.append("  ").append(s).append('\n'));
        return sb.toString();
    }

    /** The failure-only dump — the same shape, minus the driver sections the cross-client bars lack. */
    private String dump(String scenario, List<String> failures) {
        final StringBuilder sb = new StringBuilder(4096);
        sb.append("STRESS-CHAOS failure dump — scenario ").append(scenario)
                .append(" @ ").append(Instant.now()).append('\n');
        sb.append("--- bar failures (bounded to ").append(Math.min(failures.size(), FAILURE_CAP))
                .append(" of ").append(failures.size()).append(") ---\n");
        failures.stream().limit(FAILURE_CAP).forEach(s -> sb.append("  ").append(s).append('\n'));
        return sb.toString();
    }

    /** The key's {@code value} field of a present entry ({@code null} when absent or unmapped). */
    private static byte[] valueOf(KeyDataOutput view) {
        return view.getData() == null ? null : view.getData().get(WorkloadDriver.VALUE_FIELD);
    }

    /**
     * Full hex — the values are short (the driver's {@code hex(key) ‖ seq ‖ seed} is ≤ ~100
     * bytes) and spec §5 demands a failure dump readable in 30 seconds, so no truncation.
     */
    private static String hex(byte[] bytes) {
        if (bytes == null) {
            return "(null)";
        }
        final StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    /**
     * The seq field of a value in the driver's {@code hex(key) ‖ seq(16 hex) ‖ seed} form —
     * the driver-global issue order of the PUT that set it
     * ({@code WorkloadDriver.encodeValue}). {@code null} when the value lacks the shape
     * (defensive — the bar fails on content either way); printed in the mismatch lines so
     * the dump shows <em>which</em> run value the cluster converged on.
     */
    private static Long seqOf(String key, byte[] value) {
        final int keyHexLen = key.getBytes(StandardCharsets.UTF_8).length * 2;
        if (value == null || value.length < keyHexLen + 16) {
            return null;
        }
        try {
            return Long.parseLong(new String(value, keyHexLen, 16, StandardCharsets.US_ASCII), 16);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
