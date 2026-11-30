package com.github.jocull.raftcache.sim;

import java.util.List;

/**
 * The outcome of one simulated run. {@code violations} is empty when every check passed; each
 * entry starts with its category (SAFETY, LINEARIZABILITY, LIVENESS or EXCEPTION).
 */
public record SimResult(SimConfig config, List<String> violations, int opsOk, int opsFailed, int opsUnknown,
                        int leadersElected, long maxTerm, long messagesSent, long messagesDropped,
                        int faultsInjected, int nodesReplaced, long fingerprint, List<String> trace) {
    public SimResult {
        violations = List.copyOf(violations);
        trace = List.copyOf(trace);
    }

    public boolean passed() {
        return violations.isEmpty();
    }

    public boolean hasCategory(String category) {
        return violations.stream().anyMatch(v -> v.startsWith(category));
    }

    public String summary() {
        return String.format("seed=%d nodes=%d %s ops ok/fail/unknown=%d/%d/%d leaders=%d maxTerm=%d msgs=%d dropped=%d faults=%d replaced=%d",
                config.seed(), config.nodes(), passed() ? "PASS" : "FAIL", opsOk, opsFailed, opsUnknown,
                leadersElected, maxTerm, messagesSent, messagesDropped, faultsInjected, nodesReplaced);
    }

    /** A full report for a failed run: what broke, how to replay it, and the trace tail. */
    public String report() {
        final StringBuilder sb = new StringBuilder(summary()).append('\n');
        violations.forEach(v -> sb.append("  ").append(v).append('\n'));
        sb.append("  replay: SimConfig seed=").append(config.seed()).append(" nodes=").append(config.nodes())
                .append(" faults=").append(config.faults()).append(" mutations=").append(config.mutations()).append('\n');
        sb.append("  swarm: ").append(config.describe()).append('\n');
        sb.append("  trace (last ").append(trace.size()).append(" events):\n");
        trace.forEach(t -> sb.append("    ").append(t).append('\n'));
        return sb.toString();
    }
}
