package com.github.jocull.raftcache.sim;

import java.util.List;

/**
 * The outcome of one simulated run. {@code violations} is empty when every check passed; each
 * entry starts with its category (SAFETY, LINEARIZABILITY, LIVENESS or EXCEPTION).
 */
public record SimResult(SimConfig config, List<String> violations, int opsOk, int opsFailed, int opsUnknown,
                        int leadersElected, long maxTerm, long messagesSent, long messagesDropped,
                        int faultsInjected, MemberStats members, CacheStats cache, long fingerprint, List<String> trace) {
    /**
     * How much of the cache state machine a run exercised, so sweeps can show they covered it.
     *
     * @param retriesDeduplicated retried requests answered from their session instead of applying again
     * @param sessionsExpired     responses telling a client its session had expired
     * @param chunkedSnapshots    snapshots installed that needed more than one chunk to arrive
     */
    public record CacheStats(long evicted, long expired, long retriesDeduplicated, long sessionsExpired,
                             long snapshotsRestored, long overloadRejections, long staleLeaderReads,
                             long clockJumps, long limitChanges, long chunkedSnapshots) {
    }

    /**
     * Membership changes a run completed, each through the shared {@code MembershipPolicy}.
     *
     * @param replaced crashed nodes whose new incarnation joined and replaced the old one
     * @param joined   new members that joined and were promoted (including joins at start)
     * @param left     members that left on their own (a leader hands over first)
     * @param removed  dead members an operator removed
     */
    public record MemberStats(int replaced, int joined, int left, int removed) {
    }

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
        return String.format("seed=%d nodes=%d %s ops ok/fail/unknown=%d/%d/%d leaders=%d maxTerm=%d msgs=%d dropped=%d faults=%d replaced=%d joined=%d left=%d removed=%d"
                        + " evicted=%d expired=%d dedup=%d sessionsExpired=%d snapshotsRestored=%d overloadRejections=%d"
                        + " staleLeaderReads=%d clockJumps=%d limitChanges=%d chunkedSnapshots=%d",
                config.seed(), config.nodes(), passed() ? "PASS" : "FAIL", opsOk, opsFailed, opsUnknown,
                leadersElected, maxTerm, messagesSent, messagesDropped, faultsInjected, members.replaced(), members.joined(), members.left(), members.removed(),
                cache.evicted(), cache.expired(), cache.retriesDeduplicated(), cache.sessionsExpired(),
                cache.snapshotsRestored(), cache.overloadRejections(), cache.staleLeaderReads(), cache.clockJumps(),
                cache.limitChanges(), cache.chunkedSnapshots());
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
