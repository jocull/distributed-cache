package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.RaftNode;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Checks the Raft safety properties (paper, Figure 3) across the whole simulated cluster,
 * using the simulator's global view:
 * <ul>
 *     <li>Election Safety: at most one leader per term.</li>
 *     <li>Log Matching: entries with the same index and term are identical, as are their
 *         predecessors (checked inductively as entries are appended).</li>
 *     <li>Leader Completeness: a new leader holds every entry committed before it.</li>
 *     <li>State Machine Safety: no two nodes apply different entries at the same index.</li>
 * </ul>
 * plus per-node monotonicity of term and commit index.
 */
final class InvariantChecker {
    private record Fingerprint(long term, long prevTerm, int payloadHash) {
    }

    /** {@code committedInTerm}: the term of the first node to apply it, normally the leader that committed it. */
    private record Applied(long term, int payloadHash, String node, long committedInTerm) {
    }

    private final TreeMap<Long, String> leaderByTerm = new TreeMap<>();
    private final HashMap<Long, HashMap<Long, Fingerprint>> logEntries = new HashMap<>(); // index -> term -> fp
    private final HashMap<Long, Applied> appliedEntries = new HashMap<>();
    private long maxAppliedIndex;
    private final HashMap<String, long[]> lastSeen = new HashMap<>(); // node -> {term, commit}
    private final List<String> violations = new ArrayList<>();

    List<String> violations() {
        return violations;
    }

    private void violation(String message) {
        if (violations.size() < 20) {
            violations.add(message);
        }
    }

    static int payloadHash(Entry.Payload payload) {
        if (payload instanceof Entry.Command c) {
            return 31 * 1 + Arrays.hashCode(c.data());
        }
        if (payload instanceof Entry.ConfigChange cc) {
            return 31 * 2 + cc.membership().hashCode();
        }
        return 3;
    }

    /** Call after every Ready is handled. */
    void afterReady(RaftNode node, List<Entry> appended, List<Entry> committed, boolean becameLeader) {
        final long[] seen = lastSeen.computeIfAbsent(node.id(), k -> new long[]{0, 0});
        if (node.term() < seen[0]) {
            violation(node.id() + " term went backwards " + seen[0] + " -> " + node.term());
        }
        if (node.commitIndex() < seen[1]) {
            violation(node.id() + " commit index went backwards " + seen[1] + " -> " + node.commitIndex());
        }
        seen[0] = node.term();
        seen[1] = node.commitIndex();

        for (Entry e : appended) {
            if (e.index() > node.lastIndex() || node.termAt(e.index()) != e.term()) {
                continue; // already replaced before we looked
            }
            final long prevTerm = e.index() - 1 >= node.snapshotIndex() ? node.termAt(e.index() - 1) : -1;
            final Fingerprint fp = new Fingerprint(e.term(), prevTerm, payloadHash(e.payload()));
            final Fingerprint existing = logEntries.computeIfAbsent(e.index(), k -> new HashMap<>()).putIfAbsent(e.term(), fp);
            if (existing != null && (existing.payloadHash != fp.payloadHash
                    || (existing.prevTerm >= 0 && fp.prevTerm >= 0 && existing.prevTerm != fp.prevTerm))) {
                violation("Log Matching: " + node.id() + " has entry " + e.index() + "@" + e.term()
                        + " " + fp + " but another node had " + existing);
            }
        }

        for (Entry e : committed) {
            final Applied a = new Applied(e.term(), payloadHash(e.payload()), node.id(), node.term());
            final Applied existing = appliedEntries.putIfAbsent(e.index(), a);
            if (existing != null && (existing.term != a.term || existing.payloadHash != a.payloadHash)) {
                violation("State Machine Safety: " + node.id() + " applied " + e.index() + "@" + e.term()
                        + " but " + existing.node + " applied " + e.index() + "@" + existing.term);
            }
            maxAppliedIndex = Math.max(maxAppliedIndex, e.index());
        }

        if (becameLeader) {
            final String previous = leaderByTerm.putIfAbsent(node.term(), node.id());
            if (previous != null && !previous.equals(node.id())) {
                violation("Election Safety: " + node.id() + " and " + previous + " both led term " + node.term());
            }
            checkLeaderCompleteness(node);
        }
    }

    /**
     * Raft paper §5.4: an entry committed in some term is present in the logs of the leaders
     * of all higher terms. (A leader of an older term can still appear late, for example a
     * candidate that was paused mid-election; it owes nothing to entries committed later.)
     */
    private void checkLeaderCompleteness(RaftNode leader) {
        for (long i = leader.snapshotIndex() + 1; i <= maxAppliedIndex; i++) {
            final Applied a = appliedEntries.get(i);
            if (a == null || a.committedInTerm >= leader.term()) {
                continue;
            }
            if (i > leader.lastIndex()) {
                violation("Leader Completeness: " + leader.id() + " leads term " + leader.term() + " with last index "
                        + leader.lastIndex() + " but " + i + "@" + a.term + " was committed in term " + a.committedInTerm);
                return;
            }
            if (leader.termAt(i) != a.term) {
                violation("Leader Completeness: " + leader.id() + " leads term " + leader.term() + " with "
                        + i + "@" + leader.termAt(i) + " but " + i + "@" + a.term + " was committed in term "
                        + a.committedInTerm);
                return;
            }
        }
    }

    /** True when every node that applied {@code index} applied the same thing. */
    boolean agreesOn(long index, long term) {
        final Applied a = appliedEntries.get(index);
        return a == null || a.term == term;
    }

    Map<Long, String> leaders() {
        return leaderByTerm;
    }

    static boolean sameState(Map<String, String> a, Map<String, String> b) {
        return Objects.equals(a, b);
    }
}
