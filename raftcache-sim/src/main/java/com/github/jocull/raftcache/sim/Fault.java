package com.github.jocull.raftcache.sim;

/** Kinds of trouble the simulator's nemesis can cause. */
public enum Fault {
    /** Random message loss and duplication on every link, all the time. */
    LOSSY_NETWORK,
    /** Network splits: isolate a node or the leader, random bipartitions, one-way links. */
    PARTITION,
    /** Bursts of heavy message loss. */
    DROP_BURST,
    /** A node's links become several times slower for a while. */
    SLOW_NODE,
    /** A process freezes (like SIGSTOP or a long GC pause) and later resumes with its memory intact. */
    PAUSE,
    /** A process dies and loses its memory; an operator replaces it with a new member (docs/PLAN.md D1). */
    CRASH,
    /** Nodes tick at different rates. */
    CLOCK_DRIFT,
    /** The leader is asked to hand leadership to another voter. */
    LEADERSHIP_TRANSFER,
    /**
     * A newly elected leader sometimes loses its network within milliseconds, before its first
     * entries have replicated. Produces the narrow interleavings behind bugs like Raft's
     * Figure 8 that random fault timing almost never hits.
     */
    LEADER_ISOLATION_ON_ELECTION,
    /**
     * Freezes the leader past an election, then hands it a client read before it processes any
     * network input, the way a process waking from a long GC pause might. A leader that answers
     * without confirming its leadership returns stale data.
     */
    STALE_LEADER_PAUSE,
    /**
     * Floods the leader with writes and reads far beyond what it can commit, to exercise
     * backpressure. The flood uses its own keys, outside the checked history.
     */
    OVERLOAD,
    /** A node's wall clock jumps hours forward or back (NTP step, VM migration, operator error). */
    CLOCK_JUMP,
    /** The cache limits change through the log mid-run: budgets shrink (evicting) and grow. */
    LIMITS_CHANGE,
    /**
     * Membership changes mid-run: a new node joins, a member leaves on its own (handing over
     * leadership first if it leads), or a member dies for good and an operator removes it.
     */
    MEMBERSHIP;

    public static java.util.EnumSet<Fault> all() {
        return java.util.EnumSet.allOf(Fault.class);
    }
}
