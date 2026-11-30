package com.github.jocull.raftcache.cache;

/**
 * Deliberately reintroduced bugs, used only to prove the simulator can catch them (mutation
 * testing, like {@code TestMutation} in the Raft core). Production code never enables these.
 */
public enum CacheMutation {
    /** Re-executes a retried request instead of returning the remembered response. */
    SKIP_SESSION_DEDUP,
    /** Compare-and-set and conditional delete ignore the expected version. */
    IGNORE_VERSION_CHECK,
    /** Snapshots leave out client sessions, so a replica restored from one forgets them. */
    SNAPSHOT_OMITS_SESSIONS,
    /** Snapshots leave out the replicated limits, so a replica restored from one uses the defaults. */
    SNAPSHOT_OMITS_LIMITS,
    /** Leaders stamp commands with their wall clock, so a clock jump expires everything at once. */
    WALL_CLOCK_STAMPS,
}
