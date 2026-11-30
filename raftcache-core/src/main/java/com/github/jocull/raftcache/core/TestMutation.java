package com.github.jocull.raftcache.core;

/**
 * Deliberate bugs, for testing the tests only. The simulator enables one at a time and must
 * detect each; if it cannot, the simulator is not trustworthy. Never enable in production.
 * Several reproduce defects from the original implementation (see docs/PLAN.md, Part 1).
 */
public enum TestMutation {
    // Only mutations an outside observer can detect belong here. A follower committing beyond
    // what a message verified was tried and removed: no message flow this leader produces, even
    // with arbitrary delay and duplication, makes it observable. The rule is still enforced in
    // RaftNode and pinned by the unit test followerCommitIsBoundedByWhatTheMessageVerified.

    /** Candidates count rejected votes as granted (original defect 1). */
    COUNT_REJECTED_VOTES,
    /** Stepping down to follower discards uncommitted entries (original defect 2). */
    ROLLBACK_UNCOMMITTED_ON_STEP_DOWN,
    /** Leaders commit earlier-term entries by counting replicas (original defect 3; Raft §5.4.2). */
    COMMIT_PRIOR_TERM_ENTRIES,
    /** Grants a vote even after voting for someone else in the same term (similar to original defect 4). */
    FORGET_VOTE,
    /** Grants votes without checking the candidate's log is up to date (§5.4.1). */
    SKIP_UP_TO_DATE_CHECK,
    /** Followers accept entries without checking the previous entry matches. */
    SKIP_PREV_LOG_CHECK,
    /** Leaders answer reads without confirming they are still leader. */
    STALE_READS,
    /** Followers append snapshot chunks in arrival order, ignoring offsets and the checksum. */
    SNAPSHOT_CHUNKS_IGNORE_OFFSETS,
}
