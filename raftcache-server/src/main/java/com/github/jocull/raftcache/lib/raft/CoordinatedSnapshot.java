package com.github.jocull.raftcache.lib.raft;

/**
 * A state-machine snapshot that knows the log coordinates its capture was taken at.
 *
 * <p>The leader pins a capture's payload to ONE wire stream and streams it in chunks
 * (SNAPSHOTS.md stage 6a); the boundary it advertises in {@code InstallSnapshot}
 * (Raft §7: {@code lastIncludedIndex}/{@code lastIncludedTerm}) MUST be the coordinates
 * the payload itself was captured at -- the only coordinates for which the payload is a
 * true image of the state machine. Advertising a boundary the payload does not cover
 * (e.g. a later committed point) strands the entries in between: the follower saves the
 * wire bytes under the advertised boundary, compacts to it, and can never re-apply the
 * gap (the replay guard blocks indices at or below its applied position). A capture
 * that does not implement this interface cannot be pinned safely, so the leader treats
 * it like a declined capture (null) and falls back to the append path.
 *
 * @see TermIndex the (term, index) coordinate type
 */
public interface CoordinatedSnapshot {
    /** Term of the last log entry applied when the snapshot was captured (0 if none). */
    long term();

    /** Index of that entry, i.e. the last applied index at capture time (0 if none -- log indices start at 1). */
    long index();
}
