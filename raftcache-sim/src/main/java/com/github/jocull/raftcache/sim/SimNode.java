package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.cache.CacheMutation;
import com.github.jocull.raftcache.cache.CacheStateMachine;
import com.github.jocull.raftcache.cache.LeaderClock;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.core.RaftNode;
import com.github.jocull.raftcache.core.Role;

import java.util.ArrayDeque;
import java.util.Set;
import java.util.TreeMap;

/** One simulated process: a Raft node, its state machine, and its fate. */
final class SimNode {
    /** One attempt of an operation, waiting on this node. {@code term} is the proposal's (writes only). */
    record Pending(Op op, long term, int attempt) {
        boolean isCurrent() {
            return op.status == Op.Status.PENDING && op.attempts == attempt;
        }
    }

    /** Stable position in the cluster ("n2"); the id changes when a crashed node is replaced ("n2#2"). */
    final String slot;
    final RaftNode raft;
    final CacheStateMachine sm;
    final int tickIntervalMs;
    /** This node's wall clock reads virtual time plus this, plus any CLOCK_JUMP. */
    final long clockSkewMs;
    long wallJumpMs;
    /** Its monotonic clock runs at this rate relative to virtual time (as fast as it ticks). */
    final double clockRate;
    final LeaderClock leaderClock;

    boolean crashed;
    boolean paused;
    double slowFactor = 1.0;
    long appliedIndex;
    Role lastRole = Role.FOLLOWER;
    long lastLeaderTerm = -1;
    final ArrayDeque<Message> pausedInbox = new ArrayDeque<>();
    final TreeMap<Long, Pending> pendingWrites = new TreeMap<>(); // by log index
    final TreeMap<Long, Pending> pendingReads = new TreeMap<>(); // by request id

    SimNode(String slot, RaftNode raft, int tickIntervalMs, int nominalTickMs, long clockSkewMs,
            Set<CacheMutation> cacheMutations) {
        this.slot = slot;
        this.raft = raft;
        this.tickIntervalMs = tickIntervalMs;
        this.clockSkewMs = clockSkewMs;
        this.clockRate = (double) nominalTickMs / tickIntervalMs;
        this.sm = new CacheStateMachine(cacheMutations);
        this.leaderClock = new LeaderClock(cacheMutations);
    }

    long monotonicMs(long nowMs) {
        return Math.round(nowMs * clockRate);
    }

    long wallMs(long nowMs) {
        return nowMs + clockSkewMs + wallJumpMs;
    }

    String id() {
        return raft.id();
    }

    boolean isLive() {
        return !crashed;
    }

    boolean isAvailable() {
        return !crashed && !paused;
    }
}
