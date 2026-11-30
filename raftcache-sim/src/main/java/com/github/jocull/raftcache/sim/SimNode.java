package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.cache.CacheConfig;
import com.github.jocull.raftcache.cache.CacheStateMachine;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.core.RaftNode;
import com.github.jocull.raftcache.core.Role;

import java.util.ArrayDeque;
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
    /** This node's wall clock reads virtual time plus this; leaders stamp commands with it. */
    final long clockSkewMs;
    /** When this node last proposed a command (every command carries its clock reading). */
    long lastStampMs = Long.MIN_VALUE / 2;

    boolean crashed;
    boolean paused;
    double slowFactor = 1.0;
    long appliedIndex;
    Role lastRole = Role.FOLLOWER;
    long lastLeaderTerm = -1;
    final ArrayDeque<Message> pausedInbox = new ArrayDeque<>();
    final TreeMap<Long, Pending> pendingWrites = new TreeMap<>(); // by log index
    final TreeMap<Long, Pending> pendingReads = new TreeMap<>(); // by request id

    SimNode(String slot, RaftNode raft, int tickIntervalMs, long clockSkewMs, CacheConfig cache) {
        this.slot = slot;
        this.raft = raft;
        this.tickIntervalMs = tickIntervalMs;
        this.clockSkewMs = clockSkewMs;
        this.sm = new CacheStateMachine(cache);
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
