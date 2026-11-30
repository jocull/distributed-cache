package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.core.RaftNode;
import com.github.jocull.raftcache.core.Role;

import java.util.ArrayDeque;
import java.util.TreeMap;

/** One simulated process: a Raft node, its state machine, and its fate. */
final class SimNode {
    record PendingWrite(Op op, long term) {
    }

    /** Stable position in the cluster ("n2"); the id changes when a crashed node is replaced ("n2#2"). */
    final String slot;
    final RaftNode raft;
    final KvStateMachine sm = new KvStateMachine();
    final int tickIntervalMs;

    boolean crashed;
    boolean paused;
    double slowFactor = 1.0;
    long appliedIndex;
    Role lastRole = Role.FOLLOWER;
    long lastLeaderTerm = -1;
    final ArrayDeque<Message> pausedInbox = new ArrayDeque<>();
    final TreeMap<Long, PendingWrite> pendingWrites = new TreeMap<>(); // by log index
    final TreeMap<Long, Op> pendingReads = new TreeMap<>(); // by request id

    SimNode(String slot, RaftNode raft, int tickIntervalMs) {
        this.slot = slot;
        this.raft = raft;
        this.tickIntervalMs = tickIntervalMs;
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
