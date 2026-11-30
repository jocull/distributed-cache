package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.cache.Applied;
import com.github.jocull.raftcache.cache.CacheCodec;
import com.github.jocull.raftcache.cache.CacheCommand;
import com.github.jocull.raftcache.cache.CacheLimits;
import com.github.jocull.raftcache.cache.CacheResult;
import com.github.jocull.raftcache.cache.CacheValue;
import com.github.jocull.raftcache.core.ConfChange;
import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.Membership;
import com.github.jocull.raftcache.core.MembershipPolicy;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.core.NotLeaderException;
import com.github.jocull.raftcache.core.Proposal;
import com.github.jocull.raftcache.core.ProposalDroppedException;
import com.github.jocull.raftcache.core.RaftNode;
import com.github.jocull.raftcache.core.ReadState;
import com.github.jocull.raftcache.core.Ready;
import com.github.jocull.raftcache.core.Role;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Runs one Raft cluster in virtual time, entirely on the calling thread. All randomness comes
 * from the seed and every collection iterates in a fixed order, so a seed always replays the
 * identical run.
 *
 * <p>Each node runs the real cache state machine. Clients register sessions and retry
 * timed-out requests with the same sequence number; leaders stamp commands from skewed clocks
 * and propose clock ticks, so entries expire and get evicted mid-run.
 *
 * <p>Timeline: during the fault phase the nemesis injects faults while clients issue reads,
 * writes, compare-and-sets and deletes. Then every fault is healed and the cluster must recover: elect a
 * leader, finish replacing crashed nodes, serve clients again, and converge. Invariants are
 * checked after every step; the client history is checked for linearizability at the end.
 */
public final class Simulation {
    private static final int TRACE_TAIL = 400;
    private static final long CLIENT_TIMEOUT_MS = 1_500;
    private static final int MAX_ATTEMPTS = 3;
    /** No membership change leaves fewer voters than this. */
    private static final int MIN_VOTERS = 3;
    /** Keys written by the OVERLOAD flood; kept out of the checked history. */
    static final String FLOOD_PREFIX = "flood/";
    private static final long PREMATURE_EXPIRY_SLACK_MS = 1_000;
    private static final long QUIET_BEFORE_END_MS = 2_000;
    private static final long SETTLE_MS = 3_000;
    private static final long FORMATION_LIMIT_MS = 30_000;
    private static final long MEMBERSHIP_SETTLE_MS = 12_000;

    private record Event(long time, long seq, Runnable action) {
    }

    private final SimConfig cfg;
    private final Random rnd;
    private final PriorityQueue<Event> queue = new PriorityQueue<>((a, b) -> a.time != b.time
            ? Long.compare(a.time, b.time) : Long.compare(a.seq, b.seq));
    private long now;
    private long seq;
    /** When clients, faults and the timeline start: 0, or when a cluster formed by joins is complete. */
    private long startMs;
    private long endMs;

    private final TreeMap<String, SimNode> nodes = new TreeMap<>(); // every incarnation, by id
    private final TreeMap<String, String> slotToCurrent = new TreeMap<>();
    private final TreeMap<String, Integer> incarnations = new TreeMap<>();

    private final HashMap<String, Integer> blocked = new HashMap<>(); // "a>b" -> active partitions blocking it
    private final List<Predicate<Message>> dropRules = new ArrayList<>(); // scripted scenarios only
    private double burstLoss;

    private final InvariantChecker invariants = new InvariantChecker();
    private final List<Op> history = new ArrayList<>();
    private final List<Client> clients = new ArrayList<>();
    private boolean clientsActive = true;
    private boolean faultPhase = true;
    private long nextReadId;

    private final ArrayDeque<MemberTask> memberTasks = new ArrayDeque<>();
    /** How many voters the cluster should end with, after every join, leave and removal. */
    private int targetVoters;
    private int nextSlot;

    /**
     * The first time any node applied each index: ground truth for resolving unknown outcomes,
     * and the reference every other replica's result at that index must match.
     */
    private record FirstApplied(long term, long timeMs, Applied applied) {
    }

    private record IndexTerm(long index, long term) {
    }

    private record SessionSeq(long session, long seq) {
    }

    /** When and with what result a session request first executed anywhere (it must execute only once). */
    private record Execution(long index, long timeMs, CacheResult result) {
    }

    private final HashMap<Long, FirstApplied> firstApplied = new HashMap<>();
    private final HashMap<IndexTerm, Long> proposedAt = new HashMap<>();
    private final HashMap<SessionSeq, Execution> executions = new HashMap<>();

    private final List<String> violations = new ArrayList<>();
    private final ArrayDeque<String> trace = new ArrayDeque<>();
    private long fingerprint = 17;
    private long messagesSent;
    private long messagesDropped;
    private int faultsInjected;
    private int nodesReplaced;
    private int nodesJoined;
    private int nodesLeft;
    private int nodesRemoved;
    private long evicted;
    private long expired;
    private long retriesDeduplicated;
    private long sessionsExpired;
    private long snapshotsRestored;
    private long chunkedSnapshots;
    private long overloadRejections;
    private long staleLeaderReads;
    private long clockJumps;
    private long limitChanges;
    private double maxClockRate = 1.0;
    /** The limits the operator steers the cluster to: the configured ones, or LIMITS_CHANGE's. */
    private CacheLimits targetLimits;

    /** A write with a TTL: when the leader stamped it, and its TTL. */
    private record TtlWrite(long proposedMs, long ttlMs) {
    }

    private final HashMap<Long, TtlWrite> ttlWrites = new HashMap<>(); // by version
    private boolean flooding;

    private static final class Client {
        final int id;
        Op current;
        Op registering;
        String target;
        int counter;
        long session;
        long seq;

        Client(int id) {
            this.id = id;
        }
    }

    /**
     * One membership change the operator is seeing through. A JOIN is what a server's join
     * command does (ask the leader to add it as a learner); the leader's {@link MembershipPolicy}
     * then promotes it and, for a restarted node, removes the incarnation it {@code replaces}.
     */
    private static final class MemberTask {
        enum Kind { JOIN, LEAVE, REMOVE }

        final Kind kind;
        final String id;
        final String replaces;

        MemberTask(Kind kind, String id, String replaces) {
            this.kind = kind;
            this.id = id;
            this.replaces = replaces;
        }

        @Override
        public String toString() {
            return kind + " " + id + (replaces == null ? "" : " replacing " + replaces);
        }
    }

    public Simulation(SimConfig cfg) {
        this.cfg = cfg;
        this.rnd = new Random(cfg.seed());

        this.targetLimits = cfg.cache();
    }

    public static SimResult run(SimConfig cfg) {
        return new Simulation(cfg).execute();
    }

    // region Main loop

    /**
     * Founding voters all start together; or, the way a server cluster forms, one node
     * bootstraps alone and every other node joins it.
     */
    private void startCluster(boolean viaJoins) {
        final List<String> ids = IntStream.rangeClosed(1, cfg.nodes()).mapToObj(i -> "n" + i).collect(Collectors.toList());
        nextSlot = cfg.nodes() + 1;
        targetVoters = cfg.nodes();
        if (viaJoins) {
            startNode("n1", RaftNode.bootstrap("n1", List.of("n1"), cfg.raftConfig(), nodeRandom()));
            for (String id : ids.subList(1, ids.size())) {
                startNode(id, RaftNode.join(id, cfg.raftConfig(), nodeRandom()));
                memberTasks.add(new MemberTask(MemberTask.Kind.JOIN, id, null));
            }
            trace("bootstrap n1 alone; the others join");
            return;
        }
        for (String id : ids) {
            startNode(id, RaftNode.bootstrap(id, ids, cfg.raftConfig(), nodeRandom()));
        }
    }

    private SimResult execute() {
        final boolean viaJoins = rnd.nextBoolean();
        startCluster(viaJoins);
        schedule(50, this::operator);
        if (viaJoins) {
            // A cluster forms before it takes traffic: let the joins finish first (with only
            // the always-on network loss), then start the usual timeline.
            while (!memberTasks.isEmpty() && now < FORMATION_LIMIT_MS) {
                runUntil(now + 50);
            }
            if (!memberTasks.isEmpty()) {
                violations.add("LIVENESS: the cluster never formed: " + memberTasks.peekFirst() + " unfinished after "
                        + FORMATION_LIMIT_MS + "ms");
                return finishHistory();
            }
            startMs = now;
            trace("cluster formed");
        }
        endMs = startMs + cfg.faultPhaseMs() + cfg.healPhaseMs();
        for (int i = 0; i < cfg.clients(); i++) {
            final Client c = new Client(i);
            clients.add(c);
            schedule(rnd.nextInt(50), () -> issue(c));
        }
        schedule(100 + rnd.nextInt(400), this::nemesis);
        schedule(cfg.faultPhaseMs(), this::healAll);
        schedule(endMs - now - QUIET_BEFORE_END_MS, () -> {
            clientsActive = false;
            trace("clients stopped");
        });

        runUntil(endMs);

        // The cluster gets a short grace period to finish converging (a commit index may be one
        // heartbeat away from a follower at the exact end), then must be fully live.
        // Liveness is asserted only with pre-vote and check-quorum, the production configuration.
        // Without them Raft's liveness is only probabilistic: a voter with a stale log or
        // configuration can keep raising terms and stall elections for a long time (thesis §9.6).
        // Those runs are still checked for safety and linearizability.
        // A membership change still underway gets longer: under the swarm's starved pipelines
        // (one entry per append, lossy links) a learner that joined late in the fault phase can
        // need tens of seconds to catch up. What is checked is that it finishes once faults and
        // traffic stop, not how fast; a change that is truly stuck still fails.
        final boolean assertLiveness = cfg.raft().preVote() && cfg.raft().checkQuorum();
        final SimNode leaderAtEnd = currentLeader();
        final boolean membershipBusy = !memberTasks.isEmpty()
                || leaderAtEnd != null && MembershipPolicy.nextChange(leaderAtEnd.raft) != null;
        final long settleMs = membershipBusy ? SETTLE_MS + MEMBERSHIP_SETTLE_MS : SETTLE_MS;
        String problem = violations.isEmpty() && assertLiveness ? livenessProblem() : null;
        while (problem != null && violations.isEmpty() && now < endMs + settleMs) {
            runUntil(now + 100);
            problem = livenessProblem();
        }
        if (problem != null && violations.isEmpty()) {
            violations.add(problem);
        }

        return finishHistory();
    }

    private SimResult finishHistory() {
        for (Op op : new ArrayList<>(history)) {
            if (op.status == Op.Status.PENDING) {
                op.status = Op.Status.INFO;
            }
            resolveFromGroundTruth(op);
        }
        if (violations.isEmpty()) {
            final LinearizabilityChecker.Result lin = LinearizabilityChecker.check(history);
            if (!lin.ok()) {
                violations.add("LINEARIZABILITY on key " + lin.key() + ": " + lin.explanation());
            }
        }
        return result();
    }

    /**
     * A client cannot always tell whether a write took effect, but the simulator sees every
     * node. A session request takes effect exactly when it first executes, anywhere: if it did,
     * it is OK with that execution's result, completing no later than that first application
     * (commit precedes apply, so the interval still contains the true linearization point);
     * if it never executed anywhere, it had no effect and is dropped (FAIL). A response the
     * client did receive must be that same first execution's result (exactly once). Writes
     * without a session are resolved by their log position instead.
     */
    private void resolveFromGroundTruth(Op op) {
        if (op.type == Op.Type.READ || op.type == Op.Type.REMOVE || op.status == Op.Status.FAIL) {
            return;
        }
        if (op.session != CacheCommand.NO_SESSION) {
            final Execution ex = executions.get(new SessionSeq(op.session, op.seq));
            if (ex == null) {
                if (op.status == Op.Status.OK) {
                    violations.add("SAFETY: " + op + " succeeded but never executed on any node");
                }
                op.status = Op.Status.FAIL;
                return;
            }
            if (op.status == Op.Status.OK) {
                final Op expected = new Op(-1, op.client, op.type, op.key, op.value, op.ttlMs, op.expectedVersion);
                fillFromResult(expected, ex.result());
                if (expected.writtenVersion != op.writtenVersion || expected.casResult != op.casResult
                        || expected.deleteExisted != op.deleteExisted || expected.observedVersion != op.observedVersion) {
                    violations.add("SAFETY: " + op + " was answered with a result other than its first execution at index "
                            + ex.index() + " (" + ex.result() + "): a retry applied twice");
                }
                return;
            }
            if (!fillFromResult(op, ex.result())) {
                op.status = Op.Status.FAIL;
                return;
            }
            op.status = Op.Status.OK;
            op.completeMs = Math.max(op.invokeMs, ex.timeMs());
            return;
        }
        if (op.status != Op.Status.INFO) {
            return;
        }
        final FirstApplied applied = op.proposedIndex < 0 ? null : firstApplied.get(op.proposedIndex);
        if (applied == null || applied.term() != op.proposedTerm || !fillFromResult(op, applied.applied().result())) {
            op.status = Op.Status.FAIL; // never applied, or a different entry won that index
            return;
        }
        op.status = Op.Status.OK;
        op.completeMs = Math.max(op.invokeMs, applied.timeMs());
    }

    /**
     * Replicated time may run slow (time without a leader isn't counted) but never much faster
     * than real time: no clock ticks faster than {@code maxClockRate}, and wall clocks are not
     * trusted. A TTL counts from the leader's stamp, i.e. from when the leader accepted the
     * write, not from when it committed (a state machine can't know commit time), so the check
     * measures from the proposal. The slack covers stamps that ran ahead of the replicated clock
     * on a deposed leader.
     */
    private void checkNotPremature(Applied.Removal removal) {
        final TtlWrite w = ttlWrites.remove(removal.version());
        if (w == null) {
            return;
        }
        final long elapsed = now - w.proposedMs();
        final long earliest = (long) (w.ttlMs() / maxClockRate) - PREMATURE_EXPIRY_SLACK_MS;
        if (elapsed < earliest) {
            violations.add("SAFETY at " + now + "ms: " + removal.key() + "@" + removal.version() + " with ttl "
                    + w.ttlMs() + "ms expired only " + elapsed + "ms after it was proposed (replicated time ran ahead of real time)");
        }
    }

    /** Records a write's result on the op; false if the result means it had no effect. */
    private static boolean fillFromResult(Op op, CacheResult r) {
        if (r instanceof CacheResult.Written w) {
            op.writtenVersion = w.version();
            op.casResult = true;
            return true;
        }
        if (r instanceof CacheResult.ConditionFailed c) {
            op.casResult = false;
            op.observedVersion = c.currentVersion();
            return true;
        }
        if (r instanceof CacheResult.Deleted d) {
            op.deleteExisted = d.existed();
            return true;
        }
        return false;
    }

    private void runUntil(long limitMs) {
        while (!queue.isEmpty() && violations.isEmpty() && queue.peek().time <= limitMs) {
            final Event e = queue.poll();
            now = e.time;
            try {
                e.action.run();
            } catch (RuntimeException ex) {
                violations.add("EXCEPTION at " + now + "ms: " + ex + " @ " + firstFrames(ex));
            }
            for (String v : invariants.violations()) {
                violations.add("SAFETY at " + now + "ms: " + v);
            }
            invariants.violations().clear();
        }
        now = Math.max(now, limitMs);
    }

    private void schedule(long delayMs, Runnable action) {
        queue.add(new Event(now + Math.max(0, delayMs), seq++, action));
    }

    private void trace(String event) {
        final String line = now + "ms " + event;
        fingerprint = fingerprint * 31 + line.hashCode();
        if (cfg.fullTrace()) {
            trace.addLast(line);
        } else {
            trace.addLast(line);
            if (trace.size() > TRACE_TAIL) {
                trace.removeFirst();
            }
        }
    }

    private static String firstFrames(Throwable ex) {
        final StackTraceElement[] st = ex.getStackTrace();
        return java.util.Arrays.stream(st).limit(4).map(StackTraceElement::toString).collect(Collectors.joining(" < "));
    }

    // endregion

    // region Nodes

    /** Each node's own randomness (election timeouts), drawn from the run's seed. */
    private Random nodeRandom() {
        return new Random(rnd.nextLong());
    }

    private SimNode startNode(String slot, RaftNode raft) {
        final int interval = cfg.has(Fault.CLOCK_DRIFT)
                ? Math.max(1, (int) Math.round(cfg.tickMs() * (1 - cfg.driftSpread() + 2 * cfg.driftSpread() * rnd.nextDouble())))
                : cfg.tickMs();
        final long skew = cfg.clockSkewMs() == 0 ? 0 : rnd.nextInt(2 * cfg.clockSkewMs() + 1) - cfg.clockSkewMs();
        final SimNode node = new SimNode(slot, raft, interval, cfg.tickMs(), skew, cfg.cacheMutations());
        maxClockRate = Math.max(maxClockRate, node.clockRate);
        nodes.put(raft.id(), node);
        slotToCurrent.put(slot, raft.id());
        schedule(rnd.nextInt(interval), () -> tickLoop(node));
        trace("start " + raft.id() + " tick=" + interval + "ms clock skew=" + skew + "ms");
        return node;
    }

    private void tickLoop(SimNode node) {
        if (node.crashed) {
            return;
        }
        if (!node.paused) {
            node.raft.tick();
            // A leader keeps the replicated clock moving with idle ticks (LeaderClock decides
            // when). Ticks stop with the clients, so the cluster can go quiet and converge.
            if (clientsActive && node.raft.role() == Role.LEADER && node.leaderClock.shouldTick(
                    node.monotonicMs(now), cfg.clockTickMs(), node.raft.commitIndex() >= node.raft.lastIndex())) {
                try {
                    propose(node, new CacheCommand.Tick());
                } catch (NotLeaderException | ProposalDroppedException ignored) {
                    // try again next tick
                }
            }
            drain(node);
        }
        schedule(node.tickIntervalMs, () -> tickLoop(node));
    }

    /** Handles everything the node produced, in the order Ready prescribes. */
    private void drain(SimNode node) {
        while (node.raft.hasReady()) {
            final Ready r = node.raft.ready();
            if (r.snapshotToRestore() != null) {
                node.sm.restore(r.snapshotToRestore().data());
                node.appliedIndex = r.snapshotToRestore().index();
                trace(node.id() + " restored snapshot @" + node.appliedIndex);
                snapshotsRestored++;
                if (r.snapshotToRestore().size() > cfg.raft().maxSnapshotChunkBytes()) {
                    chunkedSnapshots++;
                }
                // Writes waiting on entries the snapshot covers: their results were never seen here.
                for (var it = node.pendingWrites.entrySet().iterator(); it.hasNext(); ) {
                    final var pw = it.next();
                    if (pw.getKey() <= node.appliedIndex) {
                        it.remove();
                        attemptLost(pw.getValue(), false);
                    }
                }
            }
            for (Entry e : r.committedEntries()) {
                applyEntry(node, e);
            }
            for (ReadState rs : r.readStates()) {
                final SimNode.Pending pr = node.pendingReads.remove(rs.requestId());
                if (pr != null && pr.isCurrent()) {
                    if (node.appliedIndex < rs.index()) {
                        violations.add("SAFETY at " + now + "ms: " + node.id() + " read state index " + rs.index()
                                + " beyond applied " + node.appliedIndex);
                    }
                    final CacheValue v = node.sm.get(pr.op().key).orElse(null);
                    pr.op().readValue = v == null ? null : unpad(v.value());
                    pr.op().readVersion = v == null ? CacheCommand.ABSENT : v.version();
                    complete(pr.op(), Op.Status.OK);
                }
            }
            final boolean leaderNow = node.raft.role() == Role.LEADER;
            final boolean becameLeader = leaderNow && node.lastLeaderTerm != node.raft.term();
            if (becameLeader) {
                node.lastLeaderTerm = node.raft.term();
                if (faultPhase && cfg.has(Fault.LEADER_ISOLATION_ON_ELECTION) && rnd.nextInt(3) == 0) {
                    final String leaderId = node.id();
                    schedule(rnd.nextInt(2 * cfg.maxDelayMs() + 1), () -> isolate(leaderId, 50 + rnd.nextInt(950)));
                }
            }
            invariants.afterReady(node.raft, r.entriesToPersist(), r.committedEntries(), becameLeader);
            if (r.softState() != null && r.softState().role() != node.lastRole) {
                trace(node.id() + " " + node.lastRole + " -> " + r.softState().role() + " term " + node.raft.term());
                node.lastRole = r.softState().role();
            }
            for (Message m : r.messages()) {
                send(m);
            }
            // Compaction policy: every compactEvery entries, but keep the entries a live follower
            // still needs (RaftNode.compactionFloor) unless that means retaining too many.
            final long retainLimit = Math.max(200, 4L * cfg.compactEvery());
            final long floor = node.raft.compactionFloor();
            if (node.appliedIndex - node.raft.snapshotIndex() >= cfg.compactEvery()
                    && (node.appliedIndex <= floor || node.appliedIndex - floor > retainLimit)) {
                node.raft.compact(node.appliedIndex, node.sm.snapshot());
            }
        }
    }

    private void applyEntry(SimNode node, Entry e) {
        if (e.index() != node.appliedIndex + 1) {
            violations.add("SAFETY at " + now + "ms: " + node.id() + " applied " + e.index() + " after " + node.appliedIndex);
        }
        node.appliedIndex = e.index();
        Applied applied = null;
        if (e.payload() instanceof Entry.Command c) {
            final byte[] data = c.data();
            applied = node.sm.apply(e.index(), data);
            final FirstApplied first = firstApplied.get(e.index());
            if (first == null) {
                firstApplied.put(e.index(), new FirstApplied(e.term(), now, applied));
                recordFirstApplication(e, data, applied);
            } else if (first.term() == e.term() && !first.applied().equals(applied)) {
                // Same entry, different outcome: replicas' state machines have diverged.
                violations.add("SAFETY at " + now + "ms: replica divergence at index " + e.index() + ": "
                        + node.id() + " got " + applied + " but the first replica got " + first.applied());
            }
        } else if (e.payload() instanceof Entry.ConfigChange cc) {
            trace(node.id() + " applied config @" + e.index() + " " + describe(cc.membership()));
        }
        final SimNode.Pending pw = node.pendingWrites.remove(e.index());
        if (pw != null && pw.isCurrent()) {
            if (pw.term() == e.term() && applied != null) {
                respond(pw.op(), applied.result());
            } else {
                attemptLost(pw, true); // a different entry won that index
            }
        }
    }

    /** Ground truth from the first application of an index anywhere. */
    private void recordFirstApplication(Entry e, byte[] data, Applied applied) {
        final CacheCommand cmd;
        try {
            cmd = CacheCodec.decode(data).command();
        } catch (CacheCodec.MalformedException ex) {
            violations.add("SAFETY at " + now + "ms: undecodable command at index " + e.index() + ": " + ex.getMessage());
            return;
        }
        final CacheResult r = applied.result();
        if (applied.replayed()) {
            retriesDeduplicated++;
        }
        if (cmd instanceof CacheCommand.Put p && p.ttlMs() > 0 && r instanceof CacheResult.Written w
                && !applied.replayed()) { // a replayed retry reports the original write; it wrote nothing
            ttlWrites.put(w.version(), new TtlWrite(proposedAt.getOrDefault(new IndexTerm(e.index(), e.term()), now),
                    p.ttlMs()));
        }
        if (cmd.sessionId() != CacheCommand.NO_SESSION && !applied.replayed()
                && !(r instanceof CacheResult.SessionExpired) && !(r instanceof CacheResult.StaleRequest)) {
            executions.putIfAbsent(new SessionSeq(cmd.sessionId(), cmd.sequence()), new Execution(e.index(), now, r));
        }
        // Evictions and expiries are writes too: each takes effect at this entry's commit,
        // somewhere between its proposal and this first application.
        final long proposed = proposedAt.getOrDefault(new IndexTerm(e.index(), e.term()), now);
        for (Applied.Removal removal : applied.removals()) {
            if (removal.key().startsWith(FLOOD_PREFIX)) {
                continue; // the flood's own keys are not in the checked history
            }
            if (removal.reason() == Applied.Reason.EVICTED) {
                evicted++;
            } else {
                expired++;
                checkNotPremature(removal);
            }
            final Op op = new Op(history.size(), Op.SYSTEM, Op.Type.REMOVE, removal.key(), null, 0, removal.version());
            op.invokeMs = proposed;
            op.completeMs = now;
            op.status = Op.Status.OK;
            history.add(op);
        }
    }

    private static String describe(Membership m) {
        return "voters=" + m.voters() + (m.learners().isEmpty() ? "" : " learners=" + m.learners());
    }

    private SimNode currentLeader() {
        SimNode best = null;
        for (String id : slotToCurrent.values()) {
            final SimNode n = nodes.get(id);
            if (n.isAvailable() && n.raft.role() == Role.LEADER && (best == null || n.raft.term() > best.raft.term())) {
                best = n;
            }
        }
        return best;
    }

    private List<SimNode> liveCurrentNodes() {
        final List<SimNode> list = new ArrayList<>();
        for (String id : slotToCurrent.values()) {
            final SimNode n = nodes.get(id);
            if (n.isLive()) {
                list.add(n);
            }
        }
        return list;
    }

    // endregion

    // region Network

    private static String link(String from, String to) {
        return from + ">" + to;
    }

    private boolean isBlocked(String from, String to) {
        return blocked.getOrDefault(link(from, to), 0) > 0;
    }

    private boolean isDropped(Message m) {
        for (Predicate<Message> rule : dropRules) {
            if (rule.test(m)) {
                return true;
            }
        }
        return false;
    }

    private void send(Message m) {
        messagesSent++;
        if (isBlocked(m.from(), m.to()) || isDropped(m)) {
            messagesDropped++;
            return;
        }
        final double loss = (cfg.has(Fault.LOSSY_NETWORK) ? cfg.lossRate() : 0) + burstLoss;
        if (loss > 0 && rnd.nextDouble() < loss) {
            messagesDropped++;
            return;
        }
        scheduleDelivery(m);
        if (cfg.has(Fault.LOSSY_NETWORK) && rnd.nextDouble() < cfg.duplicateRate()) {
            scheduleDelivery(m);
        }
    }

    private void scheduleDelivery(Message m) {
        final SimNode from = nodes.get(m.from());
        final SimNode to = nodes.get(m.to());
        // The slower end decides. Multiplying both ends' factors compounded two SLOW_NODE faults
        // into delays of several seconds that outlived healing, stalling elections afterwards
        // with stale same-term heartbeats (seed 11745): unbounded delay, not a Raft bug.
        double factor = 1.0;
        if (from != null) {
            factor = Math.max(factor, from.slowFactor);
        }
        if (to != null) {
            factor = Math.max(factor, to.slowFactor);
        }
        final int base = cfg.minDelayMs() + rnd.nextInt(cfg.maxDelayMs() - cfg.minDelayMs() + 1);
        schedule(Math.round(base * factor), () -> deliver(m));
    }

    private void deliver(Message m) {
        final SimNode to = nodes.get(m.to());
        if (to == null || to.crashed || isBlocked(m.from(), m.to()) || isDropped(m)) {
            messagesDropped++;
            return;
        }
        if (to.paused) {
            to.pausedInbox.addLast(m);
            return;
        }
        if (cfg.fullTrace() && !(m instanceof Message.Heartbeat) && !(m instanceof Message.HeartbeatResponse)) {
            trace("deliver " + m);
        }
        to.raft.step(m);
        drain(to);
    }

    // endregion

    // region Clients

    private Proposal propose(SimNode node, CacheCommand command) {
        final long stamp = node.leaderClock.stamp(node.raft.term(), node.monotonicMs(now), node.wallMs(now),
                node.sm.clockMs());
        final Proposal p = node.raft.propose(CacheCodec.encode(stamp, command));
        proposedAt.put(new IndexTerm(p.index(), p.term()), now);
        if (cfg.fullTrace()) {
            trace(node.id() + " proposed @" + p.index() + " stamp=" + stamp + " replicatedClock=" + node.sm.clockMs()
                    + " " + command.getClass().getSimpleName());
        }
        return p;
    }

    /** Starts (or retries) the client's current operation; a client without a session registers first. */
    private void issue(Client c) {
        if (!clientsActive) {
            return;
        }
        final Op op;
        if (c.session == CacheCommand.NO_SESSION) {
            if (c.registering == null) {
                c.registering = new Op(-1, c.id, Op.Type.REGISTER, "", null, 0, 0);
            }
            op = c.registering;
        } else {
            if (c.current == null) {
                c.current = newOp(c);
            }
            op = c.current;
        }
        final SimNode target = pickNode(c);
        if (target == null || target.paused) {
            c.target = null; // connection refused or timed out; try elsewhere
            schedule(10 + rnd.nextInt(40), () -> issue(c));
            return;
        }
        final int attempt = op.attempts + 1;
        try {
            if (op.type == Op.Type.READ) {
                final long requestId = ++nextReadId;
                target.raft.requestRead(requestId);
                op.attempts = attempt;
                target.pendingReads.put(requestId, new SimNode.Pending(op, 0, attempt));
            } else {
                final Proposal p = propose(target, command(op));
                op.attempts = attempt;
                target.pendingWrites.put(p.index(), new SimNode.Pending(op, p.term(), attempt));
                op.proposedIndex = p.index();
                op.proposedTerm = p.term();
            }
        } catch (NotLeaderException ex) {
            c.target = ex.leaderHint();
            schedule(1 + rnd.nextInt(5), () -> issue(c));
            return;
        } catch (ProposalDroppedException ex) {
            if (ex.getMessage().startsWith("overloaded")) {
                overloadRejections++;
            }
            schedule(10 + rnd.nextInt(30), () -> issue(c));
            return;
        }
        if (attempt == 1 && op.type != Op.Type.REGISTER) {
            op.invokeMs = now;
            history.add(op);
        }
        c.target = target.id();
        drain(target);
        schedule(CLIENT_TIMEOUT_MS, () -> {
            if (op.status == Op.Status.PENDING && op.attempts == attempt) {
                target.pendingReads.values().removeIf(p -> p.op() == op);
                target.pendingWrites.values().removeIf(p -> p.op() == op);
                attemptLost(new SimNode.Pending(op, 0, attempt), false);
            }
        });
    }

    /** The value as stored: the short value, then any padding after Op.PAD. */
    private static byte[] padded(Op op) {
        if (op.value == null) {
            return null;
        }
        final byte[] head = op.value.getBytes(StandardCharsets.UTF_8);
        if (op.padBytes == 0) {
            return head;
        }
        final byte[] b = new byte[head.length + 1 + op.padBytes];
        System.arraycopy(head, 0, b, 0, head.length);
        Arrays.fill(b, head.length, b.length, (byte) 'x');
        b[head.length] = (byte) Op.PAD;
        return b;
    }

    private static String unpad(byte[] stored) {
        final String s = new String(stored, StandardCharsets.UTF_8);
        final int cut = s.indexOf(Op.PAD);
        return cut < 0 ? s : s.substring(0, cut);
    }

    private static CacheCommand command(Op op) {
        final byte[] value = padded(op);
        return switch (op.type) {
            case REGISTER -> new CacheCommand.RegisterSession();
            case WRITE -> new CacheCommand.Put(op.session, op.seq, op.key, value, new TreeMap<>(), op.ttlMs,
                    CacheCommand.ANY_VERSION);
            case CAS -> new CacheCommand.Put(op.session, op.seq, op.key, value, new TreeMap<>(), 0, op.expectedVersion);
            case DELETE -> new CacheCommand.Delete(op.session, op.seq, op.key, CacheCommand.ANY_VERSION);
            default -> throw new IllegalArgumentException("not a command: " + op);
        };
    }

    /**
     * An attempt failed or its outcome is unknown. Clients retry with the same session and
     * sequence number, so a retry never applies twice; after {@link #MAX_ATTEMPTS} the outcome
     * stays unknown. Scripted writes have no session and are not retried: {@code definite}
     * means a different entry took their log index, so they failed.
     */
    private void attemptLost(SimNode.Pending p, boolean definite) {
        final Op op = p.op();
        if (!p.isCurrent() || op.lostAttempt == p.attempt()) {
            return; // stale, or this attempt's loss was already handled
        }
        op.lostAttempt = p.attempt();
        if (op.client < 0) {
            complete(op, definite ? Op.Status.FAIL : Op.Status.INFO);
            return;
        }
        if (op.type == Op.Type.REGISTER || op.attempts < MAX_ATTEMPTS) {
            final Client c = clients.get(op.client);
            c.target = null;
            schedule(rnd.nextInt(20), () -> {
                if (op.status == Op.Status.PENDING && op.attempts == p.attempt()) {
                    issue(c);
                }
            });
            return;
        }
        complete(op, Op.Status.INFO);
    }

    /** The response to the attempt a client is waiting on. */
    private void respond(Op op, CacheResult r) {
        if (op.type == Op.Type.REGISTER) {
            if (r instanceof CacheResult.SessionRegistered s) {
                op.writtenVersion = s.sessionId();
                if (op.client >= 0) {
                    final Client c = clients.get(op.client);
                    c.session = s.sessionId();
                    c.seq = 0;
                    trace("client c" + c.id + " registered session " + s.sessionId());
                }
            }
            complete(op, Op.Status.OK);
            return;
        }
        if (r instanceof CacheResult.SessionExpired) {
            sessionsExpired++;
            if (op.client >= 0) {
                clients.get(op.client).session = CacheCommand.NO_SESSION; // register again
            }
            complete(op, Op.Status.INFO); // an earlier attempt may still have applied
            return;
        }
        if (r instanceof CacheResult.StaleRequest) {
            complete(op, Op.Status.INFO);
            return;
        }
        if (r instanceof CacheResult.Invalid i) {
            violations.add("SAFETY at " + now + "ms: " + op + " rejected as invalid: " + i.reason());
            return;
        }
        complete(op, fillFromResult(op, r) ? Op.Status.OK : Op.Status.FAIL);
    }

    private SimNode pickNode(Client c) {
        if (c.target != null) {
            final SimNode preferred = nodes.get(c.target);
            if (preferred != null && preferred.isLive()) {
                return preferred;
            }
        }
        final List<SimNode> live = liveCurrentNodes();
        return live.isEmpty() ? null : live.get(rnd.nextInt(live.size()));
    }

    private Op newOp(Client c) {
        final String key = "k" + rnd.nextInt(cfg.keys());
        final int roll = rnd.nextInt(100);
        final int id = history.size() + 1_000_000 * (c.id + 1) + c.counter;
        c.counter++;
        if (roll < 35) {
            return new Op(id, c.id, Op.Type.READ, key, null, 0, 0);
        }
        final String value = "c" + c.id + "v" + c.counter;
        final Op op;
        if (roll < 65) {
            // A quarter short TTLs (they expire mid-run), an eighth long ones (precise checks).
            final int ttlRoll = rnd.nextInt(8);
            final long ttl = ttlRoll < 2 ? 50 + rnd.nextInt(1_500) : ttlRoll == 2 ? 2_000 + rnd.nextInt(4_000) : 0;
            op = new Op(id, c.id, Op.Type.WRITE, key, value, ttl, 0);
        } else if (roll < 85) {
            // Compare-and-set against a plausible version: the latest this client knows of.
            op = new Op(id, c.id, Op.Type.CAS, key, value, 0, lastKnownVersion(key));
        } else {
            op = new Op(id, c.id, Op.Type.DELETE, key, null, 0, 0);
        }
        if (cfg.maxValueBytes() > 0 && op.value != null) {
            // Log-uniform from 100 bytes to the maximum, and one write in a hundred of 1 MB.
            op.padBytes = rnd.nextInt(100) == 0 ? 1024 * 1024
                    : (int) Math.round(100 * Math.pow(cfg.maxValueBytes() / 100.0, rnd.nextDouble()));
        }
        op.session = c.session;
        op.seq = ++c.seq;
        return op;
    }

    private long lastKnownVersion(String key) {
        for (int i = history.size() - 1; i >= 0 && i >= history.size() - 50; i--) {
            final Op op = history.get(i);
            if (op.key.equals(key) && op.status == Op.Status.OK) {
                switch (op.type) {
                    case READ -> {
                        return op.readVersion;
                    }
                    case WRITE -> {
                        return op.writtenVersion;
                    }
                    case CAS -> {
                        return op.casResult ? op.writtenVersion : op.observedVersion;
                    }
                    default -> {
                        return CacheCommand.ABSENT;
                    }
                }
            }
        }
        return CacheCommand.ABSENT;
    }

    private void complete(Op op, Op.Status status) {
        if (op.status != Op.Status.PENDING) {
            return;
        }
        op.status = status;
        op.completeMs = now;
        if (op.type != Op.Type.REGISTER) {
            trace("client " + op);
        }
        if (op.client < 0) {
            return; // a scripted operation; no client loop to continue
        }
        final Client c = clients.get(op.client);
        if (c.registering == op) {
            c.registering = null;
            schedule(rnd.nextInt(10), () -> issue(c));
        } else if (c.current == op) {
            c.current = null;
            schedule(rnd.nextInt(10), () -> issue(c));
        }
    }

    // endregion

    // region Nemesis and operator

    private void nemesis() {
        if (!faultPhase) {
            return;
        }
        final List<Fault> options = new ArrayList<>();
        for (Fault f : new Fault[]{Fault.PARTITION, Fault.DROP_BURST, Fault.SLOW_NODE, Fault.PAUSE, Fault.CRASH,
                Fault.LEADERSHIP_TRANSFER, Fault.STALE_LEADER_PAUSE, Fault.OVERLOAD, Fault.CLOCK_JUMP,
                Fault.LIMITS_CHANGE, Fault.MEMBERSHIP}) {
            if (cfg.has(f)) {
                options.add(f);
            }
        }
        if (options.isEmpty()) {
            return;
        }
        final Fault fault = options.get(rnd.nextInt(options.size()));
        switch (fault) {
            case PARTITION -> partition();
            case DROP_BURST -> {
                burstLoss = 0.2 + 0.5 * rnd.nextDouble();
                trace(String.format("nemesis: drop burst %.0f%%", burstLoss * 100));
                schedule(100 + rnd.nextInt(1400), () -> burstLoss = 0);
            }
            case SLOW_NODE -> {
                final List<SimNode> live = liveCurrentNodes();
                final SimNode n = live.get(rnd.nextInt(live.size()));
                n.slowFactor = 3 + rnd.nextInt(12);
                trace("nemesis: slow " + n.id() + " x" + n.slowFactor);
                schedule(200 + rnd.nextInt(1800), () -> n.slowFactor = 1.0);
            }
            case PAUSE -> {
                final List<SimNode> live = liveCurrentNodes();
                final SimNode n = live.get(rnd.nextInt(live.size()));
                if (!n.paused) {
                    n.paused = true;
                    trace("nemesis: pause " + n.id());
                    schedule(100 + rnd.nextInt(2400), () -> resume(n));
                }
            }
            case CRASH -> crash();
            case MEMBERSHIP -> membershipChange();
            case STALE_LEADER_PAUSE -> {
                final SimNode leader = currentLeader();
                if (leader != null) {
                    leader.paused = true;
                    // Long enough for the others to notice and elect someone else.
                    final long pauseMs = 3L * cfg.raft().electionTicks() * cfg.tickMs() + rnd.nextInt(1_000);
                    trace("nemesis: pause leader " + leader.id() + " for " + pauseMs + "ms, then read from it");
                    schedule(pauseMs, () -> {
                        readBeforeNetwork(leader, "k" + rnd.nextInt(cfg.keys()));
                        resume(leader);
                    });
                }
            }
            case CLOCK_JUMP -> {
                final List<SimNode> live = liveCurrentNodes();
                final SimNode n = rnd.nextBoolean() && currentLeader() != null ? currentLeader()
                        : live.get(rnd.nextInt(live.size()));
                final long jump = (rnd.nextBoolean() ? 1 : -1) * (3_600_000L + rnd.nextInt(86_400_000));
                n.wallJumpMs += jump;
                clockJumps++;
                trace("nemesis: " + n.id() + " wall clock jumps " + jump + "ms");
            }
            case LIMITS_CHANGE -> {
                final long[] budgets = {Long.MAX_VALUE, 150, 250, 600};
                targetLimits = targetLimits.withMaxBytes(budgets[rnd.nextInt(budgets.length)]);
                trace("nemesis: cache limits -> " + targetLimits);
            }
            case OVERLOAD -> {
                if (!flooding) {
                    flooding = true;
                    final long durationMs = 200 + rnd.nextInt(1_300);
                    trace("nemesis: overload for " + durationMs + "ms");
                    schedule(1, this::flood);
                    schedule(durationMs, () -> flooding = false);
                }
            }
            case LEADERSHIP_TRANSFER -> {
                final SimNode leader = currentLeader();
                if (leader != null) {
                    final List<String> others = new ArrayList<>(leader.raft.membership().voters());
                    others.remove(leader.id());
                    if (!others.isEmpty()) {
                        final String target = others.get(rnd.nextInt(others.size()));
                        try {
                            leader.raft.transferLeadership(target);
                            trace("nemesis: transfer leadership " + leader.id() + " -> " + target);
                            drain(leader);
                        } catch (NotLeaderException | ProposalDroppedException ignored) {
                            // fine; nothing to transfer right now
                        }
                    }
                }
            }
            default -> {
            }
        }
        faultsInjected++;
        schedule(100 + rnd.nextInt(600), this::nemesis);
    }

    /**
     * One step of the OVERLOAD flood: a write and sometimes a read at the leader, whether or not
     * it can keep up. Rejections are backpressure working; accepted entries are ordinary log
     * entries on keys outside the checked history.
     */
    private void flood() {
        if (!flooding || !faultPhase) {
            flooding = false;
            return;
        }
        final SimNode leader = currentLeader();
        if (leader != null) {
            try {
                propose(leader, new CacheCommand.Put(CacheCommand.NO_SESSION, 0, FLOOD_PREFIX + rnd.nextInt(4),
                        ("x".repeat(rnd.nextInt(40))).getBytes(StandardCharsets.UTF_8)));
                if (rnd.nextInt(3) == 0) {
                    leader.raft.requestRead(-(++nextReadId)); // nobody waits on these
                }
            } catch (ProposalDroppedException ex) {
                overloadRejections++;
            } catch (NotLeaderException ignored) {
                // leadership moved; next step finds the new leader
            }
            drain(leader);
        }
        schedule(1, this::flood);
    }

    /**
     * A client read handed to a node before it processes anything from the network, as when a
     * paused process wakes. Recorded in the checked history: if the node answers without
     * confirming it is still leader, the read can be stale and linearizability fails.
     */
    private Op readBeforeNetwork(SimNode node, String key) {
        final Op op = new Op(history.size(), Op.SCRIPTED, Op.Type.READ, key, null, 0, 0);
        if (node.crashed || node.raft.role() != Role.LEADER) {
            return op;
        }
        try {
            final long requestId = ++nextReadId;
            node.raft.requestRead(requestId);
            op.attempts = 1;
            op.invokeMs = now;
            node.pendingReads.put(requestId, new SimNode.Pending(op, 0, 1));
            history.add(op);
            staleLeaderReads++;
            trace(node.id() + " handed a read of " + key + " before its network input");
        } catch (NotLeaderException | ProposalDroppedException ignored) {
            // refused: nothing was read
        }
        final boolean wasPaused = node.paused;
        node.paused = false; // let this one drain happen
        drain(node);
        node.paused = wasPaused;
        return op;
    }

    private void partition() {
        final List<SimNode> live = liveCurrentNodes();
        final List<String> ids = live.stream().map(SimNode::id).collect(Collectors.toList());
        final List<String> links = new ArrayList<>();
        final int variant = rnd.nextInt(4);
        String description;
        switch (variant) {
            case 0, 1 -> {
                final SimNode leader = currentLeader();
                final String isolated = variant == 1 && leader != null ? leader.id() : ids.get(rnd.nextInt(ids.size()));
                for (String other : ids) {
                    if (!other.equals(isolated)) {
                        links.add(link(isolated, other));
                        links.add(link(other, isolated));
                    }
                }
                description = "isolate " + isolated;
            }
            case 2 -> {
                final List<String> sideA = new ArrayList<>();
                final List<String> sideB = new ArrayList<>();
                for (String id : ids) {
                    (rnd.nextBoolean() ? sideA : sideB).add(id);
                }
                for (String a : sideA) {
                    for (String b : sideB) {
                        links.add(link(a, b));
                        links.add(link(b, a));
                    }
                }
                description = "split " + sideA + " | " + sideB;
            }
            default -> {
                final String a = ids.get(rnd.nextInt(ids.size()));
                final String b = ids.get(rnd.nextInt(ids.size()));
                if (!a.equals(b)) {
                    links.add(link(a, b));
                }
                description = "one-way block " + a + " -> " + b;
            }
        }
        links.forEach(l -> blocked.merge(l, 1, Integer::sum));
        trace("nemesis: partition " + description);
        schedule(200 + rnd.nextInt(2800), () -> {
            links.forEach(l -> blocked.computeIfPresent(l, (k, v) -> v > 1 ? v - 1 : null));
            trace("nemesis: heal " + description);
        });
    }

    private void isolate(String id, long durationMs) {
        if (!faultPhase) {
            return;
        }
        final List<String> links = new ArrayList<>();
        for (SimNode other : liveCurrentNodes()) {
            if (!other.id().equals(id)) {
                links.add(link(id, other.id()));
                links.add(link(other.id(), id));
            }
        }
        links.forEach(l -> blocked.merge(l, 1, Integer::sum));
        faultsInjected++;
        trace("nemesis: isolate new leader " + id + " for " + durationMs + "ms");
        schedule(durationMs, () -> {
            links.forEach(l -> blocked.computeIfPresent(l, (k, v) -> v > 1 ? v - 1 : null));
            trace("nemesis: heal isolated leader " + id);
        });
    }

    private void resume(SimNode n) {
        if (!n.paused) {
            return;
        }
        n.paused = false;
        trace("resume " + n.id() + " (" + n.pausedInbox.size() + " queued messages)");
        if (n.crashed) {
            n.pausedInbox.clear();
            return;
        }
        while (!n.pausedInbox.isEmpty() && !n.paused) {
            n.raft.step(n.pausedInbox.removeFirst());
            drain(n);
        }
    }

    /**
     * Kills a voter, losing its memory, but only while enough voters stay alive to form a
     * majority and no other replacement is underway. In-memory Raft tolerates a minority of
     * losses; a lost majority is real data loss (docs/PLAN.md D1).
     */
    private void crash() {
        if (!memberTasks.isEmpty()) {
            return;
        }
        final SimNode leader = currentLeader();
        if (leader == null) {
            return;
        }
        final Membership m = leader.raft.membership();
        final List<SimNode> liveVoters = new ArrayList<>();
        for (String voter : m.voters()) {
            final SimNode n = nodes.get(voter);
            if (n != null && n.isLive()) {
                liveVoters.add(n);
            }
        }
        if (liveVoters.size() - 1 < m.majority() || !m.learners().isEmpty()) {
            return;
        }
        final SimNode victim = liveVoters.get(rnd.nextInt(liveVoters.size()));
        kill(victim, "crash");

        // The process restarts with no memory, under a new incarnation, and joins through its seeds.
        final int incarnation = incarnations.merge(victim.slot, 2, (a, b) -> a + 1);
        final String newId = victim.slot + "#" + incarnation;
        startNode(victim.slot, RaftNode.join(newId, cfg.raftConfig(), nodeRandom()));
        memberTasks.add(new MemberTask(MemberTask.Kind.JOIN, newId, victim.id()));
    }

    /** The process dies: its memory is gone and its waiting clients get no answer. */
    private void kill(SimNode victim, String why) {
        victim.crashed = true;
        victim.pausedInbox.clear();
        trace("nemesis: " + why + " " + victim.id());
        final List<SimNode.Pending> lost = new ArrayList<>(victim.pendingWrites.values());
        lost.addAll(victim.pendingReads.values());
        victim.pendingWrites.clear();
        victim.pendingReads.clear();
        lost.forEach(p -> attemptLost(p, false));
    }

    /**
     * A join, a leave, or a death and removal, while every voter is up (so the cluster keeps a
     * spare voter throughout) and no other change is underway. Clusters stay between
     * {@link #MIN_VOTERS} and two more than they started with.
     */
    private void membershipChange() {
        final SimNode leader = currentLeader();
        if (!memberTasks.isEmpty() || leader == null) {
            return;
        }
        final Membership m = leader.raft.membership();
        final List<SimNode> voters = new ArrayList<>();
        for (String voter : m.voters()) {
            final SimNode n = nodes.get(voter);
            if (n == null || !n.isLive()) {
                return;
            }
            voters.add(n);
        }
        if (!m.learners().isEmpty()) {
            return;
        }
        final boolean canShrink = voters.size() > MIN_VOTERS;
        final boolean canGrow = voters.size() < cfg.nodes() + 2;
        final int choice = rnd.nextInt(3);
        if (choice == 0 && canGrow || !canShrink) {
            if (!canGrow) {
                return;
            }
            final String id = "n" + nextSlot++;
            startNode(id, RaftNode.join(id, cfg.raftConfig(), nodeRandom()));
            memberTasks.add(new MemberTask(MemberTask.Kind.JOIN, id, null));
            targetVoters++;
            trace("nemesis: " + id + " joins");
        } else if (choice == 1) {
            final SimNode leaver = voters.get(rnd.nextInt(voters.size()));
            memberTasks.add(new MemberTask(MemberTask.Kind.LEAVE, leaver.id(), null));
            targetVoters--;
            trace("nemesis: " + leaver.id() + " leaves");
        } else {
            final SimNode victim = voters.get(rnd.nextInt(voters.size()));
            kill(victim, "kill for good");
            slotToCurrent.remove(victim.slot);
            memberTasks.add(new MemberTask(MemberTask.Kind.REMOVE, victim.id(), null));
            targetVoters--;
        }
    }

    /**
     * Each round: the leader's own policy (shared with the server: promote caught-up learners,
     * replace older incarnations), then one step of the current membership task. Every step is
     * re-derived from the leader's configuration, so a change lost in a leadership change is
     * simply proposed again.
     */
    private void operator() {
        schedule(50, this::operator);
        final SimNode leader = currentLeader();
        if (leader == null) {
            return;
        }
        // Limits go through the log; propose until the leader's state machine has them.
        if (!leader.sm.limits().equals(targetLimits) && rnd.nextInt(4) == 0) {
            try {
                propose(leader, new CacheCommand.SetLimits(targetLimits));
                limitChanges++;
                trace("operator: set limits " + targetLimits);
            } catch (NotLeaderException | ProposalDroppedException ignored) {
                // next round
            }
            drain(leader);
        }
        final ConfChange policy = MembershipPolicy.nextChange(leader.raft);
        if (policy != null) {
            try {
                leader.raft.proposeConfChange(policy);
                trace("leader " + leader.id() + " policy: " + policy.type() + " " + policy.nodeId());
            } catch (NotLeaderException | ProposalDroppedException ignored) {
                // retry on the next round
            }
            drain(leader);
            return;
        }
        final MemberTask t = memberTasks.peekFirst();
        if (t != null) {
            try {
                if (stepTask(leader, t)) {
                    memberTasks.removeFirst();
                    trace("operator: done " + t);
                }
            } catch (NotLeaderException | ProposalDroppedException ignored) {
                // retry on the next round
            }
            drain(leader);
        }
    }

    /** One step of {@code t} through {@code leader}; true once it is complete and committed. */
    private boolean stepTask(SimNode leader, MemberTask t) {
        final Membership m = leader.raft.membership();
        final Membership committed = leader.raft.committedMembership();
        switch (t.kind) {
            case JOIN -> {
                if (!m.contains(t.id)) {
                    // The joiner's request to the leader, with its advertised addresses.
                    leader.raft.proposeConfChange(ConfChange.addLearner(t.id, t.id + ":7000", t.id + ":8000"));
                    trace("operator: " + t.id + " asks to join");
                    return false;
                }
                // Promotion and replacing the old incarnation are the leader policy's job.
                if (committed.isVoter(t.id) && (t.replaces == null || !committed.contains(t.replaces))) {
                    if (t.replaces != null) {
                        nodesReplaced++;
                    } else {
                        nodesJoined++;
                    }
                    return true;
                }
                return false;
            }
            case LEAVE -> {
                if (leader.id().equals(t.id)) {
                    // A leader that leaves hands over first, to the most caught-up other voter.
                    String target = null;
                    for (String v : m.voters()) {
                        if (!v.equals(t.id) && (target == null
                                || leader.raft.matchIndexOf(v) > leader.raft.matchIndexOf(target))) {
                            target = v;
                        }
                    }
                    if (target != null) {
                        leader.raft.transferLeadership(target);
                        trace("operator: leaving leader " + t.id + " hands over to " + target);
                    }
                    return false;
                }
                if (m.contains(t.id)) {
                    MembershipPolicy.checkRemoval(m, t.id);
                    leader.raft.proposeConfChange(ConfChange.remove(t.id));
                    trace("operator: " + t.id + " asks to be removed");
                    return false;
                }
                if (committed.contains(t.id)) {
                    return false;
                }
                // Removal committed: the node stops serving and exits.
                final SimNode leaver = nodes.get(t.id);
                if (!leaver.crashed) {
                    kill(leaver, "leave complete, exit");
                }
                slotToCurrent.remove(leaver.slot);
                nodesLeft++;
                return true;
            }
            case REMOVE -> {
                if (m.contains(t.id)) {
                    MembershipPolicy.checkRemoval(m, t.id);
                    leader.raft.proposeConfChange(ConfChange.remove(t.id));
                    trace("operator: remove dead " + t.id);
                    return false;
                }
                if (committed.contains(t.id)) {
                    return false;
                }
                nodesRemoved++;
                return true;
            }
            default -> throw new IllegalStateException();
        }
    }

    private void healAll() {
        faultPhase = false;
        targetLimits = cfg.cache();
        blocked.clear();
        burstLoss = 0;
        for (SimNode n : nodes.values()) {
            n.slowFactor = 1.0;
        }
        for (SimNode n : new ArrayList<>(nodes.values())) {
            if (n.paused) {
                resume(n);
            }
        }
        trace("heal all: faults stopped");
        for (SimNode n : liveCurrentNodes()) {
            trace("  state " + n.raft + " applied=" + n.appliedIndex);
        }
    }

    // endregion

    // region Final checks

    /** Null when the cluster is fully live and converged; otherwise what is wrong. */
    private String livenessProblem() {
        final SimNode leader = currentLeader();
        if (leader == null) {
            return "LIVENESS: no leader " + cfg.healPhaseMs() + "ms after healing; nodes: "
                    + liveCurrentNodes().stream().map(n -> n.raft.toString()).collect(Collectors.joining("; "));
        }
        if (!memberTasks.isEmpty()) {
            return "LIVENESS: membership task " + memberTasks.peekFirst() + " never finished; leader config "
                    + describe(leader.raft.membership());
        }
        final ConfChange pending = MembershipPolicy.nextChange(leader.raft);
        if (pending != null) {
            return "LIVENESS: leader policy still wants " + pending + "; config " + describe(leader.raft.membership());
        }
        if (!leader.sm.limits().equals(cfg.cache())) {
            return "LIVENESS: leader " + leader.id() + " has cache limits " + leader.sm.limits() + ", not " + cfg.cache();
        }
        final Membership m = leader.raft.membership();
        if (m.voters().size() != targetVoters || !m.learners().isEmpty()) {
            return "LIVENESS: final configuration " + describe(m) + " is not " + targetVoters + " voters";
        }
        for (String member : m.members()) {
            final SimNode n = nodes.get(member);
            if (n == null || !n.isLive()) {
                return "LIVENESS: configuration member " + member + " is not alive";
            }
            if (n.raft.commitIndex() != leader.raft.commitIndex() || n.appliedIndex != leader.appliedIndex) {
                return "LIVENESS: " + member + " did not converge: commit " + n.raft.commitIndex() + " applied "
                        + n.appliedIndex + " vs leader " + leader.id() + " commit " + leader.raft.commitIndex()
                        + " applied " + leader.appliedIndex;
            }
            if (!Arrays.equals(n.sm.snapshot(), leader.sm.snapshot())) {
                return "LIVENESS: " + member + " state differs from leader " + leader.id() + " at the same index";
            }
        }
        final long afterHeal = history.stream()
                .filter(op -> op.isClientOp() && op.status == Op.Status.OK && op.invokeMs >= startMs + cfg.faultPhaseMs())
                .count();
        if (afterHeal == 0 && cfg.clients() > 0) {
            return "LIVENESS: no client operation succeeded after healing";
        }
        return null;
    }

    private SimResult result() {
        int ok = 0;
        int failed = 0;
        int unknown = 0;
        for (Op op : history) {
            if (op.type == Op.Type.REMOVE) {
                continue;
            }
            switch (op.status) {
                case OK -> ok++;
                case FAIL -> failed++;
                case INFO -> unknown++;
                default -> {
                }
            }
        }
        long maxTerm = 0;
        for (SimNode n : nodes.values()) {
            maxTerm = Math.max(maxTerm, n.raft.term());
        }
        long fp = fingerprint;
        for (SimNode n : nodes.values()) {
            fp = fp * 31 + n.raft.commitIndex();
            fp = fp * 31 + Arrays.hashCode(n.sm.snapshot());
        }
        return new SimResult(cfg, violations, ok, failed, unknown, invariants.leaders().size(), maxTerm,
                messagesSent, messagesDropped, faultsInjected,
                new SimResult.MemberStats(nodesReplaced, nodesJoined, nodesLeft, nodesRemoved),
                new SimResult.CacheStats(evicted, expired, retriesDeduplicated, sessionsExpired, snapshotsRestored,
                        overloadRejections, staleLeaderReads, clockJumps, limitChanges, chunkedSnapshots),
                fp, new ArrayList<>(trace));
    }

    // endregion

    // region Scripted scenarios
    //
    // The same cluster, network and checkers, driven step by step instead of by the nemesis and
    // clients. For interleavings too narrow for random faults to find (Raft's Figure 8).

    /** A cluster with no clients, nemesis or operator; the test drives everything. */
    static Simulation scripted(SimConfig cfg) {
        final Simulation sim = new Simulation(cfg);
        sim.startCluster(false);
        return sim;
    }

    void runFor(long ms) {
        runUntil(now + ms);
    }

    /** Cuts every link to and from {@code id} until {@link #healNetwork()}. */
    void isolate(String id) {
        for (String other : nodes.keySet()) {
            if (!other.equals(id)) {
                blocked.merge(link(id, other), 1, Integer::sum);
                blocked.merge(link(other, id), 1, Integer::sum);
            }
        }
        trace("script: isolate " + id);
    }

    /** Undoes {@link #isolate(String)} for one node. */
    void reconnect(String id) {
        for (String other : nodes.keySet()) {
            if (!other.equals(id)) {
                blocked.computeIfPresent(link(id, other), (k, v) -> v > 1 ? v - 1 : null);
                blocked.computeIfPresent(link(other, id), (k, v) -> v > 1 ? v - 1 : null);
            }
        }
        trace("script: reconnect " + id);
    }

    void clearDropRules() {
        dropRules.clear();
    }

    void dropWhere(Predicate<Message> rule) {
        dropRules.add(rule);
    }

    void healNetwork() {
        blocked.clear();
        dropRules.clear();
        trace("script: heal network");
    }

    String leaderId() {
        final SimNode leader = currentLeader();
        return leader == null ? null : leader.id();
    }

    SimNode node(String id) {
        return nodes.get(id);
    }

    /** Proposes a write through {@code nodeId}, recording it in the checked history. */
    Op write(String nodeId, String key, String value) {
        return write(nodeId, key, value, CacheCommand.NO_SESSION, 0);
    }

    /** A write in a client session; proposing the same session and sequence again is a retry. */
    Op write(String nodeId, String key, String value, long session, long seq) {
        return write(nodeId, key, value, session, seq, 0);
    }

    /** A write with a time to live. */
    Op writeWithTtl(String nodeId, String key, String value, long ttlMs) {
        return write(nodeId, key, value, CacheCommand.NO_SESSION, 0, ttlMs);
    }

    private Op write(String nodeId, String key, String value, long session, long seq, long ttlMs) {
        final Op op = new Op(history.size(), Op.SCRIPTED, Op.Type.WRITE, key, value, ttlMs, 0);
        op.session = session;
        op.seq = seq;
        submit(nodeId, op);
        history.add(op);
        return op;
    }

    /** Registers a session through {@code nodeId}; once OK, the op's {@code writtenVersion} is its id. */
    Op registerSession(String nodeId) {
        final Op op = new Op(-1, Op.SCRIPTED, Op.Type.REGISTER, "", null, 0, 0);
        submit(nodeId, op);
        return op;
    }

    private void submit(String nodeId, Op op) {
        final SimNode n = nodes.get(nodeId);
        final Proposal p = propose(n, command(op));
        op.attempts = 1;
        n.pendingWrites.put(p.index(), new SimNode.Pending(op, p.term(), 1));
        op.proposedIndex = p.index();
        op.proposedTerm = p.term();
        op.invokeMs = now;
        drain(n);
    }

    /** Moves a node's wall clock, as an NTP step or a VM migration would. */
    void jumpWallClock(String id, long jumpMs) {
        nodes.get(id).wallJumpMs += jumpMs;
        trace("script: " + id + " wall clock jumps " + jumpMs + "ms");
    }

    /** Freezes a node: no ticks, and messages queue until {@link #resumeWithRead}. */
    void pause(String id) {
        nodes.get(id).paused = true;
        trace("script: pause " + id);
    }

    /** Hands a paused node a read before its queued network input, then resumes it. */
    Op resumeWithRead(String id, String key) {
        final SimNode n = nodes.get(id);
        final Op op = readBeforeNetwork(n, key);
        resume(n);
        return op;
    }

    /** Runs the end-of-run checks (linearizability; safety is checked continuously). */
    SimResult finishScripted() {
        return finishHistory();
    }

    // endregion

    Map<String, SimNode> nodesForTest() {
        return nodes;
    }
}
