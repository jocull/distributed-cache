package com.github.jocull.raftcache.sim;

import com.github.jocull.raftcache.core.ConfChange;
import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.Membership;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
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
 * <p>Timeline: during the fault phase the nemesis injects faults while clients issue reads,
 * writes and compare-and-sets. Then every fault is healed and the cluster must recover: elect a
 * leader, finish replacing crashed nodes, serve clients again, and converge. Invariants are
 * checked after every step; the client history is checked for linearizability at the end.
 */
public final class Simulation {
    private static final int TRACE_TAIL = 400;
    private static final long CLIENT_TIMEOUT_MS = 1_500;
    private static final long QUIET_BEFORE_END_MS = 2_000;
    private static final long SETTLE_MS = 3_000;

    private record Event(long time, long seq, Runnable action) {
    }

    private final SimConfig cfg;
    private final Random rnd;
    private final PriorityQueue<Event> queue = new PriorityQueue<>((a, b) -> a.time != b.time
            ? Long.compare(a.time, b.time) : Long.compare(a.seq, b.seq));
    private long now;
    private long seq;
    private final long endMs;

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

    private final ArrayDeque<Replacement> replacements = new ArrayDeque<>();

    /** The first time any node applied each index; ground truth for resolving unknown outcomes. */
    private record FirstApplied(long term, long timeMs, String result) {
    }

    private final HashMap<Long, FirstApplied> firstApplied = new HashMap<>();

    private final List<String> violations = new ArrayList<>();
    private final ArrayDeque<String> trace = new ArrayDeque<>();
    private long fingerprint = 17;
    private long messagesSent;
    private long messagesDropped;
    private int faultsInjected;
    private int nodesReplaced;

    private static final class Client {
        final int id;
        Op current;
        String target;
        int counter;

        Client(int id) {
            this.id = id;
        }
    }

    private static final class Replacement {
        final String slot;
        final String oldId;
        final String newId;

        Replacement(String slot, String oldId, String newId) {
            this.slot = slot;
            this.oldId = oldId;
            this.newId = newId;
        }
    }

    public Simulation(SimConfig cfg) {
        this.cfg = cfg;
        this.rnd = new Random(cfg.seed());
        this.endMs = cfg.faultPhaseMs() + cfg.healPhaseMs();
    }

    public static SimResult run(SimConfig cfg) {
        return new Simulation(cfg).execute();
    }

    // region Main loop

    private void startCluster() {
        final List<String> ids = IntStream.rangeClosed(1, cfg.nodes()).mapToObj(i -> "n" + i).collect(Collectors.toList());
        for (String id : ids) {
            startNode(id, RaftNode.bootstrap(id, ids, cfg.raftConfig(), new Random(rnd.nextLong())));
        }
    }

    private SimResult execute() {
        startCluster();
        for (int i = 0; i < cfg.clients(); i++) {
            final Client c = new Client(i);
            clients.add(c);
            schedule(rnd.nextInt(50), () -> issue(c));
        }
        schedule(100 + rnd.nextInt(400), this::nemesis);
        schedule(50, this::operator);
        schedule(cfg.faultPhaseMs(), this::healAll);
        schedule(endMs - QUIET_BEFORE_END_MS, () -> {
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
        final boolean assertLiveness = cfg.raft().preVote() && cfg.raft().checkQuorum();
        String problem = violations.isEmpty() && assertLiveness ? livenessProblem() : null;
        while (problem != null && violations.isEmpty() && now < endMs + SETTLE_MS) {
            runUntil(now + 100);
            problem = livenessProblem();
        }
        if (problem != null && violations.isEmpty()) {
            violations.add(problem);
        }

        return finishHistory();
    }

    private SimResult finishHistory() {
        for (Op op : history) {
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
     * A client cannot tell whether a timed-out write took effect, but the simulator can see every
     * node. If any node applied the write's exact (index, term), it committed: it is OK with its
     * real result, and it took effect no later than that first application (commit precedes
     * apply, so this interval still contains the true linearization point). If a different entry
     * was applied at that index, it definitely failed. Fewer unknown outcomes keep the
     * linearizability search tractable without weakening it.
     */
    private void resolveFromGroundTruth(Op op) {
        if (op.status != Op.Status.INFO || op.proposedIndex < 0) {
            return;
        }
        final FirstApplied applied = firstApplied.get(op.proposedIndex);
        if (applied == null) {
            return; // never committed anywhere we can see: genuinely unknown
        }
        if (applied.term() != op.proposedTerm) {
            op.status = Op.Status.FAIL;
            return;
        }
        op.status = Op.Status.OK;
        op.completeMs = Math.max(op.invokeMs, applied.timeMs());
        if (op.type == Op.Type.CAS) {
            op.casResult = Boolean.parseBoolean(applied.result());
        }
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

    private SimNode startNode(String slot, RaftNode raft) {
        final int interval = cfg.has(Fault.CLOCK_DRIFT)
                ? Math.max(1, (int) Math.round(cfg.tickMs() * (1 - cfg.driftSpread() + 2 * cfg.driftSpread() * rnd.nextDouble())))
                : cfg.tickMs();
        final SimNode node = new SimNode(slot, raft, interval);
        nodes.put(raft.id(), node);
        slotToCurrent.put(slot, raft.id());
        schedule(rnd.nextInt(interval), () -> tickLoop(node));
        trace("start " + raft.id() + " tick=" + interval + "ms");
        return node;
    }

    private void tickLoop(SimNode node) {
        if (node.crashed) {
            return;
        }
        if (!node.paused) {
            node.raft.tick();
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
                for (var it = node.pendingWrites.entrySet().iterator(); it.hasNext(); ) {
                    final var pw = it.next();
                    if (pw.getKey() <= node.appliedIndex) {
                        it.remove();
                        complete(pw.getValue().op(), Op.Status.INFO);
                    }
                }
            }
            for (Entry e : r.committedEntries()) {
                applyEntry(node, e);
            }
            for (ReadState rs : r.readStates()) {
                final Op op = node.pendingReads.remove(rs.requestId());
                if (op != null && op.status == Op.Status.PENDING) {
                    if (node.appliedIndex < rs.index()) {
                        violations.add("SAFETY at " + now + "ms: " + node.id() + " read state index " + rs.index()
                                + " beyond applied " + node.appliedIndex);
                    }
                    op.readResult = node.sm.get(op.key);
                    complete(op, Op.Status.OK);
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
            if (node.appliedIndex - node.raft.snapshotIndex() >= cfg.compactEvery()) {
                node.raft.compact(node.appliedIndex, node.sm.snapshot());
            }
        }
    }

    private void applyEntry(SimNode node, Entry e) {
        if (e.index() != node.appliedIndex + 1) {
            violations.add("SAFETY at " + now + "ms: " + node.id() + " applied " + e.index() + " after " + node.appliedIndex);
        }
        node.appliedIndex = e.index();
        String result = null;
        if (e.payload() instanceof Entry.Command c) {
            result = node.sm.apply(c.data());
            firstApplied.putIfAbsent(e.index(), new FirstApplied(e.term(), now, result));
        } else if (e.payload() instanceof Entry.ConfigChange cc) {
            trace(node.id() + " applied config @" + e.index() + " " + describe(cc.membership()));
        }
        final SimNode.PendingWrite pw = node.pendingWrites.remove(e.index());
        if (pw != null && pw.op().status == Op.Status.PENDING) {
            if (pw.term() == e.term() && result != null) {
                if (pw.op().type == Op.Type.CAS) {
                    pw.op().casResult = Boolean.parseBoolean(result);
                }
                complete(pw.op(), Op.Status.OK);
            } else {
                complete(pw.op(), Op.Status.FAIL); // a different entry won that index
            }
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
        double factor = 1.0;
        if (from != null) {
            factor *= from.slowFactor;
        }
        if (to != null) {
            factor *= to.slowFactor;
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

    private void issue(Client c) {
        if (!clientsActive) {
            return;
        }
        if (c.current == null) {
            c.current = newOp(c);
        }
        final Op op = c.current;
        final SimNode target = pickNode(c);
        if (target == null || target.paused) {
            c.target = null; // connection refused or timed out; try elsewhere
            schedule(10 + rnd.nextInt(40), () -> issue(c));
            return;
        }
        try {
            if (op.type == Op.Type.READ) {
                final long requestId = ++nextReadId;
                target.raft.requestRead(requestId);
                target.pendingReads.put(requestId, op);
            } else {
                final byte[] command = op.type == Op.Type.WRITE
                        ? KvStateMachine.write(op.key, op.value)
                        : KvStateMachine.cas(op.key, op.expected, op.value);
                final Proposal p = target.raft.propose(command);
                target.pendingWrites.put(p.index(), new SimNode.PendingWrite(op, p.term()));
                op.proposedIndex = p.index();
                op.proposedTerm = p.term();
            }
        } catch (NotLeaderException ex) {
            c.target = ex.leaderHint();
            schedule(1 + rnd.nextInt(5), () -> issue(c));
            return;
        } catch (ProposalDroppedException ex) {
            schedule(10 + rnd.nextInt(30), () -> issue(c));
            return;
        }
        op.invokeMs = now;
        history.add(op);
        c.target = target.id();
        drain(target);
        schedule(CLIENT_TIMEOUT_MS, () -> {
            if (op.status == Op.Status.PENDING) {
                target.pendingReads.values().remove(op);
                target.pendingWrites.values().removeIf(pw -> pw.op() == op);
                complete(op, Op.Status.INFO);
            }
        });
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
        final int roll = rnd.nextInt(10);
        final int id = history.size() + 1_000_000 * (c.id + 1) + c.counter;
        c.counter++;
        if (roll < 4) {
            return new Op(id, c.id, Op.Type.READ, key, null, null);
        }
        final String value = "c" + c.id + "v" + c.counter;
        if (roll < 8) {
            return new Op(id, c.id, Op.Type.WRITE, key, value, null);
        }
        // Compare-and-set against a plausible recent value: what this client last saw or wrote.
        final String expected = lastKnownValue(c, key);
        return new Op(id, c.id, Op.Type.CAS, key, value, expected);
    }

    private String lastKnownValue(Client c, String key) {
        for (int i = history.size() - 1; i >= 0 && i >= history.size() - 50; i--) {
            final Op op = history.get(i);
            if (op.key.equals(key) && op.status == Op.Status.OK) {
                if (op.type == Op.Type.READ) {
                    return op.readResult;
                }
                if (op.type == Op.Type.WRITE || (op.type == Op.Type.CAS && op.casResult)) {
                    return op.value;
                }
            }
        }
        return null;
    }

    private void complete(Op op, Op.Status status) {
        if (op.status != Op.Status.PENDING) {
            return;
        }
        op.status = status;
        op.completeMs = now;
        trace("client " + op);
        if (op.client < 0) {
            return; // a scripted operation; no client loop to continue
        }
        final Client c = clients.get(op.client);
        if (c.current == op) {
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
                Fault.LEADERSHIP_TRANSFER}) {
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
        if (!replacements.isEmpty()) {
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
        victim.crashed = true;
        victim.pausedInbox.clear();
        trace("nemesis: crash " + victim.id());
        for (SimNode.PendingWrite pw : victim.pendingWrites.values()) {
            complete(pw.op(), Op.Status.INFO);
        }
        for (Op op : victim.pendingReads.values()) {
            complete(op, Op.Status.INFO);
        }
        victim.pendingWrites.clear();
        victim.pendingReads.clear();

        final int incarnation = incarnations.merge(victim.slot, 2, (a, b) -> a + 1);
        final String newId = victim.slot + "#" + incarnation;
        startNode(victim.slot, RaftNode.join(newId, cfg.raftConfig(), new Random(rnd.nextLong())));
        replacements.add(new Replacement(victim.slot, victim.id(), newId));
    }

    /**
     * Replaces crashed members one step at a time through the leader: remove the dead member,
     * add its replacement as a learner, and promote it once it has caught up. Each step is
     * re-derived from the leader's current configuration, so a change lost in a leadership
     * change is simply proposed again.
     */
    private void operator() {
        schedule(50, this::operator);
        final Replacement r = replacements.peekFirst();
        if (r == null) {
            return;
        }
        final SimNode leader = currentLeader();
        if (leader == null) {
            return;
        }
        final Membership m = leader.raft.membership();
        try {
            if (m.contains(r.oldId)) {
                leader.raft.proposeConfChange(ConfChange.remove(r.oldId));
                trace("operator: remove " + r.oldId);
            } else if (!m.contains(r.newId)) {
                leader.raft.proposeConfChange(ConfChange.addLearner(r.newId));
                trace("operator: add learner " + r.newId);
            } else if (!m.isVoter(r.newId)) {
                if (leader.raft.matchIndexOf(r.newId) >= leader.raft.commitIndex()) {
                    leader.raft.proposeConfChange(ConfChange.promote(r.newId));
                    trace("operator: promote " + r.newId);
                }
            } else if (leader.raft.commitIndex() >= leader.raft.lastIndex()) {
                replacements.removeFirst();
                nodesReplaced++;
                trace("operator: replaced " + r.oldId + " with " + r.newId);
            }
        } catch (NotLeaderException | ProposalDroppedException ignored) {
            // retry on the next round
        }
        drain(leader);
    }

    private void healAll() {
        faultPhase = false;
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
        if (!replacements.isEmpty()) {
            final Replacement r = replacements.peekFirst();
            return "LIVENESS: replacement of " + r.oldId + " by " + r.newId + " never finished; leader config "
                    + describe(leader.raft.membership());
        }
        final Membership m = leader.raft.membership();
        if (m.voters().size() != cfg.nodes() || !m.learners().isEmpty()) {
            return "LIVENESS: final configuration " + describe(m) + " is not " + cfg.nodes() + " voters";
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
            if (!n.sm.contents().equals(leader.sm.contents())) {
                return "LIVENESS: " + member + " state differs from leader " + leader.id() + " at the same index";
            }
        }
        final long afterHeal = history.stream()
                .filter(op -> op.status == Op.Status.OK && op.invokeMs >= cfg.faultPhaseMs())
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
            fp = fp * 31 + n.sm.contents().hashCode();
        }
        return new SimResult(cfg, violations, ok, failed, unknown, invariants.leaders().size(), maxTerm,
                messagesSent, messagesDropped, faultsInjected, nodesReplaced, fp, new ArrayList<>(trace));
    }

    // endregion

    // region Scripted scenarios
    //
    // The same cluster, network and checkers, driven step by step instead of by the nemesis and
    // clients. For interleavings too narrow for random faults to find (Raft's Figure 8).

    /** A cluster with no clients, nemesis or operator; the test drives everything. */
    static Simulation scripted(SimConfig cfg) {
        final Simulation sim = new Simulation(cfg);
        sim.startCluster();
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
        final SimNode n = nodes.get(nodeId);
        final Op op = new Op(history.size(), -1, Op.Type.WRITE, key, value, null);
        final Proposal p = n.raft.propose(KvStateMachine.write(key, value));
        n.pendingWrites.put(p.index(), new SimNode.PendingWrite(op, p.term()));
        op.proposedIndex = p.index();
        op.proposedTerm = p.term();
        op.invokeMs = now;
        history.add(op);
        drain(n);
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
