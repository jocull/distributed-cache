package com.github.jocull.raftcache.sim;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Checks that a history of operations on versioned registers is linearizable: that every
 * operation can be placed at a single instant between its invocation and completion so that
 * the results match a sequential store, where each key holds a value and the version (log
 * index) that wrote it. Uses the Wing &amp; Gong search with Lowe's memoization (as in
 * Porcupine), one key at a time, since keys are independent.
 *
 * <p>The model: a read returns the current value and version; a write sets both; a
 * compare-and-set applies only at the expected version and otherwise reports the version it
 * found; a delete reports whether the key existed; a removal (eviction or expiry) must remove
 * exactly the current version.
 *
 * <p>Only OK operations are checked. FAIL operations had no effect. The simulator resolves
 * every write's unknown outcome from ground truth first (see Simulation), and an INFO read
 * observed nothing, so neither is needed. INFO writes, if given, are treated as completing at
 * the end of time with the version they were proposed at.
 */
public final class LinearizabilityChecker {
    private LinearizabilityChecker() {
    }

    /** Search budget per key; exceeding it is reported rather than silently passing. */
    private static final long MAX_STEPS = 20_000_000L;

    public record Result(boolean ok, String key, String explanation) {
    }

    public static Result check(List<Op> history) {
        final TreeMap<String, List<Op>> byKey = new TreeMap<>();
        for (Op op : history) {
            if (op.type != Op.Type.REGISTER
                    && (op.status == Op.Status.OK || (op.status == Op.Status.INFO && op.type != Op.Type.READ))) {
                byKey.computeIfAbsent(op.key, k -> new ArrayList<>()).add(op);
            }
        }
        for (var e : byKey.entrySet()) {
            final Optional<String> failure = checkKey(e.getValue());
            if (failure.isPresent()) {
                return new Result(false, e.getKey(), failure.get());
            }
        }
        return new Result(true, null, null);
    }

    private static final class Node {
        final Op op;
        final int opIndex;
        final boolean isCall;
        Node match; // call <-> return
        Node prev;
        Node next;

        Node(Op op, int opIndex, boolean isCall) {
            this.op = op;
            this.opIndex = opIndex;
            this.isCall = isCall;
        }
    }

    /** One key's state: its value and the version that wrote it (null and 0 when absent). */
    record Reg(String value, long version) {
        static final Reg ABSENT = new Reg(null, 0);
    }

    private record CacheKey(BitSet linearized, Reg state) {
    }

    private record Frame(Node call, Reg stateBefore) {
    }

    private static Optional<String> checkKey(List<Op> ops) {
        // Build call/return events, sorted by time; calls sort before returns at equal times
        // (treating touching intervals as concurrent).
        record Event(long time, boolean isCall, int opIndex) {
        }
        final ArrayList<Event> events = new ArrayList<>();
        for (int i = 0; i < ops.size(); i++) {
            final Op op = ops.get(i);
            events.add(new Event(op.invokeMs, true, i));
            events.add(new Event(op.status == Op.Status.INFO ? Long.MAX_VALUE : op.completeMs, false, i));
        }
        events.sort((a, b) -> {
            final int t = Long.compare(a.time, b.time);
            if (t != 0) {
                return t;
            }
            if (a.isCall != b.isCall) {
                return a.isCall ? -1 : 1;
            }
            return Integer.compare(a.opIndex, b.opIndex);
        });

        final Node head = new Node(null, -1, false);
        Node tail = head;
        final Node[] calls = new Node[ops.size()];
        for (Event ev : events) {
            final Node n = new Node(ops.get(ev.opIndex), ev.opIndex, ev.isCall);
            if (ev.isCall) {
                calls[ev.opIndex] = n;
            } else {
                n.match = calls[ev.opIndex];
                calls[ev.opIndex].match = n;
            }
            tail.next = n;
            n.prev = tail;
            tail = n;
        }

        Reg state = Reg.ABSENT;
        final BitSet linearized = new BitSet(ops.size());
        final HashSet<CacheKey> cache = new HashSet<>();
        final ArrayDeque<Frame> stack = new ArrayDeque<>();
        Node entry = head.next;
        long steps = 0;
        while (head.next != null) {
            if (++steps > MAX_STEPS) {
                return Optional.of("search budget exhausted (" + ops.size() + " ops) - history too concurrent to check");
            }
            if (entry.isCall) {
                final StepResult r = step(state, entry.op);
                if (r.ok) {
                    final BitSet next = (BitSet) linearized.clone();
                    next.set(entry.opIndex);
                    if (cache.add(new CacheKey(next, r.newState))) {
                        stack.push(new Frame(entry, state));
                        state = r.newState;
                        linearized.set(entry.opIndex);
                        lift(entry);
                        entry = head.next;
                        continue;
                    }
                }
                entry = entry.next;
            } else {
                // A return reached with its call not linearized: backtrack.
                if (stack.isEmpty()) {
                    return Optional.of(explain(ops, entry.op));
                }
                final Frame f = stack.pop();
                state = f.stateBefore;
                linearized.clear(f.call.opIndex);
                unlift(f.call);
                entry = f.call.next;
            }
        }
        return Optional.empty();
    }

    private record StepResult(boolean ok, Reg newState) {
    }

    private static StepResult step(Reg state, Op op) {
        final boolean unknown = op.status == Op.Status.INFO;
        return switch (op.type) {
            case READ -> new StepResult(Objects.equals(state.value(), op.readValue) && state.version() == op.readVersion,
                    state);
            case WRITE -> new StepResult(true, new Reg(op.value, unknown ? op.proposedIndex : op.writtenVersion));
            case CAS -> {
                final boolean matches = state.version() == op.expectedVersion;
                if (unknown) {
                    yield new StepResult(true, matches ? new Reg(op.value, op.proposedIndex) : state);
                }
                if (op.casResult) {
                    yield new StepResult(matches, new Reg(op.value, op.writtenVersion));
                }
                yield new StepResult(!matches && state.version() == op.observedVersion, state);
            }
            case DELETE -> new StepResult(unknown || (state.version() != 0) == op.deleteExisted, Reg.ABSENT);
            case REMOVE -> new StepResult(state.version() == op.expectedVersion && state.version() != 0, Reg.ABSENT);
            case REGISTER -> throw new IllegalArgumentException("not a register operation: " + op);
        };
    }

    private static void lift(Node call) {
        call.prev.next = call.next;
        if (call.next != null) {
            call.next.prev = call.prev;
        }
        final Node ret = call.match;
        ret.prev.next = ret.next;
        if (ret.next != null) {
            ret.next.prev = ret.prev;
        }
    }

    private static void unlift(Node call) {
        final Node ret = call.match;
        ret.prev.next = ret;
        if (ret.next != null) {
            ret.next.prev = ret;
        }
        call.prev.next = call;
        if (call.next != null) {
            call.next.prev = call;
        }
    }

    private static String explain(List<Op> ops, Op stuck) {
        final StringBuilder sb = new StringBuilder("no linearization; could not place ").append(stuck).append('\n');
        final List<Op> sorted = new ArrayList<>(ops);
        sorted.sort((a, b) -> Long.compare(a.invokeMs, b.invokeMs));
        final int from = Math.max(0, sorted.indexOf(stuck) - 15);
        final int to = Math.min(sorted.size(), sorted.indexOf(stuck) + 5);
        sb.append("  nearby ops by invocation:\n");
        for (Op op : sorted.subList(from, to)) {
            sb.append("    ").append(op).append('\n');
        }
        return sb.toString();
    }
}
