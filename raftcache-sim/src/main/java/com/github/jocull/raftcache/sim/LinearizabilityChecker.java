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
 * Checks that a history of register operations (read, write, compare-and-set) is linearizable:
 * that every operation can be placed at a single instant between its invocation and completion
 * so that the results match a sequential register. Uses the Wing &amp; Gong search with Lowe's
 * memoization (as in Porcupine), one key at a time, since keys are independent.
 *
 * <p>FAIL operations are excluded: they definitely had no effect. INFO operations (outcome
 * unknown) are treated as completing at the end of time, so they may take effect at any point
 * after invocation or effectively never. INFO reads are dropped since they observed nothing.
 */
final class LinearizabilityChecker {
    /** Search budget per key; exceeding it is reported rather than silently passing. */
    private static final long MAX_STEPS = 20_000_000L;

    record Result(boolean ok, String key, String explanation) {
    }

    static Result check(List<Op> history) {
        final TreeMap<String, List<Op>> byKey = new TreeMap<>();
        for (Op op : history) {
            if (op.status == Op.Status.OK || (op.status == Op.Status.INFO && op.type != Op.Type.READ)) {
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

    private record CacheKey(BitSet linearized, String state) {
    }

    private record Frame(Node call, String stateBefore) {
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

        String state = null;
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

    private record StepResult(boolean ok, String newState) {
    }

    private static StepResult step(String state, Op op) {
        return switch (op.type) {
            case READ -> new StepResult(Objects.equals(state, op.readResult), state);
            case WRITE -> new StepResult(true, op.value);
            case CAS -> {
                final boolean matches = Objects.equals(state, op.expected);
                if (op.status == Op.Status.INFO) {
                    yield new StepResult(true, matches ? op.value : state);
                }
                if (op.casResult) {
                    yield new StepResult(matches, op.value);
                }
                yield new StepResult(!matches, state);
            }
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
