package com.github.jocull.raftcache.lib.cache;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Test-scope chaos scripting of {@code STRESS-CHAOS.md} §3 — the scenario's chaos is an
 * explicit, deterministic-by-construction <em>event script</em>: named actions scheduled on
 * the run's <b>phase timeline</b> as fractions of its duration (never wall-clock
 * timestamps), so the script reproduces at the same phase position no matter how fast or
 * slow the runner is.
 *
 * <p>Lifecycle (single-owner, test-thread):
 * <ol>
 *   <li>construct with the run's duration (the {@code WorkloadDriver}'s
 *       {@code DriverOptions#duration()});</li>
 *   <li>{@link #schedule(String, double, Runnable)} — zero or more actions, fractions in
 *       {@code [0, 1]}, only before {@link #start(long)};</li>
 *   <li>capture {@code anchorNs = System.nanoTime()} immediately before
 *       {@code WorkloadDriver#run()} and {@link #start(long) start(anchorNs)} — a daemon
 *       ticker thread then fires each action exactly once, in schedule order, when
 *       {@code nanoTime >= anchor + fraction * duration};</li>
 *   <li>after {@code run()} returns, {@link #awaitFinished(String, long, TimeUnit)} to
 *       confirm the script completed (throws on timeout or if an action faulted — a failed
 *       kill must never degrade into a silent pass) and check
 *       {@link #firedLabels()} if exact firing matters;</li>
 *   <li>{@link #close()} from the test's teardown (the ticker is a daemon anyway).</li>
 * </ol>
 *
 * <p>Action side effects (a {@code StressCluster#hardStop(int)} call) run on the ticker
 * thread; the script fires in schedule order, so overlapping actions keep their relative
 * order by construction.
 */
public final class ChaosDirector implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(ChaosDirector.class);

    /** The ticker's sleep slice: small phase precision without busy-spinning. */
    private static final long TICK_NANOS = TimeUnit.MILLISECONDS.toNanos(5);

    private final Duration duration;
    private final List<Event> scheduled = new ArrayList<>();

    /** Labels of the actions fired so far, in fire order (safe to read from the test thread). */
    private final List<String> firedLabels = new CopyOnWriteArrayList<>();
    /** First action fault, if any — rethrown by {@link #awaitFinished} so it cannot pass silently. */
    private final AtomicReference<Throwable> firstActionFailure = new AtomicReference<>();
    private final AtomicBoolean started = new AtomicBoolean(false);
    private volatile Thread ticker;

    /**
     * @param duration the duration of the run the script is phase-positioned against —
     *                 the same value the {@code WorkloadDriver} is configured with
     * @throws NullPointerException     if {@code duration} is null
     * @throws IllegalArgumentException if {@code duration} is zero or negative
     */
    public ChaosDirector(Duration duration) {
        Objects.requireNonNull(duration, "the run's duration must not be null");
        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException("the run's duration must be positive: " + duration);
        }
        this.duration = duration;
    }

    /**
     * Schedules one chaos action at {@code fraction} of the run's duration.
     *
     * @param label    a short name for logs and failure messages
     * @param fraction the phase position, {@code 0.0} = at run start, {@code 1.0} = at run end
     * @param action   the chaos (a {@code StressCluster} kill/restart), run on the ticker thread
     * @throws IllegalStateException if called after {@link #start(long)}
     */
    public void schedule(String label, double fraction, Runnable action) {
        Objects.requireNonNull(label, "the action's label must not be null");
        Objects.requireNonNull(action, "the action must not be null");
        if (started.get()) {
            throw new IllegalStateException("The script is already running — schedule before start");
        }
        if (Double.isNaN(fraction) || fraction < 0.0 || fraction > 1.0) {
            throw new IllegalArgumentException("The fraction must be within [0, 1]: " + fraction);
        }
        scheduled.add(new Event(label, fraction, action));
    }

    /**
     * Starts the ticker with the run's anchor — the {@code System.nanoTime()} captured
     * immediately before {@code WorkloadDriver#run()}.
     *
     * @return the started (daemon) ticker thread
     * @throws IllegalStateException if already started
     */
    public Thread start(long anchorNs) {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("The script is already running");
        }
        final long durationNs = duration.toNanos();
        for (final Event event : scheduled) {
            event.dueAtNs = anchorNs + Math.round(event.fraction * durationNs);
        }
        final Thread thread = new Thread(this::tick, "chaos-director");
        thread.setDaemon(true);
        ticker = thread;
        thread.start();
        return thread;
    }

    /**
     * Blocks until every scheduled action has fired, then rethrows the first action fault
     * (a failed kill/chaos step is a harness failure, never a silent pass).
     *
     * @throws AssertionError        if the deadline elapses before the script has fired every action
     * @throws IllegalStateException if a scheduled action threw (wrapping the first failure)
     */
    public void awaitFinished(String message, long wait, TimeUnit unit) {
        final long deadline = System.nanoTime() + unit.toNanos(wait);
        while (true) {
            if (firedLabels.size() >= scheduled.size()) {
                final Throwable failure = firstActionFailure.get();
                if (failure != null) {
                    throw new IllegalStateException(
                            "The chaos script completed with a fault — " + message + " — fired: "
                                    + firedLabels, failure);
                }
                return;
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(message
                        + " — only " + firedLabels + " of " + scheduled.size()
                        + " scheduled chaos action(s) fired by the deadline");
            }
            sleepNanos(TICK_NANOS);
        }
    }

    /** The labels of the actions fired so far, in fire order. */
    public List<String> firedLabels() {
        return List.copyOf(firedLabels);
    }

    /** Stops the ticker if it is still running (best effort; the thread is a daemon anyway). */
    @Override
    public void close() {
        final Thread thread = ticker;
        if (thread != null) {
            thread.interrupt();
        }
    }

    // ---------------------------------------------------------------------------
    // Ticker internals
    // ---------------------------------------------------------------------------

    private void tick() {
        while (true) {
            long minWait = Long.MAX_VALUE;
            boolean anyPending = false;
            for (final Event event : scheduled) {
                if (event.fired.get()) {
                    continue;
                }
                anyPending = true;
                final long remaining = event.dueAtNs - System.nanoTime();
                if (remaining > 0 && remaining < minWait) {
                    minWait = remaining;
                }
            }
            if (!anyPending) {
                return;
            }
            try {
                final long slice = Math.min(TICK_NANOS, minWait);
                Thread.sleep(slice / 1_000_000L, (int) (slice % 1_000_000L));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return;
            }
            // Fire whatever is due — in schedule order, so overlapping actions stay ordered.
            for (final Event event : scheduled) {
                if (!event.fired.get() && System.nanoTime() >= event.dueAtNs) {
                    fire(event);
                }
            }
        }
    }

    private void fire(Event event) {
        if (!event.fired.compareAndSet(false, true)) {
            return;
        }
        LOGGER.info("ChaosDirector: firing '{}' (scheduled at fraction {} of the run)",
                event.label, event.fraction);
        try {
            event.action.run();
        } catch (Throwable ex) {
            if (firstActionFailure.compareAndSet(null, ex)) {
                LOGGER.warn("ChaosDirector: action '{}' faulted: {}", event.label, ex);
            }
        }
        firedLabels.add(event.label);
    }

    private static void sleepNanos(long nanos) {
        try {
            Thread.sleep(nanos / 1_000_000L, (int) (nanos % 1_000_000L));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while the chaos script was in flight", ex);
        }
    }

    /** One scheduled action: its phase position, action, latched due time and fire-once flag. */
    private static final class Event {
        final String label;
        final double fraction;
        final Runnable action;
        volatile long dueAtNs;
        final AtomicBoolean fired = new AtomicBoolean();

        Event(String label, double fraction, Runnable action) {
            this.label = label;
            this.fraction = fraction;
            this.action = action;
        }
    }
}
