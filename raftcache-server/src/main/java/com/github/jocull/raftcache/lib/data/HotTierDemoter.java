package com.github.jocull.raftcache.lib.data;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Byte-budgeted hot-tier demotion (HOT-COLD-TIERING.md §10–§11, P3/P4).
 *
 * <p>A pass scans the live hot entries, sorts them idle-first and
 * largest-first (byte-weighted LRU), and demotes them. Above the high
 * watermark a pass demotes until either the batch cap
 * ({@code batchFraction} of the budget) is spent or the tier drops to the
 * low watermark; below the high watermark only idle entries (no touch
 * within {@code idleMillis}) demote, again batch-capped. Writes are never
 * rejected or delayed for tiering: if the flush queue backs up, demotion
 * pauses rather than blocking apply or reads.
 *
 * <p>When {@link #start(Duration)} has run, demotions go through the
 * bounded flush queue (P4): {@link PartitionMap#beginDemote} snapshots
 * the entry, {@code raftcache-flush-*} workers force the cold write off
 * the map monitor, and {@link PartitionMap#completeDemote}
 * drops the hot copy only if it still holds the flushed version. A full
 * queue stops the pass. Before {@code start()}, {@link #demotePass()}
 * demotes synchronously through {@link PartitionMap#demote(String)} —
 * the deterministic mode tests drive.
 */
public class HotTierDemoter implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(HotTierDemoter.class);
    private static final int DEFAULT_QUEUE_CAPACITY = 256;
    // Flush workers drain in parallel: partitions lock independently, and a
    // key never has two flushes in flight (pendingFlushes), so workers only
    // ever contend on the same partition's lock, never on the same key.
    private static final int DEFAULT_FLUSH_THREADS = 4;

    /**
     * @param budgetBytes     hot-tier byte budget (estimated bytes)
     * @param highWatermark   demote when hot bytes exceed this fraction of the budget
     * @param lowWatermark    stop demoting (over-budget passes) at this fraction
     * @param idleMillis      entries untouched for at least this long are demote candidates
     * @param batchFraction   maximum bytes demoted per pass, as a fraction of the budget
     */
    public record Config(long budgetBytes, double highWatermark, double lowWatermark,
                         long idleMillis, double batchFraction) {
        public Config {
            if (budgetBytes <= 0L) {
                throw new IllegalArgumentException("budgetBytes must be positive: " + budgetBytes);
            }
            if (!(highWatermark > 0.0) || highWatermark > 1.0) {
                throw new IllegalArgumentException("highWatermark must be in (0, 1]: " + highWatermark);
            }
            if (!(lowWatermark > 0.0) || lowWatermark >= highWatermark) {
                throw new IllegalArgumentException("lowWatermark must be in (0, highWatermark): " + lowWatermark);
            }
            if (idleMillis < 0L) {
                throw new IllegalArgumentException("idleMillis must not be negative: " + idleMillis);
            }
            if (!(batchFraction > 0.0) || batchFraction > 1.0) {
                throw new IllegalArgumentException("batchFraction must be in (0, 1]: " + batchFraction);
            }
        }
    }

    private record FlushRequest(String key, DataVersion value, long enqueuedAtMillis) {
    }

    private final PartitionMap map;
    private final Config config;
    private final BlockingQueue<FlushRequest> flushQueue;
    private final int flushThreads;

    private final AtomicLong passes = new AtomicLong();
    private final AtomicLong demotions = new AtomicLong();
    private final AtomicLong highWatermarkTrips = new AtomicLong();
    private final AtomicLong flushFailures = new AtomicLong();
    private final AtomicLong lastFlushAgeMillis = new AtomicLong();
    private final AtomicLong lastPassDurationMillis = new AtomicLong();
    private final AtomicLong maxPassDurationMillis = new AtomicLong();
    private final AtomicLong maxQueueDepth = new AtomicLong();

    private ScheduledExecutorService executor;
    private final List<Thread> flushThreadsRunning = new ArrayList<>();
    private volatile boolean running = false;

    public HotTierDemoter(PartitionMap map, Config config) {
        this(map, config, DEFAULT_QUEUE_CAPACITY, DEFAULT_FLUSH_THREADS);
    }

    public HotTierDemoter(PartitionMap map, Config config, int queueCapacity) {
        this(map, config, queueCapacity, DEFAULT_FLUSH_THREADS);
    }

    public HotTierDemoter(PartitionMap map, Config config, int queueCapacity, int flushThreads) {
        this.map = Objects.requireNonNull(map, "map must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be positive: " + queueCapacity);
        }
        if (flushThreads <= 0) {
            throw new IllegalArgumentException("flushThreads must be positive: " + flushThreads);
        }
        this.flushQueue = new ArrayBlockingQueue<>(queueCapacity);
        this.flushThreads = flushThreads;
    }

    /**
     * One demotion pass over the current hot tier. Started: enqueues
     * flushes (returns the enqueued count). Not started: demotes
     * synchronously (returns the demoted count).
     */
    public int demotePass() {
        final long started = System.nanoTime();
        try {
            return demotePassInternal();
        } finally {
            final long durationMillis = (System.nanoTime() - started) / 1_000_000L;
            lastPassDurationMillis.set(durationMillis);
            maxPassDurationMillis.accumulateAndGet(durationMillis, Math::max);
        }
    }

    private int demotePassInternal() {
        passes.incrementAndGet();
        final List<PartitionMap.HotCandidate> candidates = map.hotCandidates();
        final long now = map.getClock().millis();
        long totalBytes = 0L;
        for (final PartitionMap.HotCandidate candidate : candidates) {
            totalBytes += candidate.estimatedBytes();
        }
        final boolean overBudget = totalBytes > config.highWatermark() * config.budgetBytes();
        if (overBudget) {
            highWatermarkTrips.incrementAndGet();
        }
        final List<PartitionMap.HotCandidate> eligible = new ArrayList<>();
        for (final PartitionMap.HotCandidate candidate : candidates) {
            if (overBudget || now - candidate.lastAccessedMillis() >= config.idleMillis()) {
                eligible.add(candidate);
            }
        }
        eligible.sort(Comparator
                .comparing((PartitionMap.HotCandidate c) -> now - c.lastAccessedMillis() >= config.idleMillis())
                .reversed()
                .thenComparingLong(PartitionMap.HotCandidate::estimatedBytes).reversed()
                .thenComparingLong(PartitionMap.HotCandidate::lastAccessedMillis)
                .thenComparing(PartitionMap.HotCandidate::key));
        final long batchCapBytes = Math.max(1L, (long) (config.batchFraction() * config.budgetBytes()));
        final long lowWatermarkBytes = (long) (config.lowWatermark() * config.budgetBytes());
        int demoted = 0;
        long demotedBytes = 0L;
        for (final PartitionMap.HotCandidate candidate : eligible) {
            if (demotedBytes >= batchCapBytes) {
                break;
            }
            if (overBudget && totalBytes - demotedBytes <= lowWatermarkBytes) {
                break;
            }
            if (running) {
                final int enqueued = enqueueDemote(candidate, now);
                if (enqueued < 0) {
                    break; // queue full: demotion pauses, never blocks
                }
                if (enqueued == 1) {
                    demoted++;
                    demotedBytes += candidate.estimatedBytes();
                }
                continue;
            }
            try {
                if (map.demote(candidate.key())) {
                    demoted++;
                    demotedBytes += candidate.estimatedBytes();
                    demotions.incrementAndGet();
                }
            } catch (RuntimeException failure) {
                flushFailures.incrementAndGet();
                LOGGER.warn("Demotion pass stopped: flush of '{}' failed ({})", candidate.key(), failure.toString());
                break;
            }
        }
        if (demoted > 0) {
            LOGGER.debug("Demotion pass demoted {} entr{} ({} bytes, overBudget={})",
                    demoted, demoted == 1 ? "y" : "ies", demotedBytes, overBudget);
        }
        return demoted;
    }

    // 1 = enqueued, 0 = already pending or gone (skip), -1 = queue full (stop the pass)
    private int enqueueDemote(PartitionMap.HotCandidate candidate, long now) {
        final java.util.Optional<DataVersion> snapshot = map.beginDemote(candidate.key());
        if (snapshot.isEmpty()) {
            return 0;
        }
        if (!flushQueue.offer(new FlushRequest(candidate.key(), snapshot.get(), now))) {
            map.failDemote(candidate.key(), snapshot.get());
            return -1;
        }
        maxQueueDepth.accumulateAndGet(flushQueue.size(), Math::max);
        return 1;
    }

    private void runFlushWorker() {
        while (running) {
            final FlushRequest request;
            try {
                request = flushQueue.poll(100L, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (request == null) {
                continue;
            }
            try {
                map.flushCold(request.key(), request.value());
                if (map.completeDemote(request.key(), request.value())) {
                    demotions.incrementAndGet();
                    lastFlushAgeMillis.set(map.getClock().millis() - request.enqueuedAtMillis());
                }
            } catch (Throwable failure) {
                // Errors included: a dead worker would shrink the pool for good.
                flushFailures.incrementAndGet();
                map.failDemote(request.key(), request.value());
                LOGGER.warn("Flush of '{}' failed; entry stays hot for the next pass",
                        request.key(), failure);
            }
        }
    }

    /**
     * Runs {@link #demotePass()} and the flush loop on daemon threads.
     * A throwing pass is logged and the cadence continues.
     *
     * @throws IllegalStateException if already started
     */
    public synchronized void start(Duration interval) {
        if (executor != null) {
            throw new IllegalStateException("HotTierDemoter is already started");
        }
        if (interval == null || interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("interval must be positive");
        }
        running = true;
        for (int i = 0; i < flushThreads; i++) {
            final Thread worker = new Thread(this::runFlushWorker, "raftcache-flush-" + i);
            worker.setDaemon(true);
            worker.start();
            flushThreadsRunning.add(worker);
        }
        final ThreadFactory daemon = r -> {
            final Thread thread = new Thread(r, "raftcache-demote");
            thread.setDaemon(true);
            return thread;
        };
        executor = Executors.newSingleThreadScheduledExecutor(daemon);
        executor.scheduleAtFixedRate(() -> {
            try {
                demotePass();
            } catch (Throwable failure) {
                LOGGER.warn("Scheduled demotion pass failed ({}); next pass still runs", failure.toString());
            }
        }, interval.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void close() {
        running = false;
        for (final Thread worker : flushThreadsRunning) {
            worker.interrupt();
        }
        for (final Thread worker : flushThreadsRunning) {
            try {
                worker.join(1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        flushThreadsRunning.clear();
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    public long passes() {
        return passes.get();
    }

    public long demotions() {
        return demotions.get();
    }

    public long highWatermarkTrips() {
        return highWatermarkTrips.get();
    }

    public long flushFailures() {
        return flushFailures.get();
    }

    /** Flushes waiting in the bounded queue (0 when not started). */
    public int queueDepth() {
        return flushQueue.size();
    }

    /** Age of the most recently completed flush, in milliseconds (0 if none). */
    public long lastFlushAgeMillis() {
        return lastFlushAgeMillis.get();
    }

    /** Duration of the most recent demotion pass, in milliseconds (0 if none). */
    public long lastPassDurationMillis() {
        return lastPassDurationMillis.get();
    }

    /** Longest demotion pass observed, in milliseconds. */
    public long maxPassDurationMillis() {
        return maxPassDurationMillis.get();
    }

    /** Deepest the flush queue has ever grown (capacity is the hard cap). */
    public long maxQueueDepth() {
        return maxQueueDepth.get();
    }
}
