package com.github.jocull.raftcache.lib.data;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Byte-budgeted hot-tier demotion (HOT-COLD-TIERING.md §10–§11, P3).
 *
 * <p>A pass scans the live hot entries, sorts them idle-first and
 * largest-first (byte-weighted LRU), and demotes through
 * {@link PartitionMap#demote(String)} — flush-first, so a failed flush
 * leaves the entry hot and stops the pass for a retry next time. Above
 * the high watermark a pass demotes until either the batch cap
 * ({@code batchFraction} of the budget) is spent or the tier drops to the
 * low watermark; below the high watermark only idle entries (no touch
 * within {@code idleMillis}) demote, again batch-capped. Writes are never
 * rejected or delayed for tiering: if the queue of work outruns the disk,
 * hot size rides above the watermark until the next pass.
 *
 * <p>{@link #start(Duration)} runs passes on a daemon thread, off every
 * raft executor, like the TTL sweeper. Tests drive {@link #demotePass()}
 * directly against a pinned clock.
 */
public class HotTierDemoter implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(HotTierDemoter.class);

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

    private final PartitionMap map;
    private final Config config;

    private final AtomicLong passes = new AtomicLong();
    private final AtomicLong demotions = new AtomicLong();
    private final AtomicLong highWatermarkTrips = new AtomicLong();
    private final AtomicLong flushFailures = new AtomicLong();

    private ScheduledExecutorService executor;

    public HotTierDemoter(PartitionMap map, Config config) {
        this.map = Objects.requireNonNull(map, "map must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
    }

    /**
     * One demotion pass over the current hot tier.
     *
     * @return how many entries were demoted
     */
    public int demotePass() {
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
            try {
                if (map.demote(candidate.key())) {
                    demoted++;
                    demotedBytes += candidate.estimatedBytes();
                    demotions.incrementAndGet();
                }
            } catch (RuntimeException failure) {
                // Flush failed: the entry stays hot (PartitionMap.demote contract);
                // stop the pass and retry next time rather than hammering the disk.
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

    /**
     * Runs {@link #demotePass()} on a daemon thread at {@code interval}.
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
}
