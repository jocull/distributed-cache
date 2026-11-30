package com.github.jocull.raftcache.bench;

import com.github.jocull.raftcache.client.ConditionFailed;
import com.github.jocull.raftcache.client.PutOptions;
import com.github.jocull.raftcache.client.PutResult;
import com.github.jocull.raftcache.client.RaftCacheClient;
import com.github.jocull.raftcache.client.RaftCacheException;
import com.github.jocull.raftcache.server.CacheNode;
import com.github.jocull.raftcache.server.Joiner;
import com.github.jocull.raftcache.server.NodeIds;
import com.github.jocull.raftcache.transport.AdminClient;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * An open-loop load generator on the real client (docs/PLAN.md, Phase 6). Requests start on a
 * fixed schedule whatever the cluster's speed, and each latency is measured from the moment
 * its request was <i>due</i>, so a stall shows up as the latency of every request it delayed
 * (no coordinated omission). Latencies go into HdrHistograms.
 *
 * <pre>
 * java -cp ... com.github.jocull.raftcache.bench.LoadGenerator --local 3 --rate 5000 --duration 30
 * java -cp ... com.github.jocull.raftcache.bench.LoadGenerator --seeds h1:7001,h2:7001 --tls ca.pem cert.pem key.pem
 * </pre>
 *
 * Options: {@code --rate} requests/s (default 1000), {@code --duration} and {@code --warmup}
 * seconds (30, 5), {@code --keys} (10000), {@code --value-bytes} (100), {@code --reads}
 * fraction of reads (0.5), {@code --cas} fraction of writes that compare-and-set (0),
 * {@code --max-sessions} (32), {@code --max-in-flight} (2000); with {@code --local},
 * {@code --compact-every} entries (10000, the server's default).
 */
public final class LoadGenerator {
    private LoadGenerator() {
    }

    private enum Outcome { OK, CONDITION_FAILED, INVALID_REQUEST, UNAVAILABLE, OUTCOME_UNKNOWN, CLOSED, OTHER }

    public static void main(String[] args) throws Exception {
        final Map<String, List<String>> opts = parse(args);
        final double rate = Double.parseDouble(one(opts, "rate", "1000"));
        final int durationS = Integer.parseInt(one(opts, "duration", "30"));
        final int warmupS = Integer.parseInt(one(opts, "warmup", "5"));
        final int keys = Integer.parseInt(one(opts, "keys", "10000"));
        final int valueBytes = Integer.parseInt(one(opts, "value-bytes", "100"));
        final double reads = Double.parseDouble(one(opts, "reads", "0.5"));
        final double cas = Double.parseDouble(one(opts, "cas", "0"));
        final int maxSessions = Integer.parseInt(one(opts, "max-sessions", "32"));
        final int maxInFlight = Integer.parseInt(one(opts, "max-in-flight", "2000"));

        final List<CacheNode> local = new ArrayList<>();
        final List<String> seeds = new ArrayList<>();
        if (opts.containsKey("local")) {
            seeds.addAll(startLocal(Integer.parseInt(one(opts, "local", "3")),
                    Long.parseLong(one(opts, "compact-every", "10000")), local));
        } else {
            seeds.addAll(List.of(one(opts, "seeds", "127.0.0.1:7001").split(",")));
        }
        final RaftCacheClient.Builder b = RaftCacheClient.builder().seeds(seeds).maxSessions(maxSessions);
        final List<String> tls = opts.get("tls");
        if (tls != null && tls.size() == 1) {
            b.tls(Path.of(tls.get(0)));
        } else if (tls != null && tls.size() == 3) {
            b.tls(Path.of(tls.get(0)), Path.of(tls.get(1)), Path.of(tls.get(2)));
        }
        System.out.printf("rate %.0f/s for %d s (+%d s warmup), %d keys, %d-byte values, %.0f%% reads, %.0f%% of writes CAS,"
                        + " %d sessions, %s%n", rate, durationS, warmupS, keys, valueBytes, reads * 100, cas * 100, maxSessions,
                local.isEmpty() ? "seeds " + seeds : local.size() + " local nodes");

        try (RaftCacheClient client = b.build()) {
            run(client, rate, warmupS, durationS, keys, valueBytes, reads, cas, maxInFlight);
        } finally {
            local.forEach(CacheNode::close);
        }
    }

    private static void run(RaftCacheClient client, double rate, int warmupS, int durationS, int keys, int valueBytes,
                            double reads, double cas, int maxInFlight) throws InterruptedException {
        final Recorder readLatency = new Recorder(3);
        final Recorder writeLatency = new Recorder(3);
        final Histogram readTotal = new Histogram(3);
        final Histogram writeTotal = new Histogram(3);
        final Map<Outcome, AtomicLong> outcomes = new EnumMap<>(Outcome.class);
        for (Outcome o : Outcome.values()) {
            outcomes.put(o, new AtomicLong());
        }
        final long[] versions = new long[keys];
        final Semaphore inFlight = new Semaphore(maxInFlight);
        final Random random = new Random(42);
        final byte[] value = new byte[valueBytes];
        random.nextBytes(value);

        final long intervalNanos = (long) (1e9 / rate);
        final long start = System.nanoTime();
        final long measureFrom = start + TimeUnit.SECONDS.toNanos(warmupS);
        final long end = measureFrom + TimeUnit.SECONDS.toNanos(durationS);
        long nextReport = measureFrom + TimeUnit.SECONDS.toNanos(1);
        boolean measuring = false;
        System.out.printf("%6s %10s %10s %10s %10s %10s %8s%n", "second", "reads/s", "read p50", "read p99", "writes/s",
                "write p99", "errors");
        long errorsAtLastReport = 0;
        for (long i = 0; ; i++) {
            final long due = start + i * intervalNanos;
            if (due >= end) {
                break;
            }
            long now;
            while ((now = System.nanoTime()) < due) {
                LockSupport.parkNanos(due - now);
            }
            if (!measuring && now >= measureFrom) {
                measuring = true;
                readLatency.reset();
                writeLatency.reset();
                outcomes.values().forEach(a -> a.set(0));
            }
            if (measuring && now >= nextReport) {
                final Histogram r = readLatency.getIntervalHistogram();
                final Histogram w = writeLatency.getIntervalHistogram();
                readTotal.add(r);
                writeTotal.add(w);
                final long errors = errors(outcomes);
                System.out.printf("%6d %10d %10s %10s %10d %10s %8d%n",
                        TimeUnit.NANOSECONDS.toSeconds(nextReport - measureFrom), r.getTotalCount(),
                        ms(r.getValueAtPercentile(50)), ms(r.getValueAtPercentile(99)), w.getTotalCount(),
                        ms(w.getValueAtPercentile(99)), errors - errorsAtLastReport);
                errorsAtLastReport = errors;
                nextReport += TimeUnit.SECONDS.toNanos(1);
            }
            inFlight.acquire(); // waiting here is counted: latency runs from `due`
            final int key = random.nextInt(keys);
            final boolean isRead = random.nextDouble() < reads;
            final CompletableFuture<?> f;
            if (isRead) {
                f = client.getAsync("key-" + key);
            } else if (random.nextDouble() < cas) {
                final long expected;
                synchronized (versions) {
                    expected = versions[key];
                }
                f = client.putAsync("key-" + key, value, PutOptions.NONE.ifVersion(expected))
                        .thenApply(r -> remember(versions, key, r));
            } else {
                f = client.putAsync("key-" + key, value, PutOptions.NONE).thenApply(r -> remember(versions, key, r));
            }
            final Recorder recorder = isRead ? readLatency : writeLatency;
            f.whenComplete((r, error) -> {
                recorder.recordValue(Math.max(0, System.nanoTime() - due) / 1_000); // microseconds
                outcomes.get(classify(r, error)).incrementAndGet();
                inFlight.release();
            });
        }
        inFlight.acquire(maxInFlight); // let every request finish
        readTotal.add(readLatency.getIntervalHistogram());
        writeTotal.add(writeLatency.getIntervalHistogram());

        System.out.println();
        System.out.printf("measured %d s: %.0f reads/s, %.0f writes/s offered at %.0f/s%n", durationS,
                readTotal.getTotalCount() / (double) durationS, writeTotal.getTotalCount() / (double) durationS, rate);
        System.out.printf("%-6s %9s %9s %9s %9s %9s %9s%n", "", "p50", "p90", "p99", "p99.9", "max", "count");
        summary("read", readTotal);
        summary("write", writeTotal);
        System.out.println("outcomes: " + outcomes);
        System.out.println("sessions held: " + client.sessions());
    }

    private static PutResult remember(long[] versions, int key, PutResult r) {
        synchronized (versions) {
            if (r instanceof PutResult.Written w) {
                versions[key] = w.version();
            } else if (r instanceof ConditionFailed c) {
                versions[key] = c.currentVersion();
            }
        }
        return r;
    }

    private static Outcome classify(Object result, Throwable error) {
        if (error == null) {
            return result instanceof ConditionFailed ? Outcome.CONDITION_FAILED : Outcome.OK;
        }
        final Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (cause instanceof RaftCacheException r) {
            return Outcome.valueOf(r.kind().name());
        }
        return Outcome.OTHER;
    }

    private static long errors(Map<Outcome, AtomicLong> outcomes) {
        long n = 0;
        for (Map.Entry<Outcome, AtomicLong> e : outcomes.entrySet()) {
            if (e.getKey() != Outcome.OK && e.getKey() != Outcome.CONDITION_FAILED) {
                n += e.getValue().get();
            }
        }
        return n;
    }

    private static void summary(String name, Histogram h) {
        System.out.printf("%-6s %9s %9s %9s %9s %9s %9d%n", name, ms(h.getValueAtPercentile(50)),
                ms(h.getValueAtPercentile(90)), ms(h.getValueAtPercentile(99)), ms(h.getValueAtPercentile(99.9)),
                ms(h.getMaxValue()), h.getTotalCount());
    }

    private static String ms(long micros) {
        return String.format("%.2fms", micros / 1000.0);
    }

    /** Starts {@code n} nodes in this JVM, formed the deployment way; returns their client addresses. */
    private static List<String> startLocal(int n, long compactEvery, List<CacheNode> started) throws Exception {
        try (AdminClient admin = new AdminClient(null)) {
            for (int i = 1; i <= n; i++) {
                final CacheNode node = CacheNode.start(CacheNode.Config.local(NodeIds.newIncarnation("n" + i), "bench",
                        List.of(), null, null).withCompaction(compactEvery, 50_000));
                started.add(node);
                Joiner.join(node, i == 1 ? List.of() : List.of(started.get(0).advertisedClient()), i == 1, admin);
            }
        }
        final List<String> addresses = new ArrayList<>();
        started.forEach(node -> addresses.add(node.advertisedClient()));
        Thread.sleep(Duration.ofSeconds(1).toMillis());
        return addresses;
    }

    private static Map<String, List<String>> parse(String[] args) {
        final Map<String, List<String>> opts = new LinkedHashMap<>();
        String current = null;
        for (String a : args) {
            if (a.startsWith("--")) {
                current = a.substring(2);
                opts.put(current, new ArrayList<>());
            } else if (current != null) {
                opts.get(current).add(a);
            } else {
                throw new IllegalArgumentException("unexpected argument " + a);
            }
        }
        return opts;
    }

    private static String one(Map<String, List<String>> opts, String name, String fallback) {
        final List<String> v = opts.get(name);
        return v == null || v.isEmpty() ? fallback : v.get(0);
    }
}
