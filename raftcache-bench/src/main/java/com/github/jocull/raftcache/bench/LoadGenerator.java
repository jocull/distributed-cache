package com.github.jocull.raftcache.bench;

import com.github.jocull.raftcache.client.ConditionFailed;
import com.github.jocull.raftcache.client.Entry;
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

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;

/**
 * An open-loop load generator on the real client (docs/PLAN.md, Phases 6 and 10). Requests start
 * on a fixed schedule whatever the cluster's speed, and each latency is measured from the moment
 * its request was <i>due</i>, so a stall shows up as the latency of every request it delayed
 * (no coordinated omission). Latencies go into HdrHistograms.
 *
 * <pre>
 * java -cp ... com.github.jocull.raftcache.bench.LoadGenerator --local 3 --rate 5000 --duration 30
 * java -cp ... com.github.jocull.raftcache.bench.LoadGenerator --seeds h1:7001,h2:7001 --tls ca.pem cert.pem key.pem
 * </pre>
 *
 * Options: {@code --rate} requests/s (default 1000), {@code --duration} and {@code --warmup}
 * seconds (30, 5; a duration of 0 runs until the process is stopped), {@code --keys} (10000),
 * {@code --value-bytes} (100), {@code --reads} fraction of reads (0.5), {@code --cas} fraction of
 * writes that compare-and-set (0), {@code --max-sessions} (32), {@code --max-in-flight} (2000);
 * with {@code --local}, {@code --compact-every} entries (10000, the server's default).
 *
 * <p>For chaos and soak runs (docs/RUNBOOKS.md): {@code --csv FILE} appends one row per second;
 * {@code --hold-file FILE} pauses the load while that file exists (requests due meanwhile are
 * skipped, not delayed), so replicas can be compared at rest; {@code --stop-file FILE} ends the
 * run when that file appears (as stopping the process does); {@code --verify} reads every key at
 * the end and fails if any holds an older version than one a write was acknowledged with (a lost
 * acknowledged write). The exit status is 1 if that check fails.
 */
public final class LoadGenerator {
    private LoadGenerator() {
    }

    private enum Outcome { OK, CONDITION_FAILED, INVALID_REQUEST, UNAVAILABLE, OUTCOME_UNKNOWN, CLOSED, OTHER }

    /** Settings for one run. */
    private record Settings(double rate, int warmupS, int durationS, int keys, int valueBytes, double reads, double cas,
                            int maxInFlight, Path csv, Path holdFile, Path stopFile, boolean verify) {
    }

    public static void main(String[] args) throws Exception {
        final Map<String, List<String>> opts = parse(args);
        final Settings s = new Settings(Double.parseDouble(one(opts, "rate", "1000")),
                Integer.parseInt(one(opts, "warmup", "5")), Integer.parseInt(one(opts, "duration", "30")),
                Integer.parseInt(one(opts, "keys", "10000")), Integer.parseInt(one(opts, "value-bytes", "100")),
                Double.parseDouble(one(opts, "reads", "0.5")), Double.parseDouble(one(opts, "cas", "0")),
                Integer.parseInt(one(opts, "max-in-flight", "2000")),
                opts.containsKey("csv") ? Path.of(one(opts, "csv", "")) : null,
                opts.containsKey("hold-file") ? Path.of(one(opts, "hold-file", "")) : null,
                opts.containsKey("stop-file") ? Path.of(one(opts, "stop-file", "")) : null,
                opts.containsKey("verify"));
        final int maxSessions = Integer.parseInt(one(opts, "max-sessions", "32"));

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
        System.out.printf("rate %.0f/s for %s (+%d s warmup), %d keys, %d-byte values, %.0f%% reads, %.0f%% of writes CAS,"
                        + " %d sessions, %s%n", s.rate(), s.durationS() == 0 ? "until stopped" : s.durationS() + " s",
                s.warmupS(), s.keys(), s.valueBytes(), s.reads() * 100, s.cas() * 100, maxSessions,
                local.isEmpty() ? "seeds " + seeds : local.size() + " local nodes");

        int status;
        try (RaftCacheClient client = b.build()) {
            status = new Run(client, s).run();
        } finally {
            local.forEach(CacheNode::close);
        }
        System.exit(status);
    }

    /** One run: issues requests on schedule, reports each second, and summarizes at the end. */
    private static final class Run {
        private final RaftCacheClient client;
        private final Settings s;
        private final Recorder readLatency = new Recorder(3);
        private final Recorder writeLatency = new Recorder(3);
        private final Histogram readTotal = new Histogram(3);
        private final Histogram writeTotal = new Histogram(3);
        private final Map<Outcome, AtomicLong> outcomes = new EnumMap<>(Outcome.class);
        private final long[] lastOutcomes = new long[Outcome.values().length];
        /** The version each key was last seen at, for compare-and-set. */
        private final long[] versions;
        /** The highest version a write to each key was acknowledged with. */
        private final AtomicLongArray acked;
        private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
            final Thread t = new Thread(r, "load-reporter");
            t.setDaemon(true);
            return t;
        });
        private volatile boolean held;
        private volatile boolean stopping;
        private final CountDownLatch finished = new CountDownLatch(1);
        private PrintWriter csv; // reporter thread only, after construction
        private long measuredSeconds; // reporter thread only

        Run(RaftCacheClient client, Settings s) {
            this.client = client;
            this.s = s;
            this.versions = new long[s.keys()];
            this.acked = new AtomicLongArray(s.keys());
            for (Outcome o : Outcome.values()) {
                outcomes.put(o, new AtomicLong());
            }
        }

        int run() throws InterruptedException, IOException {
            final Thread main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                stopping = true;
                main.interrupt();
                try {
                    finished.await(30, TimeUnit.SECONDS); // let the summary and the verification print
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            if (s.csv() != null) {
                final boolean fresh = !Files.exists(s.csv()) || Files.size(s.csv()) == 0;
                csv = new PrintWriter(Files.newBufferedWriter(s.csv(), StandardCharsets.UTF_8,
                        java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND), true);
                if (fresh) {
                    csv.println("epoch_s,reads,read_p50_ms,read_p99_ms,writes,write_p50_ms,write_p99_ms,max_ms,errors,"
                            + "unavailable,outcome_unknown,invalid,closed,other,held");
                }
            }
            if (s.holdFile() != null || s.stopFile() != null) {
                timer.scheduleWithFixedDelay(() -> {
                    held = s.holdFile() != null && Files.exists(s.holdFile());
                    if (s.stopFile() != null && Files.exists(s.stopFile())) {
                        stopping = true;
                    }
                }, 0, 100, TimeUnit.MILLISECONDS);
            }
            int status = 0;
            try {
                issue();
                summarize();
                if (s.verify()) {
                    status = verify() ? 0 : 1;
                }
            } finally {
                timer.shutdownNow();
                if (csv != null) {
                    csv.close();
                }
                finished.countDown();
            }
            return status;
        }

        private void issue() throws InterruptedException {
            final Semaphore inFlight = new Semaphore(s.maxInFlight());
            final Random random = new Random();
            final byte[] value = new byte[s.valueBytes()];
            random.nextBytes(value);
            final long intervalNanos = (long) (1e9 / s.rate());
            final long start = System.nanoTime();
            final long measureFrom = start + TimeUnit.SECONDS.toNanos(s.warmupS());
            final long end = s.durationS() == 0 ? Long.MAX_VALUE : measureFrom + TimeUnit.SECONDS.toNanos(s.durationS());
            timer.scheduleAtFixedRate(this::report, measureFrom - System.nanoTime() + TimeUnit.SECONDS.toNanos(1),
                    TimeUnit.SECONDS.toNanos(1), TimeUnit.NANOSECONDS);
            boolean measuring = false;
            System.out.printf("%6s %10s %10s %10s %10s %10s %8s%n", "second", "reads/s", "read p50", "read p99",
                    "writes/s", "write p99", "errors");
            try {
                for (long i = 0; !stopping; i++) {
                    final long due = start + i * intervalNanos;
                    if (due >= end) {
                        break;
                    }
                    long now;
                    while ((now = System.nanoTime()) < due) {
                        LockSupport.parkNanos(due - now);
                        if (Thread.interrupted()) {
                            throw new InterruptedException();
                        }
                    }
                    if (!measuring && now >= measureFrom) {
                        measuring = true;
                        readLatency.reset();
                        writeLatency.reset();
                        outcomes.values().forEach(a -> a.set(0));
                    }
                    if (held) {
                        continue; // skipped, not delayed: nothing is measured while held
                    }
                    inFlight.acquire(); // waiting here is counted: latency runs from `due`
                    start(random, value, due, inFlight);
                }
            } catch (InterruptedException e) {
                if (!stopping) {
                    throw e;
                }
            }
            Thread.interrupted();
            // Let every request finish (each is bounded by the client's request timeout).
            if (!inFlight.tryAcquire(s.maxInFlight(), 60, TimeUnit.SECONDS)) {
                System.out.println("warning: requests still in flight after 60 s");
            }
            timer.shutdown();
            timer.awaitTermination(5, TimeUnit.SECONDS);
            readTotal.add(readLatency.getIntervalHistogram());
            writeTotal.add(writeLatency.getIntervalHistogram());
        }

        private void start(Random random, byte[] value, long due, Semaphore inFlight) {
            final int key = random.nextInt(s.keys());
            final boolean isRead = random.nextDouble() < s.reads();
            final CompletableFuture<?> f;
            if (isRead) {
                f = client.getAsync("key-" + key);
            } else if (random.nextDouble() < s.cas()) {
                final long expected;
                synchronized (versions) {
                    expected = versions[key];
                }
                f = client.putAsync("key-" + key, value, PutOptions.NONE.ifVersion(expected))
                        .thenApply(r -> remember(key, r));
            } else {
                f = client.putAsync("key-" + key, value, PutOptions.NONE).thenApply(r -> remember(key, r));
            }
            final Recorder recorder = isRead ? readLatency : writeLatency;
            f.whenComplete((r, error) -> {
                recorder.recordValue(Math.max(0, System.nanoTime() - due) / 1_000); // microseconds
                outcomes.get(classify(r, error)).incrementAndGet();
                inFlight.release();
            });
        }

        private PutResult remember(int key, PutResult r) {
            synchronized (versions) {
                if (r instanceof PutResult.Written w) {
                    versions[key] = w.version();
                    acked.accumulateAndGet(key, w.version(), Math::max);
                } else if (r instanceof ConditionFailed c) {
                    versions[key] = c.currentVersion();
                }
            }
            return r;
        }

        /** Once a second: a line on stdout, and a CSV row. */
        private void report() {
            final Histogram r = readLatency.getIntervalHistogram();
            final Histogram w = writeLatency.getIntervalHistogram();
            readTotal.add(r);
            writeTotal.add(w);
            final long[] delta = new long[lastOutcomes.length];
            long errors = 0;
            for (Outcome o : Outcome.values()) {
                final long now = outcomes.get(o).get();
                delta[o.ordinal()] = now - lastOutcomes[o.ordinal()];
                lastOutcomes[o.ordinal()] = now;
                if (o != Outcome.OK && o != Outcome.CONDITION_FAILED) {
                    errors += delta[o.ordinal()];
                }
            }
            measuredSeconds++;
            System.out.printf("%6d %10d %10s %10s %10d %10s %8d%s%n", measuredSeconds, r.getTotalCount(),
                    ms(r.getValueAtPercentile(50)), ms(r.getValueAtPercentile(99)), w.getTotalCount(),
                    ms(w.getValueAtPercentile(99)), errors, held ? "  (held)" : "");
            if (csv != null) {
                csv.printf("%d,%d,%.3f,%.3f,%d,%.3f,%.3f,%.3f,%d,%d,%d,%d,%d,%d,%d%n",
                        System.currentTimeMillis() / 1000, r.getTotalCount(), r.getValueAtPercentile(50) / 1000.0,
                        r.getValueAtPercentile(99) / 1000.0, w.getTotalCount(), w.getValueAtPercentile(50) / 1000.0,
                        w.getValueAtPercentile(99) / 1000.0, Math.max(r.getMaxValue(), w.getMaxValue()) / 1000.0,
                        errors, delta[Outcome.UNAVAILABLE.ordinal()], delta[Outcome.OUTCOME_UNKNOWN.ordinal()],
                        delta[Outcome.INVALID_REQUEST.ordinal()], delta[Outcome.CLOSED.ordinal()],
                        delta[Outcome.OTHER.ordinal()], held ? 1 : 0);
            }
        }

        private void summarize() {
            final double seconds = Math.max(1, measuredSeconds);
            System.out.println();
            System.out.printf("measured %d s: %.0f reads/s, %.0f writes/s offered at %.0f/s%n", measuredSeconds,
                    readTotal.getTotalCount() / seconds, writeTotal.getTotalCount() / seconds, s.rate());
            System.out.printf("%-6s %9s %9s %9s %9s %9s %9s%n", "", "p50", "p90", "p99", "p99.9", "max", "count");
            summary("read", readTotal);
            summary("write", writeTotal);
            System.out.println("outcomes: " + outcomes);
            System.out.println("sessions held: " + client.sessions());
        }

        /** Reads every written key: none may be older than an acknowledged write left it. */
        private boolean verify() {
            long checked = 0;
            long lost = 0;
            long unreadable = 0;
            for (int key = 0; key < s.keys(); key++) {
                final long expected = acked.get(key);
                if (expected == 0) {
                    continue;
                }
                checked++;
                try {
                    final Optional<Entry> e = client.get("key-" + key);
                    if (e.isEmpty() || e.get().version() < expected) {
                        lost++;
                        if (lost <= 10) {
                            System.out.printf("LOST: key-%d acknowledged at version %d, now %s%n", key, expected,
                                    e.map(x -> "version " + x.version()).orElse("missing"));
                        }
                    }
                } catch (RaftCacheException ex) {
                    unreadable++;
                }
            }
            System.out.printf("verify: %d keys checked, %d lost acknowledged writes, %d unreadable%n", checked, lost,
                    unreadable);
            return lost == 0 && unreadable == 0;
        }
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
