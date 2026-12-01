package com.github.jocull.raftcache.bench;

import java.io.IOException;
import java.io.PrintWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Samples node metrics during a soak, and checks the samples for drift (docs/RUNBOOKS.md).
 *
 * <pre>
 * SoakMetrics sample --nodes n1:7002,n2:7002,n3:7002 --csv metrics.csv [--interval 10] [--stop-file F]
 * SoakMetrics report --csv metrics.csv
 * </pre>
 *
 * {@code sample} scrapes each node's {@code /metrics} every interval and appends one row per
 * node until the stop file appears. {@code report} groups the rows by process (a restarted node
 * is a new process with its own start time) and, for every process sampled long enough, compares
 * the median of each bounded metric over the first and last quarter of its life. A metric that
 * grew by more than its allowance is drift: memory still held after collection, threads,
 * open files, client connections, sessions, or log entries that only go up are leaks. The exit
 * status is 1 if any is found.
 */
public final class SoakMetrics {
    /** One CSV column: a name, and how to read it from a scrape. */
    record Column(String name, String metric, String labelFilter, boolean max) {
        Column(String name, String metric, String labelFilter) {
            this(name, metric, labelFilter, false);
        }
    }

    /** A bounded metric: drift is growth beyond {@code ratio} times the start plus {@code slack}. */
    record Bound(String column, double ratio, double slack) {
    }

    static final List<Column> COLUMNS = List.of(
            new Column("start_time_s", "process_start_time_seconds", null),
            new Column("uptime_s", "process_uptime_seconds", null),
            new Column("heap_used_bytes", "jvm_memory_used_bytes", "area=\"heap\""),
            new Column("heap_committed_bytes", "jvm_memory_committed_bytes", "area=\"heap\""),
            new Column("nonheap_used_bytes", "jvm_memory_used_bytes", "area=\"nonheap\""),
            new Column("live_data_bytes", "jvm_gc_live_data_size_bytes", null),
            new Column("gc_pauses", "jvm_gc_pause_seconds_count", null),
            new Column("gc_pause_s", "jvm_gc_pause_seconds_sum", null),
            new Column("gc_pause_max_s", "jvm_gc_pause_seconds_max", null, true),
            new Column("threads", "jvm_threads_live_threads", null),
            new Column("open_files", "process_files_open_files", null),
            new Column("cpu", "process_cpu_usage", null),
            new Column("client_connections", "raftcache_client_connections", null),
            new Column("sessions", "raftcache_cache_sessions", null),
            new Column("log_entries", "raftcache_raft_log_entries", null),
            new Column("cache_keys", "raftcache_cache_keys", null),
            new Column("cache_bytes", "raftcache_cache_bytes", null),
            new Column("applied_index", "raftcache_raft_applied_index", null),
            new Column("role", "raftcache_raft_role", null),
            new Column("elections", "raftcache_raft_elections_started_total", null),
            new Column("compactions", "raftcache_raft_compactions_total", null));

    /**
     * What may not grow. Live data and non-heap memory get room for warm-up (JIT code, class
     * metadata, the cache filling); counts of threads, files and connections get a few for
     * reconnects; sessions and log entries are capped by design (the session limit; compaction).
     */
    static final List<Bound> BOUNDS = List.of(
            new Bound("live_data_bytes", 1.5, 32e6),
            new Bound("nonheap_used_bytes", 1.3, 16e6),
            new Bound("threads", 1.2, 8),
            new Bound("open_files", 1.2, 16),
            new Bound("client_connections", 1.5, 8),
            new Bound("sessions", 1.5, 64),
            new Bound("log_entries", 2.0, 20_000));

    private SoakMetrics() {
    }

    public static void main(String[] args) throws Exception {
        final Map<String, String> opts = new LinkedHashMap<>();
        for (int i = 1; i + 1 < args.length; i += 2) {
            opts.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        final String command = args.length == 0 ? "" : args[0];
        final Path csv = Path.of(opts.getOrDefault("csv", "metrics.csv"));
        switch (command) {
            case "sample" -> sample(List.of(opts.getOrDefault("nodes", "n1:7002,n2:7002,n3:7002").split(",")), csv,
                    Long.parseLong(opts.getOrDefault("interval", "10")),
                    opts.containsKey("stop-file") ? Path.of(opts.get("stop-file")) : null);
            case "report" -> System.exit(report(Files.readAllLines(csv, StandardCharsets.UTF_8),
                    new PrintWriter(System.out, true, StandardCharsets.UTF_8)) ? 0 : 1);
            default -> {
                System.err.println("usage: SoakMetrics sample|report [--nodes A,B] [--csv F] [--interval S]"
                        + " [--stop-file F]");
                System.exit(2);
            }
        }
    }

    private static void sample(List<String> nodes, Path csv, long intervalS, Path stopFile)
            throws IOException, InterruptedException {
        final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        final boolean fresh = !Files.exists(csv) || Files.size(csv) == 0;
        try (PrintWriter out = new PrintWriter(Files.newBufferedWriter(csv, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND), true)) {
            if (fresh) {
                out.println("epoch_s,node," + String.join(",", COLUMNS.stream().map(Column::name).toList()));
            }
            while (stopFile == null || !Files.exists(stopFile)) {
                final long now = System.currentTimeMillis() / 1000;
                for (String node : nodes) {
                    final String text;
                    try {
                        text = http.send(HttpRequest.newBuilder(URI.create("http://" + node + "/metrics"))
                                        .timeout(Duration.ofSeconds(3)).build(),
                                HttpResponse.BodyHandlers.ofString()).body();
                    } catch (IOException e) {
                        continue; // down for now: no row
                    }
                    final StringBuilder row = new StringBuilder().append(now).append(',').append(node);
                    for (Column c : COLUMNS) {
                        row.append(',').append(format(aggregate(text, c.metric(), c.labelFilter(), c.max())));
                    }
                    out.println(row);
                }
                Thread.sleep(intervalS * 1000);
            }
        }
    }

    /**
     * Sums (or with {@code max}, takes the largest of) every sample of {@code metric} whose
     * labels contain {@code labelFilter}, if given; NaN if there is none.
     */
    static double aggregate(String prometheusText, String metric, String labelFilter, boolean max) {
        double total = 0;
        boolean found = false;
        for (String line : prometheusText.split("\n")) {
            if (line.startsWith("#") || !line.startsWith(metric)) {
                continue;
            }
            final int nameEnd = line.indexOf('{') >= 0 && line.indexOf('{') < line.indexOf(' ')
                    ? line.indexOf('{') : line.indexOf(' ');
            if (nameEnd < 0 || !line.substring(0, nameEnd).equals(metric)) {
                continue;
            }
            if (labelFilter != null && !line.contains(labelFilter)) {
                continue;
            }
            try {
                final double v = Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
                total = !found ? v : max ? Math.max(total, v) : total + v;
                found = true;
            } catch (NumberFormatException e) {
                // not a sample line
            }
        }
        return found ? total : Double.NaN;
    }

    /** Exact enough to tell processes apart by start time (seconds with milliseconds). */
    static String format(double v) {
        return Double.isNaN(v) ? "" : v == Math.rint(v) && Math.abs(v) < 1e15 ? Long.toString((long) v)
                : java.math.BigDecimal.valueOf(v).round(new java.math.MathContext(15)).stripTrailingZeros()
                        .toPlainString();
    }

    /**
     * Prints, per process, how each bounded metric moved, and returns false if any drifted.
     * A process needs at least eight samples to be judged.
     */
    static boolean report(List<String> lines, PrintWriter out) {
        if (lines.size() < 2) {
            out.println("no samples");
            return false;
        }
        final List<String> header = List.of(lines.get(0).split(",", -1));
        // process = node + start time
        final Map<String, List<String[]>> processes = new TreeMap<>();
        for (String line : lines.subList(1, lines.size())) {
            final String[] f = line.split(",", -1);
            processes.computeIfAbsent(f[1] + " started " + f[header.indexOf("start_time_s")], k -> new ArrayList<>())
                    .add(f);
        }
        boolean ok = true;
        int judged = 0;
        for (Map.Entry<String, List<String[]>> p : processes.entrySet()) {
            final List<String[]> rows = p.getValue();
            if (rows.size() < 8) {
                out.printf("%s: %d samples, too few to judge%n", p.getKey(), rows.size());
                continue;
            }
            judged++;
            final int quarter = rows.size() / 4;
            final StringBuilder line = new StringBuilder(String.format("%s: %d samples", p.getKey(), rows.size()));
            for (Bound b : BOUNDS) {
                final int col = header.indexOf(b.column());
                final double first = median(rows.subList(0, quarter), col);
                final double last = median(rows.subList(rows.size() - quarter, rows.size()), col);
                if (Double.isNaN(first) || Double.isNaN(last)) {
                    continue;
                }
                final boolean drift = last > first * b.ratio() + b.slack();
                line.append(String.format("%n  %-20s %14s -> %-14s%s", b.column(), format(first), format(last),
                        drift ? "  DRIFT" : ""));
                ok &= !drift;
            }
            final int pauses = header.indexOf("gc_pause_max_s");
            double maxPause = 0;
            for (String[] r : rows) {
                if (!r[pauses].isEmpty()) {
                    maxPause = Math.max(maxPause, Double.parseDouble(r[pauses]));
                }
            }
            line.append(String.format("%n  %-20s %14s", "longest gc pause", format(maxPause * 1000) + " ms"));
            out.println(line);
        }
        if (judged == 0) {
            out.println("no process was sampled long enough to judge");
            return false;
        }
        out.println(ok ? "no drift" : "DRIFT FOUND");
        return ok;
    }

    private static double median(List<String[]> rows, int col) {
        final List<Double> values = new ArrayList<>();
        for (String[] r : rows) {
            if (col < r.length && !r[col].isEmpty()) {
                values.add(Double.parseDouble(r[col]));
            }
        }
        if (values.isEmpty()) {
            return Double.NaN;
        }
        values.sort(null);
        return values.get(values.size() / 2);
    }
}
