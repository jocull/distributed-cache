package com.github.jocull.raftcache.bench;

import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SoakMetricsTest {
    private static final String SCRAPE = """
            # HELP jvm_memory_used_bytes The amount of used memory
            # TYPE jvm_memory_used_bytes gauge
            jvm_memory_used_bytes{area="heap",id="G1 Eden Space",node="n1"} 1000.0
            jvm_memory_used_bytes{area="heap",id="G1 Old Gen",node="n1"} 2000.0
            jvm_memory_used_bytes{area="nonheap",id="Metaspace",node="n1"} 500.0
            jvm_memory_used_bytes_extra{area="heap"} 7.0
            jvm_gc_pause_seconds_max{action="end of minor GC",node="n1"} 0.004
            jvm_gc_pause_seconds_max{action="end of major GC",node="n1"} 0.02
            raftcache_cache_sessions{cluster="dev",node="n1"} 32.0
            """;

    @Test
    void sumsOrMaximizesTheMatchingSamples() {
        assertEquals(3000.0, SoakMetrics.aggregate(SCRAPE, "jvm_memory_used_bytes", "area=\"heap\"", false));
        assertEquals(500.0, SoakMetrics.aggregate(SCRAPE, "jvm_memory_used_bytes", "area=\"nonheap\"", false));
        assertEquals(0.02, SoakMetrics.aggregate(SCRAPE, "jvm_gc_pause_seconds_max", null, true));
        assertEquals(32.0, SoakMetrics.aggregate(SCRAPE, "raftcache_cache_sessions", null, false));
        assertTrue(Double.isNaN(SoakMetrics.aggregate(SCRAPE, "raftcache_missing", null, false)));
    }

    @Test
    void steadyMetricsAreNotDrift() {
        final StringWriter out = new StringWriter();
        assertTrue(SoakMetrics.report(csv(i -> row("n1", 100, i, 50_000_000 + (i % 3) * 1_000_000, 60)),
                new PrintWriter(out, true)), out.toString());
        assertTrue(out.toString().contains("no drift"), out.toString());
    }

    @Test
    void aGrowingThreadCountIsDrift() {
        final StringWriter out = new StringWriter();
        assertFalse(SoakMetrics.report(csv(i -> row("n1", 100, i, 50_000_000, 60 + i * 2)),
                new PrintWriter(out, true)), out.toString());
        assertTrue(out.toString().contains("threads") && out.toString().contains("DRIFT"), out.toString());
    }

    @Test
    void aRestartStartsANewProcessAndShortLivesAreNotJudged() {
        final List<String> lines = new ArrayList<>(csv(i -> row("n1", 100, i, 50_000_000, 60)));
        // n2 restarted: a new start time, with only a few samples and a fresh, lower thread count
        for (int i = 0; i < 4; i++) {
            lines.add(row("n2", 200, i, 50_000_000, 30));
        }
        final StringWriter out = new StringWriter();
        assertTrue(SoakMetrics.report(lines, new PrintWriter(out, true)), out.toString());
        assertTrue(out.toString().contains("too few to judge"), out.toString());
    }

    @Test
    void noLongLivedProcessIsAFailure() {
        final List<String> lines = new ArrayList<>(List.of(csv(i -> "").get(0)));
        lines.add(row("n1", 100, 0, 1, 1));
        assertFalse(SoakMetrics.report(lines, new PrintWriter(new StringWriter(), true)));
    }

    private static List<String> csv(IntFunction<String> row) {
        final List<String> lines = new ArrayList<>();
        lines.add("epoch_s,node," + String.join(",", SoakMetrics.COLUMNS.stream().map(c -> c.name()).toList()));
        for (int i = 0; i < 40; i++) {
            lines.add(row.apply(i));
        }
        return lines;
    }

    /** A row with every column set to something steady except the ones given. */
    private static String row(String node, long started, int i, long liveData, int threads) {
        final StringBuilder b = new StringBuilder().append(1_000 + i * 5L).append(',').append(node);
        for (var c : SoakMetrics.COLUMNS) {
            b.append(',').append(switch (c.name()) {
                case "start_time_s" -> Long.toString(started);
                case "live_data_bytes" -> Long.toString(liveData);
                case "threads" -> Integer.toString(threads);
                case "gc_pause_max_s" -> "0.003";
                default -> "10";
            });
        }
        return b.toString();
    }

    @Test
    void startTimesKeepEnoughDigitsToTellProcessesApart() {
        final String scrape = "process_start_time_seconds{node=\"n1\"} 1.796086061123E9\n";
        final double v = SoakMetrics.aggregate(scrape, "process_start_time_seconds", null, false);
        assertEquals("1796086061.123", SoakMetrics.format(v));
    }
}
