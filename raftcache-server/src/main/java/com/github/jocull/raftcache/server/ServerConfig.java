package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.cache.CacheLimits;
import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.transport.TlsConfig;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * A server process's configuration: a YAML file and environment variables, the environment
 * winning. Every setting has a dotted key (see {@link #KEYS}); its environment variable is
 * {@code RAFTCACHE_} plus the key in upper case with dots and dashes as underscores, so
 * {@code cluster.seeds} is {@code RAFTCACHE_CLUSTER_SEEDS}. Unknown keys are errors, so a typo
 * can't silently fall back to a default.
 *
 * <p>The cache limits here are only the <i>initial</i> ones: the bootstrap node writes them to
 * the log once. Later changes go through the admin API ({@code set-limits}), never a node's
 * file, because replicas with different limits would diverge (docs/PLAN.md H2).
 */
public record ServerConfig(String name, String clusterId, boolean bootstrap, List<String> seeds, String listenHost,
                           int peerPort, int clientPort, int httpPort, String advertisePeer, String advertiseClient,
                           TlsConfig tls, RaftConfig raft, long tickMs, long clockTickMs, long compactEvery,
                           long retainLimit, long maxRequestMs, long leaveTimeoutMs, CacheLimits initialLimits,
                           boolean tracing, java.util.Set<com.github.jocull.raftcache.core.TestMutation> raftMutations,
                           java.util.Set<com.github.jocull.raftcache.cache.CacheMutation> cacheMutations) {

    /** Every key, with its default ("" for none). */
    public static final Map<String, String> KEYS = java.util.Collections.unmodifiableSortedMap(new TreeMap<>(Map.ofEntries(
            Map.entry("node.name", ""),
            Map.entry("cluster.id", "raftcache"),
            Map.entry("cluster.bootstrap", "false"),
            Map.entry("cluster.seeds", ""),
            Map.entry("listen.host", "0.0.0.0"),
            Map.entry("listen.peer-port", "7000"),
            Map.entry("listen.client-port", "7001"),
            Map.entry("listen.http-port", "7002"),
            Map.entry("advertise.peer", ""),
            Map.entry("advertise.client", ""),
            Map.entry("tls.cert", ""),
            Map.entry("tls.key", ""),
            Map.entry("tls.ca", ""),
            Map.entry("tls.disabled", "false"),
            Map.entry("raft.tick-ms", "10"),
            Map.entry("raft.election-ticks", String.valueOf(RaftConfig.defaults().electionTicks())),
            Map.entry("raft.heartbeat-ticks", String.valueOf(RaftConfig.defaults().heartbeatTicks())),
            Map.entry("raft.clock-tick-ms", "1000"),
            Map.entry("compaction.every", "10000"),
            Map.entry("compaction.retain", "50000"),
            Map.entry("requests.max-ms", "10000"),
            Map.entry("leave.timeout-ms", "30000"),
            Map.entry("cache.max-bytes", String.valueOf(CacheLimits.DEFAULTS.maxBytes())),
            Map.entry("cache.session-timeout-ms", String.valueOf(CacheLimits.DEFAULTS.sessionTimeoutMs())),
            Map.entry("cache.max-sessions", String.valueOf(CacheLimits.DEFAULTS.maxSessions())),
            Map.entry("cache.max-clock-step-ms", String.valueOf(CacheLimits.DEFAULTS.maxClockStepMs())),
            Map.entry("tracing.enabled", "false"),
            // Test only: deliberately reintroduced bugs (TestMutation or CacheMutation names), to
            // check that a test harness such as Jepsen catches them. Never set in real use.
            Map.entry("testing.mutations", ""),
            // Read by logback.xml (RAFTCACHE_LOG_LEVEL) and the CLI (RAFTCACHE_ADMIN_NODE), not the server.
            Map.entry("log.level", "INFO"),
            Map.entry("admin.node", "localhost:7001"))));

    public ServerConfig {
        seeds = List.copyOf(seeds);
        raftMutations = raftMutations.isEmpty() ? java.util.Set.of() : java.util.Set.copyOf(raftMutations);
        cacheMutations = cacheMutations.isEmpty() ? java.util.Set.of() : java.util.Set.copyOf(cacheMutations);
    }

    public static String envName(String key) {
        return "RAFTCACHE_" + key.toUpperCase(Locale.ROOT).replace('.', '_').replace('-', '_');
    }

    /** Loads {@code file} (may be null) and overlays {@code env}. */
    public static ServerConfig load(Path file, Map<String, String> env) throws IOException {
        final Map<String, String> values = new TreeMap<>(KEYS);
        if (file != null) {
            try (Reader r = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                final Object doc = new Yaml(new SafeConstructor(new LoaderOptions())).load(r);
                if (doc != null) {
                    if (!(doc instanceof Map<?, ?> map)) {
                        throw new IllegalArgumentException(file + ": expected a mapping at the top level");
                    }
                    flatten("", map, values, file.toString());
                }
            }
        }
        final Map<String, String> byEnv = new TreeMap<>();
        KEYS.keySet().forEach(k -> byEnv.put(envName(k), k));
        for (Map.Entry<String, String> e : env.entrySet()) {
            if (e.getKey().startsWith("RAFTCACHE_")) {
                final String key = byEnv.get(e.getKey());
                if (key == null) {
                    throw new IllegalArgumentException("unknown setting " + e.getKey() + "; known: " + byEnv.keySet());
                }
                values.put(key, e.getValue());
            }
        }
        return from(values);
    }

    private static void flatten(String prefix, Map<?, ?> map, Map<String, String> into, String source) {
        for (Map.Entry<?, ?> e : map.entrySet()) {
            final String key = prefix + e.getKey();
            if (e.getValue() instanceof Map<?, ?> nested) {
                flatten(key + ".", nested, into, source);
            } else {
                if (!KEYS.containsKey(key)) {
                    throw new IllegalArgumentException(source + ": unknown setting " + key + "; known: " + KEYS.keySet());
                }
                final Object v = e.getValue();
                into.put(key, v instanceof List<?> list
                        ? String.join(",", list.stream().map(String::valueOf).toList()) : String.valueOf(v));
            }
        }
    }

    private static ServerConfig from(Map<String, String> v) {
        final String name = v.get("node.name");
        NodeIds.checkName(name);
        final boolean bootstrap = bool(v, "cluster.bootstrap");
        final List<String> seeds = new ArrayList<>();
        for (String s : v.get("cluster.seeds").split(",")) {
            if (!s.isBlank()) {
                seeds.add(s.trim());
            }
        }
        if (!bootstrap && seeds.isEmpty()) {
            throw new IllegalArgumentException("a node needs cluster.seeds to join, or cluster.bootstrap to start a cluster");
        }
        final TlsConfig tls;
        if (bool(v, "tls.disabled")) {
            tls = null;
        } else {
            if (v.get("tls.cert").isEmpty() || v.get("tls.key").isEmpty() || v.get("tls.ca").isEmpty()) {
                throw new IllegalArgumentException("set tls.cert, tls.key and tls.ca (or tls.disabled, for tests only)");
            }
            tls = new TlsConfig(Path.of(v.get("tls.cert")), Path.of(v.get("tls.key")), Path.of(v.get("tls.ca")));
        }
        final RaftConfig defaults = RaftConfig.defaults();
        final RaftConfig raft = new RaftConfig(integer(v, "raft.election-ticks"), integer(v, "raft.heartbeat-ticks"),
                defaults.maxEntriesPerAppend(), defaults.maxInflight(), true, true, defaults.mutations())
                .withBackpressure(defaults.maxUncommittedEntries(), defaults.maxPendingReads(), defaults.maxProposalBytes())
                .withMessageLimits(defaults.maxAppendBytes(), defaults.maxSnapshotChunkBytes());
        final CacheLimits limits = new CacheLimits(number(v, "cache.max-bytes"), number(v, "cache.session-timeout-ms"),
                integer(v, "cache.max-sessions"), number(v, "cache.max-clock-step-ms"));
        final String host = v.get("listen.host");
        return new ServerConfig(name, v.get("cluster.id"), bootstrap, List.copyOf(seeds), host,
                integer(v, "listen.peer-port"), integer(v, "listen.client-port"), integer(v, "listen.http-port"),
                orDefault(v.get("advertise.peer"), name + ":" + v.get("listen.peer-port")),
                orDefault(v.get("advertise.client"), name + ":" + v.get("listen.client-port")),
                tls, raft, number(v, "raft.tick-ms"), number(v, "raft.clock-tick-ms"), number(v, "compaction.every"),
                number(v, "compaction.retain"), number(v, "requests.max-ms"), number(v, "leave.timeout-ms"), limits,
                bool(v, "tracing.enabled"), raftMutations(v.get("testing.mutations")),
                cacheMutations(v.get("testing.mutations")));
    }

    private static java.util.Set<com.github.jocull.raftcache.core.TestMutation> raftMutations(String names) {
        final java.util.Set<com.github.jocull.raftcache.core.TestMutation> set =
                java.util.EnumSet.noneOf(com.github.jocull.raftcache.core.TestMutation.class);
        for (String n : names.split(",")) {
            if (!n.isBlank() && isRaftMutation(n.trim())) {
                set.add(com.github.jocull.raftcache.core.TestMutation.valueOf(n.trim()));
            }
        }
        return set;
    }

    private static java.util.Set<com.github.jocull.raftcache.cache.CacheMutation> cacheMutations(String names) {
        final java.util.Set<com.github.jocull.raftcache.cache.CacheMutation> set =
                java.util.EnumSet.noneOf(com.github.jocull.raftcache.cache.CacheMutation.class);
        for (String n : names.split(",")) {
            if (!n.isBlank() && !isRaftMutation(n.trim())) {
                try {
                    set.add(com.github.jocull.raftcache.cache.CacheMutation.valueOf(n.trim()));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("testing.mutations: no mutation named " + n.trim(), e);
                }
            }
        }
        return set;
    }

    private static boolean isRaftMutation(String name) {
        return java.util.Arrays.stream(com.github.jocull.raftcache.core.TestMutation.values())
                .anyMatch(m -> m.name().equals(name));
    }

    private static String orDefault(String value, String fallback) {
        return value.isEmpty() ? fallback : value;
    }

    private static boolean bool(Map<String, String> v, String key) {
        final String s = v.get(key).trim().toLowerCase(Locale.ROOT);
        if (!Arrays.asList("true", "false").contains(s)) {
            throw new IllegalArgumentException(key + " must be true or false, not '" + v.get(key) + "'");
        }
        return s.equals("true");
    }

    private static long number(Map<String, String> v, String key) {
        try {
            return Long.parseLong(v.get(key).trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a number, not '" + v.get(key) + "'", e);
        }
    }

    private static int integer(Map<String, String> v, String key) {
        final long n = number(v, key);
        if (n < Integer.MIN_VALUE || n > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(key + " is out of range: " + n);
        }
        return (int) n;
    }

    /** The node configuration for one process start, under a new incarnation id. */
    public CacheNode.Config nodeConfig(String nodeId) {
        return new CacheNode.Config(nodeId, clusterId, List.of(), raft.withMutations(raftMutations), tickMs, clockTickMs, compactEvery, retainLimit,
                tls, tls, listenHost, peerPort, clientPort, maxRequestMs)
                .withAdvertised(advertisePeer, advertiseClient)
                .withInitialLimits(initialLimits)
                .withLeaveTimeoutMs(leaveTimeoutMs)
                .withCacheMutations(cacheMutations);
    }
}
