package com.github.jocull.raftcache.lib.client;

import java.time.Duration;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Declarative parameters of one {@link WorkloadDriver} run
 * ({@code STRESS-CHAOS.md} §4 / {@code REMOTE-CLIENT-D-PROCESS-BOUNDARY.md} §2.5).
 *
 * <p>Everything has a safe default except {@code duration}, which is required for a
 * self-paced run. The {@link #fromFlags(String[])} parser is the single shared flag
 * grammar for today's scenario tests and the future {@code ClientMain bench}
 * sub-command — one parser, both callers.
 *
 * <p>Flags: {@code --duration 30s|30} (required), {@code --rate <ops/s>},
 * {@code --mix <put:get:delete:expire>} (default {@code 6:2:1:1}),
 * {@code --seed <long>}, optional {@code --keyspace <K>}, {@code --threads <T>},
 * {@code --attempts <maxAttempts>}, {@code --burst <percent>} (0 disables),
 * {@code --timeout 2s}.
 */
public final class DriverOptions {
    private static final Pattern DURATION = Pattern.compile("^(\\d+)([smh]?)$");
    private static final Pattern NUM = Pattern.compile("^(\\d+)$");

    private final Duration duration;
    private final int rate;
    private final int mixPut;
    private final int mixGet;
    private final int mixDelete;
    private final int mixExpire;
    private final long seed;
    private final int keySpace;
    private final int threads;
    private final int maxAttempts;
    /** 0 disables; otherwise the last this many percent of the run runs at 2x the rate. */
    private final int burstPercent;
    private final Duration requestTimeout;
    private final boolean tls;
    private final String password;

    public DriverOptions(Duration duration, int rate, int mixPut, int mixGet, int mixDelete,
                          int mixExpire, long seed, int keySpace, int threads, int maxAttempts,
                          int burstPercent, Duration requestTimeout) {
        this(duration, rate, mixPut, mixGet, mixDelete, mixExpire, seed, keySpace, threads,
                maxAttempts, burstPercent, requestTimeout, false, null);
    }

    public DriverOptions(Duration duration, int rate, int mixPut, int mixGet, int mixDelete,
                          int mixExpire, long seed, int keySpace, int threads, int maxAttempts,
                          int burstPercent, Duration requestTimeout, boolean tls, String password) {
        if (duration == null || duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException("duration must be positive");
        }
        if (rate < 1) {
            throw new IllegalArgumentException("rate must be >= 1 op/s");
        }
        if (mixPut < 0 || mixGet < 0 || mixDelete < 0 || mixExpire < 0
                || mixPut + mixGet + mixDelete + mixExpire < 1) {
            throw new IllegalArgumentException(
                    "mix weights must be non-negative with at least one verb: "
                            + mixPut + ":" + mixGet + ":" + mixDelete + ":" + mixExpire);
        }
        if (keySpace < 1) {
            throw new IllegalArgumentException("keySpace must be >= 1");
        }
        if (threads < 1) {
            throw new IllegalArgumentException("threads must be >= 1");
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        if (burstPercent < 0 || burstPercent > 90) {
            throw new IllegalArgumentException("burstPercent must be in [0, 90]");
        }
        if (requestTimeout == null || requestTimeout.isNegative() || requestTimeout.isZero()) {
            throw new IllegalArgumentException("requestTimeout must be positive");
        }
        this.duration = duration;
        this.rate = rate;
        this.mixPut = mixPut;
        this.mixGet = mixGet;
        this.mixDelete = mixDelete;
        this.mixExpire = mixExpire;
        this.seed = seed;
        this.keySpace = keySpace;
        this.threads = threads;
        this.maxAttempts = maxAttempts;
        this.burstPercent = burstPercent;
        this.requestTimeout = requestTimeout;
        this.tls = tls;
        this.password = password == null || password.isEmpty() ? null : password;
    }

    /**
     * The harness defaults: 30 s, 300 ops/s steady, the spec mix {@code 6:2:1:1},
     * 4096 keys, 4 writer threads, 3 write attempts, steady only (no burst), 2 s
     * per-request timeout.
     */
    public static DriverOptions defaults() {
        return new DriverOptions(Duration.ofSeconds(30), 300, 6, 2, 1, 1,
                0L, 4096, 4, 3, 0, Duration.ofSeconds(2));
    }

    // Flag parsing (shared by scenario tests and the future `ClientMain bench`)

    /**
     * Parses {@code --flag value} (or {@code --flag=value}) pairs on top of
     * {@link #defaults()}. {@code --duration} is required.
     *
     * @throws IllegalArgumentException on an unknown flag, a malformed value, a missing
     *         {@code --duration}, or a given value the constructor rejects (e.g.
     *         {@code --rate 0}) — an explicit value is never silently replaced by a default
     */
    public static DriverOptions fromFlags(String... args) {
        // Presence, not value, marks "unspecified": the sentinels are the nulls, so an
        // explicit 0 for --rate/--keyspace/--threads/--attempts (or any seed, including
        // Long.MIN_VALUE) is honored as typed and validated by the constructor instead
        // of being silently replaced by the default.
        Duration duration = null;
        Integer rate = null;
        Integer keySpace = null;
        Integer threads = null;
        Integer attempts = null;
        Integer burst = null;
        Long seed = null;
        int[] mix = null;
        Duration timeout = null;
        Boolean tls = null;
        String password = null;

        for (int i = 0; i < args.length; i++) {
            final String raw = args[i];
            final int eq = raw.indexOf('=');
            final String flag = eq >= 0 ? raw.substring(0, eq) : raw;
            final String value;
            if (eq >= 0) {
                value = raw.substring(eq + 1);
            } else if (i + 1 < args.length) {
                i++;
                value = args[i];
            } else {
                throw new IllegalArgumentException("Missing value for flag " + flag);
            }
            switch (flag) {
                case "--duration" -> duration = parseDuration(value, flag);
                case "--rate" -> rate = parseInt(value, flag);
                case "--mix" -> mix = parseMix(value);
                case "--seed" -> seed = parseLong(value, flag);
                case "--keyspace" -> keySpace = parseInt(value, flag);
                case "--threads" -> threads = parseInt(value, flag);
                case "--attempts" -> attempts = parseInt(value, flag);
                case "--burst" -> burst = parseInt(value, flag);
                case "--timeout" -> timeout = parseDuration(value, flag);
                case "--tls" -> {
                    if (value.equalsIgnoreCase("true")) {
                        tls = true;
                    } else if (value.equalsIgnoreCase("false")) {
                        tls = false;
                    } else {
                        throw new IllegalArgumentException("--tls must be true or false: " + value);
                    }
                }
                case "--password" -> password = value;
                default -> throw new IllegalArgumentException("Unknown flag: " + flag);
            }
        }
        if (duration == null) {
            throw new IllegalArgumentException("--duration is required");
        }
        final DriverOptions d = defaults();
        return new DriverOptions(
                duration,
                rate == null ? d.rate() : rate,
                mix == null ? d.mixPut() : mix[0],
                mix == null ? d.mixGet() : mix[1],
                mix == null ? d.mixDelete() : mix[2],
                mix == null ? d.mixExpire() : mix[3],
                seed == null ? d.seed() : seed,
                keySpace == null ? d.keySpace() : keySpace,
                threads == null ? d.threads() : threads,
                attempts == null ? d.maxAttempts() : attempts,
                burst == null ? d.burstPercent() : burst,
                timeout == null ? d.requestTimeout() : timeout,
                tls != null && tls,
                password);
    }

    private static int[] parseMix(String value) {
        final String[] parts = value.split(":", -1);
        if (parts.length != 4) {
            throw new IllegalArgumentException("--mix must be a 4-tuple put:get:delete:expire: " + value);
        }
        final int[] mix = new int[4];
        for (int i = 0; i < 4; i++) {
            mix[i] = parseInt(parts[i], "--mix part " + i);
        }
        return mix;
    }

    private static Duration parseDuration(String value, String flag) {
        final Matcher m = DURATION.matcher(value.trim());
        if (!m.matches()) {
            throw new IllegalArgumentException(flag + " must be a positive integer with optional s/m/h unit: " + value);
        }
        final long n = Long.parseLong(m.group(1));
        return switch (m.group(2)) {
            case "", "s" -> Duration.ofSeconds(n);
            case "m" -> Duration.ofMinutes(n);
            case "h" -> Duration.ofHours(n);
            default -> throw new AssertionError();
        };
    }

    private static int parseInt(String value, String flag) {
        final Matcher m = NUM.matcher(value.trim());
        if (!m.matches()) {
            throw new IllegalArgumentException(flag + " must be a non-negative integer: " + value);
        }
        return Integer.parseInt(m.group(1));
    }

    private static long parseLong(String value, String flag) {
        final Matcher m = Pattern.compile("^-?\\d+$").matcher(value.trim());
        if (!m.matches()) {
            throw new IllegalArgumentException(flag + " must be an integer: " + value);
        }
        return Long.parseLong(m.group());
    }

    // Accessors

    public Duration duration() {
        return duration;
    }

    /** Target steady-state rate in ops/s across all writer threads. */
    public int rate() {
        return rate;
    }

    public int mixPut() {
        return mixPut;
    }

    public int mixGet() {
        return mixGet;
    }

    public int mixDelete() {
        return mixDelete;
    }

    public int mixExpire() {
        return mixExpire;
    }

    public long seed() {
        return seed;
    }

    /** Key-space size K (the keys are {@code k-0} .. {@code k-K-1}). */
    public int keySpace() {
        return keySpace;
    }

    /** Writer-thread count T (each with its own {@code RemoteCacheClient}). */
    public int threads() {
        return threads;
    }

    /** Maximum attempts for one write op (each attempt re-puts with a fresh sequence number). */
    public int maxAttempts() {
        return maxAttempts;
    }

    /** 0 = ramp + steady only; otherwise the final this-many percent runs at 2x rate. */
    public int burstPercent() {
        return burstPercent;
    }

    public Duration requestTimeout() {
        return requestTimeout;
    }

    public boolean tls() {
        return tls;
    }

    /** The static password, or null. Never log this. */
    public String password() {
        return password;
    }

    /** The mix as its canonical tuple string, e.g. {@code 6:2:1:1}. */
    public String mixTuple() {
        return String.format(Locale.ROOT, "%d:%d:%d:%d", mixPut, mixGet, mixDelete, mixExpire);
    }

    @Override
    public String toString() {
        return "DriverOptions{duration=" + duration + ", rate=" + rate + " ops/s, mix=" + mixTuple()
                + ", seed=" + seed + ", keySpace=" + keySpace + ", threads=" + threads
                + ", maxAttempts=" + maxAttempts + ", burstPercent=" + burstPercent
                + ", requestTimeout=" + requestTimeout + "}";
    }
}
