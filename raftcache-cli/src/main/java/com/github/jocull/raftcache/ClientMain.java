package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.KeyScanResult;
import com.github.jocull.raftcache.lib.cache.RemoteCacheClient;
import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.raft.middleware.TransportSecurity;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The one-shot remote-cache CLI of REMOTE-CLIENT-D §2 D4: each invocation runs
 * <b>exactly one verb</b>, joins it under the invocation budget, prints the result,
 * {@code close()}s the client (idempotent), and exits. No REPL, no watch mode (deferred, §6).
 *
 * <p>Surface:
 * <pre>
 * ClientMain --servers &lt;host:port[,host:port...]&gt; [--timeout &lt;iso8601&gt;] &lt;verb&gt; [args]
 * </pre>
 *
 * <p>Verbs:
 * <ul>
 *   <li>{@code put <key> <value|@file>} — {@code put(key, Map.of("value", bytes))}; the
 *       {@code @file} form reads the file's bytes as the value. Exit 0.</li>
 *   <li>{@code get <key>} — present: each field as {@code <field>:\t<bytes>} on
 *       <b>stdout</b> (UTF-8 when printable, lowercase hex otherwise), exit 0; absent:
 *       {@code key absent} on stderr, <b>exit 3</b>.</li>
 *   <li>{@code delete <key>} — exit 0 on success.</li>
 *   <li>{@code expire <key> <ttl>} — {@code expire(key, Duration.parse(ttl))}; ttl is
 *       ISO-8601 ({@code PT30S}). Exit 0.</li>
 *   <li>{@code persist <key>} — clears the key's expiration (a replicated write like
 *       {@code expire}); a no-op on an absent or already-persistent key. Exit 0.</li>
 *   <li>{@code ttl <key>} / {@code pttl <key>} — remaining TTL in whole seconds /
 *       milliseconds, printed as a bare integer on stdout: {@code -2} absent or expired,
 *       {@code -1} no expiration. Exit 0 (a {@code -2} is data, not an error).</li>
 *   <li>{@code exists <key>} — {@code 1} if present and not expired, else {@code 0},
 *       printed on stdout. Exit 0.</li>
 *   <li>{@code keys <pattern>} — every live key matching the glob pattern, one per
 *       line on stdout, sorted ascending (empty when nothing matches). Exit 0.</li>
 *   <li>{@code scan <cursor> [<pattern> [<count>]]} — one SCAN page: {@code cursor}
 *       is opaque ({@code 0} starts; {@code 0} returned = complete), {@code pattern}
 *       defaults to {@code *}, {@code count} to 10. Prints {@code cursor: <next>}
 *       then each key on its own line. Exit 0.</li>
 *   <li>{@code bench --duration … [--rate …] [--mix …] [--seed …] …} — the shared
 *       {@link WorkloadDriver} (§2.5) with {@link DriverOptions#fromFlags(String...)} as
 *       the one flag parser (harness parity); the driver owns its one-client-per-thread
 *       instances and the {@code --timeout} of the bench flags is the per-request budget.
 *       The {@code BenchReport} is printed on stdout; exit 0 on a finished run.</li>
 * </ul>
 *
 * <p>{@code --timeout} maps to {@code new RemoteCacheClient(bootstrap, timeout)} for the
 * one-shot verbs; omitted → {@code RemoteCacheClient.DEFAULT_REQUEST_TIMEOUT} (10 s).
 *
 * <h2>Exit codes (the scripting contract, §5.3)</h2>
 * <ul>
 *   <li><b>0</b> — the verb succeeded (a {@code get} hit included).</li>
 *   <li><b>1</b> — the verb threw, or the invocation budget ({@code --timeout}) expired
 *       before it completed: exception class + message + the bootstrap list on stderr.
 *       Every B4 verb failure is documented retryable — re-run the invocation
 *       (each invocation is a fresh client with no cached leader).</li>
 *   <li><b>2</b> — configuration error <em>before</em> the client is built: a missing or
 *       malformed {@code --servers}/{@code --timeout}, an unknown global flag or verb,
 *       wrong verb arity, an unparseable {@code expire} ttl, a failed {@code @file} read,
 *       or a bench flag the shared parser rejects.</li>
 *   <li><b>3</b> — key absent ({@code get} miss).</li>
 * </ul>
 *
 * <p>Config errors print a usage line on stderr; verb failures print the exception
 * context and the bootstrap list — both are loud, neither touches stdout, so stdout is
 * the verb's data channel only.
 */
public final class ClientMain {
    private static final Logger LOGGER = LoggerFactory.getLogger(ClientMain.class);

    /** Exit codes (the scripting contract, §5.3). */
    public static final int EXIT_OK = 0;
    public static final int EXIT_VERB_FAILED = 1;
    public static final int EXIT_CONFIG_ERROR = 2;
    public static final int EXIT_KEY_ABSENT = 3;

    private static final String USAGE =
            "usage: ClientMain --servers <host:port[,host:port...]> [--timeout <iso8601>] "
                    + "[--tls <true|false>] [--password <password>] "
                    + "<put <key> <value|@file> | get <key> | delete <key> | "
                    + "expire <key> <ttl ISO-8601> | persist <key> | ttl <key> | pttl <key> | "
                    + "exists <key> | keys <pattern> | scan <cursor> [<pattern> [<count>]] | "
                    + "bench --duration <n> [bench flags]>";

    private ClientMain() {
    }

    /**
     * Runs one verb against the cluster named by {@code --servers} and returns the
     * process exit code. Never throws for a handled outcome — config errors and verb
     * failures are both reported (stderr) and mapped to their exit code.
     */
    public static int run(String... argv) {
        // Phase 0 — global flags (everything before the first non-flag token).
        // A violation is a config error: usage on stderr, exit 2, no client built.
        final List<String> args = List.of(argv);
        int i = 0;
        String serversRaw = null;
        Duration timeout = null;
        Boolean tls = null;
        String password = null;
        for (; i < args.size(); i++) {
            final String token = args.get(i);
            if (!token.startsWith("--")) {
                break; // first non-flag = the verb
            }
            if (i + 1 >= args.size()) {
                return configError("--" + token + " needs a value");
            }
            final String value = args.get(i + 1);
            i++; // consume the value
            switch (token) {
                case "--servers":
                    serversRaw = value;
                    break;
                case "--timeout":
                    try {
                        timeout = Duration.parse(value);
                    } catch (RuntimeException e) {
                        return configError("--timeout must be an ISO-8601 duration (e.g. PT15S): " + value);
                    }
                    if (timeout.isZero() || timeout.isNegative()) {
                        return configError("--timeout must be positive: " + value);
                    }
                    break;
                case "--tls":
                    if (value.equalsIgnoreCase("true")) {
                        tls = true;
                    } else if (value.equalsIgnoreCase("false")) {
                        tls = false;
                    } else {
                        return configError("--tls must be true or false: " + value);
                    }
                    break;
                case "--password":
                    password = value;
                    break;
                default:
                    return configError("unknown flag: " + token);
            }
        }
        if (serversRaw == null) {
            return configError("--servers is required");
        }
        final TransportSecurity security =
                new TransportSecurity(tls != null && tls, password, null, null);
        if (i >= args.size()) {
            return configError("a verb is required (put | get | delete | expire | persist | ttl "
                    + "| pttl | exists | keys | scan | bench)");
        }
        final String verb = args.get(i);
        final List<String> verbArgs = List.copyOf(args.subList(i + 1, args.size()));

        final List<NodeAddress> bootstrap;
        try {
            bootstrap = parseServers(serversRaw);
        } catch (ConfigException e) {
            return configError(e.getMessage());
        }

        // Phase 1 — the one verb (bench drives its own per-thread clients via the
        // shared WorkloadDriver; the other verbs build exactly one client, run, close).
        if (verb.equals("bench")) {
            return runBench(bootstrap, verbArgs, security);
        }

        // Per-verb argument validation happens before the client is built: a bad
        // argument is a config error (exit 2), not a verb failure (exit 1).
        byte[] putValue = null; // materialized in this phase (see put below)
        if (verb.equals("put")) {
            if (verbArgs.size() != 2) {
                return configError("put needs exactly: <key> <value|@file>");
            }
            // A failed @file read is a config error (exit 2), not a verb failure:
            // the value is materialized here, before the client exists, so the fault
            // is reported through configError and the exit-1 path is never reached.
            try {
                putValue = readValue(verbArgs.get(1));
            } catch (IllegalStateException e) {
                return configError(e.getMessage());
            }
        } else if (verb.equals("get") || verb.equals("delete") || verb.equals("persist")
                || verb.equals("ttl") || verb.equals("pttl") || verb.equals("exists")
                || verb.equals("keys")) {
            if (verbArgs.size() != 1) {
                return configError(verb + " needs exactly: <" + (verb.equals("keys") ? "pattern" : "key") + ">");
            }
        } else if (verb.equals("scan")) {
            if (verbArgs.isEmpty() || verbArgs.size() > 3) {
                return configError("scan needs: <cursor> [<pattern> [<count>]]");
            }
            if (verbArgs.size() == 3) {
                try {
                    if (Integer.parseInt(verbArgs.get(2)) <= 0) {
                        throw new NumberFormatException("count must be positive");
                    }
                } catch (NumberFormatException e) {
                    return configError("scan count must be a positive integer: " + verbArgs.get(2));
                }
            }
        } else if (verb.equals("expire")) {
            if (verbArgs.size() != 2) {
                return configError("expire needs exactly: <key> <ttl ISO-8601>");
            }
            try {
                Duration.parse(verbArgs.get(1));
            } catch (RuntimeException e) {
                return configError("expire ttl must be an ISO-8601 duration (e.g. PT30S): " + verbArgs.get(1));
            }
        } else {
            return configError("unknown verb: " + verb);
        }

        // The join itself is budgeted to the invocation's timeout: the B4 client's
        // per-request timeout bounds one attempt, not the whole verb (a retrying leader
        // search can hold the verb future open past it), and a one-shot must always
        // terminate so a script can retry — hence the bounded await below, not a bare join.
        final Duration budget = timeout == null ? RemoteCacheClient.DEFAULT_REQUEST_TIMEOUT : timeout;
        final RemoteCacheClient client;
        try {
            client = new RemoteCacheClient(bootstrap, budget, security);
        } catch (RuntimeException e) {
            // The constructor validates the already-validated bootstrap; a fault here
            // (e.g. the identity bind) is an execution failure, reported like a verb failure.
            return verbFailed(verb, bootstrap, e);
        }
        try {
            switch (verb) {
                case "put": {
                    // putValue was already materialized in the validation phase above.
                    await(client.put(verbArgs.get(0), Map.of("value", putValue)), budget, verb);
                    return EXIT_OK;
                }
                case "get": {
                    final Optional<KeyDataOutput> view = await(client.get(verbArgs.get(0)), budget, verb);
                    if (view.isEmpty()) {
                        System.err.println("key absent");
                        return EXIT_KEY_ABSENT;
                    }
                    for (Map.Entry<String, byte[]> field : view.get().getData().entrySet()) {
                        System.out.println(field.getKey() + ":\t" + renderValue(field.getValue()));
                    }
                    return EXIT_OK;
                }
                case "delete":
                    await(client.delete(verbArgs.get(0)), budget, verb);
                    return EXIT_OK;
                case "expire":
                    await(client.expire(verbArgs.get(0), Duration.parse(verbArgs.get(1))), budget, verb);
                    return EXIT_OK;
                case "persist":
                    await(client.persist(verbArgs.get(0)), budget, verb);
                    return EXIT_OK;
                case "ttl":
                    System.out.println(await(client.ttl(verbArgs.get(0)), budget, verb));
                    return EXIT_OK;
                case "pttl":
                    System.out.println(await(client.pttl(verbArgs.get(0)), budget, verb));
                    return EXIT_OK;
                case "exists":
                    System.out.println(await(client.exists(verbArgs.get(0)), budget, verb) ? 1 : 0);
                    return EXIT_OK;
                case "keys":
                    for (final String key : await(client.keys(verbArgs.get(0)), budget, verb)) {
                        System.out.println(key);
                    }
                    return EXIT_OK;
                case "scan": {
                    final String pattern = verbArgs.size() >= 2 ? verbArgs.get(1) : "*";
                    final int count = verbArgs.size() == 3 ? Integer.parseInt(verbArgs.get(2)) : 10;
                    final KeyScanResult page =
                            await(client.scan(verbArgs.get(0), pattern, count), budget, verb);
                    System.out.println("cursor: " + page.nextCursor());
                    for (final String key : page.keys()) {
                        System.out.println(key);
                    }
                    return EXIT_OK;
                }
                default:
                    return configError("unknown verb: " + verb); // unreachable
            }
        } catch (RuntimeException e) {
            return verbFailed(verb, bootstrap, e);
        } finally {
            client.close(); // idempotent; the one-shot ends here
        }
    }

    /**
     * Joins the verb's future under the invocation budget: on expiry the future is cancelled
     * and the failure surfaces like any verb failure (exit 1, retryable) — the one-shot must
     * always terminate. Unwraps the future's cause so a B4 verb failure keeps its own type
     * and message in the exit-1 report.
     */
    private static <T> T await(CompletableFuture<T> future, Duration budget, String verb) {
        try {
            return future.get(budget.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new IllegalStateException(
                    "verb " + verb + " did not complete within " + budget + " (the invocation budget)", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("verb " + verb + " interrupted", e);
        } catch (ExecutionException e) {
            final Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException(cause);
        }
    }

    // bench — the shared WorkloadDriver (one implementation with the harness)

    private static int runBench(List<NodeAddress> bootstrap, List<String> verbArgs,
                                TransportSecurity security) {
        // Global --tls/--password belong to the driver too; append them (a bench-local
        // --tls/--password, parsed last, still wins).
        final List<String> effectiveArgs = new ArrayList<>(verbArgs);
        if (security.tlsEnabled()) {
            effectiveArgs.add("--tls");
            effectiveArgs.add("true");
        }
        if (security.password() != null) {
            effectiveArgs.add("--password");
            effectiveArgs.add(security.password());
        }
        final DriverOptions options;
        try {
            options = DriverOptions.fromFlags(effectiveArgs.toArray(new String[0]));
        } catch (IllegalArgumentException e) {
            // The shared parser rejects unknown flags / malformed values / a missing
            // --duration: all configuration, all before a client is built → exit 2.
            return configError(e.getMessage());
        }
        try {
            final WorkloadDriver driver = new WorkloadDriver(bootstrap, options, WorkloadDriver.Listener.NOOP);
            final WorkloadDriver.RunReport report = driver.run();
            System.out.println("BenchReport " + report);
            return EXIT_OK;
        } catch (RuntimeException e) {
            // The driver reports workload outcomes as counts (abandoned/violations); a
            // fault escaping it is an execution failure → exit 1 with context.
            return verbFailed("bench", bootstrap, e);
        }
    }

    // Reporting helpers (stderr only — stdout stays the verb's data channel)

    private static int configError(String detail) {
        System.err.println("ClientMain: " + detail);
        System.err.println(USAGE);
        return EXIT_CONFIG_ERROR;
    }

    private static int verbFailed(String verb, List<NodeAddress> bootstrap, Throwable failure) {
        final String context = failure.getClass().getSimpleName() + ": " + failure.getMessage();
        LOGGER.error("ClientMain: verb {} failed: {} (servers={}); every verb failure is retryable — re-run the invocation",
                verb, context, bootstrap, failure);
        System.err.println("ClientMain: verb " + verb + " failed: " + context);
        System.err.println("ClientMain: servers=" + bootstrap);
        return EXIT_VERB_FAILED;
    }

    /**
     * Materializes the {@code put} value: an {@code @file} source reads the file's bytes;
     * anything else is UTF-8 text. A read fault surfaces as an {@link IllegalStateException}
     * carrying the reason; the validation phase (before the client is built) reports it
     * through {@code configError} and maps it to exit 2 — the client never sees it.
     */
    private static byte[] readValue(String raw) {
        if (raw.startsWith("@")) {
            final Path file = Paths.get(raw.substring(1));
            if (!Files.isRegularFile(file)) {
                throw new IllegalStateException("put source is not a regular file: " + file);
            }
            try {
                return Files.readAllBytes(file);
            } catch (IOException e) {
                throw new IllegalStateException("put source file could not be read: " + file, e);
            }
        }
        return raw.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Renders one {@code get} field for stdout: UTF-8 when the bytes are valid UTF-8 and
     * entirely printable (plus the whitespace controls \t \n \r); lowercase hex otherwise.
     */
    static String renderValue(byte[] bytes) {
        if (isPrintableUtf8(bytes)) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        final StringBuilder hex = new StringBuilder(bytes.length * 2);
        for (final byte b : bytes) {
            hex.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
        }
        return hex.toString();
    }

    private static boolean isPrintableUtf8(byte[] bytes) {
        try {
            final String text = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(java.nio.ByteBuffer.wrap(bytes))
                    .toString();
            for (final char c : text.toCharArray()) {
                final boolean ok = c == '\t' || c == '\n' || c == '\r' || (c >= 0x20 && c <= 0x7E);
                if (!ok) {
                    return false;
                }
            }
            return true;
        } catch (Exception notUtf8) { // CharacterCodingException (malformed input) → hex rendering
            return false;
        }
    }

    /**
     * Splits a {@code --servers} value on commas and validates each entry as
     * {@code host:port} (the same shape check {@code SocketChannelMiddleware.openChannel}
     * applies to dial targets). Order preserved; empty entries and malformed entries are
     * {@link ConfigException} (→ exit 2). Package-private and shared by {@link RedisCliMain}
     * — one ServerList parser for both CLIs (REDIS-CLI §3).
     */
    static List<NodeAddress> parseServers(String serversRaw) throws ConfigException {
        final List<NodeAddress> servers = new ArrayList<>();
        for (String entry : serversRaw.split(",", -1)) {
            final String trimmed = entry.trim();
            if (trimmed.isEmpty()) {
                throw new ConfigException("empty --servers entry in: " + serversRaw);
            }
            final int sep = trimmed.lastIndexOf(':');
            if (sep <= 0) {
                throw new ConfigException("--servers entry is not host:port: " + trimmed);
            }
            final String portStr = trimmed.substring(sep + 1);
            final int port;
            try {
                port = Integer.parseInt(portStr);
            } catch (NumberFormatException e) {
                throw new ConfigException("--servers port is not a number: " + trimmed);
            }
            if (port < 1 || port > 65535) {
                throw new ConfigException("--servers port out of range: " + trimmed);
            }
            servers.add(new NodeAddress(trimmed));
        }
        if (servers.isEmpty()) {
            throw new ConfigException("--servers must name at least one host:port");
        }
        return List.copyOf(servers);
    }

    /**
     * Entry point: run one invocation and exit with the verb's code.
     */
    public static void main(String[] args) {
        System.exit(run(args));
    }
}
