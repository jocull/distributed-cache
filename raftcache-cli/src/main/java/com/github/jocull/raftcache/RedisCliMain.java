package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.KeyScanResult;
import com.github.jocull.raftcache.lib.cache.RemoteCacheClient;
import com.github.jocull.raftcache.lib.client.DriverOptions;
import com.github.jocull.raftcache.lib.client.WorkloadDriver;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.middleware.TransportSecurity;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.TermIndex;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The redis-cli-shaped CLI of REDIS-CLI: the command names and response grammar people
 * already know from {@code redis-cli} ({@code PING}/{@code SET}/{@code GET}/{@code DEL}/
 * {@code EXPIRE}/{@code FLUSHALL}/{@code INFO}/{@code CLUSTER …}), over the wire verbs this
 * cache actually carries ({@code put}/{@code get}/{@code delete}/{@code expire}/{@code flush}
 * plus the {@code StateRequest} probe). Where the shapes differ from the real thing, the divergence
 * is deliberate and documented (design §4): a {@code GET} miss still exits 3 (the D4
 * scripting contract), {@code DEL}/{@code EXPIRE} reply {@code (status) OK} (the wire does
 * not report whether the key existed), {@code ECHO} is client-side, and {@code BENCH} is
 * the shared {@link WorkloadDriver}.
 *
 * <p>Surface (design §3):
 * <pre>
 * # one-shot (scripting) — exactly one command per process
 * RedisCliMain --servers &lt;host:port[,host:port...]&gt; [--timeout &lt;iso8601&gt;] &lt;COMMAND&gt; [args]
 *
 * # interactive — no command: reads lines until QUIT/EXIT or EOF
 * RedisCliMain --servers &lt;host:port[,host:port...]&gt; [--timeout &lt;iso8601&gt;]
 * </pre>
 *
 * <p>Command words are case-insensitive ({@code set} ≡ {@code SET}, as in redis); the
 * arguments after a command are data — positional and case-sensitive.
 *
 * <p>Exit codes (design §4) for one-shot mode; the D4 contract of {@link ClientMain} with
 * redis-styled wording:
 * <ul>
 *   <li><b>0</b> — the command succeeded ({@code GET} hit, {@code PING} pong, a finished
 *       {@code BENCH} run included).</li>
 *   <li><b>1</b> — the command failed against the cluster (timeout, refused write, no node
 *       answering) — retryable, as in D4; context + bootstrap on stderr.</li>
 *   <li><b>2</b> — configuration error before any command ran: missing/malformed
 *       {@code --servers}/{@code --timeout}, unknown command, wrong arity, an unparseable
 *       {@code EXPIRE} seconds, a bench flag the shared parser rejects.</li>
 *   <li><b>3</b> — key absent ({@code GET} miss; {@code (nil)} on stdout).</li>
 *   <li><b>130</b> — the command was interrupted by the operator (Ctrl+C / SIGINT).
 *       A {@code BENCH} still reports its partial run; the session is left clean —
 *       no stray processes, no cluster damage.</li>
 * </ul>
 *
 * <p>In the interactive REPL the same commands run on redis-style lines on stdout and the
 * session <em>continues</em> on any failure — its exit code is always {@link #EXIT_OK};
 * scripting is what one-shot mode is for. The prompt ({@code <address>> }) is printed only
 * on a real terminal ({@code System.console() != null}) so piped sessions stay clean. On
 * a real terminal the input line is additionally editable — arrow keys, Home/End,
 * emacs-style Ctrl bindings (Ctrl-C clears the line, redis-cli parity) and in-session
 * ↑/↓ history (design §3); piped input stays plain line-buffered.
 *
 * <p>Both modes share one executor and one result model: a command either succeeds (the
 * result line(s)), reports an absent key, or fails (a config fault, exit 2, or a runtime
 * fault, exit 1). One {@link RemoteCacheClient} per session, built lazily on the first
 * command that touches the wire ({@code ECHO}/{@code HELP} never build it) and closed
 * exactly once. {@code BENCH} drives its own per-thread clients through the shared
 * {@link WorkloadDriver}, as in D4.
 */
public final class RedisCliMain {
    private static final Logger LOGGER = LoggerFactory.getLogger(RedisCliMain.class);

    /** Exit codes (design §4) — the same scriptable set as {@link ClientMain}. */
    public static final int EXIT_OK = 0;
    public static final int EXIT_VERB_FAILED = 1;
    public static final int EXIT_CONFIG_ERROR = 2;
    public static final int EXIT_KEY_ABSENT = 3;
    /** 128 + SIGINT(2): the operator interrupted the command (Ctrl+C / SIGINT). */
    public static final int EXIT_INTERRUPTED = 130;

    private static final String USAGE =
            "usage: RedisCliMain --servers <host:port[,host:port...]> [--timeout <iso8601>] "
                    + "[--tls <true|false>] [--password <password>] [COMMAND [args]]\n"
                    + "  one-shot commands: PING | ECHO <text> | SET <key> <value> | GET <key> | DEL <key> | "
                    + "EXPIRE <key> <seconds> | PERSIST <key> | TTL <key> | PTTL <key> | EXISTS <key> | KEYS <pattern> | SCAN <cursor> [MATCH <pattern>] [COUNT <n>] | FLUSHALL | FAILOVER [--node <host:port>] | INFO | CLUSTER <info|nodes> | BENCH --duration <n> [bench flags] | HELP\n"
                    + "  interactive: omit COMMAND — reads lines until QUIT/EXIT or EOF";

    private static final List<String> HELP_LINES = List.of(
            "Commands (command words are case-insensitive; their arguments are data):",
            "  PING                    liveness probe at the first answering bootstrap node   (status) PONG",
            "  ECHO <text>             echo <text> back (client-side, no network)",
            "  SET <key> <value>       store the value under the key                          (status) OK",
            "  GET <key>               fetch the key's value; absent -> (nil)  [one-shot: exit 3]",
            "  DEL <key>               remove the key                                         (status) OK",
            "  EXPIRE <key> <seconds>  set the key's TTL in seconds                           (status) OK",
            "  PERSIST <key>           remove the key's TTL (make it persistent)              (status) OK",
            "  TTL <key>               remaining TTL in seconds (-2 no key, -1 no expiry)     (integer)",
            "  PTTL <key>              remaining TTL in milliseconds (-2 no key, -1 no expiry) (integer)",
            "  EXISTS <key>            1 if the key exists (present and not expired)          (integer)",
            "  KEYS <pattern>          every live key matching the glob, sorted, one per line  (empty array if none)",
            "  SCAN <cursor>           one page of the sorted match set: first line is",
            "                          'cursor: <next>' ('0' = complete), then the keys; MATCH/COUNT optional",
            "  FLUSHALL                clear every key of the cache (Raft-committed)          (status) OK",
            "  FAILOVER                hand leadership to the most up-to-date follower       (status) OK",
            "                          FAILOVER --node <host:port>  name the target explicitly (a behind",
            "                          target safely loses the election)",
            "  INFO                    this node's state: identifier, role, term, indices, cluster view",
            "  CLUSTER INFO            cluster summary: known nodes, leader, health",
            "  CLUSTER NODES           one line per known node: address, role, term, indices",
            "  BENCH --duration <n>    run the shared workload driver (--rate --mix --seed ...)",
            "  HELP                    this list",
            "  QUIT / EXIT             end the session (interactive mode only)");

    private RedisCliMain() {
    }

    // Operator interrupt (Ctrl+C / SIGINT) — clean exit, no strays, no cluster damage

    /**
     * Set by the SIGINT hook (both modes) and by the terminal Ctrl+C watcher (REPL, raw
     * mode — there a Ctrl+C press is the byte 0x03, not a signal). Consumed exactly once
     * per interrupted command, by the mode's command loop (one-shot: after the command;
     * REPL: after each command — the session then continues clean).
     */
    private static final AtomicBoolean INTERRUPT_REQUESTED = new AtomicBoolean(false);

    /**
     * The SIGINT hook — the reliable Ctrl+C path. On this host the JVM does not stop on
     * SIGINT by default, and in the REPL the running command owns the main thread while
     * nobody reads stdin, so without an explicit hook (one-shot) or the terminal reader's
     * 0x03 watcher (REPL raw mode) an interrupt would never reach the process. The hook
     * only records the interrupt and wakes the command thread (the main thread, in both
     * modes); unwinding the in-flight work is the command path's job (its clients get
     * closed, which fails every in-flight request with a typed error).
     *
     * <p>Installed in {@link #main} ONLY — once per process (a second registration would
     * throw), and the public test entries {@code run}/{@code repl} must not install it
     * either. A registration fault is a WARN with the pre-hook behavior as the fallback.
     */
    private static void installInterruptHook() {
        final Thread commandThread = Thread.currentThread();
        try {
            sun.misc.Signal.handle(new sun.misc.Signal("INT"), signal -> requestInterrupt(commandThread));
        } catch (IllegalArgumentException | IllegalStateException e) {
            LOGGER.warn("SIGINT hook unavailable ({}); Ctrl+C may not interrupt a running command",
                    e.toString());
        }
    }

    /**
     * Records an operator interrupt and wakes the command thread. Shared by the SIGINT
     * hook and the terminal Ctrl+C watcher; idempotent (a re-press is harmless).
     *
     * @param commandThread the thread running the command — the main thread in both modes
     */
    private static void requestInterrupt(Thread commandThread) {
        INTERRUPT_REQUESTED.set(true);
        commandThread.interrupt();
    }

    // Entry points

    /**
     * Entry point: with a command token, run it one-shot and exit with its code; without,
     * start the interactive REPL (which always exits {@link #EXIT_OK}).
     */
    public static void main(String[] args) {
        installInterruptHook(); // first, before parsing: an interrupt during startup must be honored too
        final Invocation invocation;
        try {
            invocation = parseInvocation(args);
        } catch (ConfigError e) {
            System.err.println("RedisCliMain: " + e.getMessage());
            System.err.println(USAGE);
            System.exit(EXIT_CONFIG_ERROR);
            return;
        }
        final Session session = new Session(invocation.bootstrap(), invocation.budget(), invocation.security());
        final int code = invocation.command().isEmpty()
                ? runRepl(session, new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)), System.out)
                : runOneShot(session, invocation.command());
        System.exit(code);
    }

    /**
     * One-shot entry point: run exactly one command and return the process exit code
     * (design §4). Never throws for a handled outcome — config errors and runtime faults
     * are both reported (stderr) and mapped to their code. In-process testing calls this
     * directly, the way D4 tests call {@link ClientMain#run(String...)}.
     */
    public static int run(String... argv) {
        final Invocation invocation;
        try {
            invocation = parseInvocation(argv);
        } catch (ConfigError e) {
            return configError(e.getMessage());
        }
        if (invocation.command().isEmpty()) {
            return configError("a command is required in one-shot mode (PING | ECHO | SET | GET | DEL | "
                    + "EXPIRE | FLUSHALL | FAILOVER | INFO | CLUSTER | BENCH | HELP) — omit it to start the interactive REPL");
        }
        return runOneShot(new Session(invocation.bootstrap(), invocation.budget(), invocation.security()), invocation.command());
    }

    /**
     * Interactive entry point: drive the REPL from {@code in}, print its redis-style lines
     * on {@code out}, and return the session exit code — always {@link #EXIT_OK} (design
     * §4: the REPL continues on failure; scripting is one-shot mode's job).
     *
     * @param bootstrap the {@code --servers} list (non-empty)
     * @param timeout   the per-request budget; {@code null} → {@link RemoteCacheClient#DEFAULT_REQUEST_TIMEOUT}
     */
    public static int repl(List<NodeAddress> bootstrap, Duration timeout, BufferedReader in, PrintStream out) {
        return repl(bootstrap, timeout, TransportSecurity.plaintext(), in, out);
    }

    public static int repl(List<NodeAddress> bootstrap, Duration timeout, TransportSecurity security,
                           BufferedReader in, PrintStream out) {
        Objects.requireNonNull(bootstrap, "bootstrap must not be null");
        Objects.requireNonNull(security, "security must not be null");
        if (bootstrap.isEmpty()) {
            throw new IllegalArgumentException("bootstrap must name at least one host:port");
        }
        final Duration budget = timeout == null ? RemoteCacheClient.DEFAULT_REQUEST_TIMEOUT : timeout;
        return runRepl(new Session(bootstrap, budget, security), in, out);
    }

    // Invocation parsing (design §3)

    /** The parsed globals plus the remaining command tokens (empty → interactive REPL). */
    private record Invocation(List<NodeAddress> bootstrap, Duration budget, TransportSecurity security,
                              List<String> command) {
    }

    /** A configuration fault before any command ran — exit 2, or a reported line in the REPL. */
    private static final class ConfigError extends RuntimeException {
        ConfigError(String message) {
            super(message);
        }
    }

    /**
     * Phase 0 (the same shape as {@link ClientMain#run(String...)}): global flags up to
     * the first non-flag token, which starts the command. A violation is a
     * {@link ConfigError} — reported with the usage line, exit 2, nothing dials the
     * cluster.
     */
    private static Invocation parseInvocation(String... argv) {
        int i = 0;
        String serversRaw = null;
        Duration timeout = null;
        Boolean tls = null;
        String password = null;
        for (; i < argv.length; i++) {
            final String token = argv[i];
            if (!token.startsWith("--")) {
                break; // first non-flag = the command
            }
            if (i + 1 >= argv.length) {
                throw new ConfigError(token + " needs a value");
            }
            final String value = argv[i + 1];
            i++; // consume the value
            switch (token) {
                case "--servers":
                    serversRaw = value;
                    break;
                case "--timeout":
                    try {
                        timeout = Duration.parse(value);
                    } catch (RuntimeException e) {
                        throw new ConfigError("--timeout must be an ISO-8601 duration (e.g. PT15S): " + value);
                    }
                    if (timeout.isZero() || timeout.isNegative()) {
                        throw new ConfigError("--timeout must be positive: " + value);
                    }
                    break;
                case "--tls":
                    if (value.equalsIgnoreCase("true")) {
                        tls = true;
                    } else if (value.equalsIgnoreCase("false")) {
                        tls = false;
                    } else {
                        throw new ConfigError("--tls must be true or false: " + value);
                    }
                    break;
                case "--password":
                    password = value;
                    break;
                default:
                    throw new ConfigError("unknown flag: " + token);
            }
        }
        if (serversRaw == null) {
            throw new ConfigError("--servers is required");
        }
        final List<NodeAddress> bootstrap;
        try {
            bootstrap = ClientMain.parseServers(serversRaw); // the shared ServerList parser (REDIS-CLI §3)
        } catch (ConfigException e) {
            throw new ConfigError(e.getMessage());
        }
        final Duration budget = timeout == null ? RemoteCacheClient.DEFAULT_REQUEST_TIMEOUT : timeout;
        final List<String> command = List.of(java.util.Arrays.copyOfRange(argv, i, argv.length));
        return new Invocation(bootstrap, budget,
                new TransportSecurity(tls != null && tls, password, null, null), command);
    }

    // Session — one client per one-shot invocation or REPL, built lazily, closed once

    private static final class Session {
        private final List<NodeAddress> bootstrap;
        private final Duration budget;
        private final TransportSecurity security;
        private RemoteCacheClient client;
        private RuntimeException constructionFault;

        Session(List<NodeAddress> bootstrap, Duration budget, TransportSecurity security) {
            this.bootstrap = List.copyOf(bootstrap);
            this.budget = budget;
            this.security = security;
        }

        List<NodeAddress> bootstrap() {
            return bootstrap;
        }

        Duration budget() {
            return budget;
        }

        /**
         * The session's client, built on first wire use. A construction fault (an identity
         * bind failure, in practice) is remembered so a retry reports the same cause
         * instead of re-attributing it.
         */
        RemoteCacheClient client() {
            if (constructionFault != null) {
                throw constructionFault;
            }
            if (client == null) {
                try {
                    client = new RemoteCacheClient(bootstrap, budget, security);
                } catch (RuntimeException e) {
                    constructionFault = e;
                    throw e;
                }
            }
            return client;
        }

        void close() {
            if (client != null) {
                client.close(); // idempotent; the session ends here
            }
        }
    }

    // The executor — one result model for both modes

    private enum Kind {
        OK, NIL, CONFIG, ERROR
    }

    /**
     * One command's outcome: {@code OK} with its result line(s); {@code NIL} (a {@code GET}
     * miss — {@code (nil)} on stdout, exit 3 in one-shot); or a fault — {@code CONFIG}
     * (exit 2: before any command ran) vs. {@code ERROR} (exit 1: retryable).
     */
    private record Outcome(Kind kind, List<String> lines, String message) {
        static Outcome ok(List<String> lines) {
            return new Outcome(Kind.OK, List.copyOf(lines), null);
        }

        static Outcome nil() {
            return new Outcome(Kind.NIL, List.of(), null);
        }

        static Outcome config(String message) {
            return new Outcome(Kind.CONFIG, List.of(), message);
        }

        static Outcome error(String message) {
            return new Outcome(Kind.ERROR, List.of(), message);
        }
    }

    /**
     * One-shot mode (design §4): the result line(s) on stdout — the data channel only —
     * faults on stderr with context; the exit code carries the contract.
     */
    private static int runOneShot(Session session, List<String> tokens) {
        // Deliberately not final: javac 25 rejects `final` locals assigned in both
        // try and catch (definite-assignment regression), and both branches assign.
        Outcome outcome;
        try {
            outcome = execute(session, tokens);
        } catch (RuntimeException e) {
            // A client-construction fault or an unmodelled executor fault: a runtime
            // failure (exit 1, retryable), never a config one.
            outcome = Outcome.error(e.getClass().getSimpleName() + ": " + e.getMessage());
        } finally {
            session.close();
        }
        if (INTERRUPT_REQUESTED.getAndSet(false)) {
            // Operator interrupt: the outcome (if the command got far enough to produce
            // one) carries the detail — a BENCH's partial report rides its ERROR message;
            // otherwise the verb name says it. Exit 130 (128 + SIGINT), not 1: the
            // operator asked, the cluster is untouched, the run did not fail on its own.
            final String detail = outcome.message() != null
                    ? outcome.message()
                    : tokens.get(0).toUpperCase(Locale.ROOT) + " interrupted (Ctrl+C)";
            System.err.println("RedisCliMain: " + detail);
            return EXIT_INTERRUPTED;
        }
        if (outcome.kind() == Kind.OK) {
            outcome.lines().forEach(line -> System.out.println(line));
            return EXIT_OK;
        }
        if (outcome.kind() == Kind.NIL) {
            System.out.println("(nil)");
            return EXIT_KEY_ABSENT;
        }
        if (outcome.kind() == Kind.CONFIG) {
            return configError(outcome.message());
        }
        return verbFailed(tokens.get(0), session.bootstrap(), outcome.message());
    }

    /**
     * Interactive mode (design §4): redis-style results on stdout, the session CONTINUES
     * on any fault (reported as a {@code (error)} line), and it always exits
     * {@link #EXIT_OK}. On a real terminal the operator edits the line with arrow keys,
     * Home/End and emacs-style Ctrl bindings and walks the in-session history with
     * ↑/↓ (design §3, {@link TerminalLineReader}); piped stdin stays plain line-buffered
     * with the prompt only when a console is attached, so captured output stays clean.
     */
    private static int runRepl(Session session, BufferedReader in, PrintStream out) {
        final String prompt = session.bootstrap().get(0).getAddress() + "> ";
        final boolean console = System.console() != null;
        LineReader reader = console ? tryOpenTerminalReader(prompt) : null;
        if (reader == null) {
            reader = new BufferedLineReader(in, prompt, out, console);
        }
        return runRepl(session, reader, out);
    }

    /** The terminal reader when it can be opened; {@code null} = use the buffered reader. */
    private static LineReader tryOpenTerminalReader(String prompt) {
        try {
            return TerminalLineReader.open(prompt);
        } catch (IOException | RuntimeException e) {
            // Only reached when a console IS attached, so this is the operator visibly
            // losing line editing — worth a WARN on the log channel (stderr).
            LOGGER.warn("terminal line reader unavailable ({}); using line-buffered input", e.toString());
            return null;
        }
    }

    private static int runRepl(Session session, LineReader reader, PrintStream out) {
        try {
            while (true) {
                final String line;
                try {
                    line = reader.readLine();
                } catch (IOException e) {
                    out.println("(error) stdin read failed: " + e.getMessage());
                    break;
                }
                if (line == null) {
                    break; // EOF / Ctrl-D ends the session
                }
                final List<String> tokens;
                try {
                    tokens = tokenize(line);
                } catch (IllegalArgumentException bad) {
                    out.println("(error) " + bad.getMessage());
                    continue;
                }
                if (tokens.isEmpty()) {
                    continue;
                }
                final String command = tokens.get(0).toUpperCase(Locale.ROOT);
                if (command.equals("QUIT") || command.equals("EXIT")) {
                    break; // REPL-only verbs (design §2)
                }
                // Raw-mode stdin: while the command runs, the Ctrl+C watcher (a daemon
                // thread in the terminal reader) turns a 0x03 press into the same
                // requestInterrupt the SIGINT hook does. Cooked-mode readers get the
                // signal path alone.
                final Thread commandThread = Thread.currentThread(); // captured NOW: the callback runs on the watcher
                final TerminalLineReader terminal = reader instanceof TerminalLineReader t ? t : null;
                final Runnable interrupt = terminal == null ? null : () -> requestInterrupt(commandThread);
                final Outcome outcome;
                try {
                    if (terminal != null) {
                        terminal.beginCommandWatch(interrupt);
                    }
                    try {
                        outcome = execute(session, tokens);
                    } finally {
                        if (terminal != null) {
                            terminal.endCommandWatch();
                        }
                    }
                    if (INTERRUPT_REQUESTED.getAndSet(false)) {
                        // The interrupt landed while this command ran: the command itself
                        // finished (BENCH: with its partial report — that rides the ERROR
                        // message), so report the operator's intent and clear the command
                        // thread's flag — the session continues, and the NEXT command must
                        // start clean.
                        Thread.interrupted();
                        out.println("(error) " + (outcome.message() != null
                                ? outcome.message()
                                : command + " interrupted (Ctrl+C)"));
                        continue; // a fault is data in a session — keep going
                    }
                } catch (RuntimeException e) {
                    if (INTERRUPT_REQUESTED.getAndSet(false)) {
                        Thread.interrupted(); // the flag belongs to the command that just ended
                        out.println("(error) " + command + " interrupted (Ctrl+C)");
                        continue; // a fault is data in a session — keep going
                    }
                    out.println("(error) " + e.getClass().getSimpleName() + ": " + e.getMessage());
                    continue; // a fault is data in a session — keep going
                }
                switch (outcome.kind()) {
                    case OK -> outcome.lines().forEach(out::println);
                    case NIL -> out.println("(nil)");
                    case CONFIG, ERROR -> out.println("(error) " + outcome.message());
                    default -> {
                        // unreachable: Kind is closed and every case above is covered
                    }
                }
            }
        } finally {
            reader.close(); // restores the terminal state if this was the terminal reader
            session.close();
        }
        return EXIT_OK;
    }

    /**
     * The line-buffered reader: the cooked-mode {@code readLine()} the REPL always had —
     * piped stdin, tests, and the fallback when no terminal could be opened. Prints the
     * prompt (on the same stream the results go to) only when a console is attached.
     */
    private static final class BufferedLineReader implements LineReader {
        private final BufferedReader in;
        private final String prompt;
        private final PrintStream out;
        private final boolean prompted;

        BufferedLineReader(BufferedReader in, String prompt, PrintStream out, boolean prompted) {
            this.in = in;
            this.prompt = prompt;
            this.out = out;
            this.prompted = prompted;
        }

        @Override
        public String readLine() throws IOException {
            if (prompted) {
                out.print(prompt);
                out.flush();
            }
            return in.readLine();
        }

        @Override
        public void close() {
            // nothing to release: the caller owns the stream
        }
    }

    /**
     * The shared executor (design §2). Local commands ({@code HELP}/{@code ECHO}) never
     * touch the wire; {@code BENCH} drives its own per-thread clients through the shared
     * {@link WorkloadDriver}; the rest run on the session's client, each join budgeted to
     * the per-request timeout. Command words are case-insensitive; arguments are data.
     */
    private static Outcome execute(Session session, List<String> tokens) {
        final String command = tokens.get(0).toUpperCase(Locale.ROOT);
        final List<String> args = List.copyOf(tokens.subList(1, tokens.size()));

        switch (command) {
            case "HELP":
                return Outcome.ok(HELP_LINES);
            case "ECHO":
                // Client-side (design §4.3): the session liveness check — arguments are
                // joined, so REPL typing `ECHO hello world` reads back exactly what was typed.
                if (args.isEmpty()) {
                    return Outcome.config("ECHO needs: <text>");
                }
                return Outcome.ok(List.of(String.join(" ", args)));
            case "PING":
                firstPong(session); // throws if no bootstrap node answers
                return Outcome.ok(List.of("(status) PONG"));
            case "SET":
                if (args.size() != 2) {
                    return Outcome.config("SET needs: <key> <value>");
                }
                await(session.client().put(args.get(0), Map.of("value", args.get(1).getBytes(StandardCharsets.UTF_8))),
                        session, "SET");
                return Outcome.ok(List.of("(status) OK"));
            case "GET":
                if (args.size() != 1) {
                    return Outcome.config("GET needs: <key>");
                }
                final Optional<KeyDataOutput> view = await(session.client().get(args.get(0)), session, "GET");
                if (view.isEmpty()) {
                    return Outcome.nil(); // -> (nil), exit 3 in one-shot (design §4.1)
                }
                final Map<String, byte[]> data = view.get().getData();
                if (data.size() == 1) {
                    // The convention field ("value"): redis serves the value bare.
                    return Outcome.ok(List.of(ClientMain.renderValue(data.values().iterator().next())));
                }
                // A multi-field view (written by another client): name the fields.
                final List<String> lines = new ArrayList<>(data.size());
                for (final Map.Entry<String, byte[]> field : data.entrySet()) {
                    lines.add(field.getKey() + ": " + ClientMain.renderValue(field.getValue()));
                }
                return Outcome.ok(lines);
            case "DEL":
                if (args.size() != 1) {
                    return Outcome.config("DEL needs: <key>");
                }
                // (status) OK, not an integer: the wire verb is a silent no-op on an
                // absent key that still completes normally — the cache does not report
                // whether the key existed (design §4.2).
                await(session.client().delete(args.get(0)), session, "DEL");
                return Outcome.ok(List.of("(status) OK"));
            case "EXPIRE":
                if (args.size() != 2) {
                    return Outcome.config("EXPIRE needs: <key> <seconds>");
                }
                final long seconds;
                try {
                    seconds = Long.parseLong(args.get(1));
                } catch (NumberFormatException e) {
                    return Outcome.config("EXPIRE seconds must be an integer: " + args.get(1));
                }
                if (seconds < 0) {
                    return Outcome.config("EXPIRE seconds must be non-negative: " + args.get(1));
                }
                await(session.client().expire(args.get(0), Duration.ofSeconds(seconds)), session, "EXPIRE");
                return Outcome.ok(List.of("(status) OK"));
            case "PERSIST":
                if (args.size() != 1) {
                    return Outcome.config("PERSIST needs: <key>");
                }
                // (status) OK, like EXPIRE: the wire verb is a silent no-op on an absent,
                // expired, or already-persistent key that still completes normally.
                await(session.client().persist(args.get(0)), session, "PERSIST");
                return Outcome.ok(List.of("(status) OK"));
            case "TTL":
            case "PTTL": {
                if (args.size() != 1) {
                    return Outcome.config(command + " needs: <key>");
                }
                final long remaining = "TTL".equals(command)
                        ? await(session.client().ttl(args.get(0)), session, command)
                        : await(session.client().pttl(args.get(0)), session, command);
                return Outcome.ok(List.of("(integer) " + remaining));
            }
            case "EXISTS":
                if (args.size() != 1) {
                    return Outcome.config("EXISTS needs: <key>");
                }
                final boolean present = await(session.client().exists(args.get(0)), session, "EXISTS");
                return Outcome.ok(List.of("(integer) " + (present ? 1 : 0)));
            case "KEYS":
                if (args.size() != 1) {
                    return Outcome.config("KEYS needs: <pattern>");
                }
                final List<String> keys = await(session.client().keys(args.get(0)), session, "KEYS");
                return keys.isEmpty()
                        ? Outcome.ok(List.of("(empty array)"))
                        : Outcome.ok(keys);
            case "SCAN": {
                if (args.isEmpty()) {
                    return Outcome.config("SCAN needs: <cursor> [MATCH <pattern>] [COUNT <n>]");
                }
                String pattern = "*";
                int count = 10;
                for (int i = 1; i < args.size(); i++) {
                    final String option = args.get(i).toUpperCase(Locale.ROOT);
                    if (("MATCH".equals(option) || "COUNT".equals(option)) && i + 1 < args.size()) {
                        if ("MATCH".equals(option)) {
                            pattern = args.get(++i);
                        } else {
                            try {
                                count = Integer.parseInt(args.get(++i));
                            } catch (NumberFormatException e) {
                                return Outcome.config("SCAN COUNT must be an integer: " + args.get(i));
                            }
                            if (count <= 0) {
                                return Outcome.config("SCAN COUNT must be positive: " + count);
                            }
                        }
                    } else {
                        return Outcome.config("SCAN takes only MATCH <pattern> / COUNT <n> after the cursor");
                    }
                }
                final KeyScanResult page = await(session.client().scan(args.get(0), pattern, count), session, "SCAN");
                final List<String> scanLines = new ArrayList<>(page.keys().size() + 1);
                scanLines.add("cursor: " + page.nextCursor());
                scanLines.addAll(page.keys());
                return Outcome.ok(scanLines);
            }
            case "FLUSHALL":
                if (!args.isEmpty()) {
                    return Outcome.config("FLUSHALL takes no arguments");
                }
                // (status) OK — the Raft-committed clear (design/FLUSHALL.md): the reply
                // implies majority-commit and leader-local apply, like DEL/EXPIRE.
                await(session.client().flush(), session, "FLUSHALL");
                return Outcome.ok(List.of("(status) OK"));
            case "FAILOVER":
                // design/FAILOVER.md: operator-initiated leader handover. Bare FAILOVER
                // auto-selects the most up-to-date follower; --node <host:port> names the
                // target explicitly (a behind target safely loses the election).
                NodeAddress failoverTarget = null;
                if (!args.isEmpty()) {
                    if (!"--node".equalsIgnoreCase(args.get(0)) || args.size() != 2) {
                        return Outcome.config("FAILOVER takes no arguments, or --node <host:port>");
                    }
                    failoverTarget = new NodeAddress(args.get(1));
                }
                // (status) OK — the node reports LEADER (confirmed by the client's poll) or was
                // already the leader; the old leader's claim is abandoned so the next verb
                // re-discovers the new one.
                final NodeAddress newLeader = failoverTarget == null
                        ? await(session.client().failover(), session, "FAILOVER")
                        : await(session.client().failover(failoverTarget), session, "FAILOVER");
                return Outcome.ok(List.of("(status) OK", "New leader: " + newLeader));
            case "INFO":
                return Outcome.ok(renderInfo(firstPong(session)));
            case "CLUSTER": {
                if (args.size() != 1) {
                    return Outcome.config("CLUSTER needs: <info|nodes>");
                }
                final String sub = args.get(0).toUpperCase(Locale.ROOT);
                final List<Probe> probes = probeAll(session); // design §2 fan-out
                switch (sub) {
                    case "INFO":
                        return Outcome.ok(renderClusterInfo(probes));
                    case "NODES":
                        return Outcome.ok(renderClusterNodes(probes));
                    default:
                        return Outcome.config("CLUSTER needs: <info|nodes> (got: " + args.get(0) + ")");
                }
            }
            case "BENCH":
                return runBench(session, args);
            case "QUIT":
            case "EXIT":
                return Outcome.config("QUIT/EXIT end the interactive session only — in one-shot mode the process exits after the command");
            default:
                return Outcome.config("unknown command: " + tokens.get(0) + " (HELP lists the commands)");
        }
    }

    // Diagnostics — the state probe and its renderings (design §2/§5)

    /**
     * {@code PING}/{@code INFO} target (design §2): probe every bootstrap node in
     * parallel and return the FIRST success in bootstrap order — "the first bootstrap
     * node that answers". A state probe is role-agnostic on the node side, so no leader
     * is needed and no discovery loop can hold the join. If none answers, the last
     * failure propagates as the command's fault.
     */
    private static StateResponse firstPong(Session session) {
        final List<CompletableFuture<StateResponse>> probes = new ArrayList<>(session.bootstrap().size());
        for (final NodeAddress node : session.bootstrap()) {
            probes.add(session.client().state(node));
        }
        RuntimeException last = null;
        for (final CompletableFuture<StateResponse> probe : probes) {
            try {
                return await(probe, session, "PING");
            } catch (RuntimeException e) {
                last = e;
            }
        }
        throw last;
    }

    /** One node and the probe result there (absent when the node did not answer). */
    record Probe(NodeAddress address, Optional<StateResponse> state) {
    }

    /**
     * The {@code CLUSTER} fan-out (design §2): the node set is the union of
     * {@code --servers} and the {@code cluster} views the first wave reports (the same
     * widening discovery does internally). Each <em>member</em> is probed once, in
     * parallel, bounded by the per-request budget; a node that does not answer is rendered
     * {@code state: ? (unreachable)} — diagnostics report, they do not abstain.
     *
     * <p>Members are deduped by <em>identity</em>, not by the address they were dialed by.
     * A node reached through a published port ({@code 127.0.0.1:9101}) and the same node
     * reported under its advertised identity ({@code node1:9101}) are ONE known node: the
     * first wave learns each member's self-identity, so the widening round skips members
     * already probed under a different spelling, and {@link #dedupeMembers} collapses any
     * that survive. Counting the two spellings as two nodes would inflate
     * {@code cluster_known_nodes} and double-count the leader — flipping a healthy 3-node
     * cluster to {@code cluster_state: fail}.
     */
    private static List<Probe> probeAll(Session session) {
        final List<Probe> results = new ArrayList<>(session.bootstrap().size());
        collect(session, session.bootstrap(), results);

        // The members the first wave actually reached, keyed by self-identity — invariant
        // to the spelling each was dialed by.
        final Set<String> covered = new LinkedHashSet<>();
        for (final Probe probe : results) {
            probe.state().ifPresent(reply -> covered.add(memberKey(reply)));
        }

        // Widen: members named in any cluster view that no probe yet covered.
        final List<NodeAddress> widened = new ArrayList<>();
        final Set<NodeAddress> widenedSeen = new LinkedHashSet<>();
        for (final Probe probe : results) {
            probe.state().ifPresent(reply -> {
                for (final NodeAddress candidate : reply.getCluster()) {
                    if (covered.contains(candidate.getAddress())) {
                        continue; // already probed this member, under another spelling
                    }
                    if (widenedSeen.add(candidate)) {
                        widened.add(candidate);
                    }
                }
            });
        }
        if (!widened.isEmpty()) {
            collect(session, widened, results);
        }
        return dedupeMembers(results);
    }

    /**
     * The canonical key of a responding member: its self-identity address. A node's
     * self-identity is invariant to the spelling it was dialed by, so two probes that
     * reached the same member — one through {@code 127.0.0.1:9101}, one reported as
     * {@code node1:9101} — share this key and collapse to a single known node.
     */
    static String memberKey(StateResponse reply) {
        return reply.getIdentifier().getNodeAddress().getAddress();
    }

    /**
     * Collapse probes that name the same member into one probe, preserving first-seen
     * order. A member that <em>answered</em> is keyed by its self-identity, so two
     * spellings of it (dialed by {@code 127.0.0.1:9101}, reporting {@code node1:9101})
     * collapse to one. A member that did <em>not</em> answer has no self-identity of its
     * own — but its peers name it in their cluster views, so its spelling is normalized
     * against the cluster's authoritative membership (matched by port) and it too is
     * reported once, under the canonical name. Without that, a stopped member reached
     * under two spellings (its bootstrap spelling and the advertised spelling the widening
     * round learns from a live peer) would be double-counted, inflating
     * {@code cluster_known_nodes}.
     */
    static List<Probe> dedupeMembers(List<Probe> probes) {
        final Map<String, String> portToIdentity = canonicalIdentitiesByPort(probes);
        final Map<String, Probe> byMember = new LinkedHashMap<>();
        for (final Probe probe : probes) {
            if (probe.state().isPresent()) {
                byMember.putIfAbsent(memberKey(probe.state().get()), probe);
                continue;
            }
            final String canonical = portToIdentity.get(portOf(probe.address().getAddress()));
            final String key = "unreachable:" + (canonical != null ? canonical : probe.address().getAddress());
            // Present the stopped member under its canonical name (matching the live members),
            // not the spelling it happened to be dialed by.
            final Probe stored = canonical != null && !canonical.equals(probe.address().getAddress())
                    ? new Probe(new NodeAddress(canonical), probe.state())
                    : probe;
            byMember.putIfAbsent(key, stored);
        }
        return new ArrayList<>(byMember.values());
    }

    /**
     * The cluster's authoritative membership as the responding members report it: every
     * member identity named in any cluster view (plus each responder's own identity), keyed
     * by port. A well-formed cluster gives each member a distinct port, so the port is a
     * spelling-invariant key.
     */
    private static Map<String, String> canonicalIdentitiesByPort(List<Probe> probes) {
        final Map<String, String> portToIdentity = new LinkedHashMap<>();
        for (final Probe probe : probes) {
            if (probe.state().isEmpty()) {
                continue;
            }
            final StateResponse reply = probe.state().get();
            portToIdentity.putIfAbsent(portOf(reply.getIdentifier().getNodeAddress().getAddress()),
                    reply.getIdentifier().getNodeAddress().getAddress());
            for (final NodeAddress member : reply.getCluster()) {
                portToIdentity.putIfAbsent(portOf(member.getAddress()), member.getAddress());
            }
        }
        return portToIdentity;
    }

    /** The {@code :port} component of a {@code host:port} address (the whole address if it has none). */
    private static String portOf(String address) {
        final int idx = address.lastIndexOf(':');
        return idx >= 0 ? address.substring(idx + 1) : address;
    }

    /**
     * The address to show for a probe: the member's self-identity when it answered (the
     * canonical name, matching the {@code cluster_leader} line), else the spelling it was
     * dialed by (an unreachable member is known only by the name we tried).
     */
    static String displayAddress(Probe probe) {
        return probe.state()
                .map(reply -> reply.getIdentifier().getNodeAddress().getAddress())
                .orElse(probe.address().getAddress());
    }

    private static void collect(Session session, List<NodeAddress> targets, List<Probe> results) {
        final Map<NodeAddress, CompletableFuture<StateResponse>> pending = new LinkedHashMap<>();
        for (final NodeAddress target : targets) {
            // A dead member must not abort the fan-out. A dial can fail EAGERLY — the
            // transport throws before a future exists — so it is folded into a failed
            // future here and handled exactly like any other unreachable node below:
            // reported as a gap, not abstained (design §2 "diagnostics report, they do
            // not abstain"). Without this, one stopped node turned a healthy 2-of-3
            // cluster into `command CLUSTER failed: Could not connect to …`.
            try {
                pending.put(target, session.client().state(target));
            } catch (RuntimeException dialFailure) {
                pending.put(target, CompletableFuture.failedFuture(dialFailure));
            }
        }
        for (final Map.Entry<NodeAddress, CompletableFuture<StateResponse>> entry : pending.entrySet()) {
            // (not final — same javac-25 definite-assignment quirk as in runOneShot)
            Optional<StateResponse> state;
            try {
                state = Optional.of(await(entry.getValue(), session, "CLUSTER"));
            } catch (RuntimeException unreachable) {
                state = Optional.empty(); // report the gap, do not fail the command
            }
            results.add(new Probe(entry.getKey(), state));
        }
    }

    /**
     * {@code INFO} (design §2): the redis {@code # section} block, describing the probed
     * node from its own view.
     */
    private static List<String> renderInfo(StateResponse reply) {
        final List<String> lines = new ArrayList<>();
        lines.add("# node");
        lines.add("identifier: " + reply.getIdentifier().getId());
        lines.add("address: " + reply.getIdentifier().getNodeAddress().getAddress());
        lines.add("state: " + reply.getState());
        lines.add("term: " + reply.getTerm());
        lines.add("current_index: " + renderTermIndex(reply.getCurrentTermIndex()));
        lines.add("committed_index: " + renderTermIndex(reply.getCommittedTermIndex()));
        lines.add("cluster_size: " + reply.getCluster().size());
        lines.add("cluster: " + addresses(reply.getCluster()));
        return lines;
    }

    /**
     * {@code CLUSTER INFO} (design §2): the redis summary lines — known nodes, leader,
     * health. (There is deliberately no {@code cluster_size} line: in redis it is a shard
     * count, and this cache has no shards — the per-node {@code INFO} view already reports
     * the member count where it is real data.)
     *
     * <p>The health line distinguishes three situations, all of which a single instantaneous
     * probe can legitimately observe:
     * <ul>
     *   <li>{@code ok} — exactly one leader: a healthy cluster.</li>
     *   <li>{@code electing} — no leader yet, but a quorum of members is reachable, so a
     *       leader <em>will</em> be elected (Raft guarantees it once a majority is up). This
     *       is a transient state — e.g. the first couple seconds after a full cluster restart,
     *       while the election is in flight. It is <em>not</em> a failure; a moment later the
     *       same cluster reports {@code ok}. Collapsing this into {@code fail} is what made a
     *       merely-restarting cluster look broken.</li>
     *   <li>{@code fail} — a genuine fault: either no quorum is reachable (the cluster is
     *       partitioned and cannot elect) or more than one leader is reporting (split brain).</li>
     * </ul>
     */
    static List<String> renderClusterInfo(List<Probe> probes) {
        final List<StateResponse> states = new ArrayList<>();
        for (final Probe probe : probes) {
            probe.state().ifPresent(states::add);
        }
        final long leaders = states.stream().filter(r -> r.getState() == NodeStates.LEADER).count();
        final long reachable = probes.stream().filter(p -> p.state().isPresent()).count();
        final int majority = probes.size() / 2 + 1;

        final String clusterState;
        if (leaders == 1) {
            clusterState = "ok";
        } else if (leaders == 0 && reachable >= majority) {
            // No leader yet, but a quorum is up — an election is in flight and will resolve.
            clusterState = "electing";
        } else {
            // No leader with no reachable quorum (partitioned), or multiple leaders (split brain).
            clusterState = "fail";
        }

        final List<String> lines = new ArrayList<>();
        lines.add("cluster_known_nodes: " + probes.size());
        lines.add("cluster_state: " + clusterState);
        for (final StateResponse reply : states) {
            if (reply.getState() == NodeStates.LEADER) {
                lines.add("cluster_leader: " + reply.getIdentifier().getNodeAddress().getAddress()
                        + " (term " + reply.getTerm() + ")");
            }
        }
        return lines;
    }

    /**
     * {@code CLUSTER NODES} (design §2): one line per known node — address, role, term,
     * indices — a node that did not answer rendered {@code state: ? (unreachable)}.
     */
    private static List<String> renderClusterNodes(List<Probe> probes) {
        final List<String> lines = new ArrayList<>(probes.size());
        for (final Probe probe : probes) {
            if (probe.state().isEmpty()) {
                lines.add(displayAddress(probe) + " state: ? (unreachable)");
                continue;
            }
            final StateResponse reply = probe.state().get();
            lines.add(displayAddress(probe) + " " + reply.getState()
                    + " term=" + reply.getTerm()
                    + " current_index=" + renderTermIndex(reply.getCurrentTermIndex())
                    + " committed_index=" + renderTermIndex(reply.getCommittedTermIndex()));
        }
        return lines;
    }

    // bench — the shared WorkloadDriver (harness parity, as in D4)

    private static Outcome runBench(Session session, List<String> args) {
        final List<String> effectiveArgs = new ArrayList<>(args);
        if (session.security.tlsEnabled()) {
            effectiveArgs.add("--tls");
            effectiveArgs.add("true");
        }
        if (session.security.password() != null) {
            effectiveArgs.add("--password");
            effectiveArgs.add(session.security.password());
        }
        final DriverOptions options;
        try {
            options = DriverOptions.fromFlags(effectiveArgs.toArray(new String[0]));
        } catch (IllegalArgumentException e) {
            // The shared parser rejects unknown flags / malformed values / a missing
            // --duration: all configuration, all before a client is built → exit 2.
            return Outcome.config(e.getMessage());
        }
        try {
            final WorkloadDriver driver = new WorkloadDriver(session.bootstrap(), options, WorkloadDriver.Listener.NOOP);
            final WorkloadDriver.RunReport report = driver.run();
            if (INTERRUPT_REQUESTED.get()) {
                // An operator interrupt mid-run: the driver returned its PARTIAL report
                // (its interrupt contract — it never throws for an interrupt); the caller
                // maps the flag (one-shot: exit 130; REPL: an (error) line, session goes on).
                return Outcome.error("BENCH interrupted (Ctrl+C) — partial run: " + report);
            }
            return Outcome.ok(List.of("BenchReport " + report));
        } catch (RuntimeException e) {
            // The driver reports workload outcomes as counts; a fault escaping it is a
            // runtime failure → exit 1 with context.
            return Outcome.error(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    // Helpers

    /**
     * Joins the command's future under the session's per-request budget: on expiry the
     * future is cancelled and the failure surfaces like any command fault (one-shot must
     * always terminate; a session must keep moving). Unwraps the future's cause so a
     * node-side failure keeps its own type and message in the report.
     */
    private static <T> T await(CompletableFuture<T> future, Session session, String command) {
        final Duration budget = session.budget();
        try {
            return future.get(budget.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new IllegalStateException(
                    command + " did not complete within " + budget + " (the per-request budget)", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(command + " interrupted", e);
        } catch (ExecutionException e) {
            final Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException(cause);
        }
    }

    /**
     * Splits one REPL line on whitespace; single- or double-quoted tokens group the
     * characters in between (no escape sequences — a corner case the cache does not
     * special-case either). A blank line gives an empty list; an unterminated quote is an
     * {@link IllegalArgumentException} (reported; the session continues).
     */
    static List<String> tokenize(String line) {
        final List<String> tokens = new ArrayList<>();
        final StringBuilder current = new StringBuilder();
        char quote = 0;
        boolean started = false;
        for (int i = 0; i < line.length(); i++) {
            final char c = line.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                } else {
                    current.append(c);
                }
            } else if (c == '\'' || c == '"') {
                quote = c;
                started = true;
            } else if (Character.isWhitespace(c)) {
                if (started) {
                    tokens.add(current.toString());
                    current.setLength(0);
                    started = false;
                }
            } else {
                current.append(c);
                started = true;
            }
        }
        if (quote != 0) {
            throw new IllegalArgumentException("unterminated quote in line: " + line);
        }
        if (started) {
            tokens.add(current.toString());
        }
        return tokens;
    }

    /** A {@code TermIndex} as {@code term/index} (redis-style compact index). */
    private static String renderTermIndex(TermIndex index) {
        if (index == null) {
            return "?";
        }
        return index.getTerm() + "/" + index.getIndex();
    }

    private static String addresses(List<NodeAddress> cluster) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < cluster.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(cluster.get(i).getAddress());
        }
        return sb.toString();
    }

    // Reporting (stderr only in one-shot — stdout stays the command's data channel)

    private static int configError(String detail) {
        System.err.println("RedisCliMain: " + detail);
        System.err.println(USAGE);
        return EXIT_CONFIG_ERROR;
    }

    private static int verbFailed(String command, List<NodeAddress> bootstrap, String context) {
        LOGGER.error("RedisCliMain: command {} failed: {} (servers={}); retryable — re-run the invocation",
                command, context, bootstrap);
        System.err.println("RedisCliMain: command " + command + " failed: " + context);
        System.err.println("RedisCliMain: servers=" + bootstrap);
        return EXIT_VERB_FAILED;
    }
}
