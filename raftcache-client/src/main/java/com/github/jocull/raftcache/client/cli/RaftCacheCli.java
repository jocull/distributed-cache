package com.github.jocull.raftcache.client.cli;

import com.github.jocull.raftcache.client.ClientEvent;
import com.github.jocull.raftcache.client.Member;
import com.github.jocull.raftcache.client.RaftCacheAdmin;
import com.github.jocull.raftcache.client.RaftCacheClient;
import com.github.jocull.raftcache.client.RaftCacheException;
import com.github.jocull.raftcache.client.Topology;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * raftcache-cli, the reference command-line client (docs/CLI.md). Works like {@code redis-cli}:
 * with a command it runs that and exits; without one it opens a prompt on a terminal, or reads
 * commands from stdin.
 */
public final class RaftCacheCli {
    static final int OK = 0;
    /** A definite negative answer: not found, condition failed, replicas differ, a lost write. */
    static final int NO = 1;
    static final int USAGE = 2;
    static final int UNAVAILABLE = 3;
    static final int OUTCOME_UNKNOWN = 4;
    static final int REFUSED = 5;
    /** Ctrl-C: a one-shot command stopped by SIGINT, or a command interrupted at the prompt. */
    static final int INTERRUPTED = 130;
    /** How long an interrupted command at the prompt gets to finish before the prompt comes back. */
    private static final Duration INTERRUPT_GRACE = Duration.ofSeconds(1);

    /**
     * Threads whose output is dropped: a command abandoned at the prompt (stuck in a call when
     * Ctrl-C came) must not print over what's typed next. Only {@link #main}'s streams look.
     */
    private static final java.util.Set<Thread> SILENCED = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * Kept so their levels stick: gRPC and Netty log transport noise the CLI reports itself, and
     * JLine says when it can't use the terminal, which the prompt handles by reading plain lines.
     */
    private static final List<Logger> QUIET = List.of(Logger.getLogger("io.grpc"), Logger.getLogger("io.netty"),
            Logger.getLogger("org.jline"));
    private static final java.util.Set<String> VALUED = java.util.Set.of("-s", "--seeds", "--ca", "--cert", "--key",
            "--address-map", "-t", "--timeout", "--attempt-timeout", "-r", "-i");
    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss.SSS", Locale.ROOT);

    final Map<String, String> env;
    final InputStream in;
    final PrintStream err;
    final boolean ttyIn;
    final boolean ttyOut;
    final boolean installHooks;
    Output out;
    private BufferedReader lines;
    /** The prompt's line editor on a real terminal; null elsewhere (tests, pipes, no JLine). */
    private LineEditor editor;

    // Settings
    private final List<String> seeds = new ArrayList<>();
    private String ca;
    private String cert;
    private String key;
    private volatile boolean plaintext;
    private UnaryOperator<String> addressMap = UnaryOperator.identity();
    Duration timeout = Duration.ofSeconds(10);
    private Duration attemptTimeout = Duration.ofSeconds(2);
    private volatile long repeat = 1;
    private Duration interval = Duration.ZERO;
    private volatile boolean stdinArg;
    private int verbose;
    volatile boolean yes;
    /** Raw output of exactly the value's bytes, with no newline added: a single one-shot command. */
    boolean exactRaw;

    RaftCacheClient client;

    // What the client's events say, for the prompt and `loop`.
    volatile String clusterId = "";
    volatile String leaderId = "";
    /** The members last seen, for completing ids and addresses at the prompt. */
    private volatile List<Member> members = List.of();
    private volatile long membersAtNanos;
    private final java.util.concurrent.atomic.AtomicBoolean refreshingMembers = new java.util.concurrent.atomic.AtomicBoolean();
    /** The command running at the prompt, if any: Ctrl-C interrupts it. */
    private volatile Thread command;
    private volatile boolean cancelled;
    /** What to do if the running command is abandoned: `loop` prints its summary. */
    private volatile Runnable onAbandon;
    final AtomicInteger redirects = new AtomicInteger();
    final AtomicInteger backoffs = new AtomicInteger();

    RaftCacheCli(Map<String, String> env, InputStream in, PrintStream out, PrintStream err, boolean ttyIn,
                 boolean ttyOut, boolean installHooks) {
        this.env = env;
        this.in = in;
        this.err = err;
        this.ttyIn = ttyIn;
        this.ttyOut = ttyOut;
        this.installHooks = installHooks;
        this.out = new Output(Output.Mode.TERMINAL, out, err);
    }

    public static void main(String[] args) {
        System.setProperty("io.netty.noUnsafe", "true"); // no illegal-access warnings on newer JDKs; speed doesn't matter here
        QUIET.forEach(l -> l.setLevel(Level.OFF));
        final Map<String, String> env = System.getenv();
        final boolean console = System.console() != null && isTerminal();
        final boolean ttyIn = flag(env, "RAFTCACHE_CLI_TTY_IN", console);
        final boolean ttyOut = flag(env, "RAFTCACHE_CLI_TTY_OUT", console);
        final PrintStream out = gated(System.out, "stdout");
        final PrintStream err = gated(System.err, "stderr");
        final int code = new RaftCacheCli(env, System.in, out, err, ttyIn, ttyOut, true).run(args);
        out.flush();
        System.out.flush();
        System.exit(code);
    }

    /**
     * Runs the CLI in this process (for tests and embedding). {@code ttyIn} and {@code ttyOut}
     * say whether stdin and stdout are terminals, which decides the mode and the output format.
     */
    public static int run(String[] args, Map<String, String> env, InputStream in, PrintStream out, PrintStream err,
                          boolean ttyIn, boolean ttyOut) {
        return new RaftCacheCli(env, in, out, err, ttyIn, ttyOut, false).run(args);
    }

    /** {@code to}, except that threads in {@link #SILENCED} print nothing; in {@code to}'s encoding. */
    private static PrintStream gated(PrintStream to, String stream) {
        final String encoding = System.getProperty(stream + ".encoding", System.getProperty("sun." + stream + ".encoding"));
        java.nio.charset.Charset charset;
        try {
            charset = encoding == null ? java.nio.charset.Charset.defaultCharset() : java.nio.charset.Charset.forName(encoding);
        } catch (IllegalArgumentException e) {
            charset = java.nio.charset.Charset.defaultCharset();
        }
        return new PrintStream(new java.io.OutputStream() {
            @Override
            public void write(int b) {
                if (!SILENCED.contains(Thread.currentThread())) {
                    to.write(b);
                }
            }

            @Override
            public void write(byte[] b, int off, int len) {
                if (!SILENCED.contains(Thread.currentThread())) {
                    to.write(b, off, len);
                }
            }

            @Override
            public void flush() {
                to.flush();
            }
        }, true, charset);
    }

    /** On JDK 22+, {@code System.console()} exists even when redirected; {@code isTerminal()} tells. */
    private static boolean isTerminal() {
        try {
            return (Boolean) java.io.Console.class.getMethod("isTerminal").invoke(System.console());
        } catch (ReflectiveOperationException | RuntimeException e) {
            return true;
        }
    }

    private static boolean flag(Map<String, String> env, String name, boolean otherwise) {
        final String v = env.get(name);
        return v == null || v.isBlank() ? otherwise : v.equals("1") || v.equalsIgnoreCase("true");
    }

    // region Running

    int run(String[] argv) {
        final List<String> command;
        boolean help = false;
        Output.Mode mode = null;
        try {
            settingsFromEnv();
            final List<String> args = Arrays.asList(argv);
            int i = 0;
            for (; i < args.size(); i++) {
                final String a = args.get(i);
                if (!a.startsWith("-") || a.equals("-")) {
                    break;
                }
                final int eq = a.startsWith("--") ? a.indexOf('=') : -1;
                final String name = eq > 0 ? a.substring(0, eq) : a;
                String v = eq > 0 ? a.substring(eq + 1) : null;
                if (VALUED.contains(name) && v == null) {
                    if (i + 1 >= args.size()) {
                        throw new Args.UsageException(name + " needs a value");
                    }
                    v = args.get(++i);
                } else if (!VALUED.contains(name) && v != null) {
                    throw new Args.UsageException(name + " takes no value");
                }
                switch (name) {
                    case "-s", "--seeds" -> seeds(v);
                    case "--ca" -> ca = v;
                    case "--cert" -> cert = v;
                    case "--key" -> key = v;
                    case "--address-map" -> addressMap = Args.addressMap(v);
                    case "-t", "--timeout" -> timeout = positive(name, Args.duration(name, v));
                    case "--attempt-timeout" -> attemptTimeout = positive(name, Args.duration(name, v));
                    case "-r" -> repeat = Args.number("-r", v);
                    case "-i" -> interval = Args.duration("-i", v);
                    case "--plaintext" -> plaintext = true;
                    case "-x" -> stdinArg = true;
                    case "--raw" -> mode = Output.Mode.RAW;
                    case "--no-raw" -> mode = Output.Mode.TERMINAL;
                    case "--json" -> mode = Output.Mode.JSON;
                    case "-v" -> verbose = Math.max(verbose, 1);
                    case "-vv" -> verbose = 2;
                    case "-y", "--yes" -> yes = true;
                    case "-h", "--help" -> help = true;
                    default -> throw new Args.UsageException("unknown option " + name + " (see --help)");
                }
            }
            command = args.subList(i, args.size());
            if (repeat == 0 || repeat < -1) {
                throw new Args.UsageException("-r: a count of runs, or -1 for forever");
            }
        } catch (Args.UsageException e) {
            err.println("(error) " + e.getMessage());
            return USAGE;
        }
        out = new Output(mode != null ? mode : ttyOut ? Output.Mode.TERMINAL : Output.Mode.RAW, out.out, err);
        if (help || (!command.isEmpty() && command.get(0).equalsIgnoreCase("help"))) {
            Commands.help(this, command.size() > 1 ? command.get(1) : null, help);
            return OK;
        }
        if (stdinArg && command.isEmpty()) {
            err.println("(error) -x needs a command: its last argument is read from stdin");
            return USAGE;
        }
        try {
            connect();
        } catch (Args.UsageException e) {
            err.println("(error) " + e.getMessage());
            return USAGE;
        }
        try {
            if (!command.isEmpty()) {
                return oneShot(command);
            }
            return ttyIn ? prompt() : script();
        } finally {
            client.close();
        }
    }

    private static Duration positive(String name, Duration d) {
        if (d.isZero()) {
            throw new Args.UsageException(name + " must be more than zero");
        }
        return d;
    }

    private void seeds(String list) {
        seeds.clear();
        for (String s : list.split(",")) {
            if (!s.isBlank()) {
                seeds.add(s.trim());
            }
        }
        if (seeds.isEmpty()) {
            throw new Args.UsageException("--seeds: no addresses");
        }
    }

    private void settingsFromEnv() {
        final String s = env.get("RAFTCACHE_SEEDS");
        if (s != null && !s.isBlank()) {
            seeds(s);
        } else {
            seeds.add("localhost:7001");
        }
        ca = blankToNull(env.get("RAFTCACHE_TLS_CA"));
        cert = blankToNull(env.get("RAFTCACHE_TLS_CERT"));
        key = blankToNull(env.get("RAFTCACHE_TLS_KEY"));
        plaintext = Boolean.parseBoolean(env.getOrDefault("RAFTCACHE_TLS_DISABLED", "false"));
        final String map = env.get("RAFTCACHE_ADDRESS_MAP");
        if (map != null && !map.isBlank()) {
            addressMap = Args.addressMap(map);
        }
        final String t = env.get("RAFTCACHE_TIMEOUT");
        if (t != null && !t.isBlank()) {
            timeout = positive("RAFTCACHE_TIMEOUT", Args.duration("RAFTCACHE_TIMEOUT", t));
        }
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }

    private void connect() {
        final RaftCacheClient.Builder b = RaftCacheClient.builder().seeds(seeds).requestTimeout(timeout)
                .attemptTimeout(attemptTimeout.compareTo(timeout) < 0 ? attemptTimeout : timeout)
                .addressMapper(addressMap).listener(this::onEvent);
        if (!plaintext) {
            if (ca == null) {
                throw new Args.UsageException("TLS needs the cluster's CA: --ca FILE (or RAFTCACHE_TLS_CA), "
                        + "or --plaintext for a cluster without TLS");
            }
            if ((cert == null) != (key == null)) {
                throw new Args.UsageException("a client certificate needs both --cert and --key");
            }
            try {
                if (cert != null) {
                    b.tls(Path.of(ca), Path.of(cert), Path.of(key));
                } else {
                    b.tls(Path.of(ca));
                }
            } catch (RuntimeException e) {
                throw new Args.UsageException("can't use the TLS files: " + rootMessage(e));
            }
        }
        client = b.build();
    }

    private static String rootMessage(Throwable e) {
        Throwable c = e;
        while (c.getCause() != null) {
            c = c.getCause();
        }
        return String.valueOf(c.getMessage());
    }

    private int oneShot(List<String> command) {
        byte[] value = null;
        if (stdinArg) {
            try {
                value = in.readAllBytes();
            } catch (IOException e) {
                err.println("(error) can't read stdin: " + e.getMessage());
                return USAGE;
            }
        }
        exactRaw = repeat == 1;
        int worst = OK;
        for (long n = 0; repeat < 0 || n < repeat; n++) {
            if (n > 0 && !interval.isZero()) {
                if (!sleep(interval)) {
                    break;
                }
            }
            worst = Math.max(worst, execute(command, value));
        }
        return worst;
    }

    /** Commands from stdin, one per line; exits with the worst exit code seen. */
    private int script() {
        int worst = OK;
        try {
            String line;
            while ((line = reader().readLine()) != null) {
                final String t = line.strip();
                if (t.isEmpty() || t.startsWith("#")) {
                    continue;
                }
                final List<String> words;
                try {
                    words = Args.tokenize(t);
                } catch (Args.UsageException e) {
                    error("usage", e.getMessage());
                    worst = Math.max(worst, USAGE);
                    continue;
                }
                if (words.get(0).equalsIgnoreCase("quit") || words.get(0).equalsIgnoreCase("exit")) {
                    break;
                }
                worst = Math.max(worst, execute(words, null));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return worst;
    }

    private int prompt() {
        try {
            final Topology t = client.topology();
            members = t.members();
            membersAtNanos = System.nanoTime();
            final long voters = t.members().stream().filter(Member::voter).count();
            final long learners = t.members().size() - voters;
            out.line("Connected to cluster " + t.clusterId() + ": "
                    + (t.leaderId().isEmpty() ? "no leader right now" : "leader " + Output.name(t.leaderId()))
                    + " (term " + t.term() + "), " + voters + (voters == 1 ? " voter" : " voters")
                    + (learners > 0 ? ", " + learners + (learners == 1 ? " learner" : " learners") : ""));
        } catch (RaftCacheException e) {
            failure(e);
        }
        if (installHooks) {
            editor = LineEditor.open(historyFile(), this::knownMembers, this::interruptCommand);
        }
        try {
            while (true) {
                final String line = readLine((clusterId.isEmpty() ? "?" : clusterId) + "/"
                        + (leaderId.isEmpty() ? "?" : Output.name(leaderId)) + "> ");
                if (line == null) {
                    out.line("");
                    return OK;
                }
                final String trimmed = line.strip();
                if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                    continue;
                }
                final List<String> words;
                try {
                    words = Args.tokenize(trimmed);
                } catch (Args.UsageException e) {
                    error("usage", e.getMessage());
                    continue;
                }
                final String name = words.get(0).toLowerCase(Locale.ROOT);
                if (name.equals("quit") || name.equals("exit")) {
                    return OK;
                }
                if (name.equals("help")) {
                    Commands.help(this, words.size() > 1 ? words.get(1) : null, false);
                    continue;
                }
                runAtPrompt(words);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            if (editor != null) {
                editor.close();
                editor = null;
            }
        }
    }

    /**
     * Runs a command typed at the prompt on a thread of its own, so Ctrl-C can stop it and bring
     * the prompt back ({@link #interruptCommand}). An interrupted command gets a moment to wind up
     * (`loop` prints its summary); one still stuck in a call after that is left to finish unseen.
     */
    int runAtPrompt(List<String> words) {
        cancelled = false;
        onAbandon = null;
        final java.util.concurrent.CompletableFuture<Integer> done = new java.util.concurrent.CompletableFuture<>();
        final Thread t = new Thread(() -> {
            try {
                done.complete(execute(words, null));
            } catch (Throwable e) {
                done.completeExceptionally(e);
            }
        }, "raftcache-cli-command");
        t.setDaemon(true);
        command = t;
        t.start();
        try {
            Integer code = null;
            while (code == null && !cancelled) {
                try {
                    code = done.get(50, java.util.concurrent.TimeUnit.MILLISECONDS);
                } catch (java.util.concurrent.TimeoutException e) {
                    // still running
                }
            }
            if (!cancelled) {
                return code;
            }
            if (code == null) {
                try {
                    done.get(INTERRUPT_GRACE.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
                } catch (java.util.concurrent.TimeoutException e) {
                    SILENCED.add(t);
                    final Runnable last = onAbandon;
                    if (last != null) {
                        last.run();
                    }
                }
            }
            err.println("(interrupted)");
            return INTERRUPTED;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return INTERRUPTED;
        } catch (java.util.concurrent.ExecutionException e) {
            if (e.getCause() instanceof RuntimeException r) {
                throw r;
            }
            throw new IllegalStateException(e.getCause());
        } finally {
            command = null;
        }
    }

    /**
     * Ctrl-C while the prompt runs a command (the terminal's SIGINT): stops the command. Returns
     * false if none is running, and the CLI then exits, as it would without a prompt.
     */
    boolean interruptCommand() {
        final Thread t = command;
        if (t == null) {
            return false;
        }
        cancelled = true;
        t.interrupt();
        return true;
    }

    /** Whether the prompt is running a command now. */
    boolean runningCommand() {
        return command != null;
    }

    /** True once Ctrl-C has interrupted the running command; commands that wait check it. */
    boolean cancelled() {
        return cancelled;
    }

    /** What to do if the running command doesn't stop in time after Ctrl-C. */
    void onAbandon(Runnable r) {
        onAbandon = r;
    }

    /** Waits {@code d}, or throws {@link Interrupted} if Ctrl-C interrupts the command first. */
    void pause(Duration d) {
        if (cancelled || !sleep(d) || cancelled) {
            throw new Interrupted();
        }
    }

    /** Thrown out of a command that Ctrl-C interrupted at the prompt. */
    static final class Interrupted extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Interrupted() {
            super("interrupted", null, false, false);
        }
    }

    /** One line typed at the prompt, through the line editor if there is one; null at the end. */
    private String readLine(String prompt) throws IOException {
        if (editor != null) {
            return editor.readLine(prompt);
        }
        out.out.print(prompt);
        out.out.flush();
        return reader().readLine();
    }

    /**
     * Where the prompt keeps its history: {@code RAFTCACHE_CLI_HISTFILE}, or
     * {@code ~/.raftcache_cli_history}. Empty or {@code /dev/null} keeps none.
     */
    Path historyFile() {
        final String set = env.get("RAFTCACHE_CLI_HISTFILE");
        if (set != null) {
            return set.isBlank() || set.equals("/dev/null") ? null : Path.of(set);
        }
        final String home = System.getProperty("user.home");
        return home == null || home.isEmpty() ? null : Path.of(home, ".raftcache_cli_history");
    }

    /**
     * The members last seen, for completion: never waits on the network. If they are more than a
     * few seconds old, a background lookup refreshes them for the next Tab.
     */
    private List<Member> knownMembers() {
        if (System.nanoTime() - membersAtNanos > Duration.ofSeconds(5).toNanos()
                && refreshingMembers.compareAndSet(false, true)) {
            final Thread t = new Thread(() -> {
                try {
                    members = client.topology().members();
                    membersAtNanos = System.nanoTime();
                } catch (RuntimeException e) {
                    // Keep the old list.
                } finally {
                    refreshingMembers.set(false);
                }
            }, "raftcache-cli-members");
            t.setDaemon(true);
            t.start();
        }
        return members;
    }

    /** Runs one command; every failure becomes a printed error and an exit code. */
    int execute(List<String> words, byte[] stdinValue) {
        final String name = words.get(0).toLowerCase(Locale.ROOT);
        try {
            return Commands.run(this, name, words.subList(1, words.size()), stdinValue);
        } catch (Args.UsageException | IllegalArgumentException e) {
            error(name, "usage", e.getMessage());
            return USAGE;
        } catch (RaftCacheException e) {
            return failure(name, e);
        } catch (UncheckedIOException e) {
            error(name, "usage", e.getCause().getMessage());
            return USAGE;
        } catch (Interrupted e) {
            return INTERRUPTED;
        }
    }

    int failure(RaftCacheException e) {
        return failure(null, e);
    }

    private int failure(String command, RaftCacheException e) {
        final String message = e.getMessage().substring(e.kind().name().length() + 2);
        final String kind = e.kind().name().toLowerCase(Locale.ROOT).replace('_', ' ');
        error(command, kind, message);
        return switch (e.kind()) {
            case INVALID_REQUEST -> REFUSED;
            case OUTCOME_UNKNOWN -> OUTCOME_UNKNOWN;
            case UNAVAILABLE, CLOSED -> UNAVAILABLE;
        };
    }

    void error(String kind, String message) {
        error(null, kind, message);
    }

    /** An error: one line on stderr, or a JSON object on stdout in JSON mode. */
    void error(String command, String kind, String message) {
        if (out.json()) {
            final Map<String, Object> o = new java.util.LinkedHashMap<>();
            if (command != null) {
                o.put("command", command);
            }
            o.put("error", kind);
            o.put("message", message);
            out.json(o);
        } else {
            err.println("(error) " + kind + ": " + message);
        }
    }

    // endregion

    // region Helpers for commands

    RaftCacheAdmin admin() {
        return client.admin();
    }

    BufferedReader reader() {
        if (lines == null) {
            lines = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        }
        return lines;
    }

    /** Asks before something drastic, on a terminal only; {@code -y} skips the question. */
    boolean confirm(String question) {
        if (yes || !ttyIn) {
            return true;
        }
        if (editor != null) {
            final String answer = editor.ask(question + " [y/N] ");
            return answer != null && (answer.strip().equalsIgnoreCase("y") || answer.strip().equalsIgnoreCase("yes"));
        }
        out.out.print(question + " [y/N] ");
        out.out.flush();
        try {
            final String answer = reader().readLine();
            return answer != null && (answer.strip().equalsIgnoreCase("y") || answer.strip().equalsIgnoreCase("yes"));
        } catch (IOException e) {
            return false;
        }
    }

    /** False if interrupted. */
    static boolean sleep(Duration d) {
        try {
            Thread.sleep(d.toMillis(), (int) (d.toNanos() % 1_000_000));
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // endregion

    // region Client events: the prompt's leader, `loop`'s counts, and -v

    private void onEvent(ClientEvent e) {
        if (e instanceof ClientEvent.Discovered d) {
            if (!d.clusterId().isEmpty()) {
                clusterId = d.clusterId();
            }
            if (d.answered() > 0) {
                leaderId = d.leaderId();
            }
        } else if (e instanceof ClientEvent.Redirected r) {
            redirects.incrementAndGet();
            if (!r.leaderId().isEmpty()) {
                leaderId = r.leaderId();
            }
        } else if (e instanceof ClientEvent.LeaderLost) {
            leaderId = "";
        } else if (e instanceof ClientEvent.BackingOff) {
            backoffs.incrementAndGet();
        }
        if (verbose > 0) {
            final String text = describe(e);
            if (text != null) {
                err.println(LocalTime.now().format(CLOCK) + "  " + text);
            }
        }
    }

    private String describe(ClientEvent e) {
        if (e instanceof ClientEvent.Discovered d) {
            if (d.background() && verbose < 2) {
                return null;
            }
            return (d.background() ? "refresh" : "discovery") + ": "
                    + (d.answered() == 0 ? "no answer"
                    : d.leaderId().isEmpty() ? "no leader named, term " + d.term()
                    : "leader " + d.leaderId() + " at " + d.leaderAddress() + ", term " + d.term())
                    + (d.answered() > 0 ? ", " + d.members() + " members" : "")
                    + " (" + d.answered() + " of " + d.asked() + " answered)";
        }
        if (e instanceof ClientEvent.Attempt a) {
            return "attempt " + a.operation() + " -> " + a.target() + ": " + a.outcome()
                    + String.format(Locale.ROOT, " (%.1f ms)", a.micros() / 1000.0);
        }
        if (e instanceof ClientEvent.Redirected r) {
            return "redirect " + r.operation() + ": " + r.from() + " says the leader is " + r.leaderId() + " at "
                    + r.to();
        }
        if (e instanceof ClientEvent.BackingOff b) {
            return "backoff " + b.operation() + ": " + b.millis() + " ms, after " + b.reason();
        }
        if (e instanceof ClientEvent.LeaderLost l) {
            return "leader guess dropped: " + l.address() + " (" + l.reason() + ")";
        }
        if (e instanceof ClientEvent.SessionOpened o) {
            return "session " + o.sessionId() + " opened";
        }
        if (e instanceof ClientEvent.SessionDropped x) {
            return "session " + x.sessionId() + " dropped: " + x.reason();
        }
        return e.toString();
    }

    // endregion
}
