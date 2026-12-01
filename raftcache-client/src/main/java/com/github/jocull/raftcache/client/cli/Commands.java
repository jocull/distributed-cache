package com.github.jocull.raftcache.client.cli;

import com.github.jocull.raftcache.client.ConditionFailed;
import com.github.jocull.raftcache.client.DeleteResult;
import com.github.jocull.raftcache.client.Entry;
import com.github.jocull.raftcache.client.Member;
import com.github.jocull.raftcache.client.PutOptions;
import com.github.jocull.raftcache.client.PutResult;
import com.github.jocull.raftcache.client.RaftCacheAdmin;
import com.github.jocull.raftcache.client.RaftCacheAdmin.MemberStatus;
import com.github.jocull.raftcache.client.RaftCacheAdmin.Membership;
import com.github.jocull.raftcache.client.RaftCacheAdmin.NodeReport;
import com.github.jocull.raftcache.client.RaftCacheAdmin.NodeStatus;
import com.github.jocull.raftcache.client.RaftCacheException;
import com.github.jocull.raftcache.client.Topology;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static com.github.jocull.raftcache.client.cli.RaftCacheCli.NO;
import static com.github.jocull.raftcache.client.cli.RaftCacheCli.OK;
import static com.github.jocull.raftcache.client.cli.RaftCacheCli.REFUSED;
import static com.github.jocull.raftcache.client.cli.RaftCacheCli.UNAVAILABLE;

/** The commands of docs/CLI.md §3 to §6. */
final class Commands {
    private Commands() {
    }

    @FunctionalInterface
    private interface Handler {
        int run(RaftCacheCli c, Args.Parsed p);
    }

    private record Spec(String name, List<String> aliases, String usage, String summary, Set<String> valued,
                        Set<String> flags, Handler handler) {
    }

    private static final List<Spec> SPECS = List.of(
            new Spec("get", List.of(), "get KEY", "read KEY (linearizable); (nil) and exit 1 if absent",
                    Set.of(), Set.of(), Commands::get),
            new Spec("put", List.of("set"), "put KEY VALUE [--ttl D] [--meta NAME=VALUE]... [--if-version N] [--file F]",
                    "write KEY; --if-version makes it a compare-and-set (0: only if absent)",
                    Set.of("--ttl", "--meta", "--if-version", "--file"), Set.of(), Commands::put),
            new Spec("cas", List.of(), "cas KEY VERSION VALUE [--ttl D] [--meta NAME=VALUE]...",
                    "write only if KEY is still at VERSION (0: only if absent)",
                    Set.of("--ttl", "--meta"), Set.of(), Commands::cas),
            new Spec("delete", List.of("del"), "delete KEY [--if-version N]", "delete KEY, optionally only at a version",
                    Set.of("--if-version"), Set.of(), Commands::delete),
            new Spec("topology", List.of(), "topology", "the cluster as clients see it: id, term, leader, members",
                    Set.of(), Set.of(), Commands::topology),
            new Spec("leader", List.of(), "leader", "the leader's id and address; exit 3 if there is none",
                    Set.of(), Set.of(), Commands::leader),
            new Spec("members", List.of(), "members", "the configuration as the leader sees it, with match indexes",
                    Set.of(), Set.of(), Commands::members),
            new Spec("status", List.of(), "status [--node ADDRESS] [--digest]",
                    "every member's state in a table, or one node's in full; --digest compares replicas",
                    Set.of("--node"), Set.of("--digest"), Commands::status),
            new Spec("check", List.of(), "check [--voters N] [--wait D] [--digest]",
                    "health: one agreed leader, all voters caught up; exit 0 healthy, 3 not",
                    Set.of("--voters", "--wait"), Set.of("--digest"), Commands::check),
            new Spec("transfer-leadership", List.of(), "transfer-leadership [ID]",
                    "hand leadership to voter ID, or to the most caught-up voter", Set.of(), Set.of(),
                    Commands::transferLeadership),
            new Spec("remove", List.of(), "remove ID", "remove a member that can't leave by itself (asks first)",
                    Set.of(), Set.of(), Commands::remove),
            new Spec("join", List.of(), "join ID PEER_ADDRESS CLIENT_ADDRESS",
                    "add a node by hand; waits until it is a voter", Set.of(), Set.of(), Commands::join),
            new Spec("set-limits", List.of(),
                    "set-limits [--max-bytes N] [--session-timeout D] [--max-sessions N] [--max-clock-step D]",
                    "change cache limits on every replica; with no options, show them",
                    Set.of("--max-bytes", "--session-timeout", "--max-sessions", "--max-clock-step"), Set.of(),
                    Commands::setLimits),
            new Spec("leave", List.of(), "leave --node ADDRESS", "the node leaves the cluster and stops (asks first)",
                    Set.of("--node"), Set.of(), Commands::leave),
            new Spec("snapshot", List.of(), "snapshot --node ADDRESS | --all", "compact a node's log now, or every node's",
                    Set.of("--node"), Set.of("--all"), Commands::snapshot),
            new Spec("loop", List.of(), "loop [--key K] [--every D] [--count N]",
                    "write and read a counter over and over, one line per operation, checking nothing is lost",
                    Set.of("--key", "--every", "--count"), Set.of(), Commands::loop));

    private static Spec spec(String name) {
        final String n = name.toLowerCase(Locale.ROOT);
        for (Spec s : SPECS) {
            if (s.name.equals(n) || s.aliases.contains(n)) {
                return s;
            }
        }
        return null;
    }

    /** Every word that starts a command at the prompt, for completion. */
    static List<String> names() {
        final List<String> names = new ArrayList<>();
        for (Spec s : SPECS) {
            names.add(s.name);
            names.addAll(s.aliases);
        }
        names.addAll(List.of("help", "quit", "exit"));
        return names;
    }

    /** A command's options, for completion; empty for an unknown command. */
    static List<String> options(String name) {
        final Spec s = spec(name);
        if (s == null) {
            return List.of();
        }
        final List<String> options = new ArrayList<>(s.valued);
        options.addAll(s.flags);
        options.sort(null);
        return options;
    }

    /** The usage line of a command, or null for an unknown one. */
    static String usage(String name) {
        final Spec s = spec(name);
        return s == null ? null : s.usage;
    }

    static int run(RaftCacheCli c, String name, List<String> words, byte[] stdinValue) {
        final Spec s = spec(name);
        if (s == null) {
            throw new Args.UsageException("unknown command '" + name + "' (try help)");
        }
        return s.handler.run(c, Args.parse(words, s.valued, s.flags, stdinValue));
    }

    // region Help

    static void help(RaftCacheCli c, String command, boolean full) {
        final java.io.PrintStream o = c.out.out;
        if (command != null) {
            final Spec s = spec(command);
            if (s == null) {
                o.println("unknown command '" + command + "'");
                return;
            }
            o.println(s.usage);
            o.println("    " + s.summary + (s.aliases.isEmpty() ? "" : " (also: " + String.join(", ", s.aliases) + ")"));
            return;
        }
        if (full) {
            o.println("""
                    raftcache-cli: the reference client for a raftcache cluster (docs/CLI.md)

                    Usage: raftcache-cli [OPTIONS] [COMMAND [ARGS...]]
                      With a command: run it and exit. Without one: a prompt on a terminal, or
                      commands read from stdin, one per line.

                    Options (environment variable in brackets):
                      -s, --seeds A,B,...       addresses to discover the cluster from [RAFTCACHE_SEEDS] (localhost:7001)
                      --ca FILE                 the cluster's CA certificate [RAFTCACHE_TLS_CA]
                      --cert FILE, --key FILE   a client certificate, for admin commands [RAFTCACHE_TLS_CERT, _KEY]
                      --plaintext               no TLS [RAFTCACHE_TLS_DISABLED=true]
                      --address-map F=T,...     dial T wherever the cluster says F [RAFTCACHE_ADDRESS_MAP]
                      -t, --timeout D           how long a command may keep retrying [RAFTCACHE_TIMEOUT] (10s)
                      --attempt-timeout D       timeout of each attempt (2s)
                      -r N, -i D                run the command N times (-1: forever), D apart
                      -x                        read the command's last argument from stdin
                      --raw, --no-raw, --json   output: bare values (the default in a pipe), formatted, JSON
                      -v, -vv                   show discovery, attempts, redirects and backoffs on stderr
                      -y, --yes                 don't ask before remove and leave
                      -h, --help                this help; `help COMMAND` for one command

                    Exit: 0 done, 1 no (not found, condition failed), 2 usage, 3 unavailable,
                          4 outcome unknown, 5 refused.
                    """);
        }
        o.println("Commands:");
        final Output.Table t = new Output.Table();
        for (Spec s : SPECS) {
            t.row("  " + s.usage, s.summary);
        }
        t.row("  help [COMMAND]", "this list, or one command's usage");
        t.row("  quit", "leave the prompt (also: exit)");
        t.print(o);
    }

    // endregion

    // region Data

    private static int get(RaftCacheCli c, Args.Parsed p) {
        args(p, 1, "get KEY");
        final String key = p.positional.get(0);
        final Optional<Entry> e = c.client.get(key);
        final Output o = c.out;
        if (o.json()) {
            final Map<String, Object> j = obj("get", key);
            j.put("found", e.isPresent());
            e.ifPresent(entry -> {
                j.put("version", entry.version());
                j.put("value", Output.jsonValue(entry.value()));
                if (Output.text(entry.value()) == null) {
                    j.put("encoding", "base64");
                }
                j.put("metadata", entry.metadata());
            });
            o.json(j);
        } else if (o.raw()) {
            if (e.isPresent()) {
                o.out.write(e.get().value(), 0, e.get().value().length);
                if (!c.exactRaw) {
                    o.out.println();
                }
                o.out.flush();
            }
        } else if (e.isEmpty()) {
            o.line("(nil)");
        } else {
            o.line(Output.quoted(e.get().value()) + "  (version " + e.get().version() + ")");
            e.get().metadata().forEach((k, v) -> o.line("  " + k + "=" + v));
        }
        return e.isPresent() ? OK : NO;
    }

    private static int put(RaftCacheCli c, Args.Parsed p) {
        final byte[] value;
        if (p.has("--file")) {
            args(p, 1, "put KEY --file F");
            try {
                value = Files.readAllBytes(Path.of(p.one("--file")));
            } catch (IOException e) {
                throw new UncheckedIOException(new IOException("can't read " + p.one("--file") + ": " + e.getMessage(), e));
            }
        } else {
            args(p, 2, "put KEY VALUE (or -x put KEY < FILE)");
            value = p.bytes(1);
        }
        PutOptions options = putOptions(p);
        if (p.has("--if-version")) {
            options = options.ifVersion(version(p.one("--if-version")));
        }
        return written(c, "put", p.positional.get(0), c.client.put(p.positional.get(0), value, options));
    }

    private static int cas(RaftCacheCli c, Args.Parsed p) {
        args(p, 3, "cas KEY VERSION VALUE");
        final PutOptions options = putOptions(p).ifVersion(version(p.positional.get(1)));
        return written(c, "cas", p.positional.get(0), c.client.put(p.positional.get(0), p.bytes(2), options));
    }

    private static PutOptions putOptions(Args.Parsed p) {
        PutOptions o = PutOptions.NONE;
        if (p.has("--ttl")) {
            o = o.withTtl(Args.duration("--ttl", p.one("--ttl")));
        }
        for (String m : p.all("--meta")) {
            final int eq = m.indexOf('=');
            if (eq <= 0) {
                throw new Args.UsageException("--meta: expected NAME=VALUE, got " + m);
            }
            o = o.withMetadata(m.substring(0, eq), m.substring(eq + 1));
        }
        return o;
    }

    private static long version(String text) {
        final long v = Args.number("version", text);
        if (v < 0) {
            throw new Args.UsageException("a version is 0 or more");
        }
        return v;
    }

    private static int written(RaftCacheCli c, String command, String key, PutResult r) {
        final Output o = c.out;
        final Map<String, Object> j = obj(command, key);
        final int code;
        if (r instanceof PutResult.Written w) {
            j.put("written", true);
            j.put("version", w.version());
            if (o.terminal()) {
                o.line("written, version " + w.version());
            } else if (o.raw()) {
                o.line(String.valueOf(w.version()));
            }
            code = OK;
        } else if (r instanceof ConditionFailed f) {
            j.put("written", false);
            j.put("conditionFailed", true);
            j.put("currentVersion", f.currentVersion());
            if (o.terminal()) {
                o.line("(condition failed) current version " + f.currentVersion());
            }
            code = NO;
        } else {
            final PutResult.TooLarge t = (PutResult.TooLarge) r;
            j.put("written", false);
            j.put("tooLarge", true);
            j.put("size", t.size());
            j.put("limit", t.limit());
            if (!o.json()) {
                c.err.println("(error) too large: " + t.size() + " bytes; the cache's limit is " + t.limit());
            }
            code = REFUSED;
        }
        if (o.json()) {
            o.json(j);
        }
        return code;
    }

    private static int delete(RaftCacheCli c, Args.Parsed p) {
        args(p, 1, "delete KEY [--if-version N]");
        final String key = p.positional.get(0);
        final DeleteResult r = p.has("--if-version") ? c.client.delete(key, version(p.one("--if-version")))
                : c.client.delete(key);
        final Output o = c.out;
        final Map<String, Object> j = obj("delete", key);
        if (r instanceof DeleteResult.Deleted d) {
            j.put("deleted", true);
            j.put("existed", d.existed());
            if (o.json()) {
                o.json(j);
            } else if (o.raw()) {
                o.line(d.existed() ? "1" : "0");
            } else {
                o.line(d.existed() ? "(deleted)" : "(did not exist)");
            }
            return OK;
        }
        final ConditionFailed f = (ConditionFailed) r;
        j.put("deleted", false);
        j.put("conditionFailed", true);
        j.put("currentVersion", f.currentVersion());
        if (o.json()) {
            o.json(j);
        } else if (o.terminal()) {
            o.line("(condition failed) current version " + f.currentVersion());
        }
        return NO;
    }

    // endregion

    // region Cluster views

    private static int topology(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "topology");
        final Topology t = c.client.topology();
        final Output o = c.out;
        if (o.json()) {
            final Map<String, Object> j = obj("topology", null);
            j.put("clusterId", t.clusterId());
            j.put("term", t.term());
            j.put("leaderId", t.leaderId());
            final List<Object> members = new ArrayList<>();
            for (Member m : t.members()) {
                members.add(map("id", m.id(), "address", m.address(), "voter", m.voter()));
            }
            j.put("members", members);
            o.json(j);
            return OK;
        }
        if (o.terminal()) {
            o.line("cluster " + t.clusterId() + ", term " + t.term() + ", "
                    + (t.leaderId().isEmpty() ? "no leader" : "leader " + t.leaderId()));
        }
        final Output.Table table = new Output.Table();
        if (o.terminal()) {
            table.row("ID", "CLIENT ADDRESS", "VOTER", "");
        }
        for (Member m : t.members()) {
            table.row(m.id(), m.address(), m.voter() ? "yes" : "no (learner)", m.id().equals(t.leaderId()) ? "leader" : "");
        }
        table.print(o.out);
        return OK;
    }

    private static int leader(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "leader");
        final long deadline = System.nanoTime() + c.timeout.toNanos();
        Topology t = c.client.topology();
        while (t.leader().isEmpty() && System.nanoTime() < deadline) {
            c.pause(Duration.ofMillis(200));
            t = c.client.topology();
        }
        final Output o = c.out;
        if (t.leader().isEmpty()) {
            c.error("leader", "unavailable", "no member named a leader within " + Output.duration(c.timeout));
            return UNAVAILABLE;
        }
        final Member m = t.leader().get();
        if (o.json()) {
            final Map<String, Object> j = obj("leader", null);
            j.put("id", m.id());
            j.put("address", m.address());
            j.put("term", t.term());
            o.json(j);
        } else if (o.raw()) {
            o.line(m.id() + " " + m.address());
        } else {
            o.line(m.id() + " at " + m.address() + " (term " + t.term() + ")");
        }
        return OK;
    }

    private static int members(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "members");
        final Membership m = c.admin().members();
        final Output o = c.out;
        if (o.json()) {
            final Map<String, Object> j = obj("members", null);
            j.put("leaderId", m.leaderId());
            j.put("term", m.term());
            j.put("commitIndex", m.commitIndex());
            j.put("committed", m.committed());
            final List<Object> list = new ArrayList<>();
            for (MemberStatus s : m.members()) {
                list.add(map("id", s.id(), "voter", s.voter(), "peerAddress", s.peerAddress(), "clientAddress",
                        s.clientAddress(), "addedAt", s.addedAt(), "matchIndex", s.matchIndex()));
            }
            j.put("members", list);
            o.json(j);
            return OK;
        }
        if (o.terminal()) {
            o.line("leader " + m.leaderId() + ", term " + m.term() + ", commit " + m.commitIndex() + ", "
                    + (m.committed() ? "configuration committed" : "configuration change in flight"));
        }
        final Output.Table t = new Output.Table();
        if (o.terminal()) {
            t.row("ID", "VOTER", "PEER ADDRESS", "CLIENT ADDRESS", "ADDED AT", "MATCH", "BEHIND");
        }
        for (MemberStatus s : m.members()) {
            t.row(s.id(), s.voter() ? "yes" : "learner", s.peerAddress(), s.clientAddress(), s.addedAt(),
                    s.matchIndex(), Math.max(0, m.commitIndex() - s.matchIndex()));
        }
        t.print(o.out);
        return OK;
    }

    private static int status(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "status [--node ADDRESS] [--digest]");
        final boolean digest = p.has("--digest");
        final Output o = c.out;
        if (p.has("--node")) {
            final NodeStatus s = c.admin().status(p.one("--node"), digest);
            final Map<String, Object> fields = statusFields(s, digest);
            if (o.json()) {
                final Map<String, Object> j = obj("status", null);
                j.put("node", p.one("--node"));
                j.putAll(fields);
                o.json(j);
            } else {
                final Output.Table t = new Output.Table();
                fields.forEach((k, v) -> t.row(o.terminal() ? k + ":" : k, v));
                t.print(o.out);
            }
            return OK;
        }
        final List<NodeReport> reports = c.admin().statusAll(digest);
        final long leaderCommit = reports.stream().map(NodeReport::status).flatMap(Optional::stream)
                .filter(NodeStatus::leads).mapToLong(NodeStatus::commitIndex).max().orElse(-1);
        if (o.json()) {
            final Map<String, Object> j = obj("status", null);
            final List<Object> nodes = new ArrayList<>();
            for (NodeReport r : reports) {
                final Map<String, Object> n = new LinkedHashMap<>();
                n.put("id", r.member().id());
                n.put("address", r.member().address());
                if (r.status().isPresent()) {
                    n.putAll(statusFields(r.status().get(), digest));
                    if (leaderCommit >= 0) {
                        n.put("behind", Math.max(0, leaderCommit - r.status().get().appliedIndex()));
                    }
                } else {
                    n.put("error", r.error());
                }
                nodes.add(n);
            }
            j.put("nodes", nodes);
            if (digest) {
                j.put("replicas", replicaVerdict(reports));
            }
            o.json(j);
            return OK;
        }
        final Output.Table t = new Output.Table();
        if (o.terminal()) {
            final List<String> header = new ArrayList<>(List.of("NODE", "ROLE", "STATE", "TERM", "COMMIT", "APPLIED",
                    "SNAPSHOT", "KEYS", "BYTES", "BEHIND"));
            if (digest) {
                header.add("DIGEST");
            }
            t.row(header.toArray());
        }
        for (NodeReport r : reports) {
            if (r.status().isEmpty()) {
                t.row(Output.name(r.member().id()), "unreachable", "(" + r.error() + ")");
                continue;
            }
            final NodeStatus s = r.status().get();
            final List<Object> row = new ArrayList<>(List.of(Output.name(s.nodeId()), s.role(), s.state(), s.term(),
                    s.commitIndex(), s.appliedIndex(), s.snapshotIndex(), s.cacheKeys(),
                    o.terminal() ? Output.bytes(s.cacheBytes()) : String.valueOf(s.cacheBytes()),
                    leaderCommit < 0 ? "-" : String.valueOf(Math.max(0, leaderCommit - s.appliedIndex()))));
            if (digest) {
                row.add(shortDigest(s));
            }
            t.row(row.toArray());
        }
        t.print(o.out);
        if (digest && o.terminal()) {
            o.line(replicaVerdict(reports));
        }
        return OK;
    }

    private static Map<String, Object> statusFields(NodeStatus s, boolean digest) {
        final Map<String, Object> f = new LinkedHashMap<>();
        f.put("nodeId", s.nodeId());
        f.put("clusterId", s.clusterId());
        f.put("role", s.role());
        f.put("state", s.state());
        f.put("term", s.term());
        f.put("leaderId", s.leaderId());
        f.put("commitIndex", s.commitIndex());
        f.put("appliedIndex", s.appliedIndex());
        f.put("lastIndex", s.lastIndex());
        f.put("snapshotIndex", s.snapshotIndex());
        f.put("cacheKeys", s.cacheKeys());
        f.put("cacheBytes", s.cacheBytes());
        if (digest) {
            f.put("stateDigest", HexFormat.of().formatHex(s.stateDigest()));
        }
        return f;
    }

    private static String shortDigest(NodeStatus s) {
        final String hex = HexFormat.of().formatHex(s.stateDigest());
        return hex.length() > 16 ? hex.substring(0, 16) : hex;
    }

    /** Whether replicas at the same applied index hold the same state. */
    private static String replicaVerdict(List<NodeReport> reports) {
        final List<NodeStatus> up = reports.stream().map(NodeReport::status).flatMap(Optional::stream).toList();
        if (up.size() < reports.size()) {
            return "not every member answered; replicas not compared";
        }
        final long index = up.get(0).appliedIndex();
        if (up.stream().anyMatch(s -> s.appliedIndex() != index)) {
            return "applied indexes differ (writes in progress?); replicas not compared";
        }
        final byte[] first = up.get(0).stateDigest();
        return up.stream().allMatch(s -> Arrays.equals(s.stateDigest(), first))
                ? "replicas identical at applied index " + index
                : "REPLICAS DIFFER at applied index " + index;
    }

    private static int check(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "check [--voters N] [--wait D] [--digest]");
        final Integer voters = p.has("--voters") ? (int) Args.number("--voters", p.one("--voters")) : null;
        final Duration wait = p.has("--wait") ? Args.duration("--wait", p.one("--wait")) : Duration.ZERO;
        final long start = System.nanoTime();
        final long deadline = start + wait.toNanos();
        String why;
        while (true) {
            why = unhealthy(c, voters);
            if (why == null || System.nanoTime() >= deadline) {
                break;
            }
            c.pause(Duration.ofMillis(250));
        }
        final Output o = c.out;
        final Duration took = Duration.ofNanos(System.nanoTime() - start);
        final Map<String, Object> j = obj("check", null);
        if (why != null) {
            j.put("healthy", false);
            j.put("reason", why);
            if (o.json()) {
                o.json(j);
            } else {
                o.line("NOT HEALTHY: " + why);
            }
            return UNAVAILABLE;
        }
        j.put("healthy", true);
        j.put("seconds", took.toMillis() / 1000.0);
        if (!o.json()) {
            o.line("healthy" + (wait.isZero() ? "" : " after " + Output.duration(took)) + ": leader "
                    + Output.name(c.leaderId) + ", every voter caught up");
        }
        int code = OK;
        if (p.has("--digest")) {
            final long digestDeadline = Math.max(deadline, System.nanoTime() + Duration.ofSeconds(5).toNanos());
            String verdict;
            while (true) {
                verdict = replicaVerdict(c.admin().statusAll(true));
                if (!verdict.startsWith("applied indexes differ") || System.nanoTime() >= digestDeadline) {
                    break;
                }
                c.pause(Duration.ofMillis(100));
            }
            j.put("replicas", verdict);
            if (!o.json()) {
                o.line(verdict);
            }
            code = verdict.startsWith("replicas identical") ? OK : verdict.startsWith("REPLICAS DIFFER") ? NO : UNAVAILABLE;
        }
        if (o.json()) {
            o.json(j);
        }
        return code;
    }

    /** Why the cluster isn't healthy, or null if it is (the same test as the chaos tools' probe). */
    private static String unhealthy(RaftCacheCli c, Integer voters) {
        try {
            String leader = null;
            for (NodeReport r : c.admin().statusAll(false)) {
                if (r.status().isEmpty()) {
                    return r.member().id() + " doesn't answer";
                }
                final NodeStatus s = r.status().get();
                if (!s.state().equals("MEMBER")) {
                    return s.nodeId() + " is " + s.state();
                }
                if (s.leaderId().isEmpty() || (leader != null && !leader.equals(s.leaderId()))) {
                    return "the members don't agree on a leader";
                }
                leader = s.leaderId();
            }
            final Membership m = c.admin().members();
            if (!m.committed()) {
                return "a configuration change is in flight";
            }
            final Set<String> names = new LinkedHashSet<>();
            int v = 0;
            for (MemberStatus s : m.members()) {
                if (!s.voter()) {
                    return s.id() + " is still a learner";
                }
                v++;
                if (!names.add(Output.name(s.id()))) {
                    return "two incarnations of " + Output.name(s.id()) + " are voters";
                }
                if (m.commitIndex() - s.matchIndex() > 1_000) {
                    return s.id() + " is " + (m.commitIndex() - s.matchIndex()) + " entries behind";
                }
            }
            if (voters != null && v != voters) {
                return v + " voters, not " + voters;
            }
            return null;
        } catch (RaftCacheException e) {
            if (e.kind() == RaftCacheException.Kind.INVALID_REQUEST) {
                throw e; // refused (no client certificate, say): waiting won't help
            }
            return e.getMessage();
        }
    }

    // endregion

    // region Maintenance

    /** A member id from an id or a bare name that exactly one member has. */
    private static String memberId(RaftCacheCli c, String idOrName) {
        if (idOrName.contains("#")) {
            return idOrName;
        }
        final List<String> matches = c.admin().members().members().stream().map(MemberStatus::id)
                .filter(id -> Output.name(id).equals(idOrName)).toList();
        if (matches.size() != 1) {
            throw new RaftCacheException(RaftCacheException.Kind.INVALID_REQUEST, matches.isEmpty()
                    ? "no member named " + idOrName : idOrName + " names " + matches.size() + " members: " + matches, null);
        }
        return matches.get(0);
    }

    private static int transferLeadership(RaftCacheCli c, Args.Parsed p) {
        if (p.positional.size() > 1) {
            throw new Args.UsageException("transfer-leadership [ID]");
        }
        final String target = p.positional.isEmpty() ? "" : memberId(c, p.positional.get(0));
        final String now = c.admin().transferLeadership(target);
        report(c, "transfer-leadership", Map.of("newLeaderId", now), "leader is now " + now, now);
        return OK;
    }

    private static int remove(RaftCacheCli c, Args.Parsed p) {
        args(p, 1, "remove ID");
        final String id = memberId(c, p.positional.get(0));
        if (!c.confirm("Remove " + id + " from cluster " + c.clusterId + "?")) {
            c.out.line("(cancelled)");
            return NO;
        }
        final List<String> warnings = c.admin().remove(id);
        final Output o = c.out;
        if (o.json()) {
            final Map<String, Object> j = obj("remove", null);
            j.put("removed", id);
            j.put("warnings", warnings);
            o.json(j);
        } else {
            o.line(o.terminal() ? "removed " + id : id);
            warnings.forEach(w -> c.err.println("(warning) " + w));
        }
        return OK;
    }

    private static int join(RaftCacheCli c, Args.Parsed p) {
        args(p, 3, "join ID PEER_ADDRESS CLIENT_ADDRESS");
        final Topology t = c.admin().join(p.positional.get(0), p.positional.get(1), p.positional.get(2));
        report(c, "join", Map.of("joined", p.positional.get(0), "members", t.members().size()),
                p.positional.get(0) + " is a voter; " + t.members().size() + " members", p.positional.get(0));
        return OK;
    }

    private static int setLimits(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "set-limits [--max-bytes N] [--session-timeout D] [--max-sessions N] [--max-clock-step D]");
        final RaftCacheAdmin.LimitsChange change = new RaftCacheAdmin.LimitsChange(
                p.has("--max-bytes") ? OptionalLong.of(Args.size("--max-bytes", p.one("--max-bytes"))) : OptionalLong.empty(),
                p.has("--session-timeout") ? OptionalLong.of(Args.duration("--session-timeout",
                        p.one("--session-timeout")).toMillis()) : OptionalLong.empty(),
                p.has("--max-sessions") ? OptionalInt.of((int) Args.number("--max-sessions", p.one("--max-sessions")))
                        : OptionalInt.empty(),
                p.has("--max-clock-step") ? OptionalLong.of(Args.duration("--max-clock-step",
                        p.one("--max-clock-step")).toMillis()) : OptionalLong.empty());
        final RaftCacheAdmin.Limits l = c.admin().setLimits(change);
        final Output o = c.out;
        if (o.json()) {
            final Map<String, Object> j = obj("set-limits", null);
            j.put("maxBytes", l.maxBytes());
            j.put("sessionTimeoutMs", l.sessionTimeoutMs());
            j.put("maxSessions", l.maxSessions());
            j.put("maxClockStepMs", l.maxClockStepMs());
            o.json(j);
        } else {
            final Output.Table t = new Output.Table();
            t.row(o.terminal() ? "max bytes:" : "max_bytes", o.terminal() ? Output.bytes(l.maxBytes()) : l.maxBytes());
            t.row(o.terminal() ? "session timeout:" : "session_timeout_ms",
                    o.terminal() ? Output.duration(Duration.ofMillis(l.sessionTimeoutMs())) : l.sessionTimeoutMs());
            t.row(o.terminal() ? "max sessions:" : "max_sessions", l.maxSessions());
            t.row(o.terminal() ? "max clock step:" : "max_clock_step_ms",
                    o.terminal() ? Output.duration(Duration.ofMillis(l.maxClockStepMs())) : l.maxClockStepMs());
            t.print(o.out);
        }
        return OK;
    }

    private static int leave(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "leave --node ADDRESS");
        if (!p.has("--node")) {
            throw new Args.UsageException("leave needs --node ADDRESS: it never picks a node for you");
        }
        final String node = p.one("--node");
        final NodeStatus s = c.admin().status(node, false);
        if (!c.confirm("Make " + s.nodeId() + " (" + node + ") leave cluster " + s.clusterId() + " and stop?")) {
            c.out.line("(cancelled)");
            return NO;
        }
        c.admin().leave(node);
        report(c, "leave", Map.of("left", s.nodeId()), s.nodeId() + " left the cluster and is stopping", s.nodeId());
        return OK;
    }

    private static int snapshot(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "snapshot --node ADDRESS | --all");
        if (p.has("--node") == p.has("--all")) {
            throw new Args.UsageException("snapshot needs --node ADDRESS or --all");
        }
        final List<String[]> targets = new ArrayList<>();
        if (p.has("--node")) {
            targets.add(new String[] {p.one("--node"), p.one("--node")});
        } else {
            for (Member m : c.client.topology().members()) {
                targets.add(new String[] {Output.name(m.id()), m.address()});
            }
        }
        final Output o = c.out;
        final Output.Table t = new Output.Table();
        final List<Object> json = new ArrayList<>();
        int code = OK;
        for (String[] target : targets) {
            try {
                final RaftCacheAdmin.SnapshotInfo s = c.admin().snapshot(target[1]);
                json.add(map("node", target[0], "snapshotIndex", s.snapshotIndex(), "snapshotBytes", s.snapshotBytes()));
                t.row(target[0], o.terminal() ? "snapshot at index " + s.snapshotIndex() : s.snapshotIndex(),
                        o.terminal() ? Output.bytes(s.snapshotBytes()) : s.snapshotBytes());
            } catch (RaftCacheException e) {
                if (p.has("--node")) {
                    throw e;
                }
                json.add(map("node", target[0], "error", e.getMessage()));
                t.row(target[0], "(error) " + e.getMessage());
                code = UNAVAILABLE;
            }
        }
        if (o.json()) {
            final Map<String, Object> j = obj("snapshot", null);
            j.put("nodes", json);
            o.json(j);
        } else {
            t.print(o.out);
        }
        return code;
    }

    /** A one-line result: a sentence on a terminal, a bare value raw, an object in JSON. */
    private static void report(RaftCacheCli c, String command, Map<String, Object> fields, String sentence,
                               String bare) {
        final Output o = c.out;
        if (o.json()) {
            final Map<String, Object> j = obj(command, null);
            j.putAll(new java.util.TreeMap<>(fields));
            o.json(j);
        } else {
            o.line(o.terminal() ? sentence : bare);
        }
    }

    // endregion

    // region loop

    private static int loop(RaftCacheCli c, Args.Parsed p) {
        args(p, 0, "loop [--key K] [--every D] [--count N]");
        final Loop loop = new Loop(c, p.has("--key") ? p.one("--key") : "raftcache-cli-loop",
                p.has("--every") ? Args.duration("--every", p.one("--every")) : Duration.ofMillis(200),
                p.has("--count") ? Args.number("--count", p.one("--count")) : -1);
        return loop.run();
    }

    /**
     * Writes a counter and reads it back, over and over, one line per operation. Every read
     * must return the last value acknowledged, or one written since whose outcome was unknown.
     */
    static final class Loop {
        private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss.SSS", Locale.ROOT);
        private final RaftCacheCli c;
        private final String key;
        private final Duration every;
        private final long count;
        private volatile boolean stop;
        private final java.util.concurrent.CountDownLatch summarized = new java.util.concurrent.CountDownLatch(1);
        private final java.util.concurrent.atomic.AtomicBoolean summaryPrinted = new java.util.concurrent.atomic.AtomicBoolean();
        private final long started = System.nanoTime();
        // Read by the Ctrl-C hook's thread too.
        private final AtomicLong ops = new AtomicLong();
        private final AtomicLong ok = new AtomicLong();
        private final AtomicLong unavailable = new AtomicLong();
        private final AtomicLong unknown = new AtomicLong();
        private final AtomicLong lost = new AtomicLong();
        private final AtomicLong slowestNanos = new AtomicLong();

        Loop(RaftCacheCli c, String key, Duration every, long count) {
            this.c = c;
            this.key = key;
            this.every = every;
            this.count = count;
        }

        int run() {
            Thread hook = null;
            if (c.installHooks) {
                hook = new Thread(() -> {
                    stop = true;
                    try {
                        summarized.await(3, java.util.concurrent.TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    summary();
                }, "raftcache-cli-loop-summary");
                Runtime.getRuntime().addShutdownHook(hook);
            }
            // Ctrl-C at the prompt: stop after the operation in flight; if that one is stuck, the
            // prompt comes back without it, and the summary is printed now.
            c.onAbandon(this::summary);
            final Output o = c.out;
            if (o.terminal()) {
                o.line(String.format(Locale.ROOT, "%-12s  %-4s  %-18s  %8s  %s", "time", "op", "result", "ms", "leader"));
            }
            // Where to start: after the key's current value, if it holds a counter.
            long acked = 0;
            final Set<Long> maybe = new LinkedHashSet<>();
            try {
                final Optional<Entry> e = c.client.get(key);
                if (e.isPresent()) {
                    acked = Long.parseLong(e.get().text().strip());
                }
            } catch (RaftCacheException | NumberFormatException e) {
                acked = 0;
            }
            long next = acked + 1;
            for (long n = 0; !stopping() && (count < 0 || n < count); n++) {
                // A write of the next value.
                final long value = next++;
                final Outcome wrote = op("put", () -> {
                    final PutResult r = c.client.put(key, Long.toString(value));
                    return r instanceof PutResult.Written w ? "written v=" + w.version() : r.toString();
                });
                if (wrote == Outcome.OK) {
                    acked = value;
                    maybe.clear();
                } else if (wrote == Outcome.UNKNOWN) {
                    maybe.add(value);
                }
                if (stopping() || !RaftCacheCli.sleep(every)) {
                    break;
                }
                // A read: must see the acknowledged value, or a later one whose write's outcome was unknown.
                final long expect = acked;
                final long[] seen = {-1};
                final Outcome read = op("get", () -> {
                    final Optional<Entry> e = c.client.get(key);
                    seen[0] = e.isEmpty() ? 0 : parse(e.get());
                    return e.isEmpty() ? "(nil)" : e.get().text();
                });
                if (read == Outcome.OK && seen[0] != expect) {
                    if (maybe.contains(seen[0])) {
                        acked = seen[0];
                        maybe.clear();
                    } else {
                        lost.incrementAndGet();
                        c.err.println("LOST WRITE: read " + seen[0] + " from " + key + ", but " + expect
                                + " was acknowledged");
                    }
                }
                if (!stopping() && !RaftCacheCli.sleep(every)) {
                    break;
                }
            }
            summary();
            summarized.countDown();
            if (hook != null) {
                try {
                    Runtime.getRuntime().removeShutdownHook(hook);
                } catch (IllegalStateException shuttingDown) {
                    // Ctrl-C: the hook prints nothing more, the summary is out
                }
            }
            return lost.get() > 0 ? NO : unavailable.get() + unknown.get() > 0 && ok.get() == 0 ? UNAVAILABLE : OK;
        }

        /** Ctrl-C: the shutdown hook (one-shot) or an interrupt at the prompt. */
        private boolean stopping() {
            return stop || c.cancelled();
        }

        private static long parse(Entry e) {
            try {
                return Long.parseLong(e.text().strip());
            } catch (NumberFormatException x) {
                return -2;
            }
        }

        private enum Outcome { OK, UNKNOWN, FAILED }

        private interface Op {
            String call();
        }

        private Outcome op(String name, Op call) {
            final int r0 = c.redirects.get();
            final int b0 = c.backoffs.get();
            final long t0 = System.nanoTime();
            String result;
            Outcome outcome = Outcome.FAILED;
            try {
                result = call.call();
                outcome = Outcome.OK;
                ok.incrementAndGet();
            } catch (RaftCacheException e) {
                if (e.kind() == RaftCacheException.Kind.OUTCOME_UNKNOWN) {
                    unknown.incrementAndGet();
                    outcome = Outcome.UNKNOWN;
                    result = "OUTCOME UNKNOWN";
                } else if (e.kind() == RaftCacheException.Kind.CLOSED) {
                    stop = true;
                    result = "closed";
                } else {
                    unavailable.incrementAndGet();
                    result = e.kind().name().toLowerCase(Locale.ROOT).replace('_', ' ');
                }
            }
            ops.incrementAndGet();
            final long nanos = System.nanoTime() - t0;
            slowestNanos.accumulateAndGet(nanos, Math::max);
            final int redirects = c.redirects.get() - r0;
            final int backoffs = c.backoffs.get() - b0;
            final String note = redirects + backoffs == 0 ? "" : "   <- " + (redirects > 0 ? redirects
                    + (redirects == 1 ? " redirect" : " redirects") : "") + (redirects > 0 && backoffs > 0 ? ", " : "")
                    + (backoffs > 0 ? backoffs + (backoffs == 1 ? " backoff" : " backoffs") : "");
            final Output o = c.out;
            final String leader = c.leaderId.isEmpty() ? "?" : Output.name(c.leaderId);
            if (o.json()) {
                final Map<String, Object> j = obj("loop", key);
                j.put("op", name);
                j.put("result", result);
                j.put("ms", nanos / 1e6);
                j.put("leader", leader);
                j.put("redirects", redirects);
                j.put("backoffs", backoffs);
                o.json(j);
            } else {
                o.line(String.format(Locale.ROOT, "%-12s  %-4s  %-18s  %8.1f  %s%s", LocalTime.now().format(CLOCK),
                        name, result, nanos / 1e6, leader, note));
            }
            return outcome;
        }

        private void summary() {
            if (!summaryPrinted.compareAndSet(false, true)) {
                return;
            }
            final String text = String.format(Locale.ROOT, "%,d ops in %s: %,d ok, %,d unavailable, %,d outcome unknown,"
                            + " %,d lost; slowest %s", ops.get(), Output.duration(Duration.ofNanos(System.nanoTime() - started)),
                    ok.get(), unavailable.get(), unknown.get(), lost.get(),
                    Output.duration(Duration.ofNanos(slowestNanos.get())));
            if (c.out.json()) {
                final Map<String, Object> j = obj("loop", key);
                j.put("summary", true);
                j.put("ops", ops.get());
                j.put("ok", ok.get());
                j.put("unavailable", unavailable.get());
                j.put("outcomeUnknown", unknown.get());
                j.put("lost", lost.get());
                j.put("slowestMs", slowestNanos.get() / 1e6);
                c.out.json(j);
            } else {
                c.out.line(text);
            }
            c.out.out.flush();
        }
    }

    // endregion

    // region Helpers

    private static void args(Args.Parsed p, int n, String usage) {
        if (p.positional.size() != n) {
            throw new Args.UsageException(usage);
        }
    }

    private static Map<String, Object> obj(String command, String key) {
        final Map<String, Object> j = new LinkedHashMap<>();
        j.put("command", command);
        if (key != null) {
            j.put("key", key);
        }
        return j;
    }

    private static Map<String, Object> map(Object... kv) {
        final Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    static String utf8(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }

    // endregion
}
