package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Immutable, parsed configuration for a single {@link NodeMain} instance
 * (REMOTE-CLIENT-D §2 D2).
 *
 * <p>Surface:
 * <pre>
 * NodeMain --port &lt;port&gt; [--peers &lt;host:port[,host:port...]&gt;] [--id &lt;name&gt;]
 * </pre>
 *
 * <p>Parse rules (a violation is a {@link ConfigException} — exit 2, usage line on
 * stderr, before anything is bound):
 * <ul>
 *   <li>{@code --port} integer 1–65535; <b>required</b>.</li>
 *   <li>{@code --peers} comma-separated {@code host:port} list; each entry must parse as
 *       {@code host:port} (the same shape check {@code SocketChannelMiddleware.openChannel}
 *       applies to dial targets). A self-entry (an entry equal to this node's own wire
 *       address) is <b>skipped with a WARN log</b>; duplicates are de-duplicated (first
 *       occurrence preserved).</li>
 *   <li>{@code --id} node id; defaults to {@code node-<port>}; non-blank required when given.</li>
 *   <li>Unknown flag, missing value, or unparsable number → {@link ConfigException}.</li>
 * </ul>
 *
 * <p>{@code host()} defaults to {@link #DEFAULT_HOST} — D2 has no {@code --host} flag, and
 * {@link NodeMain} wires {@code new SocketChannelMiddleware(host, port)} in phase 1.
 */
public final class NodeConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(NodeConfig.class);

    /** Loopback default host: D2 exposes no {@code --host} flag, so a node binds here. */
    public static final String DEFAULT_HOST = "127.0.0.1";

    /** The exit-2 usage line — the message of every {@link ConfigException}. */
    public static final String USAGE =
            "usage: NodeMain --port <1..65535> [--peers <host:port[,host:port...]>] [--id <name>]";

    private final String host;
    private final int port;
    private final List<NodeAddress> peers;
    private final String id;

    NodeConfig(String host, int port, List<NodeAddress> peers, String id) {
        this.host = host;
        this.port = port;
        this.peers = peers;
        this.id = id;
    }

    /** This node's bound wire address (host:port) — what remote nodes dial. */
    public String host() {
        return host;
    }

    /** The bound TCP port (1–65535). */
    public int port() {
        return port;
    }

    /**
     * The distinct, self-excluded peer addresses to dial at bootstrap, in first-occurrence
     * order. Never contains this node's own wire address; empty when no peers were given.
     */
    public List<NodeAddress> peers() {
        return peers;
    }

    /** The node id (default {@code node-<port>}). Non-blank. */
    public String id() {
        return id;
    }

    /**
     * Parses the D2 flag surface into an immutable {@link NodeConfig}.
     *
     * @throws ConfigException (message = {@link #USAGE}) on any config error — before any
     *                         socket is bound or thread started
     */
    public static NodeConfig parse(List<String> args) throws ConfigException {
        String portRaw = null;
        String peersRaw = null;
        String idRaw = null;

        final List<String> argv = List.copyOf(args);
        for (int i = 0; i < argv.size(); i++) {
            final String flag = argv.get(i);
            if (!flag.startsWith("--")) {
                throw new ConfigException(USAGE); // positional argument = unknown flag
            }
            if (i + 1 >= argv.size()) {
                throw new ConfigException(USAGE); // flag with no value
            }
            final String value = argv.get(i + 1);
            if (value.isBlank()) {
                throw new ConfigException(USAGE);
            }
            i++; // consume the value
            switch (flag) {
                case "--port":
                    portRaw = value;
                    break;
                case "--peers":
                    peersRaw = value;
                    break;
                case "--id":
                    idRaw = value;
                    break;
                default:
                    throw new ConfigException(USAGE);
            }
        }

        if (portRaw == null) {
            throw new ConfigException(USAGE); // --port is required
        }
        final int port;
        try {
            port = Integer.parseInt(portRaw);
        } catch (NumberFormatException e) {
            throw new ConfigException(USAGE);
        }
        if (port < 1 || port > 65535) {
            throw new ConfigException(USAGE);
        }

        final List<NodeAddress> peers = peersRaw == null
                ? List.of()
                : parsePeers(peersRaw, port);

        final String id;
        if (idRaw == null) {
            id = "node-" + port;
        } else {
            if (idRaw.isBlank()) {
                throw new ConfigException(USAGE);
            }
            id = idRaw.trim();
        }

        return new NodeConfig(DEFAULT_HOST, port, peers, id);
    }

    /**
     * Splits a {@code --peers} value on commas, validates each entry as {@code host:port}
     * (the {@code openChannel} shape check), skips a self-entry (an entry on this node's
     * own {@code --port}) with a WARN, and de-dupes (first occurrence preserved).
     * Empty entries are a config error.
     */
    private static List<NodeAddress> parsePeers(String peersRaw, int ownPort)
            throws ConfigException {
        final Set<String> seen = new LinkedHashSet<>();
        final List<NodeAddress> peers = new ArrayList<>();
        // limit -1 keeps trailing empty entries ("a," -> ["a", ""]) so the
        // empty-entry check below fires; a plain split(",") would drop them.
        for (String entry : peersRaw.split(",", -1)) {
            final String trimmed = entry.trim();
            if (trimmed.isEmpty()) {
                throw new ConfigException(USAGE);
            }
            final int sep = trimmed.lastIndexOf(':');
            if (sep <= 0) {
                throw new ConfigException(USAGE); // no host, or no ':' at all
            }
            final String portStr = trimmed.substring(sep + 1);
            final int port;
            try {
                port = Integer.parseInt(portStr);
            } catch (NumberFormatException e) {
                throw new ConfigException(USAGE);
            }
            if (port < 1 || port > 65535) {
                throw new ConfigException(USAGE);
            }
            if (port == ownPort) {
                LOGGER.warn("Skipping self-entry {} in --peers (it is this node's own --port)", trimmed);
                continue;
            }
            if (seen.add(trimmed)) {
                peers.add(new NodeAddress(trimmed));
            }
        }
        return List.copyOf(peers);
    }

    @Override
    public String toString() {
        return "NodeConfig{host=" + host + ", port=" + port + ", peers=" + peers + ", id=" + id + '}';
    }
}
