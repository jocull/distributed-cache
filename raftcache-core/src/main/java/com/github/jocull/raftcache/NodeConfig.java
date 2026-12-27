package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.raft.middleware.TransportSecurity;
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
 * NodeMain --port &lt;port&gt; [--host &lt;host&gt;] [--address &lt;host:port&gt;]
 *          [--peers &lt;host:port[,host:port...]&gt;] [--id &lt;name&gt;]
 *          [--tls &lt;true|false&gt;] [--password &lt;password&gt;]
 *          [--keystore &lt;path&gt;] [--keystore-password &lt;password&gt;]
 * </pre>
 *
 * <p>{@code --tls} (default {@code false}) serves TLS with a generated self-signed
 * certificate unless {@code --keystore} names a JKS/PKCS12 keystore; dials use TLS
 * too. {@code --password} is the static password peers and clients must present in
 * the handshake; it may be set without TLS (checked in the handshake only).
 * {@code --keystore*} without {@code --tls true} is a config error.
 *
 * <p>Parse rules (a violation is a {@link ConfigException} — exit 2, usage line on
 * stderr, before anything is bound):
 * <ul>
 *   <li>{@code --port} integer 1–65535; <b>required</b>.</li>
 *   <li>{@code --host} bind host; defaults to {@link #DEFAULT_HOST} (loopback) when absent.
 *       The bound host is where the node LISTENS — a node that must be reached from another
 *       machine (e.g. another container) binds {@code 0.0.0.0}.</li>
 *   <li>{@code --address} the node's <em>advertised identity</em> (what it reports in
 *       handshakes, topology views and leader hints); defaults to the bind address
 *       {@code <host>:<port>}. It must be {@code host:port} on this node's own
 *       {@code --port}. A node addressed by a name its bind host cannot be (its container
 *       name, a public hostname) advertises that: {@code --address node1:9101}.</li>
 *   <li>{@code --peers} comma-separated {@code host:port} list; each entry must parse as
 *       {@code host:port} (the same shape check {@code SocketChannelMiddleware.openChannel}
 *       applies to dial targets). A self-entry (an entry equal to this node's own wire
 *       address) is <b>skipped with a WARN log</b>; duplicates are de-duplicated (first
 *       occurrence preserved).</li>
 *   <li>{@code --id} node id; defaults to {@code node-<port>}; non-blank required when given.</li>
 *   <li>Unknown flag, missing value, or unparsable number → {@link ConfigException}.</li>
 * </ul>
 *
 * <p>{@code host()} defaults to {@link #DEFAULT_HOST} when {@code --host} is not given, and
 * {@link NodeMain} wires {@code new SocketChannelMiddleware(host, port)} in phase 1;
 * {@code address()} defaults to the bind address and is what
 * {@link NodeMain} registers the node under in phase 2.
 */
public final class NodeConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(NodeConfig.class);

    /** Loopback default: the bind host when {@code --host} is not given. */
    public static final String DEFAULT_HOST = "127.0.0.1";

    /** The exit-2 usage line — the message of every {@link ConfigException}. */
    public static final String USAGE =
            "usage: NodeMain --port <1..65535> [--host <host>] [--address <host:port>] "
                    + "[--peers <host:port[,host:port...]>] [--id <name>] "
                    + "[--tls <true|false>] [--password <password>] "
                    + "[--keystore <path>] [--keystore-password <password>]";

    private final String host;
    private final int port;
    private final NodeAddress address;
    private final List<NodeAddress> peers;
    private final String id;
    private final TransportSecurity transportSecurity;

    NodeConfig(String host, int port, NodeAddress address, List<NodeAddress> peers, String id) {
        this(host, port, address, peers, id, TransportSecurity.plaintext());
    }

    NodeConfig(String host, int port, NodeAddress address, List<NodeAddress> peers, String id,
               TransportSecurity transportSecurity) {
        this.host = host;
        this.port = port;
        this.address = address;
        this.peers = peers;
        this.id = id;
        this.transportSecurity = transportSecurity;
    }

    /** This node's bind host — where it listens (dialable only from the listener's own vantage). */
    public String host() {
        return host;
    }

    /** The bound TCP port (1–65535). */
    public int port() {
        return port;
    }

    /**
     * This node's advertised identity (its handshake identity — what it reports in topology
     * views and leader hints): defaults to the bind address {@code host():port()}, or the
     * {@code --address} value. Always on this node's own {@link #port()}.
     */
    public NodeAddress address() {
        return address;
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

    /** Transport security for this node's listener and peer dials (never logs passwords). */
    public TransportSecurity transportSecurity() {
        return transportSecurity;
    }

    /**
     * Parses the D2 flag surface into an immutable {@link NodeConfig}.
     *
     * @throws ConfigException (message = {@link #USAGE}) on any config error — before any
     *                         socket is bound or thread started
     */
    public static NodeConfig parse(List<String> args) throws ConfigException {
        String portRaw = null;
        String hostRaw = null;
        String addressRaw = null;
        String peersRaw = null;
        String idRaw = null;
        String tlsRaw = null;
        String passwordRaw = null;
        String keystoreRaw = null;
        String keystorePasswordRaw = null;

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
                case "--host":
                    hostRaw = value;
                    break;
                case "--address":
                    addressRaw = value;
                    break;
                case "--peers":
                    peersRaw = value;
                    break;
                case "--id":
                    idRaw = value;
                    break;
                case "--tls":
                    tlsRaw = value;
                    break;
                case "--password":
                    passwordRaw = value;
                    break;
                case "--keystore":
                    keystoreRaw = value;
                    break;
                case "--keystore-password":
                    keystorePasswordRaw = value;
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

        final String host = hostRaw == null ? DEFAULT_HOST : hostRaw;

        // Advertised identity: --address when given, else the bind address host:port.
        // It must be host:port on this node's own --port (the node only listens there),
        // so an un-dialable or mis-routed identity is rejected at config time.
        final NodeAddress address;
        if (addressRaw == null) {
            address = new NodeAddress(host + ":" + port);
        } else {
            address = parseAddress(addressRaw, port);
        }

        final boolean tls;
        if (tlsRaw == null) {
            tls = false;
        } else if (tlsRaw.equalsIgnoreCase("true")) {
            tls = true;
        } else if (tlsRaw.equalsIgnoreCase("false")) {
            tls = false;
        } else {
            throw new ConfigException(USAGE);
        }
        if ((keystoreRaw != null || keystorePasswordRaw != null) && !tls) {
            throw new ConfigException(USAGE); // keystore flags only make sense with TLS
        }
        final TransportSecurity transportSecurity = new TransportSecurity(
                tls, passwordRaw, keystoreRaw, keystorePasswordRaw);

        return new NodeConfig(host, port, address, peers, id, transportSecurity);
    }

    /**
     * Validates a {@code --address} value as {@code host:port} with the port equal to this
     * node's own {@code --port} (the identity must be reachable on the port the node binds)
     * and returns it as a {@link NodeAddress}.
     */
    private static NodeAddress parseAddress(String addressRaw, int ownPort)
            throws ConfigException {
        final String trimmed = addressRaw.trim();
        final int sep = trimmed.lastIndexOf(':');
        if (sep <= 0 || sep == trimmed.length() - 1) {
            throw new ConfigException(USAGE); // no host, no port, or both
        }
        final String hostPart = trimmed.substring(0, sep).trim();
        final String portPart = trimmed.substring(sep + 1).trim();
        if (hostPart.isEmpty() || portPart.isEmpty()) {
            throw new ConfigException(USAGE);
        }
        final int advertisedPort;
        try {
            advertisedPort = Integer.parseInt(portPart);
        } catch (NumberFormatException e) {
            throw new ConfigException(USAGE);
        }
        if (advertisedPort != ownPort) {
            throw new ConfigException(USAGE); // identity must be reachable on --port
        }
        return new NodeAddress(hostPart + ":" + ownPort);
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
