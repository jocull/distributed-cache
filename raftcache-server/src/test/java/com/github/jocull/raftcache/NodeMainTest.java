package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Stage 2 (REMOTE-CLIENT-D §4): the D2 flag surface. Every exit-2 case is a
 * {@link ConfigException} whose message is the usage line, thrown before anything is bound
 * (no sockets, no threads); the test-facing entry point is {@link NodeMain#parse}.
 */
class NodeMainTest {

    private static void assertConfigError(List<String> args) {
        final ConfigException e = assertThrows(ConfigException.class,
                () -> NodeMain.parse(args), "expected a config error for: " + args);
        assertEquals(NodeConfig.USAGE, e.getMessage(), "the exception message is the usage line");
    }

    @Test
    void missingPortIsAConfigError() {
        assertConfigError(List.of("--peers", "127.0.0.1:42902"));
        assertConfigError(List.of());
    }

    @Test
    void unparsableOrOutOfRangePortIsAConfigError() {
        assertConfigError(List.of("--port", "abc"));
        assertConfigError(List.of("--port", "0"));
        assertConfigError(List.of("--port", "65536"));
        assertConfigError(List.of("--port", "-1"));
    }

    @Test
    void missingFlagValueIsAConfigError() {
        assertConfigError(List.of("--port"));
        assertConfigError(List.of("--port", "42901", "--peers"));
        assertConfigError(List.of("--port", "42901", "--id"));
    }

    @Test
    void unknownFlagIsAConfigError() {
        assertConfigError(List.of("--port", "42901", "--bogus", "x"));
    }

    @Test
    void malformedPeerEntriesAreConfigErrors() {
        assertConfigError(List.of("--port", "42901", "--peers", "127.0.0.1"));              // no port
        assertConfigError(List.of("--port", "42901", "--peers", "127.0.0.1:"));             // empty port
        assertConfigError(List.of("--port", "42901", "--peers", ":42902"));                 // no host
        assertConfigError(List.of("--port", "42901", "--peers", "127.0.0.1:0"));            // out of range
        assertConfigError(List.of("--port", "42901", "--peers", "127.0.0.1:70000"));        // out of range
        assertConfigError(List.of("--port", "42901", "--peers", "127.0.0.1:42902,"));       // trailing empty entry
        assertConfigError(List.of("--port", "42901",
                "--peers", "127.0.0.1:42902,,127.0.0.1:42903"));                            // interior empty entry
    }

    @Test
    void blankIdIsAConfigError() {
        assertConfigError(List.of("--port", "42901", "--id", "   "));
    }

    @Test
    void happyPathParsesAllFields() throws ConfigException {
        final NodeConfig config = NodeMain.parse(List.of(
                "--port", "42901",
                "--peers", "127.0.0.1:42902, 127.0.0.1:42903",
                "--id", "alpha"));
        assertEquals("127.0.0.1", config.host());
        assertEquals(42901, config.port());
        assertEquals(List.of(new NodeAddress("127.0.0.1:42902"), new NodeAddress("127.0.0.1:42903")),
                config.peers());
        assertEquals("alpha", config.id());
    }

    @Test
    void idDefaultsToNodePortAndPeersDefaultEmpty() throws ConfigException {
        final NodeConfig config = NodeMain.parse(List.of("--port", "42902"));
        assertEquals("node-42902", config.id());
        assertEquals(List.of(), config.peers());
    }

    @Test
    void selfEntryIsSkipped() throws ConfigException {
        final NodeConfig config = NodeMain.parse(List.of(
                "--port", "42901",
                "--peers", "127.0.0.1:42902,127.0.0.1:42901,127.0.0.1:42903"));
        assertEquals(List.of(new NodeAddress("127.0.0.1:42902"), new NodeAddress("127.0.0.1:42903")),
                config.peers(), "a self-entry is skipped, so no self-dial attempt is made");
    }

    @Test
    void duplicatePeersAreDeDuplicatedFirstOccurrencePreserved() throws ConfigException {
        final NodeConfig config = NodeMain.parse(List.of(
                "--port", "42901",
                "--peers", "127.0.0.1:42903,127.0.0.1:42902,127.0.0.1:42903"));
        assertEquals(List.of(new NodeAddress("127.0.0.1:42903"), new NodeAddress("127.0.0.1:42902")),
                config.peers(), "duplicates are de-duplicated, first occurrence preserved");
    }

    @Test
    void hostDefaultsToLoopbackAndIsOverridable() throws ConfigException {
        assertEquals("127.0.0.1", NodeMain.parse(List.of("--port", "42904")).host(),
                "without --host the bind host defaults to loopback");
        final NodeConfig config = NodeMain.parse(List.of("--port", "42904", "--host", "0.0.0.0"));
        assertEquals("0.0.0.0", config.host(),
                "--host selects the bind host (e.g. 0.0.0.0 so other containers can dial in)");
    }

    @Test
    void addressDefaultsToTheBindAddressAndIsOverridable() throws ConfigException {
        final NodeConfig plain = NodeMain.parse(List.of("--port", "42904"));
        assertEquals(new NodeAddress("127.0.0.1:42904"), plain.address(),
                "without --address the advertised identity defaults to the bind address host:port");
        final NodeConfig bound = NodeMain.parse(List.of("--port", "42904", "--host", "0.0.0.0"));
        assertEquals(new NodeAddress("0.0.0.0:42904"), bound.address(),
                "the default identity follows the bound host");
        final NodeConfig named = NodeMain.parse(List.of("--port", "42904", "--host", "0.0.0.0",
                "--address", "node1:42904"));
        assertEquals(new NodeAddress("node1:42904"), named.address(),
                "--address advertises the identity the node reports (its container name, say)");
        assertEquals("0.0.0.0", named.host(), "the advertised name does not change the bind host");
    }

    @Test
    void addressOnAForeignPortIsAConfigError() {
        assertConfigError(List.of("--port", "42904", "--address", "node1:42905"));
        assertConfigError(List.of("--port", "42904", "--address", "node1:42906"));
    }

    @Test
    void malformedAddressIsAConfigError() {
        assertConfigError(List.of("--port", "42904", "--address", "node1"));       // no port
        assertConfigError(List.of("--port", "42904", "--address", ":42904"));     // no host
        assertConfigError(List.of("--port", "42904", "--address", "node1:"));     // empty port
        assertConfigError(List.of("--port", "42904", "--address", "node1:port")); // non-numeric port
    }

    @Test
    void flagsAcceptAnyOrder() throws ConfigException {
        final NodeConfig config = NodeMain.parse(List.of("--id", "beta", "--port", "42903"));
        assertEquals(42903, config.port());
        assertEquals("beta", config.id());
    }
}
