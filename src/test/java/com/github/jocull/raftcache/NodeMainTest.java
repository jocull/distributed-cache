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
    void flagsAcceptAnyOrder() throws ConfigException {
        final NodeConfig config = NodeMain.parse(List.of("--id", "beta", "--port", "42903"));
        assertEquals(42903, config.port());
        assertEquals("beta", config.id());
    }
}
