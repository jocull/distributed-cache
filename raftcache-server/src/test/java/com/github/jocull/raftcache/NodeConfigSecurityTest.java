package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.raft.middleware.TransportSecurity;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeConfigSecurityTest {

    @Test
    void defaultsArePlaintextNoPassword() throws Exception {
        final NodeConfig config = NodeMain.parse(List.of("--port", "42901"));
        assertEquals(TransportSecurity.plaintext(), config.transportSecurity());
    }

    @Test
    void tlsAndPasswordFlagsParse() throws Exception {
        final NodeConfig config = NodeMain.parse(List.of(
                "--port", "42901", "--tls", "true", "--password", "s3cret"));
        assertTrue(config.transportSecurity().tlsEnabled());
        assertEquals("s3cret", config.transportSecurity().password());
        assertEquals(null, config.transportSecurity().keystorePath());
    }

    @Test
    void keystoreFlagsRequireTls() {
        assertThrows(ConfigException.class,
                () -> NodeMain.parse(List.of("--port", "42901", "--keystore", "/tmp/ks.jks")));
        assertThrows(ConfigException.class,
                () -> NodeMain.parse(List.of("--port", "42901", "--tls", "yes")));
    }

    @Test
    void passwordOnlyIsAllowed() throws Exception {
        final NodeConfig config = NodeMain.parse(List.of("--port", "42901", "--password", "pw"));
        assertFalse(config.transportSecurity().tlsEnabled());
        assertEquals("pw", config.transportSecurity().password());
    }
}
