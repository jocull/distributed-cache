package com.github.jocull.raftcache.client.cli;

import com.github.jocull.raftcache.client.Member;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.PrintStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tab completion and the history file; the editing itself is JLine's. */
class LineEditorTest {
    private final LineEditor.CommandCompleter completer = new LineEditor.CommandCompleter(() -> List.of(
            new Member("n1#1", "n1:7001", true), new Member("n2#3", "n2:7001", true)));

    @Test
    void completesCommandsThenOptionsThenMembers() {
        final List<String> commands = completer.complete(List.of("tr"), 0);
        assertTrue(commands.containsAll(List.of("get", "put", "set", "transfer-leadership", "help", "quit")), commands.toString());

        assertEquals(List.of("--digest", "--node"), completer.complete(List.of("status", "--"), 1));
        assertEquals(List.of("n1:7001", "n2:7001"), completer.complete(List.of("status", "--node", ""), 2));
        assertEquals(List.of("n1", "n2"), completer.complete(List.of("transfer-leadership", ""), 1));
        assertEquals(List.of("n1", "n2"), completer.complete(List.of("remove", "n"), 1));
        assertTrue(completer.complete(List.of("help", ""), 1).contains("set-limits"));

        assertEquals(List.of(), completer.complete(List.of("get", ""), 1)); // keys aren't listed
        assertEquals(List.of(), completer.complete(List.of("nonsense", "--"), 1));
    }

    @Test
    void historyFileComesFromTheEnvironment() {
        assertNull(cli(Map.of("RAFTCACHE_CLI_HISTFILE", "")).historyFile());
        assertNull(cli(Map.of("RAFTCACHE_CLI_HISTFILE", "/dev/null")).historyFile());
        assertEquals(Path.of("/tmp/h"), cli(Map.of("RAFTCACHE_CLI_HISTFILE", "/tmp/h")).historyFile());
        assertEquals(Path.of(System.getProperty("user.home"), ".raftcache_cli_history"), cli(Map.of()).historyFile());
    }

    private static RaftCacheCli cli(Map<String, String> env) {
        final PrintStream nowhere = new PrintStream(OutputStream.nullOutputStream(), true, StandardCharsets.UTF_8);
        return new RaftCacheCli(env, new ByteArrayInputStream(new byte[0]), nowhere, nowhere, false, false, false);
    }
}
