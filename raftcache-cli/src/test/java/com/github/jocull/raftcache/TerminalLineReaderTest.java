package com.github.jocull.raftcache;

import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The one thing that is assertable about the terminal reader without a terminal: when
 * stdin is not a TTY, the raw-mode setup must fail <em>cleanly</em> (an IOException,
 * nothing left changed) — that is exactly the REPL's fallback condition.
 */
final class TerminalLineReaderTest {

    @Test
    void openFailsWithoutATty() {
        assumeTrue(System.console() == null,
                "stdin is a TTY in this environment; the fallback path cannot be asserted here");
        assertThrows(IOException.class, () -> TerminalLineReader.open("x> "));
    }
}
