package com.github.jocull.raftcache;

import java.io.IOException;

/**
 * The REPL's input seam: one line at a time from the operator. A {@code null} line ends
 * the session (EOF on piped stdin, or Ctrl-D on an empty terminal line); {@code QUIT}/{@code EXIT}
 * is handled by the REPL itself, not by the reader.
 *
 * <p>Two implementations: {@code TerminalLineReader} (raw mode + arrow-key editing +
 * history, a real TTY only) and the line-buffered {@code BufferedReader} adapter the
 * REPL always had — used for piped stdin and the public test API.
 */
interface LineReader {
    /**
     * Reads the next line, editing it on the terminal if this is the terminal reader.
     *
     * @return the submitted line, or {@code null} to end the session
     */
    String readLine() throws IOException;

    /** Releases whatever the reader holds (terminal state for the terminal reader); idempotent. */
    void close();
}
