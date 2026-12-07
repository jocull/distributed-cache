package com.github.jocull.raftcache;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The REPL's line reader for a real terminal (design §3, REPL quality of life): puts
 * stdin in raw mode with {@code stty} (the only no-dependency way to leave cooked mode —
 * the build is offline and the local Maven repo has no JLine/readline artifact) and
 * feeds every byte to a {@link LineEditor}, so the operator gets arrow-key editing and
 * in-session ↑/↓ history. Rendered input goes to the real stdout; the REPL's result
 * lines go wherever its {@code PrintStream} points.
 *
 * <p>The raw-mode apply string ends in {@code onlcr opost} because {@code stty raw}
 * turns the <em>output</em> side off as well: without that, a bare {@code \n} in a
 * multi-line result is no longer translated to {@code \r\n} by the kernel, and the
 * result staircases on the operator's screen. See {@link #open} for the full story.
 *
 * <p>Terminal state is captured ({@code stty -g}) <em>before</em> anything is changed,
 * restored on {@link #close()}, and again in a shutdown hook so a SIGTERM from another
 * pane cannot leave the operator's terminal raw. If raw mode cannot be established (no
 * {@code stty}, stdin not a TTY, …) {@link #open} throws and the caller falls back to
 * the line-buffered reader — so this reader only ever runs where it is guaranteed to
 * work.
 */
final class TerminalLineReader implements LineReader {

    private final LineEditor editor;
    private final String savedStty;
    private volatile boolean closed;

    private TerminalLineReader(LineEditor editor, String savedStty) {
        this.editor = editor;
        this.savedStty = savedStty;
    }

    /**
     * Puts stdin in raw mode and returns a reader; throws when that is impossible (the
     * capture step fails first, so no terminal state is ever left changed on failure).
     */
    static TerminalLineReader open(String prompt) throws IOException {
        final String saved = sttySave();
        try {
            // raw (with it: -icanon -echo -isig) is what lets the editor receive Ctrl-C as
            // the byte 0x03 instead of a SIGINT. But `stty raw` also turns the OUTPUT
            // side off (-opost), so the kernel stops translating a bare \n into \r\n and
            // every multi-line REPL result (HELP, INFO, …) staircases on a live terminal:
            // each line starts where the previous one ended, and the next prompt lands
            // mid-line. Re-enable output post-processing with just the one translation we
            // need. `opost` must be listed explicitly — GNU stty (9.7, verified here) sets
            // the onlcr bit but leaves -opost alone, where onlcr by itself is inert.
            // Consequence: the editor's own \r\n goes out as a harmless \r\r\n, and any
            // bare \n the REPL writes (result lines) becomes the \r\n the terminal wants.
            sttyApply("raw -echo onlcr opost");
            final int columns = sttyColumns();
            final TerminalLineReader reader = new TerminalLineReader(new LineEditor(prompt, columns), saved);
            // If the JVM dies before the REPL's finally-block (a SIGTERM from another
            // pane), the hook still puts the operator's terminal back.
            Runtime.getRuntime().addShutdownHook(new Thread(reader::restore, "raftcache-cli-stty-restore"));
            return reader;
        } catch (IOException e) {
            sttyRestore(saved); // best effort
            throw e;
        }
    }

    @Override
    public String readLine() throws IOException {
        if (closed) {
            throw new IOException("the terminal line reader is closed");
        }
        final StringBuilder pending = new StringBuilder();
        // Show the prompt before reading a single byte: the editor re-draws only on a
        // keystroke, so without this the operator sees a bare cursor on a blank line after
        // each result — the prompt (and that the REPL is waiting) appears only once the
        // first character is typed, and Enter on the empty line prints nothing at all.
        // Rendering now leaves the cursor right after a visible prompt.
        editor.render(pending);
        write(pending);
        pending.setLength(0);
        while (true) {
            final int b = System.in.read();
            if (b < 0) {
                editor.endLine(pending); // the cursor may sit mid-line: end the line first
                pending.append("\r\n");
                write(pending);
                return null; // the input side is gone: end the session
            }
            final LineEditor.Outcome outcome = editor.feed(b, pending);
            write(pending);
            pending.setLength(0);
            switch (outcome) {
                case SUBMITTED:
                    return editor.takeLine();
                case EXIT:
                    return null; // Ctrl-D on an empty line
                default:
                    break; // CONTINUE: wait for the next byte
            }
        }
    }

    @Override
    public void close() {
        restore();
    }

    private void restore() {
        if (closed) {
            return;
        }
        closed = true;
        sttyRestore(savedStty);
    }

    private static void write(StringBuilder text) {
        System.out.print(text);
        System.out.flush();
    }

    // -----------------------------------------------------------------------
    // stty — the only no-dependency way in and out of raw mode
    // -----------------------------------------------------------------------

    /**
     * Starts an {@code stty} command. stdin is explicitly inherited:
     * {@link ProcessBuilder} connects the child's fd 0 to a pipe by default, and
     * {@code stty} acts on its own stdin — so without {@code INHERIT} it fails with
     * ENOTTY ("Inappropriate ioctl for device") even though the JVM's stdin is a TTY.
     */
    private static Process startStty(String... command) throws IOException {
        return new ProcessBuilder(command)
                .redirectInput(ProcessBuilder.Redirect.INHERIT)
                .redirectErrorStream(true)
                .start();
    }

    /** {@code stty -g}: capture the current terminal state; fails when stdin is not a TTY. */
    private static String sttySave() throws IOException {
        final Process p = startStty("stty", "-g");
        final String output = readAll(p.getInputStream());
        final int exit = waitFor(p);
        if (exit != 0) {
            throw new IOException("stty -g failed (exit " + exit + "): " + output.trim());
        }
        return output.trim();
    }

    /**
     * {@code stty <args>}: apply a terminal state; non-zero exit is an IOException.
     * The settings are split into one argument each — stty takes each setting as a
     * separate argv element ({@code stty raw -echo}, not {@code stty "raw -echo"}),
     * and word-splitting the {@code stty -g} output restores it just the same.
     */
    private static void sttyApply(String args) throws IOException {
        final String[] settings = args.trim().split("\\s+");
        final List<String> command = new ArrayList<>(1 + settings.length);
        command.add("stty");
        command.addAll(Arrays.asList(settings));
        final Process p = startStty(command.toArray(new String[0]));
        final String output = readAll(p.getInputStream());
        final int exit = waitFor(p);
        if (exit != 0) {
            throw new IOException("stty " + args + " failed (exit " + exit + "): " + output.trim());
        }
    }

    private static void sttyRestore(String saved) {
        try {
            sttyApply(saved);
        } catch (IOException e) {
            // Best effort: the terminal is already restored, or the tty is gone entirely.
            // Nothing else to do — and this path also serves the shutdown hook.
        }
    }

    /** The terminal's column count via {@code stty size} (best effort; 0 = unknown). */
    private static int sttyColumns() {
        try {
            final Process p = startStty("stty", "size");
            final String output = readAll(p.getInputStream());
            if (waitFor(p) != 0) {
                return 0;
            }
            final String[] fields = output.trim().split("\\s+");
            return fields.length == 2 ? Integer.parseInt(fields[1]) : 0;
        } catch (IOException | NumberFormatException e) {
            return 0;
        }
    }

    private static int waitFor(Process p) throws IOException {
        try {
            return p.waitFor();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            p.destroyForcibly();
            throw new IOException("waiting for stty was interrupted", e);
        }
    }

    private static String readAll(InputStream in) throws IOException {
        return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
}
