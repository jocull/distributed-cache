package com.github.jocull.raftcache;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * The REPL's line editor (design §3, REPL quality of life): a pure state machine that
 * turns a raw input byte stream into submitted lines, with the keybindings an
 * interactive CLI is expected to have —
 *
 * <ul>
 *   <li>arrows ({@code ESC [ A..D} and the SS3 form {@code ESC O A..D}, parameters
 *       ignored so a terminal's {@code 1;5C} spelling works) move the cursor or walk
 *       the history; Home/End ({@code ESC [ H/F}) and Ctrl-A / Ctrl-E jump the line;</li>
 *   <li>backspace/DEL delete, Ctrl-U kills to the start, Ctrl-W kills a word, Ctrl-K
 *       kills to the end, Ctrl-Y yanks the newest kill (a small ring, newest first);</li>
 *   <li>Ctrl-C clears the line (redis-cli parity — in raw mode it arrives as a byte and
 *       no longer SIGINT-kills the JVM); Ctrl-D on an empty line ends the session,
 *       elsewhere it deletes the character under the cursor; Ctrl-L redraws.</li>
 * </ul>
 *
 * <p>History is <em>in-session</em> (real redis-cli does not persist either): non-empty
 * lines only, no consecutive duplicates. Up walks older, wrapping from the oldest back to
 * the newest; down walks newer and past the newest returns to a blank line — an edited
 * line walked away from is not restored.
 *
 * <p>No I/O of its own: {@link #feed} accepts raw bytes and appends its redraws to the
 * given output. A redraw undoes the previous draw exactly (its physical lines are
 * erased, wrapped ones included), re-draws the <em>whole</em> prompt+line, and then
 * parks the terminal cursor at the edit point (CUU/CUD + an absolute column) — so the
 * text right of the cursor stays visible while the cursor moves, instead of vanishing
 * and "coming back" when it crossed (the live-terminal defect this used to have). That
 * arithmetic needs the terminal's width, passed at construction (each character is
 * assumed one column — the CLI lines are ASCII in practice); without a width the editor
 * degrades to a single-line clear and a draw up to the cursor. Feeding a byte stream is
 * also exactly how the tests exercise it without a terminal.
 */
final class LineEditor {
    /** The outcome of a batch of {@link #feed} calls. */
    enum Outcome {
        CONTINUE, SUBMITTED, EXIT
    }

    private static final int KILL_RING_CAP = 20;
    private static final char REPLACEMENT = '\uFFFD';

    private final String prompt;
    private final int width; // terminal columns; <= 0 means "single line, no wrap clearing"

    private final StringBuilder line = new StringBuilder();
    private int cursor;

    private final List<String> history = new ArrayList<>(); // oldest → newest
    private int historyIndex = -1; // -1 = the current (blank or edited) line

    private final ArrayDeque<String> kills = new ArrayDeque<>(); // newest first

    // escape-sequence parse state: 0 none, 1 saw ESC, 2 saw ESC [ (CSI), 3 saw ESC O (SS3)
    private int stage = 0;

    // incremental UTF-8 decode state
    private int utfNeed = 0;
    private int utfValue = 0;

    private String submitted;

    // the previous draw on screen (width > 0 only): that one exists, its logical length
    // (prompt + line), and where the terminal cursor sits within it — the geometry the
    // next redraw needs to undo, and the endLine() target when the REPL ends the line
    private boolean hasPrev = false;
    private int prevLen = 0;
    private int prevCursorOffset = 0;

    LineEditor(String prompt) {
        this(prompt, 0);
    }

    LineEditor(String prompt, int width) {
        this.prompt = prompt;
        this.width = width;
    }

    /** Feeds one raw input byte (0-255); the batch's outcome. */
    Outcome feed(int b, Appendable out) {
        if (utfNeed > 0) {
            if ((b & 0xC0) == 0x80) {
                utfValue = (utfValue << 6) | (b & 0x3F);
                if (--utfNeed == 0) {
                    acceptCodePoint(utfValue, out);
                }
                return Outcome.CONTINUE;
            }
            utfNeed = 0; // not a continuation: the pending sequence is dead; fall through with this byte
        }

        if (stage != 0) {
            if (!handleEscape(b, out)) {
                stage = 0; // the sequence just closed: this byte was its terminator, already handled
            }
            return Outcome.CONTINUE; // a byte in a sequence is never reprocessed as input
        }

        if (b == 0x1B) {
            stage = 1;
            return Outcome.CONTINUE;
        }

        if (b < 0x20 || b == 0x7F) {
            switch (b) {
                case 0x01: // Ctrl-A: start of line
                    cursor = 0;
                    break;
                case 0x03: // Ctrl-C: clear the line (redis-cli parity) — not an exit
                    line.setLength(0);
                    cursor = 0;
                    historyIndex = -1;
                    break;
                case 0x04: // Ctrl-D: EOF on an empty line, else delete the character under the cursor
                    if (line.length() == 0) {
                        endLine(out);
                        newline(out);
                        return Outcome.EXIT;
                    }
                    if (cursor < line.length()) {
                        line.deleteCharAt(cursor);
                    }
                    break;
                case 0x05: // Ctrl-E: end of line
                    cursor = line.length();
                    break;
                case 0x08: // backspace
                case 0x7F: // DEL
                    if (cursor > 0) {
                        line.deleteCharAt(cursor - 1);
                        cursor--;
                    }
                    break;
                case 0x0B: // Ctrl-K: kill to end of line
                    if (cursor < line.length()) {
                        kill(line.substring(cursor));
                        line.delete(cursor, line.length());
                    }
                    break;
                case 0x0C: // Ctrl-L: redraw
                    break;
                case 0x0D: // CR
                case 0x0A: // LF
                    return submit(out);
                case 0x15: // Ctrl-U: kill to start of line
                    if (cursor > 0) {
                        kill(line.substring(0, cursor));
                        line.delete(0, cursor);
                        cursor = 0;
                    }
                    break;
                case 0x17: { // Ctrl-W: kill the word (and preceding blanks) before the cursor
                    int start = killWordBefore();
                    if (start < cursor) {
                        kill(line.substring(start, cursor));
                        line.delete(start, cursor);
                        cursor = start;
                    }
                    break;
                }
                case 0x19: // Ctrl-Y: yank the newest kill
                    if (!kills.isEmpty()) {
                        final String text = kills.removeFirst();
                        line.insert(cursor, text);
                        cursor += text.length();
                    }
                    break;
                default:
                    break; // any other control character: no action
            }
            redraw(out);
            return Outcome.CONTINUE;
        }

        if (b >= 0x80) {
            if ((b & 0xE0) == 0xC0) {
                utfValue = b & 0x1F;
                utfNeed = 1;
            } else if ((b & 0xF0) == 0xE0) {
                utfValue = b & 0x0F;
                utfNeed = 2;
            } else if ((b & 0xF8) == 0xF0) {
                utfValue = b & 0x07;
                utfNeed = 3;
            } else {
                acceptCodePoint(0xFFFD, out); // stray continuation or 0xF8+: malformed
            }
            return Outcome.CONTINUE;
        }

        acceptCodePoint(b, out);
        return Outcome.CONTINUE;
    }

    /** Feeds a whole UTF-8 text (tests and helpers); stops early on SUBMITTED/EXIT. */
    Outcome feed(String text, Appendable out) {
        for (final byte b : text.getBytes(StandardCharsets.UTF_8)) {
            final Outcome outcome = feed(b & 0xFF, out);
            if (outcome != Outcome.CONTINUE) {
                return outcome;
            }
        }
        return Outcome.CONTINUE;
    }

    /** The line of the most recent SUBMITTED outcome; {@code null} until one occurs. */
    String takeLine() {
        final String text = submitted;
        submitted = null;
        return text;
    }

    /** The editor's current line (test inspection). */
    String line() {
        return line.toString();
    }

    /** The editor's cursor position (test inspection). */
    int cursor() {
        return cursor;
    }

    /** The in-session history size (test inspection). */
    int historySize() {
        return history.size();
    }

    // -----------------------------------------------------------------------
    // Escape sequences
    // -----------------------------------------------------------------------

    /** Handles one byte of an in-flight escape sequence; true while the sequence is still open. */
    private boolean handleEscape(int b, Appendable out) {
        switch (stage) {
            case 1:
                if (b == '[') {
                    stage = 2;
                    return true;
                }
                if (b == 'O') {
                    stage = 3;
                    return true;
                }
                return false; // ESC + anything else (an alt key): no action
            case 2: // CSI: skip digits/intermediates ('0'-'?', and non-ASCII), act on the terminator
                if (b >= 0x30 && b <= 0x3F) {
                    return true;
                }
                if ((b & 0x80) != 0) {
                    return true;
                }
                csi(b, out);
                return false;
            default: // stage 3: SS3
                switch (b) {
                    case 'A': historyUp(out); break;
                    case 'B': historyDown(out); break;
                    case 'C': cursor = Math.min(cursor + 1, line.length()); break;
                    case 'D': cursor = Math.max(cursor - 1, 0); break;
                    default: return false;
                }
                redraw(out);
                return false;
        }
    }

    /** A finished CSI sequence (parameters were skipped on the way): only the editing ones act. */
    private void csi(int terminator, Appendable out) {
        boolean acted = false;
        switch (terminator) {
            case 'A': historyUp(out); acted = true; break;
            case 'B': historyDown(out); acted = true; break;
            case 'C': cursor = Math.min(cursor + 1, line.length()); acted = true; break;
            case 'D': cursor = Math.max(cursor - 1, 0); acted = true; break;
            case 'H': cursor = 0; acted = true; break; // Home
            case 'F': cursor = line.length(); acted = true; break; // End
            default: break; // cursor visibility, mode settings, …: no action
        }
        if (acted) {
            redraw(out);
        }
    }

    // -----------------------------------------------------------------------
    // History (in-session)
    // -----------------------------------------------------------------------

    private void historyUp(Appendable out) {
        if (history.isEmpty()) {
            return;
        }
        int i = historyIndex == -1 ? history.size() - 1 : historyIndex - 1;
        if (i < 0) {
            i = history.size() - 1; // wrap: oldest → newest
        }
        if (i != historyIndex) {
            showHistory(i, out);
        }
    }

    private void historyDown(Appendable out) {
        if (historyIndex == -1) {
            return;
        }
        final int i = historyIndex + 1;
        if (i >= history.size()) {
            historyIndex = -1; // past the newest: back to a blank line
            line.setLength(0);
            cursor = 0;
            redraw(out);
            return;
        }
        showHistory(i, out);
    }

    private void showHistory(int i, Appendable out) {
        historyIndex = i;
        line.replace(0, line.length(), history.get(i));
        cursor = line.length();
        redraw(out);
    }

    // -----------------------------------------------------------------------
    // Submit / kill ring
    // -----------------------------------------------------------------------

    private Outcome submit(Appendable out) {
        final String text = line.toString();
        final boolean nonBlank = !text.trim().isEmpty();
        if (nonBlank) {
            if (history.isEmpty() || !history.get(history.size() - 1).equals(text)) {
                history.add(text);
            }
            submitted = text;
        }
        line.setLength(0);
        cursor = 0;
        historyIndex = -1;
        endLine(out);  // the cursor may sit mid-line: park it at the line end so the
        newline(out);  // newline below starts at a clean column 0 (even on a wrapped line)
        hasPrev = false; // the next draw starts on this new line: nothing above it is ours to clear
        return nonBlank ? Outcome.SUBMITTED : Outcome.CONTINUE;
    }

    private void kill(String chunk) {
        if (chunk.isEmpty()) {
            return;
        }
        kills.addFirst(chunk);
        while (kills.size() > KILL_RING_CAP) {
            kills.removeLast();
        }
    }

    /** The start of the word (and its preceding blanks) before the cursor — emacs kill-word. */
    private int killWordBefore() {
        int i = cursor;
        while (i > 0 && Character.isWhitespace(line.charAt(i - 1))) {
            i--;
        }
        while (i > 0 && !Character.isWhitespace(line.charAt(i - 1))) {
            i--;
        }
        return i;
    }

    // -----------------------------------------------------------------------
    // UTF-8 and rendering
    // -----------------------------------------------------------------------

    private void acceptCodePoint(int cp, Appendable out) {
        if (cp < 0x20 || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) {
            cp = REPLACEMENT;
        }
        if (cp > 0xFFFF) {
            final int v = cp - 0x10000;
            line.insert(cursor, (char) (0xD800 + (v >> 10)));
            line.insert(cursor + 1, (char) (0xDC00 + (v & 0x3FF)));
            cursor += 2;
        } else {
            line.insert(cursor, (char) cp);
            cursor++;
        }
        redraw(out);
    }

    /**
     * Draws the editor's current state <em>now</em>, without waiting for a keystroke.
     * The editor only re-draws inside {@link #feed}, so the REPL calls this as soon as
     * it begins waiting for input — otherwise the operator sees a bare cursor on a blank
     * line after each result, and the prompt (and the fact the REPL is waiting) only
     * appears once the first character is typed.
     */
    void render(Appendable out) {
        redraw(out);
    }

    /**
     * Full redraw. With a known terminal width: undo the previous draw exactly (the
     * cursor walks back to its first physical line and every physical line it occupied
     * is erased — the old "clear the same line N times" left stale text on the wrapped
     * lines above), re-draw the <em>whole</em> prompt+line, and park the terminal
     * cursor at the edit point. The text right of the cursor therefore stays visible
     * while it moves, instead of vanishing and re-appearing as the cursor crossed it.
     * Without a width: single-line clear and a draw up to the cursor (degraded, but
     * functional — the buffer state is identical either way).
     */
    private void redraw(Appendable out) {
        if (width <= 0) {
            try {
                out.append("\r\033[K");
                out.append(prompt).append(line, 0, cursor);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return;
        }
        try {
            if (hasPrev) {
                final int cursorLine = prevCursorOffset / width;
                final int areaLines = (prevLen + padFor(prevLen) + width - 1) / width;
                for (int i = 0; i < cursorLine; i++) {
                    out.append("\033[A"); // the cursor sits inside the previous draw: back to its top
                }
                out.append("\r");
                for (int i = 0; i < areaLines; i++) {
                    if (i > 0) {
                        out.append("\033[B");
                    }
                    out.append("\033[K"); // erase each physical line the previous draw occupied
                }
                for (int i = 0; i < areaLines - 1; i++) {
                    out.append("\033[A"); // back to the top before re-drawing
                }
            }
            final int len = prompt.length() + line.length();
            out.append(prompt).append(line);
            if (padFor(len) > 0) {
                out.append(' '); // the draw just filled the last column: force the wrap
            }
            final int target = prompt.length() + cursor;
            positionCursor(out, len, target);
            hasPrev = true;
            prevLen = len;
            prevCursorOffset = target;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * One space of padding when a draw exactly fills the terminal's last column.
     * Without it the terminal would sit in the "wrap pending" state and the cursor
     * arithmetic (which assumes the cursor is already on the next line) would be off
     * by a line.
     */
    private int padFor(int len) {
        return len > 0 && len % width == 0 ? 1 : 0;
    }

    /** Moves the cursor from char offset {@code from} to {@code to} within the drawn text. */
    private void positionCursor(Appendable out, int from, int to) {
        try {
            final int delta = to / width - from / width;
            if (delta < 0) {
                for (int i = 0; i < -delta; i++) {
                    out.append("\033[A");
                }
            } else {
                for (int i = 0; i < delta; i++) {
                    out.append("\033[B");
                }
            }
            out.append("\033[").append(Integer.toString(to % width + 1)).append('G'); // absolute column
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Parks the terminal cursor at the end of the current draw (a no-op when nothing
     * has been drawn yet, or with an unknown width). The REPL calls this before a
     * {@code \r\n} it emits on its own — submit, Ctrl-D, or end-of-input — so the
     * newline always starts at a clean column 0, even when the line wrapped and the
     * cursor was sitting mid-line (which used to push the next output into the middle
     * of a wrapped continuation).
     */
    void endLine(Appendable out) {
        if (!hasPrev) {
            return;
        }
        positionCursor(out, prevCursorOffset, prevLen);
        prevCursorOffset = prevLen;
    }

    private void newline(Appendable out) {
        try {
            out.append("\r\n");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
