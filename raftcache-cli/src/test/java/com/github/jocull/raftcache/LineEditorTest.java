package com.github.jocull.raftcache;

import org.junit.jupiter.api.Test;

import java.io.StringWriter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Byte-stream tests for the REPL line editor: the same assertions that hold on a real
 * terminal — feed a stream, inspect the line, the cursor, and the ANSI the editor
 * emitted. This is how the terminal path is covered without a TTY in CI.
 */
final class LineEditorTest {

    private static final String PROMPT = "127.0.0.1:9101> ";

    private LineEditor editor() {
        return new LineEditor(PROMPT);
    }

    private StringWriter out() {
        return new StringWriter();
    }

    // ------------------------------------------------------------------
    // typing and submit
    // ------------------------------------------------------------------

    @Test
    void typesAndSubmits() {
        final LineEditor e = editor();
        final StringWriter out = out();
        assertEquals(LineEditor.Outcome.SUBMITTED, e.feed("PING\r", out));
        assertEquals("PING", e.takeLine());
        assertEquals("", e.line());
        assertTrue(out.toString().contains("\033[K" + PROMPT + "PING"), out.toString());
        assertTrue(out.toString().endsWith("\r\n"), out.toString());
    }

    @Test
    void blankLineIsNotSubmitted() {
        final LineEditor e = editor();
        final StringWriter out = out();
        assertEquals(LineEditor.Outcome.CONTINUE, e.feed("   \r", out));
        assertNull(e.takeLine());
        assertEquals(0, e.historySize());
    }

    @Test
    void cursorClampsAtBothEnds() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("\033[D", out); // left at 0: no-op
        assertEquals(0, e.cursor());
        e.feed("ab", out);
        e.feed("\033[C", out); // right at the end: no-op
        e.feed("\033[C", out);
        assertEquals(2, e.cursor());
        e.feed(0x7F, out);
        e.feed(0x7F, out);
        e.feed(0x7F, out); // third delete at 0: no-op
        assertEquals("", e.line());
    }

    // ------------------------------------------------------------------
    // editing
    // ------------------------------------------------------------------

    @Test
    void backspaceAndDelete() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("abcd", out);
        e.feed(0x7F, out); // DEL removes 'd'
        e.feed(0x08, out); // backspace removes 'c'
        e.feed("e\r", out);
        assertEquals("abe", e.takeLine());
    }

    @Test
    void csiArrowsEditInPlace() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("abc", out);
        e.feed("\033[D", out); // left: before 'c'
        e.feed("X", out);
        assertEquals("abXc", e.line());
        e.feed("\033[C", out); // right: back to the end
        assertEquals(4, e.cursor());
    }

    @Test
    void ss3ArrowsEditInPlace() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("abc", out);
        e.feed("\033OD", out); // SS3 left
        e.feed("X", out);
        assertEquals("abXc", e.line());
    }

    @Test
    void homeEndAndCtrlAE() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("abcd", out);
        e.feed("\033[D", out);
        e.feed("\033[D", out);
        e.feed("\033[H", out); // Home
        e.feed("Z", out);
        assertEquals("Zabcd", e.line());
        e.feed("\033[F", out); // End
        e.feed("W", out);
        assertEquals("ZabcdW", e.line());
        e.feed("\033[D", out);
        e.feed(0x01, out); // Ctrl-A
        e.feed("Q", out);
        assertEquals("QZabcdW", e.line());
        e.feed(0x05, out); // Ctrl-E
        e.feed("E", out);
        assertEquals("QZabcdWE", e.line());
    }

    @Test
    void csiParametersAreSkipped() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("abcdef", out);
        e.feed("\033[3D", out); // the parameters are skipped: a plain left
        e.feed("X", out);
        assertEquals("abcdeXf", e.line());
        e.feed("\033[?25l", out); // an unknown CSI (cursor visibility): skipped, no state change
        e.feed("\033[D", out);
        e.feed("Y", out); // before the 'X'
        assertEquals("abcdeYXf", e.line());
    }

    @Test
    void altEscapeIsIgnoredAndTheParserRecovers() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("ab", out);
        e.feed("\033Z", out); // ESC + letter: an alt key, no action
        assertEquals("ab", e.line());
        assertEquals(2, e.cursor());
        e.feed("\033[D", out); // the parser still works after the stray sequence
        e.feed("X", out);
        assertEquals("aXb", e.line());
    }

    @Test
    void ctrlLRedraws() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("ab", out);
        final int before = out.toString().length();
        e.feed(0x0C, out);
        assertEquals("\r\033[K" + PROMPT + "ab", out.toString().substring(before));
    }

    // ------------------------------------------------------------------
    // kill / yank
    // ------------------------------------------------------------------

    @Test
    void ctrlWKillWordAndCtrlYYank() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("hello world", out);
        e.feed(0x17, out); // kill "world"
        assertEquals("hello ", e.line());
        e.feed(0x17, out); // kill the word AND its preceding blanks
        assertEquals("", e.line());
        e.feed(0x19, out); // yank the newest kill
        assertEquals("hello ", e.line());
        e.feed(0x19, out);
        assertEquals("hello world", e.line());
    }

    @Test
    void ctrlUKillToStartAndCtrlYYank() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("hello", out);
        e.feed("\033[D", out);
        e.feed("\033[D", out); // cursor now before the second 'l'
        e.feed(0x15, out); // kill "hel"
        assertEquals("lo", e.line());
        assertEquals(0, e.cursor());
        e.feed(0x19, out); // yank back at the start
        assertEquals("hello", e.line());
    }

    @Test
    void ctrlKKillToEndAndCtrlYYank() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("hello", out);
        e.feed("\033[D", out);
        e.feed("\033[D", out); // cursor now before the second 'l'
        e.feed(0x0B, out); // kill "lo"
        assertEquals("hel", e.line());
        e.feed(0x19, out);
        assertEquals("hello", e.line());
        assertEquals(5, e.cursor());
    }

    // ------------------------------------------------------------------
    // session keys
    // ------------------------------------------------------------------

    @Test
    void ctrlCClearsTheLineAndDoesNotExit() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("abc", out);
        e.feed(0x03, out);
        assertEquals("", e.line());
        assertEquals(LineEditor.Outcome.CONTINUE, e.feed("\r", out)); // cleared line: a blank, not a submit
        assertNull(e.takeLine());
    }

    @Test
    void ctrlDEmptyLineExits() {
        final LineEditor e = editor();
        final StringWriter out = out();
        assertEquals(LineEditor.Outcome.EXIT, e.feed(0x04, out));
        assertTrue(out.toString().endsWith("\r\n"), out.toString());
    }

    @Test
    void ctrlDNonEmptyDeletesUnderCursor() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("abc", out);
        e.feed("\033[D", out); // cursor before the 'c'
        e.feed(0x04, out); // delete the character under the cursor
        assertEquals("ab", e.line());
    }

    // ------------------------------------------------------------------
    // history (in-session)
    // ------------------------------------------------------------------

    @Test
    void historyUpDownAndWrapAround() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("SET a 1\r", out);
        e.feed("GET a\r", out);

        e.feed("\033[A", out);
        assertEquals("GET a", e.line()); // newest
        e.feed("\033[A", out);
        assertEquals("SET a 1", e.line()); // oldest
        e.feed("\033[A", out);
        assertEquals("GET a", e.line()); // wraps back to the newest
        e.feed("\033[B", out);
        assertEquals("", e.line()); // past the newest: blank
    }

    @Test
    void historyWrapsWhenOnlyOneEntry() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("PING\r", out);
        e.feed("\033[A", out);
        assertEquals("PING", e.line());
        e.feed("\033[A", out);
        assertEquals("PING", e.line()); // nothing older: stays
    }

    @Test
    void historyIsInertWhenEmpty() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("ab", out);
        e.feed("\033[A", out);
        e.feed("\033[B", out);
        assertEquals("ab", e.line());
    }

    @Test
    void historyDedupsConsecutiveAndSkipsBlanks() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("PING\r", out);
        e.feed("PING\r", out); // consecutive duplicate: not stored
        e.feed("  \r", out);   // blank: not stored
        e.feed("PING\r", out); // same as the last stored line: not stored
        assertEquals(1, e.historySize());
        e.feed("\033[A", out);
        assertEquals("PING", e.line());
    }

    @Test
    void submitResetsBufferAndHistoryPosition() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("SET a 1\r", out);
        e.feed("\033[A", out);
        assertEquals("SET a 1", e.line());
        e.feed("\r", out); // submit the recalled line as-is
        assertEquals("SET a 1", e.takeLine());
        assertEquals("", e.line());
        assertEquals(1, e.historySize()); // no duplicate
        e.feed("\033[A", out);
        assertEquals("SET a 1", e.line());
    }

    // ------------------------------------------------------------------
    // UTF-8
    // ------------------------------------------------------------------

    @Test
    void utf8MultibyteInserts() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("ECHO é → 👍", out);
        assertEquals("ECHO é → 👍", e.line());
        e.feed("\r", out);
        assertEquals("ECHO é → 👍", e.takeLine());
    }

    @Test
    void utf8DeletesWholeCodePoints() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed("aé", out);
        e.feed(0x7F, out); // deletes the é (a 2-byte code point), not a stray byte
        assertEquals("a", e.line());
        e.feed(0x7F, out);
        assertEquals("", e.line());
    }

    @Test
    void malformedUtf8BecomesReplacement() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed(0xFF, out); // stray lead byte: malformed
        e.feed(0xC3, out); // a 2-byte start…
        e.feed(0x41, out); // …followed by 'A', not a continuation: the sequence dies
        assertEquals("\uFFFD" + "A", e.line());
    }

    @Test
    void surrogatesAreRejected() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.feed(0xED, out);
        e.feed(0xA0, out);
        e.feed(0x80, out); // U+D000: a surrogate, invalid in Unicode
        assertEquals("\uFFFD", e.line());
    }

    // ------------------------------------------------------------------
    // rendering
    // ------------------------------------------------------------------

    /**
     * The reported live-terminal defect: moving the cursor left used to erase everything
     * right of it (the redraw drew only prompt + line[0, cursor)) and moving right
     * "restored" it. The new redraw re-draws the WHOLE prompt+line and only parks the
     * terminal cursor, so the text right of the cursor stays visible.
     */
    @Test
    void redrawRedrawsTheWholeLineSoTextRightOfTheCursorStaysVisible() {
        final LineEditor e = new LineEditor(PROMPT, 80);
        final StringWriter out = out();
        e.render(out);
        e.feed("SET foo bar", out);
        e.feed(0x08, out); // backspace: the old defect erased "r" AND left the line drawn only up to the cursor
        final String s = out.toString();
        assertTrue(s.lastIndexOf("SET foo ba") > s.lastIndexOf("\033[K"),
                "the last draw must be the whole line, not up-to-cursor: " + s);
        // prompt is 16 columns: "SET foo ba|" sits at 16 + 10 = 26 → column 27
        assertTrue(s.endsWith("\033[27G"), "cursor parked at the edit point (col 27): " + s);
        e.feed(0x01, out); // Ctrl-A: home
        assertTrue(out.toString().endsWith("\033[17G"), "col 17, right after the prompt: " + out);
    }

    /**
     * The old wrap-clearing loop emitted {@code \r\033[K} N times, which cleared the SAME
     * (last) line N times and left stale characters on the wrapped lines above. The new
     * undo walks back to the previous draw's top and erases each physical line it
     * occupied. Width 4, empty prompt: "abcdef" occupies two lines; deleting the 'f'
     * must clear BOTH and leave only "abcde".
     */
    @Test
    void redrawErasesEveryPhysicalLineThePreviousDrawOccupied() {
        final LineEditor e = new LineEditor("", 4);
        final StringWriter out = out();
        e.render(out);
        e.feed("abcdef", out);
        e.feed(0x7F, out); // delete the 'f'
        final String s = out.toString();
        assertTrue(s.contains("\033[A\r\033[K\033[B\033[K\033[Aabcde\033[2G"),
                "both physical lines erased, whole line re-drawn, cursor parked: " + s);
    }

    /**
     * The "scattered, right-shifted" output defect: Enter with the cursor sitting
     * mid-line on a wrapped input used to emit {@code \r\n} from that column, pushing
     * the next output (e.g. HELP) into the middle of a continuation line. The editor now
     * ends the line before its {@code \r\n}, and the next render must not erase the line
     * above it (that is the REPL's result, not the editor's).
     */
    @Test
    void submitOnAWrappedLineEndsTheLineBeforeTheNewline() {
        // width 15: the prompt alone is 16 columns, so the input line always wraps
        final LineEditor e = new LineEditor(PROMPT, 15);
        final StringWriter out = out();
        e.render(out);
        e.feed("GET", out);
        e.feed(0x08, out); // back one: the cursor now sits mid-line
        assertEquals(LineEditor.Outcome.SUBMITTED, e.feed("\r", out));
        // the prompt (16 columns) + "GE" ends at offset 18 → column 4; the line must be
        // ended there before the \r\n, and the next render starts on the fresh line
        final String s = out.toString();
        assertTrue(s.endsWith("\033[4G\r\n"), "the line is ended at col 4 before \\r\\n: " + s);
        final StringWriter next = new StringWriter();
        e.render(next);
        assertEquals(PROMPT + "\033[2G", next.toString(),
                "fresh line: no clearing, prompt drawn, cursor at the edit point (col 2)");
    }

    /**
     * The prompt must appear <em>before</em> the first keystroke: the REPL renders the
     * empty line as soon as it begins waiting for input, so the terminal is never left
     * with a bare cursor on a blank line (the "captured cursor" the operator reported —
     * the prompt and the waiting-for-input state only used to surface once a letter was
     * typed, and Enter on the empty line printed nothing at all).
     */
    @Test
    void renderShowsThePromptWithoutAKeystroke() {
        final LineEditor e = editor();
        final StringWriter out = out();
        e.render(out);
        assertEquals("\r\033[K" + PROMPT, out.toString());
    }

    /**
     * The result→prompt boundary: after a submit (which ends the line with {@code \r\n}),
     * the proactive render of the next empty line emits exactly the prompt on the new
     * line — a visible prompt right after the cursor, not a bare cursor on a blank line.
     */
    @Test
    void renderAfterSubmitShowsAFreshPromptOnTheNewLine() {
        final LineEditor e = editor();
        final StringWriter out = out();
        assertEquals(LineEditor.Outcome.SUBMITTED, e.feed("PING\r", out));
        assertTrue(out.toString().endsWith("\r\n"), out.toString());
        final int afterSubmit = out.toString().length();
        e.render(out); // the REPL's next prompt, before any keystroke
        assertEquals("\r\033[K" + PROMPT, out.toString().substring(afterSubmit));
    }
}
