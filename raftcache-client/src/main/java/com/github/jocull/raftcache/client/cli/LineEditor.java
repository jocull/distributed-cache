package com.github.jocull.raftcache.client.cli;

import com.github.jocull.raftcache.client.Member;
import org.jline.keymap.KeyMap;
import org.jline.reader.Binding;
import org.jline.reader.Candidate;
import org.jline.reader.Completer;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.ParsedLine;
import org.jline.reader.Reference;
import org.jline.reader.UserInterruptException;
import org.jline.reader.impl.DefaultParser;
import org.jline.terminal.Attributes;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * The prompt's line editor on a real terminal (docs/CLI.md §2): arrow keys and the usual Emacs
 * keys to edit, history kept across sessions, Ctrl-R to search it, and Tab to complete commands,
 * options and member names. Built on JLine; {@link #open} returns null when JLine isn't on the
 * class path or can't take the terminal, and the prompt then reads plain lines.
 */
final class LineEditor implements AutoCloseable {
    /** Commands whose first argument is a member's id. */
    private static final Set<String> TAKES_ID = Set.of("transfer-leadership", "remove");

    private final Terminal terminal;
    private final LineReader reader;

    private LineEditor(Terminal terminal, LineReader reader) {
        this.terminal = terminal;
        this.reader = reader;
    }

    /**
     * A line editor on this process's terminal, with history in {@code history} (none if null),
     * or null if there's no usable terminal. {@code members} gives the members last seen, for
     * completing ids and addresses; it must not block. {@code onCtrlC} runs on Ctrl-C between
     * lines, while a command runs; if it returns false (nothing to stop), the process exits 130.
     */
    static LineEditor open(Path history, Supplier<List<Member>> members, BooleanSupplier onCtrlC) {
        try {
            return create(history, members, onCtrlC);
        } catch (LinkageError | IOException | RuntimeException e) {
            return null;
        }
    }

    private static LineEditor create(Path history, Supplier<List<Member>> members, BooleanSupplier onCtrlC)
            throws IOException {
        // "exec" drives the terminal with stty and needs no native library (so no JVM warnings).
        final Terminal terminal = TerminalBuilder.builder().system(true).provider("exec").dumb(false).build();
        if (Terminal.TYPE_DUMB.equals(terminal.getType()) || Terminal.TYPE_DUMB_COLOR.equals(terminal.getType())) {
            terminal.close();
            return null;
        }
        // Ctrl-C between lines, while a command runs, interrupts the command. JLine restores this
        // handler after each line; left at its default, JLine restores the OS default, which kills
        // the process outright (no shutdown hooks).
        terminal.handle(Terminal.Signal.INT, signal -> {
            if (!onCtrlC.getAsBoolean()) {
                System.exit(130);
            }
        });
        final DefaultParser parser = new DefaultParser();
        parser.setEscapeChars(new char[0]); // Args.tokenize reads the line, backslashes and all
        final LineReaderBuilder b = LineReaderBuilder.builder()
                .appName("raftcache-cli")
                .terminal(terminal)
                .parser(parser)
                .completer(new CommandCompleter(members))
                .variable(LineReader.HISTORY_SIZE, 1000)
                .variable(LineReader.HISTORY_FILE_SIZE, 1000)
                .option(LineReader.Option.HISTORY_IGNORE_SPACE, true) // " put k secret" isn't kept
                .option(LineReader.Option.HISTORY_IGNORE_DUPS, true)
                .option(LineReader.Option.AUTO_FRESH_LINE, true)
                .option(LineReader.Option.DISABLE_EVENT_EXPANSION, true); // '!' is just a character
        if (history != null) {
            privateFile(history);
            b.variable(LineReader.HISTORY_FILE, history);
        }
        final LineReader reader = b.build();
        // Ctrl-C while typing is a key, not a signal (see read): it ends the prompt.
        reader.getWidgets().put(INTERRUPT, () -> {
            throw new UserInterruptException(reader.getBuffer().toString());
        });
        for (String map : List.of(LineReader.EMACS, LineReader.VIINS, LineReader.VICMD)) {
            final KeyMap<Binding> keys = reader.getKeyMaps().get(map);
            if (keys != null) {
                keys.bind(new Reference(INTERRUPT), KeyMap.ctrl('C'));
            }
        }
        return new LineEditor(terminal, reader);
    }

    private static final String INTERRUPT = "raftcache-interrupt";

    /** Creates the history file readable only by its owner, since commands may carry values. */
    private static void privateFile(Path history) {
        try {
            if (Files.notExists(history)) {
                Files.createFile(history, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            }
        } catch (IOException | UnsupportedOperationException e) {
            // JLine creates it with the default permissions, or keeps history in memory only.
        }
    }

    /** The next line, or null to end the prompt: Ctrl-D on an empty line, or Ctrl-C. */
    String readLine(String prompt) {
        try {
            return read(prompt);
        } catch (UserInterruptException | EndOfFileException e) {
            return null;
        }
    }

    /**
     * Reads a line with the terminal's signal keys off, so Ctrl-C reaches the editor as a key.
     * As a signal it raced the editor: arriving while JLine was talking to the terminal, it could
     * make the input read as ended at the wrong moment. Between lines, while a command runs, the
     * signal keys are back on: Ctrl-C is a SIGINT, which interrupts the command.
     */
    private String read(String prompt) {
        final Attributes before = terminal.getAttributes();
        final Attributes reading = new Attributes(before);
        reading.setLocalFlag(Attributes.LocalFlag.ISIG, false);
        terminal.setAttributes(reading);
        try {
            return reader.readLine(prompt);
        } finally {
            terminal.setAttributes(before);
        }
    }

    /** An answer to a question, kept out of the history; null at end of input or on Ctrl-C. */
    String ask(String question) {
        reader.variable(LineReader.DISABLE_HISTORY, true);
        try {
            return read(question);
        } catch (UserInterruptException | EndOfFileException e) {
            return null;
        } finally {
            reader.variable(LineReader.DISABLE_HISTORY, false);
        }
    }

    @Override
    public void close() {
        try {
            reader.getHistory().save();
        } catch (IOException | RuntimeException e) {
            // Losing this session's history is no reason to fail.
        }
        try {
            terminal.close();
        } catch (IOException e) {
            // Nothing to do.
        }
    }

    /** Tab: command names first, then that command's options, member ids or addresses. */
    static final class CommandCompleter implements Completer {
        private final Supplier<List<Member>> members;

        CommandCompleter(Supplier<List<Member>> members) {
            this.members = members;
        }

        @Override
        public void complete(LineReader reader, ParsedLine line, List<Candidate> candidates) {
            for (String c : complete(line.words(), line.wordIndex())) {
                candidates.add(new Candidate(c));
            }
        }

        /** The completions for word {@code index} of {@code words}; JLine filters them by prefix. */
        List<String> complete(List<String> words, int index) {
            if (index == 0) {
                return Commands.names();
            }
            final String command = words.get(0).toLowerCase(Locale.ROOT);
            final String word = index < words.size() ? words.get(index) : "";
            final String previous = words.get(index - 1);
            if (command.equals("help")) {
                return index == 1 ? Commands.names() : List.of();
            }
            if (previous.equals("--node")) {
                return members.get().stream().map(Member::address).distinct().toList();
            }
            if (word.startsWith("-")) {
                return Commands.options(command);
            }
            if (index == 1 && TAKES_ID.contains(command)) {
                return members.get().stream().map(m -> Output.name(m.id())).distinct().toList();
            }
            return List.of();
        }
    }
}
