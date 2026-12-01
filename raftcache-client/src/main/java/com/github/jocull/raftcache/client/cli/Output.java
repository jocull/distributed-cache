package com.github.jocull.raftcache.client.cli;

import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** How results are written: formatted for people, raw for pipes, or JSON (docs/CLI.md §7). */
final class Output {
    enum Mode { TERMINAL, RAW, JSON }

    final Mode mode;
    final PrintStream out;
    final PrintStream err;

    Output(Mode mode, PrintStream out, PrintStream err) {
        this.mode = mode;
        this.out = out;
        this.err = err;
    }

    boolean terminal() {
        return mode == Mode.TERMINAL;
    }

    boolean raw() {
        return mode == Mode.RAW;
    }

    boolean json() {
        return mode == Mode.JSON;
    }

    void line(String s) {
        out.println(s);
    }

    void json(Map<String, ?> object) {
        out.println(Json.write(object));
    }

    // region Values

    /** The text, if {@code bytes} are valid UTF-8 without control characters other than whitespace. */
    static String text(byte[] bytes) {
        try {
            final String s = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
            for (int i = 0; i < s.length(); i++) {
                final char c = s.charAt(i);
                if (Character.isISOControl(c) && c != '\n' && c != '\r' && c != '\t') {
                    return null;
                }
            }
            return s;
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    /** A value for people: quoted text with escapes, or {@code 0x...} hex for binary. */
    static String quoted(byte[] bytes) {
        final String s = text(bytes);
        if (s == null) {
            return "0x" + HexFormat.of().formatHex(bytes);
        }
        final StringBuilder b = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            final char c = s.charAt(i);
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> b.append(c);
            }
        }
        return b.append('"').toString();
    }

    /** A value for JSON: text, or base64 with {@code "encoding":"base64"} added by the caller. */
    static String jsonValue(byte[] bytes) {
        final String s = text(bytes);
        return s != null ? s : Base64.getEncoder().encodeToString(bytes);
    }

    static String bytes(long n) {
        if (n < 1024) {
            return n + " B";
        }
        final String[] units = {"KB", "MB", "GB", "TB"};
        double v = n;
        int u = -1;
        while (v >= 1024 && u < units.length - 1) {
            v /= 1024;
            u++;
        }
        return String.format(Locale.ROOT, v < 10 ? "%.1f %s" : "%.0f %s", v, units[u]);
    }

    static String duration(Duration d) {
        final long ms = d.toMillis();
        if (ms < 1_000) {
            return ms + "ms";
        }
        if (ms < 60_000) {
            return String.format(Locale.ROOT, "%.1fs", ms / 1000.0);
        }
        final long s = ms / 1000;
        if (s < 3600) {
            return String.format(Locale.ROOT, "%dm%02ds", s / 60, s % 60);
        }
        return String.format(Locale.ROOT, "%dh%02dm%02ds", s / 3600, s / 60 % 60, s % 60);
    }

    /** A member id's name: {@code n2} from {@code n2#d30ff3f0c42a}. */
    static String name(String memberId) {
        final int hash = memberId.indexOf('#');
        return hash < 0 ? memberId : memberId.substring(0, hash);
    }

    // endregion

    /** Columns padded to their widest cell; the last column isn't padded. */
    static final class Table {
        private final List<String[]> rows = new ArrayList<>();

        Table row(Object... cells) {
            final String[] r = new String[cells.length];
            for (int i = 0; i < cells.length; i++) {
                r[i] = String.valueOf(cells[i]);
            }
            rows.add(r);
            return this;
        }

        void print(PrintStream out) {
            int columns = 0;
            for (String[] r : rows) {
                columns = Math.max(columns, r.length);
            }
            final int[] width = new int[columns];
            for (String[] r : rows) {
                for (int i = 0; i < r.length; i++) {
                    width[i] = Math.max(width[i], r[i].length());
                }
            }
            for (String[] r : rows) {
                final StringBuilder b = new StringBuilder();
                for (int i = 0; i < r.length; i++) {
                    b.append(r[i]);
                    if (i < r.length - 1) {
                        b.append(" ".repeat(width[i] - r[i].length() + 2));
                    }
                }
                out.println(b.toString().stripTrailing());
            }
        }
    }

    /** Just enough JSON: maps, lists, strings, numbers, booleans and null. */
    static final class Json {
        private Json() {
        }

        static String write(Object o) {
            final StringBuilder b = new StringBuilder();
            write(b, o);
            return b.toString();
        }

        private static void write(StringBuilder b, Object o) {
            if (o == null) {
                b.append("null");
            } else if (o instanceof String s) {
                string(b, s);
            } else if (o instanceof Number || o instanceof Boolean) {
                b.append(o);
            } else if (o instanceof Map<?, ?> m) {
                b.append('{');
                boolean first = true;
                for (Map.Entry<?, ?> e : m.entrySet()) {
                    if (!first) {
                        b.append(',');
                    }
                    first = false;
                    string(b, String.valueOf(e.getKey()));
                    b.append(':');
                    write(b, e.getValue());
                }
                b.append('}');
            } else if (o instanceof Iterable<?> list) {
                b.append('[');
                boolean first = true;
                for (Object e : list) {
                    if (!first) {
                        b.append(',');
                    }
                    first = false;
                    write(b, e);
                }
                b.append(']');
            } else {
                string(b, o.toString());
            }
        }

        private static void string(StringBuilder b, String s) {
            b.append('"');
            for (int i = 0; i < s.length(); i++) {
                final char c = s.charAt(i);
                switch (c) {
                    case '"' -> b.append("\\\"");
                    case '\\' -> b.append("\\\\");
                    case '\n' -> b.append("\\n");
                    case '\r' -> b.append("\\r");
                    case '\t' -> b.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            b.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                        } else {
                            b.append(c);
                        }
                    }
                }
            }
            b.append('"');
        }
    }
}
