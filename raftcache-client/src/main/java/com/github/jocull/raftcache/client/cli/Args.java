package com.github.jocull.raftcache.client.cli;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;

/** Parsing for the CLI: prompt lines, durations, sizes, address maps, a command's options. */
final class Args {
    private Args() {
    }

    /** A mistake in how the CLI was called (exit 2). */
    static final class UsageException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        UsageException(String message) {
            super(message);
        }
    }

    /**
     * Splits a prompt line into words, like a shell: whitespace separates, {@code "..."} and
     * {@code '...'} quote, and inside double quotes (or outside quotes) a backslash escapes the
     * next character ({@code \n}, {@code \t} and {@code \\} as in Java).
     */
    static List<String> tokenize(String line) {
        final List<String> words = new ArrayList<>();
        final StringBuilder word = new StringBuilder();
        boolean inWord = false;
        char quote = 0;
        for (int i = 0; i < line.length(); i++) {
            final char c = line.charAt(i);
            if (quote == '\'') {
                if (c == '\'') {
                    quote = 0;
                } else {
                    word.append(c);
                }
            } else if (c == '\\' && i + 1 < line.length()) {
                final char n = line.charAt(++i);
                word.append(switch (n) {
                    case 'n' -> '\n';
                    case 't' -> '\t';
                    case 'r' -> '\r';
                    default -> n;
                });
                inWord = true;
            } else if (quote == '"') {
                if (c == '"') {
                    quote = 0;
                } else {
                    word.append(c);
                }
            } else if (c == '"' || c == '\'') {
                quote = c;
                inWord = true;
            } else if (Character.isWhitespace(c)) {
                if (inWord) {
                    words.add(word.toString());
                    word.setLength(0);
                    inWord = false;
                }
            } else {
                word.append(c);
                inWord = true;
            }
        }
        if (quote != 0) {
            throw new UsageException("unbalanced quote");
        }
        if (inWord) {
            words.add(word.toString());
        }
        return words;
    }

    /** {@code 500ms}, {@code 5s}, {@code 2m}, {@code 1h}, or a plain number of seconds ({@code 1.5}). */
    static Duration duration(String option, String text) {
        final String t = text.trim().toLowerCase(Locale.ROOT);
        try {
            final double n;
            final double unitMs;
            if (t.endsWith("ms")) {
                n = Double.parseDouble(t.substring(0, t.length() - 2));
                unitMs = 1;
            } else if (t.endsWith("s")) {
                n = Double.parseDouble(t.substring(0, t.length() - 1));
                unitMs = 1_000;
            } else if (t.endsWith("m")) {
                n = Double.parseDouble(t.substring(0, t.length() - 1));
                unitMs = 60_000;
            } else if (t.endsWith("h")) {
                n = Double.parseDouble(t.substring(0, t.length() - 1));
                unitMs = 3_600_000;
            } else {
                n = Double.parseDouble(t);
                unitMs = 1_000;
            }
            if (n < 0 || Double.isNaN(n) || Double.isInfinite(n)) {
                throw new NumberFormatException();
            }
            return Duration.ofNanos(Math.round(n * unitMs * 1_000_000));
        } catch (NumberFormatException e) {
            throw new UsageException(option + ": not a duration: " + text + " (try 500ms, 5s, 2m)");
        }
    }

    /** Bytes: plain, or with KB, MB, GB (powers of 1024; {@code KiB} and friends work too). */
    static long size(String option, String text) {
        String t = text.trim().toUpperCase(Locale.ROOT).replace("IB", "B");
        long unit = 1;
        if (t.endsWith("KB")) {
            unit = 1L << 10;
        } else if (t.endsWith("MB")) {
            unit = 1L << 20;
        } else if (t.endsWith("GB")) {
            unit = 1L << 30;
        } else if (t.endsWith("TB")) {
            unit = 1L << 40;
        }
        if (unit > 1) {
            t = t.substring(0, t.length() - 2);
        } else if (t.endsWith("B")) {
            t = t.substring(0, t.length() - 1);
        }
        try {
            final double n = Double.parseDouble(t.trim());
            if (n < 0 || Double.isNaN(n) || n * unit > Long.MAX_VALUE) {
                throw new NumberFormatException();
            }
            return Math.round(n * unit);
        } catch (NumberFormatException e) {
            throw new UsageException(option + ": not a size: " + text + " (try 512MB, 1GB or a number of bytes)");
        }
    }

    static long number(String what, String text) {
        try {
            return Long.parseLong(text.trim());
        } catch (NumberFormatException e) {
            throw new UsageException(what + ": not a number: " + text);
        }
    }

    /** {@code FROM=TO,FROM=TO}: exact address replacements; anything else is dialed as it is. */
    static UnaryOperator<String> addressMap(String text) {
        final Map<String, String> map = new HashMap<>();
        for (String pair : text.split(",")) {
            if (pair.isBlank()) {
                continue;
            }
            final int eq = pair.indexOf('=');
            if (eq <= 0 || eq == pair.length() - 1) {
                throw new UsageException("--address-map: expected FROM=TO, got " + pair.trim());
            }
            map.put(pair.substring(0, eq).trim(), pair.substring(eq + 1).trim());
        }
        return a -> map.getOrDefault(a, a);
    }

    /** A command's words after its name: positional arguments, options with values, and flags. */
    static final class Parsed {
        final List<String> positional = new ArrayList<>();
        final Map<String, List<String>> options = new LinkedHashMap<>();
        /** With {@code -x}: the bytes read from stdin, which are also the last positional argument. */
        byte[] stdinBytes;

        boolean has(String option) {
            return options.containsKey(option);
        }

        String one(String option) {
            final List<String> v = options.get(option);
            return v == null ? null : v.get(v.size() - 1);
        }

        List<String> all(String option) {
            return options.getOrDefault(option, List.of());
        }

        /** Positional argument {@code i} as bytes: stdin's own bytes when it came from {@code -x}. */
        byte[] bytes(int i) {
            if (stdinBytes != null && i == positional.size() - 1) {
                return stdinBytes.clone();
            }
            return positional.get(i).getBytes(StandardCharsets.UTF_8);
        }
    }

    /**
     * Parses a command's words. {@code valued} options take the next word (or {@code --opt=value});
     * {@code flags} take none. {@code --} ends options.
     */
    static Parsed parse(List<String> words, Set<String> valued, Set<String> flags, byte[] stdinValue) {
        final Parsed p = new Parsed();
        boolean optionsDone = false;
        for (int i = 0; i < words.size(); i++) {
            final String w = words.get(i);
            if (!optionsDone && w.equals("--")) {
                optionsDone = true;
            } else if (!optionsDone && w.startsWith("--") && w.length() > 2) {
                final int eq = w.indexOf('=');
                final String name = eq < 0 ? w : w.substring(0, eq);
                if (valued.contains(name)) {
                    final String value;
                    if (eq >= 0) {
                        value = w.substring(eq + 1);
                    } else if (i + 1 < words.size()) {
                        value = words.get(++i);
                    } else {
                        throw new UsageException(name + " needs a value");
                    }
                    p.options.computeIfAbsent(name, k -> new ArrayList<>()).add(value);
                } else if (flags.contains(name) && eq < 0) {
                    p.options.computeIfAbsent(name, k -> new ArrayList<>()).add("");
                } else {
                    throw new UsageException("unknown option " + name);
                }
            } else {
                p.positional.add(w);
            }
        }
        if (stdinValue != null) {
            p.positional.add(new String(stdinValue, StandardCharsets.UTF_8));
            p.stdinBytes = stdinValue.clone();
        }
        return p;
    }
}
