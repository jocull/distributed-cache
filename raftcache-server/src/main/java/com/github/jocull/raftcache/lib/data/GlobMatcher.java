package com.github.jocull.raftcache.lib.data;

import java.util.regex.Pattern;

/**
 * Redis-style glob matching for KEYS/SCAN patterns: {@code *} matches any
 * (possibly empty) sequence, {@code ?} matches any single character,
 * {@code [abc]} / {@code [a-z]} match one character from the class,
 * {@code [!abc]} / {@code [^abc]} match one character outside it, and
 * {@code \} escapes the next character. An unterminated {@code [} is a
 * literal. Keys are matched whole-string; compile once per enumeration
 * ({@link #compile(String)}) and reuse the {@link Pattern} per key.
 */
final class GlobMatcher {
    private GlobMatcher() {
    }

    static Pattern compile(String pattern) {
        return Pattern.compile(toRegex(pattern), Pattern.DOTALL);
    }

    static boolean matches(Pattern compiled, String value) {
        return compiled.matcher(value).matches();
    }

    static boolean matches(String pattern, String value) {
        return matches(compile(pattern), value);
    }

    private static String toRegex(String pattern) {
        final StringBuilder regex = new StringBuilder(pattern.length() * 2);
        for (int i = 0; i < pattern.length(); i++) {
            final char c = pattern.charAt(i);
            switch (c) {
                case '*' -> regex.append(".*");
                case '?' -> regex.append('.');
                case '\\' -> {
                    if (i + 1 < pattern.length()) {
                        regex.append(Pattern.quote(String.valueOf(pattern.charAt(++i))));
                    } else {
                        regex.append(Pattern.quote("\\"));
                    }
                }
                case '[' -> {
                    final int close = pattern.indexOf(']', i + 1);
                    if (close < 0 || close == i + 1) {
                        regex.append(Pattern.quote("["));
                        break;
                    }
                    final StringBuilder classBody = new StringBuilder();
                    int j = i + 1;
                    if (pattern.charAt(j) == '!' || pattern.charAt(j) == '^') {
                        classBody.append('^');
                        j++;
                    }
                    boolean first = true;
                    while (j < close) {
                        final char ch = pattern.charAt(j);
                        if (ch == '\\' && j + 1 < close) {
                            classBody.append(Pattern.quote(String.valueOf(pattern.charAt(++j))));
                        } else if (ch == ']' && first) {
                            classBody.append(Pattern.quote("]"));
                        } else if (ch == '\\' || ch == '^') {
                            classBody.append('\\').append(ch);
                        } else {
                            classBody.append(ch);
                        }
                        first = false;
                        j++;
                    }
                    regex.append('[').append(classBody).append(']');
                    i = close;
                }
                default -> regex.append(Pattern.quote(String.valueOf(c)));
            }
        }
        return regex.toString();
    }
}
