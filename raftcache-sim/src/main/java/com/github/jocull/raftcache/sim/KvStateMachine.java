package com.github.jocull.raftcache.sim;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * A minimal key/value state machine for exercising Raft in simulation (the real cache state
 * machine is Phase 3). Commands are text: {@code W|key|value} or {@code C|key|expected|new},
 * with {@code _} standing for an absent value.
 */
final class KvStateMachine {
    static final String ABSENT = "_";

    private TreeMap<String, String> data = new TreeMap<>();

    static byte[] write(String key, String value) {
        return ("W|" + key + "|" + value).getBytes(StandardCharsets.UTF_8);
    }

    static byte[] cas(String key, String expected, String newValue) {
        return ("C|" + key + "|" + (expected == null ? ABSENT : expected) + "|" + newValue)
                .getBytes(StandardCharsets.UTF_8);
    }

    /** Applies a command and returns its result: "ok" for writes, "true"/"false" for CAS. */
    String apply(byte[] command) {
        final String[] parts = new String(command, StandardCharsets.UTF_8).split("\\|", -1);
        switch (parts[0]) {
            case "W" -> {
                data.put(parts[1], parts[2]);
                return "ok";
            }
            case "C" -> {
                final String current = data.get(parts[1]);
                final String expected = ABSENT.equals(parts[2]) ? null : parts[2];
                if (Objects.equals(current, expected)) {
                    data.put(parts[1], parts[3]);
                    return "true";
                }
                return "false";
            }
            default -> throw new IllegalArgumentException("unknown command " + parts[0]);
        }
    }

    String get(String key) {
        return data.get(key);
    }

    byte[] snapshot() {
        final StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> e : data.entrySet()) {
            sb.append(e.getKey()).append('=').append(e.getValue()).append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    void restore(byte[] snapshot) {
        final TreeMap<String, String> restored = new TreeMap<>();
        for (String line : new String(snapshot, StandardCharsets.UTF_8).split("\n")) {
            if (!line.isEmpty()) {
                final int eq = line.indexOf('=');
                restored.put(line.substring(0, eq), line.substring(eq + 1));
            }
        }
        data = restored;
    }

    Map<String, String> contents() {
        return java.util.Collections.unmodifiableMap(data);
    }
}
