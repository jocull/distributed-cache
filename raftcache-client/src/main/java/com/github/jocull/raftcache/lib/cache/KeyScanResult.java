package com.github.jocull.raftcache.lib.cache;

import java.util.List;

/**
 * One SCAN page: the matching keys and the opaque cursor to resume from
 * ({@code "0"} when the scan is complete).
 */
public record KeyScanResult(String nextCursor, List<String> keys) {
    public KeyScanResult {
        keys = List.copyOf(keys);
    }
}
