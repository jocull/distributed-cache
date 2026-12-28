package com.github.jocull.raftcache.lib.data;

import java.util.List;

/**
 * One page of a SCAN: the matching keys in this page and the opaque cursor to
 * resume from ({@code "0"} when the scan is complete).
 */
public record KeyScanPage(List<String> keys, String nextCursor) {
    public KeyScanPage {
        keys = List.copyOf(keys);
    }
}
