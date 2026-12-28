package com.github.jocull.raftcache.lib.data;

/**
 * A SCAN/KEYS enumeration request over the live keys: an opaque {@code cursor}
 * ({@code "0"} starts), a glob {@code pattern} filtering the matches, and a
 * page-size {@code count} hint. The cursor is the offset into the sorted match
 * set, opaque to callers.
 */
public record KeyScanQuery(String cursor, String pattern, int count) {
    public KeyScanQuery {
        if (cursor == null) {
            throw new IllegalArgumentException("cursor must not be null");
        }
        if (pattern == null) {
            throw new IllegalArgumentException("pattern must not be null");
        }
        if (count <= 0) {
            throw new IllegalArgumentException("count must be positive. Provided: " + count);
        }
    }
}
