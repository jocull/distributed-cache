package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;
import java.util.UUID;

public class CacheScanRequest extends Request implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String cursor;
    private final String pattern;
    private final int count;

    public CacheScanRequest(String cursor, String pattern, int count) {
        this.cursor = cursor;
        this.pattern = pattern;
        this.count = count;
    }

    // Wire-reconstruction only — see Request(UUID).
    CacheScanRequest(UUID requestId, String cursor, String pattern, int count) {
        super(requestId);
        this.cursor = cursor;
        this.pattern = pattern;
        this.count = count;
    }

    public String getCursor() {
        return cursor;
    }

    public String getPattern() {
        return pattern;
    }

    public int getCount() {
        return count;
    }

    @Override
    public String toString() {
        return "CacheScanRequest{cursor=" + cursor + ", pattern=" + pattern + ", count=" + count
                + "} " + super.toString();
    }
}
