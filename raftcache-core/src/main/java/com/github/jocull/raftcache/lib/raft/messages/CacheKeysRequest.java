package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;
import java.util.UUID;

public class CacheKeysRequest extends Request implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String pattern;

    public CacheKeysRequest(String pattern) {
        this.pattern = pattern;
    }

    // Wire-reconstruction only — see Request(UUID).
    CacheKeysRequest(UUID requestId, String pattern) {
        super(requestId);
        this.pattern = pattern;
    }

    public String getPattern() {
        return pattern;
    }

    @Override
    public String toString() {
        return "CacheKeysRequest{pattern=" + pattern + "} " + super.toString();
    }
}
