package com.github.jocull.raftcache.lib.raft.messages;

import java.io.Serializable;
import java.util.UUID;

public class CacheTtlRequest extends Request implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String key;

    public CacheTtlRequest(String key) {
        this.key = key;
    }

    // Wire-reconstruction only — see Request(UUID).
    CacheTtlRequest(UUID requestId, String key) {
        super(requestId);
        this.key = key;
    }

    public String getKey() {
        return key;
    }

    @Override
    public String toString() {
        return "CacheTtlRequest{key=" + key + "} " + super.toString();
    }
}
