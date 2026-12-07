package com.github.jocull.raftcache.lib.raft.messages;

import com.github.jocull.raftcache.lib.communication.KeyDataFlushInput;

import java.io.Serializable;
import java.util.UUID;

public class CacheFlushRequest extends Request implements Serializable {
    private static final long serialVersionUID = 1L;

    private final KeyDataFlushInput payload;

    public CacheFlushRequest(KeyDataFlushInput payload) {
        this.payload = payload;
    }

    // Wire-reconstruction only — see Request(UUID).
    CacheFlushRequest(UUID requestId, KeyDataFlushInput payload) {
        super(requestId);
        this.payload = payload;
    }

    public KeyDataFlushInput getPayload() {
        return payload;
    }

    @Override
    public String toString() {
        return "CacheFlushRequest{payload=" + payload + "} " + super.toString();
    }
}
