package com.github.jocull.raftcache.lib.raft.messages;

import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;

import java.io.Serializable;
import java.util.UUID;

public class CachePersistRequest extends Request implements Serializable {
    private static final long serialVersionUID = 1L;

    private final KeyDataPersistInput payload;

    public CachePersistRequest(KeyDataPersistInput payload) {
        this.payload = payload;
    }

    // Wire-reconstruction only — see Request(UUID).
    CachePersistRequest(UUID requestId, KeyDataPersistInput payload) {
        super(requestId);
        this.payload = payload;
    }

    public KeyDataPersistInput getPayload() {
        return payload;
    }

    @Override
    public String toString() {
        return "CachePersistRequest{payload=" + payload + "} " + super.toString();
    }
}
