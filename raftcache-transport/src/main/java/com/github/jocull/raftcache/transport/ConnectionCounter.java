package com.github.jocull.raftcache.transport;

import io.grpc.Attributes;
import io.grpc.ServerTransportFilter;

import java.util.concurrent.atomic.AtomicInteger;

/** Counts a gRPC server's open connections (a connection leak shows as steady growth). */
public final class ConnectionCounter extends ServerTransportFilter {
    private final AtomicInteger open = new AtomicInteger();

    @Override
    public Attributes transportReady(Attributes attributes) {
        open.incrementAndGet();
        return attributes;
    }

    @Override
    public void transportTerminated(Attributes attributes) {
        if (attributes != null) {
            open.decrementAndGet();
        }
    }

    /** Connections open now. */
    public int open() {
        return open.get();
    }
}
