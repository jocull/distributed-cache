package com.github.jocull.raftcache.bench;

import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.core.RaftConfig;
import com.github.jocull.raftcache.transport.GrpcPeerTransport;
import com.github.jocull.raftcache.transport.PeerTransport;
import com.github.jocull.raftcache.transport.TlsConfig;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Decides the peer transport (docs/PLAN.md, Phase 4): the gRPC stream transport against raw
 * Netty with length-prefixed frames, on localhost, with and without TLS. Two measurements:
 * <ul>
 *   <li><b>Throughput:</b> one sender offers 64-entry appends (1 KB per entry) as fast as the
 *   transport accepts them for 5 s; messages delivered per second at the receiver.
 *   <li><b>Latency:</b> heartbeat ping-pong, one at a time, 20,000 round trips; p50 and p99.
 * </ul>
 * Run from the repository root: java -cp ... com.github.jocull.raftcache.bench.TransportBenchmark
 */
public final class TransportBenchmark {
    private static final File TLS = Path.of("raftcache-transport", "src", "test", "resources", "tls").toFile();
    private static final int FRAME = RaftConfig.defaults().maxPayloadBytes() + RaftConfig.MESSAGE_OVERHEAD_BYTES;

    private TransportBenchmark() {
    }

    interface Factory {
        PeerTransport create(String name, Consumer<Message> inbound) throws Exception;
    }

    record Pair(PeerTransport a, PeerTransport b) {
    }

    public static void main(String[] args) throws Exception {
        final boolean[] tlsModes = {false, true};
        System.out.printf("%-14s %-5s %14s %12s %10s %10s%n", "transport", "tls", "appends/s", "MB/s", "p50 us", "p99 us");
        for (boolean tls : tlsModes) {
            run("grpc-stream", tls, (name, inbound) -> new GrpcPeerTransport(GrpcPeerTransport.Config.of(name, "bench", 0,
                    tls ? new TlsConfig(new File(TLS, name + ".pem").toPath(), new File(TLS, name + "-key.pem").toPath(),
                            new File(TLS, "ca.pem").toPath()) : null, FRAME), inbound));
            run("netty-frames", tls, (name, inbound) -> new RawNettyTransport(name, tls ? TLS : null, FRAME, inbound));
        }
    }

    private static Pair connect(Factory f, Consumer<Message> inboundA, Consumer<Message> inboundB) throws Exception {
        final PeerTransport a = f.create("n1", inboundA);
        final PeerTransport b = f.create("n2", inboundB);
        a.setPeerAddress("n2", "localhost:" + port(b));
        b.setPeerAddress("n1", "localhost:" + port(a));
        return new Pair(a, b);
    }

    private static int port(PeerTransport t) {
        return t instanceof GrpcPeerTransport g ? g.port() : ((RawNettyTransport) t).port();
    }

    private static void run(String name, boolean tls, Factory f) throws Exception {
        // Throughput
        final AtomicLong received = new AtomicLong();
        final AtomicLong bytes = new AtomicLong();
        final List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            entries.add(new Entry(1_000 + i, 7, new Entry.Command(new byte[1024])));
        }
        final Message append = new Message.AppendEntries("n1", "n2", 7, 999, 7, entries, 990);
        final int appendSize = com.github.jocull.raftcache.transport.PeerCodec.encode(append).getSerializedSize();
        final Pair p = connect(f, m -> { }, m -> {
            received.incrementAndGet();
            bytes.addAndGet(appendSize);
        });
        warm(p.a(), append, received);
        received.set(0);
        bytes.set(0);
        final long start = System.nanoTime();
        final long end = start + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < end) {
            p.a().send(append);
        }
        Thread.sleep(200); // let in-flight messages land
        final double secs = (System.nanoTime() - start) / 1e9;
        final double perSec = received.get() / secs;
        final double mbPerSec = bytes.get() / secs / 1e6;
        p.a().close();
        p.b().close();

        // Latency: ping-pong heartbeats
        final SynchronousQueue<Message> replies = new SynchronousQueue<>();
        final PeerTransport[] holder = new PeerTransport[1];
        final Pair q = connect(f, m -> {
            try {
                replies.put(m);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, m -> holder[0].send(new Message.HeartbeatResponse("n2", "n1", m.term(), 0)));
        holder[0] = q.b();
        final Message ping = new Message.Heartbeat("n1", "n2", 7, 0, 0);
        final long[] rtts = new long[20_000];
        int warmup = 0;
        for (int i = -2_000; i < rtts.length; i++) {
            final long t0 = System.nanoTime();
            q.a().send(ping);
            if (replies.poll(100, TimeUnit.MILLISECONDS) == null) {
                i--; // dropped while connecting; retry
                if (++warmup > 1_000) {
                    throw new IllegalStateException(name + ": no replies");
                }
                continue;
            }
            if (i >= 0) {
                rtts[i] = System.nanoTime() - t0;
            }
        }
        q.a().close();
        q.b().close();
        Arrays.sort(rtts);
        System.out.printf("%-14s %-5s %,14.0f %12.0f %10.0f %10.0f%n", name, tls, perSec, mbPerSec,
                rtts[rtts.length / 2] / 1e3, rtts[(int) (rtts.length * 0.99)] / 1e3);
    }

    private static void warm(PeerTransport t, Message m, AtomicLong received) throws InterruptedException {
        final long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < until || received.get() == 0) {
            t.send(m);
            if (received.get() == 0) {
                Thread.sleep(1);
            }
        }
    }
}
