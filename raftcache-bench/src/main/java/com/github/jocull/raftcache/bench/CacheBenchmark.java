package com.github.jocull.raftcache.bench;

import com.github.jocull.raftcache.cache.CacheCodec;
import com.github.jocull.raftcache.cache.CacheCommand;
import com.github.jocull.raftcache.cache.CacheStateMachine;
import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.proto.peer.v1.RaftMessage;
import com.github.jocull.raftcache.transport.PeerCodec;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * The per-command and per-snapshot costs on a node's single thread: encoding a command,
 * decoding and applying it, encoding and decoding a peer append, and snapshotting and restoring
 * a populated cache. Run: java -cp ... org.openjdk.jmh.Main CacheBenchmark
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class CacheBenchmark {
    /** Value size in bytes. */
    @Param({"100", "10000"})
    public int valueBytes;

    /** Keys in the populated cache. */
    @Param({"10000"})
    public int keys;

    private byte[] putBytes;
    private CacheStateMachine populated;
    private byte[] snapshot;
    private long nextIndex;
    private int nextKey;
    private RaftMessage append;
    private byte[] appendBytes;

    @Setup(Level.Trial)
    public void setup() {
        final byte[] value = new byte[valueBytes];
        putBytes = CacheCodec.encode(1_000, new CacheCommand.Put(0, 0, "key-123", value));
        populated = new CacheStateMachine();
        for (int i = 0; i < keys; i++) {
            populated.apply(i + 1, CacheCodec.encode(1_000 + i, new CacheCommand.Put(0, 0, "key-" + i, value)));
        }
        nextIndex = keys + 1;
        snapshot = populated.snapshot();
        final List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            entries.add(new Entry(1_000 + i, 7, new Entry.Command(putBytes)));
        }
        append = PeerCodec.encode(new Message.AppendEntries("n1", "n2", 7, 999, 7, entries, 990));
        appendBytes = append.toByteArray();
    }

    @Benchmark
    public byte[] encodePut() {
        return CacheCodec.encode(1_000, new CacheCommand.Put(1, 1, "key-123", new byte[valueBytes], new TreeMap<>(),
                0, CacheCommand.ANY_VERSION));
    }

    @Benchmark
    public Object decodePut() throws Exception {
        return CacheCodec.decode(putBytes);
    }

    /** Decode plus apply, overwriting keys of a 10,000-key cache in turn. */
    @Benchmark
    public Object applyPut() {
        final int k = nextKey++ % keys;
        return populated.apply(nextIndex++, CacheCodec.encode(2_000 + nextIndex,
                new CacheCommand.Put(0, 0, "key-" + k, putBytes)));
    }

    /** A 64-entry AppendEntries to bytes, as the transport sends it. */
    @Benchmark
    public byte[] encodeAppend64() {
        return append.toByteArray();
    }

    /** Parse plus boundary validation of a 64-entry AppendEntries. */
    @Benchmark
    public Message decodeAppend64() throws Exception {
        return PeerCodec.decode(RaftMessage.parseFrom(appendBytes), "n1", "n2");
    }

    @Benchmark
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public byte[] snapshotPopulated() {
        return populated.snapshot();
    }

    @Benchmark
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public CacheStateMachine restorePopulated() {
        final CacheStateMachine sm = new CacheStateMachine();
        sm.restore(snapshot);
        return sm;
    }
}
