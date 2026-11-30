package com.github.jocull.raftcache.fuzz;

import com.code_intelligence.jazzer.junit.FuzzTest;
import com.github.jocull.raftcache.cache.CacheCodec;
import com.github.jocull.raftcache.cache.CacheCommand;
import com.github.jocull.raftcache.cache.CacheStateMachine;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.proto.client.v1.DeleteRequest;
import com.github.jocull.raftcache.proto.client.v1.PutRequest;
import com.github.jocull.raftcache.proto.peer.v1.PeerFrame;
import com.github.jocull.raftcache.proto.peer.v1.RaftMessage;
import com.github.jocull.raftcache.transport.PeerCodec;
import com.google.protobuf.InvalidProtocolBufferException;

import java.util.Arrays;
import java.util.TreeMap;

/**
 * Fuzz targets for every decoder that takes bytes from outside a node. Each may fail only in
 * its declared way (a parse error or a validation rejection); any other exception, or an
 * accepted input that doesn't survive a round trip, is a finding.
 *
 * <p>Without JAZZER_FUZZ these replay the corpus under src/test/resources as regression tests.
 */
class DecoderFuzzTest {
    /**
     * Peer frames as they arrive on a stream (H8): parse, then validate. Whatever validation
     * accepts must re-encode to a message that decodes to the same thing.
     */
    @FuzzTest(maxDuration = "60s")
    void peerFrames(byte[] bytes) throws Exception {
        final PeerFrame frame;
        try {
            frame = PeerFrame.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            return;
        }
        if (!frame.hasMessage()) {
            return;
        }
        final RaftMessage wire = frame.getMessage();
        final Message m;
        try {
            m = PeerCodec.decode(wire, wire.getFrom(), wire.getTo());
        } catch (PeerCodec.InvalidMessageException e) {
            return;
        }
        final RaftMessage again = PeerCodec.encode(m);
        final Message back = PeerCodec.decode(RaftMessage.parseFrom(again.toByteArray()), m.from(), m.to());
        if (!PeerCodec.encode(back).equals(again)) {
            throw new AssertionError("round trip changed " + m);
        }
    }

    /** Client writes: parse, then build the cache command the way the API service does. */
    @FuzzTest(maxDuration = "60s")
    void clientRequests(byte[] bytes) throws Exception {
        if (bytes.length == 0) {
            return;
        }
        final byte[] body = Arrays.copyOfRange(bytes, 1, bytes.length);
        final CacheCommand command;
        try {
            if ((bytes[0] & 1) == 0) {
                final PutRequest r = PutRequest.parseFrom(body);
                command = new CacheCommand.Put(r.getSession().getSessionId(), r.getSession().getSequence(), r.getKey(),
                        r.getValue().toByteArray(), new TreeMap<>(r.getMetadataMap()), r.getTtlMs(),
                        r.hasIfVersion() ? r.getIfVersion() : CacheCommand.ANY_VERSION);
            } else {
                final DeleteRequest r = DeleteRequest.parseFrom(body);
                command = new CacheCommand.Delete(r.getSession().getSessionId(), r.getSession().getSequence(),
                        r.getKey(), r.hasIfVersion() ? r.getIfVersion() : CacheCommand.ANY_VERSION);
            }
        } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
            return;
        }
        // Accepted commands must survive the log encoding.
        final CacheCodec.Envelope env = CacheCodec.decode(CacheCodec.encode(42, command));
        if (env.stampMs() != 42 || !env.command().equals(command)) {
            throw new AssertionError("log encoding changed " + command + " to " + env.command());
        }
    }

    /**
     * Log entries: every replica decodes every committed command, so the decoder must reject
     * garbage cleanly, and be one-to-one: whatever it accepts re-encodes to the same bytes.
     */
    @FuzzTest(maxDuration = "60s")
    void logEntries(byte[] bytes) throws Exception {
        final CacheCodec.Envelope env;
        try {
            env = CacheCodec.decode(bytes);
        } catch (CacheCodec.MalformedException e) {
            return;
        }
        if (!Arrays.equals(bytes, CacheCodec.encode(env.stampMs(), env.command()))) {
            throw new AssertionError("accepted a non-canonical encoding of " + env.command());
        }
    }

    /**
     * Snapshots arrive from the leader in chunks: restore must reject a malformed one and leave
     * the state machine untouched, and a snapshot it accepts must reproduce itself exactly.
     */
    @FuzzTest(maxDuration = "60s")
    void snapshots(byte[] bytes) {
        final CacheStateMachine sm = new CacheStateMachine();
        final byte[] before = sm.snapshot();
        try {
            sm.restore(bytes);
        } catch (IllegalArgumentException e) {
            if (!Arrays.equals(before, sm.snapshot())) {
                throw new AssertionError("a rejected snapshot changed the state", e);
            }
            return;
        }
        if (!Arrays.equals(bytes, sm.snapshot())) {
            throw new AssertionError("an accepted snapshot did not reproduce itself");
        }
    }
}
