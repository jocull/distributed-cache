package com.github.jocull.raftcache.lib;

import com.github.jocull.raftcache.lib.communication.KeyDataDeleteInput;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;
import com.github.jocull.raftcache.lib.communication.KeyDataFlushInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.messages.AcknowledgeEntries;
import com.github.jocull.raftcache.lib.raft.messages.AnnounceClusterTopology;
import com.github.jocull.raftcache.lib.raft.messages.AppendEntries;
import com.github.jocull.raftcache.lib.raft.messages.CacheDeleteRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheExpireRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePersistRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheFlushRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheKeysRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheKeysResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheScanRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheScanResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheStatus;
import com.github.jocull.raftcache.lib.raft.messages.CacheTtlRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheTtlResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheWriteResponse;
import com.github.jocull.raftcache.lib.raft.messages.ClusterOperation;
import com.github.jocull.raftcache.lib.raft.messages.FailoverRequest;
import com.github.jocull.raftcache.lib.raft.messages.FailoverResponse;
import com.github.jocull.raftcache.lib.raft.messages.FailoverStatus;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshot;
import com.github.jocull.raftcache.lib.raft.messages.InstallSnapshotResponse;
import com.github.jocull.raftcache.lib.raft.messages.Introduction;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchRequest;
import com.github.jocull.raftcache.lib.raft.messages.LogFetchResponse;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.PreVoteResponse;
import com.github.jocull.raftcache.lib.raft.messages.Request;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.TermIndex;
import com.github.jocull.raftcache.lib.raft.messages.VoteRequest;
import com.github.jocull.raftcache.lib.raft.messages.VoteResponse;
import com.github.jocull.raftcache.lib.raft.messages.WireCodec;
import com.github.jocull.raftcache.lib.raft.messages.proto.WireMessage;
import com.github.jocull.raftcache.lib.raft.middleware.Acknowledgement;
import com.github.jocull.raftcache.lib.raft.middleware.Handshake;
import com.github.jocull.raftcache.lib.data.DataVersion;
import com.github.jocull.raftcache.lib.data.Snapshot;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.raft.messages.ClusterJoinRequest;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Stage A (phase 3, see {@code NETWORKING.md}) re-pinned on the Task 1 wire codec:
 * every wire surface must round-trip through {@link WireCodec} — POJO in, the
 * {@link WireMessage} envelope on the wire, an equal-value instance of the
 * identical class out — invariant N2 (round-trip fidelity).
 *
 * <p>The codec (not a socket) is exercised directly, so the byte mapping is proven
 * independently of {@code SocketChannelMiddleware}: the middleware adds the 4-byte
 * length prefix and the frame cap, and its own tests drive that seam over real
 * sockets.
 */
class WireSerializationTest {

    private static <T> T roundTrip(T wireMessage) throws Exception {
        return (T) WireCodec.deserialize(WireCodec.serialize(wireMessage));
    }

    private static void assertKeyDataInput(String key, Map<String, byte[]> data, KeyDataInput actual) {
        assertEquals(key, actual.getKey());
        assertEquals(data.keySet(), actual.getData().keySet());
        for (Map.Entry<String, byte[]> e : data.entrySet()) {
            assertTrue(java.util.Arrays.equals(e.getValue(), actual.getData().get(e.getKey())),
                    "value for " + e.getKey() + " must match byte-for-byte");
        }
    }

    private static void assertTermIndexFields(int term, long index, TermIndex ti) {
        assertEquals(term, ti.getTerm());
        assertEquals(index, ti.getIndex());
    }

    @Test
    void requestAndResponseRoundTripPreservingTheUuid() throws Exception {
        StateRequest request = new StateRequest();
        Request req = roundTrip(request);
        assertEquals(request.getRequestId(), req.getRequestId(), "the exact UUID crosss the wire");
        assertEquals(StateRequest.class, req.getClass());

        // Long.MAX_VALUE index: the TermIndex fields are int64 on the wire and must not overflow.
        StateResponse response = new StateResponse(request, "node-1",
                new NodeAddress("127.0.0.1:7001"), NodeStates.LEADER, 7,
                new TermIndex(7, 42), new TermIndex(7, Long.MAX_VALUE));
        StateResponse resp = roundTrip(response);
        assertEquals(request.getRequestId(), resp.getRequestId());
        assertEquals("node-1", resp.getIdentifier().getId());
        assertEquals("127.0.0.1:7001", resp.getIdentifier().getNodeAddress().getAddress());
        assertEquals(NodeStates.LEADER, resp.getState());
        assertEquals(7, resp.getTerm());
        assertEquals(42, resp.getCurrentTermIndex().getIndex());
        assertEquals(Long.MAX_VALUE, resp.getCommittedTermIndex().getIndex());
        assertEquals(7, resp.getCurrentTermIndex().getTerm());
    }

    @Test
    void introductionRoundTrip() throws Exception {
        NodeAddress address = new NodeAddress("127.0.0.1:7002");
        Introduction introduction = new Introduction("node-2", address, new TermIndex(3, 11));
        Introduction back = roundTrip(introduction);
        assertEquals("node-2", back.getId());
        assertEquals(address, back.getNodeAddress());
        assertEquals(3, back.getLastReceivedTermIndex().getTerm());
        assertEquals(11, back.getLastReceivedTermIndex().getIndex());
    }

    @Test
    void announceClusterTopologyRoundTripPreservesOrderAndContent() throws Exception {
        AnnounceClusterTopology announce = new AnnounceClusterTopology(List.of(
                new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier("a", new NodeAddress("127.0.0.1:1")),
                new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier("b", new NodeAddress("127.0.0.1:2")),
                new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier("c", new NodeAddress("127.0.0.1:3"))));
        AnnounceClusterTopology back = roundTrip(announce);
        assertEquals(3, back.getNodeIdentifierStates().size());
        List<com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier> ids = back.getNodeIdentifierStates();
        assertEquals("a", ids.get(0).getId());
        assertEquals("127.0.0.1:1", ids.get(0).getNodeAddress().getAddress());
        assertEquals("c", ids.get(2).getId());
        assertEquals("127.0.0.1:3", ids.get(2).getNodeAddress().getAddress());
    }

    @Test
    void voteMessagesRoundTrip() throws Exception {
        TermIndex logIndex = new TermIndex(5, 99);
        VoteRequest vote = roundTrip(new VoteRequest(9, "candidate-x", logIndex));
        assertEquals(9, vote.getTerm());
        assertEquals("candidate-x", vote.getCandidateId());
        assertEquals(5, vote.getLastLogTermIndex().getTerm());
        assertEquals(99, vote.getLastLogTermIndex().getIndex());

        VoteResponse voteResp = roundTrip(new VoteResponse(9, logIndex, true));
        assertEquals(9, voteResp.getTerm());
        assertTermIndexFields(5, 99, voteResp.getCommittedTermIndex());
        assertTrue(voteResp.isVoteGranted());
    }

    @Test
    void preVoteMessagesRoundTrip() throws Exception {
        PreVoteRequest pre = roundTrip(new PreVoteRequest(4, "candidate-y", new TermIndex(4, 7)));
        assertEquals(4, pre.getTerm());
        assertEquals("candidate-y", pre.getCandidateId());
        assertEquals(7, pre.getLastLogTermIndex().getIndex());

        PreVoteResponse preResp = roundTrip(new PreVoteResponse(4, false));
        assertEquals(4, preResp.getTerm());
        assertFalse(preResp.isPreVoteGranted());
    }

    @Test
    void acknowledgeEntriesRoundTrip() throws Exception {
        AcknowledgeEntries ack = roundTrip(new AcknowledgeEntries(6, true, new TermIndex(6, 21)));
        assertEquals(6, ack.getTerm());
        assertTrue(ack.isSuccess());
        assertEquals(21, ack.getCurrentTermIndex().getIndex());

        AcknowledgeEntries deny = roundTrip(new AcknowledgeEntries(6, false, new TermIndex(6, 5)));
        assertEquals(6, deny.getTerm());
        assertFalse(deny.isSuccess());
    }

    @Test
    void handshakeAndAcknowledgementRoundTrip() throws Exception {
        Handshake handshake = new Handshake(new NodeAddress("client.example:9000"), new NodeAddress("127.0.0.1:7001"));
        Handshake back = roundTrip(handshake);
        assertEquals("client.example:9000", back.getClient().getAddress());
        assertEquals("127.0.0.1:7001", back.getTarget().getAddress());

        Acknowledgement ack = roundTrip(new Acknowledgement());
        assertEquals(Acknowledgement.class, ack.getClass());
    }

    @Test
    void installSnapshotRoundTripWithSerializedChunkPayload() throws Exception {
        // Stage 6a: the wire payload is a byte[] chunk -- the leader's in-band serialized
        // state-machine capture. N2 fidelity applies to BOTH layers: the message round-trips
        // the chunk byte-for-byte, and the chunk decodes to the captured object.
        Snapshot snapshot = new Snapshot(6, 21, Map.of(
                "alpha", new DataVersion(Map.of("f1", new byte[]{1, 2}), 7, 1_700_000_000_000L),
                "beta", new DataVersion(Map.of("f1", new byte[]{9}), 3)));
        byte[] serialized = serializedBytes(snapshot);

        // A whole-capture single chunk (the common case for small state machines):
        // offset=0, done=true.
        InstallSnapshot install = roundTrip(new InstallSnapshot(6, "leader-1", 21, 6, 0L, serialized, true));
        assertEquals(6, install.getTerm());
        assertEquals("leader-1", install.getLeaderId());
        assertEquals(21, install.getLastIncludedIndex());
        assertEquals(6, install.getLastIncludedTerm());
        assertEquals(0, install.getOffset());
        assertTrue(install.isDone());
        assertTrue(install.getPayload() instanceof byte[], "stage 6a: the wire payload is a byte[] chunk");
        assertArrayEquals(serialized, (byte[]) install.getPayload(), "the chunk survives the wire byte-for-byte");

        try (java.io.ObjectInputStream ois = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(serialized))) {
            Snapshot decoded = (Snapshot) ois.readObject();
            assertEquals(6, decoded.term());
            assertEquals(21, decoded.index());
            assertEquals(snapshot.entries().keySet(), decoded.entries().keySet());
            for (String key : snapshot.entries().keySet()) {
                DataVersion original = snapshot.entries().get(key);
                DataVersion deserialized = decoded.entries().get(key);
                assertEquals(original.getVersion(), deserialized.getVersion());
                assertEquals(original.getExpiresAtEpochMillis(), deserialized.getExpiresAtEpochMillis());
                assertEquals(original.getData().keySet(), deserialized.getData().keySet());
                for (String field : original.getData().keySet()) {
                    assertTrue(java.util.Arrays.equals(original.getData().get(field), deserialized.getData().get(field)),
                            "entry for " + key + "/" + field + " must match byte-for-byte");
                }
            }
        }

        // A mid-transfer chunk (done=false) must round-trip identically: same slice,
        // same non-zero offset.
        byte[] half = java.util.Arrays.copyOf(serialized, serialized.length / 2);
        InstallSnapshot mid = roundTrip(new InstallSnapshot(6, "leader-1", 21, 6, half.length, half, false));
        assertEquals(half.length, mid.getOffset());
        assertFalse(mid.isDone());
        assertArrayEquals(half, (byte[]) mid.getPayload());

        // The response carries the follower's next-expected-byte cursor (stage 6a). Its
        // 2-argument legacy form round-trips with a zero cursor.
        InstallSnapshotResponse done = roundTrip(new InstallSnapshotResponse(6, 21, (long) serialized.length));
        assertEquals(6, done.getTerm());
        assertEquals(21, done.getIndex());
        assertEquals((long) serialized.length, done.getOffset());

        InstallSnapshotResponse legacy = roundTrip(new InstallSnapshotResponse(6, 21));
        assertEquals(6, legacy.getTerm());
        assertEquals(21, legacy.getIndex());
        assertEquals(0L, legacy.getOffset(), "a legacy 2-arg response reports a zero cursor");
    }

    private static byte[] serializedBytes(Object value) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(out)) {
            oos.writeObject(value);
        }
        return out.toByteArray();
    }

    @Test
    void cachePayloadsRoundTripAsRaftLogEntries() throws Exception {
        // The KeyData* payloads are NOT envelope variants (wire.proto): they ride as
        // RaftLog oneof entries, so pin them the way the wire carries them.
        Map<String, byte[]> data = Map.of(
                "field-a", new byte[]{1, 2, 3},
                "field-b", new byte[]{(byte) 0xFF, 0});
        KeyDataInput put = new KeyDataInput("orders:1", data);
        KeyDataInput putBack = (KeyDataInput) roundTripEntry(new AppendEntries.RaftLog(new TermIndex(1, 1), put));
        assertKeyDataInput("orders:1", data, putBack);
        // Note (Stage A): KeyDataInput#equals does byte[] values by identity, so two
        // semantically equal inputs (different byte[] instances) are NOT equal -- a latent
        // pre-existing wart, recorded in NETWORKING.md, out of scope to fix in this stage.

        KeyDataDeleteInput delete = new KeyDataDeleteInput("orders:1");
        assertEquals(delete, roundTripEntry(new AppendEntries.RaftLog(new TermIndex(1, 2), delete)));

        KeyDataExpireInput expire = new KeyDataExpireInput("orders:1", Duration.ofSeconds(45));
        assertEquals(expire, roundTripEntry(new AppendEntries.RaftLog(new TermIndex(1, 3), expire)));

        // FLUSHALL (design/FLUSHALL.md §3): the flush entry is an empty marker — it
        // carries nothing, so the round-trip is just "an empty flush marker comes back".
        KeyDataFlushInput flush = new KeyDataFlushInput();
        assertEquals(flush, roundTripEntry(new AppendEntries.RaftLog(new TermIndex(1, 4), flush)));
    }

    @Test
    void idempotencyTokenRidesTheWire_andAbsenceRoundTripsAsNoToken() throws Exception {
        // IDEMPOTENCY (BUG-2, 2026-12-10): the token is proto field 3 of KeyDataInput.
        // A token-carrying put must round-trip its exact token (the retry is recognized
        // ONLY by the same token); a token-less put (null — a legacy / non-idempotent
        // caller) must round-trip as null: proto3 encodes absence as "" and the codec
        // maps it back, so "no token" stays "no token" (apply again on retry, as before).
        Map<String, byte[]> data = Map.of("field-a", new byte[]{1, 2, 3});
        final String token = "550e8400-e29b-41d4-a716-446655440000";

        final KeyDataInput withToken = new KeyDataInput("orders:1", data, token);
        final KeyDataInput withTokenBack =
                (KeyDataInput) roundTripEntry(new AppendEntries.RaftLog(new TermIndex(1, 1), withToken));
        assertKeyDataInput("orders:1", data, withTokenBack);
        assertEquals(token, withTokenBack.getIdempotencyToken(),
                "the idempotency token must round-trip exactly");

        final KeyDataInput noToken = new KeyDataInput("orders:1", data);
        final KeyDataInput noTokenBack =
                (KeyDataInput) roundTripEntry(new AppendEntries.RaftLog(new TermIndex(1, 2), noToken));
        assertKeyDataInput("orders:1", data, noTokenBack);
        assertNull(noTokenBack.getIdempotencyToken(),
                "proto3's \"\" (no token) must map back to null — non-idempotent callers stay non-idempotent");
    }

    @Test
    void membershipChangeRoundTripsAsRaftLogEntry() throws Exception {
        // MEMBERSHIP Stage 1 (OQ-2 = (a)): a membership entry rides as an explicit
        // typed RaftLog oneof variant (string_entry's sibling), applied by the state
        // machine. One payload, both carriers — the same frame the wire sends.
        ClusterJoinRequest join = new ClusterJoinRequest()
                .setNodeId("member-2")
                .setNodeAddress(new NodeAddress("127.0.0.1:7002"))
                .setOperation(ClusterOperation.JOIN);
        ClusterJoinRequest joinBack = (ClusterJoinRequest) roundTripEntry(new AppendEntries.RaftLog(new TermIndex(4, 30), join));
        assertEquals("member-2", joinBack.nodeId());
        assertEquals(new NodeAddress("127.0.0.1:7002"), joinBack.nodeAddress());
        assertEquals(ClusterOperation.JOIN, joinBack.operation());

        // LEAVE: the member's address is not required to ride with it — an absent
        // address must stay absent (has-bit on the wire), not materialize as "".
        ClusterJoinRequest leave = new ClusterJoinRequest()
                .setNodeId("member-2")
                .setOperation(ClusterOperation.LEAVE);
        ClusterJoinRequest leaveBack = (ClusterJoinRequest) roundTripEntry(new AppendEntries.RaftLog(new TermIndex(4, 31), leave));
        assertEquals("member-2", leaveBack.nodeId());
        assertEquals(ClusterOperation.LEAVE, leaveBack.operation());
        assertEquals(null, leaveBack.nodeAddress(), "an absent member address must not materialize");
    }

    private static Object roundTripEntry(AppendEntries.RaftLog entry) throws Exception {
        AppendEntries ae = roundTrip(new AppendEntries(1, new TermIndex(1, 0), new TermIndex(1, 0), List.of(entry)));
        assertEquals(1, ae.getEntries().size());
        return ae.getEntries().get(0).getEntry();
    }

    @Test
    void keyDataOutputRoundTripsAsTheReadPayload() throws Exception {
        // B §3.2: a read reply carries a KeyDataOutput (key + data + version). It is not
        // an envelope frame — the codec exposes it as a named decode (WireCodec#decodeKeyDataOutput)
        // because the transport knows from the call site it is the reply to a read.
        Map<String, byte[]> data = Map.of("f1", new byte[]{1, 2}, "f2", new byte[]{(byte) 0xFF});
        KeyDataOutput output = new KeyDataOutput("orders:1", data, 42L);
        byte[] bytes = WireCodec.serialize(output);
        KeyDataOutput back = WireCodec.decodeKeyDataOutput(bytes);
        assertEquals("orders:1", back.getKey());
        assertEquals(42L, back.getVersion());
        assertEquals(data.keySet(), back.getData().keySet());
        for (Map.Entry<String, byte[]> e : data.entrySet()) {
            assertArrayEquals(e.getValue(), back.getData().get(e.getKey()),
                    "value for " + e.getKey() + " must match byte-for-byte");
        }
    }

    @Test
    void appendEntriesRoundTripPreservesEveryEntrySlot() throws Exception {
        KeyDataInput put = new KeyDataInput("k", Map.of("f", new byte[]{9}));
        KeyDataDeleteInput delete = new KeyDataDeleteInput("k");
        KeyDataExpireInput expire = new KeyDataExpireInput("k", Duration.ofMillis(1234));
        String heartbeat = "plain string entry";

        AppendEntries ae = new AppendEntries(3, new TermIndex(2, 8), new TermIndex(3, 12),
                List.of(
                        new AppendEntries.RaftLog(new TermIndex(3, 9), put),
                        new AppendEntries.RaftLog(new TermIndex(3, 10), delete),
                        new AppendEntries.RaftLog(new TermIndex(3, 11), expire),
                        new AppendEntries.RaftLog(new TermIndex(3, 12), heartbeat)));
        AppendEntries back = roundTrip(ae);

        assertEquals(3, back.getTerm());
        assertEquals(2, back.getPreviousLogTermIndex().getTerm());
        assertEquals(8, back.getPreviousLogTermIndex().getIndex());
        assertEquals(12, back.getLeaderCommitTermIndex().getIndex());
        assertEquals(4, back.getEntries().size());

        assertEquals(9, back.getEntries().get(0).getTermIndex().getIndex());
        assertEquals(KeyDataInput.class, back.getEntries().get(0).getEntry().getClass());
        assertKeyDataInput("k", Map.of("f", new byte[]{9}), (KeyDataInput) back.getEntries().get(0).getEntry());

        assertEquals(delete, back.getEntries().get(1).getEntry());
        assertEquals(KeyDataDeleteInput.class, back.getEntries().get(1).getEntry().getClass());

        assertEquals(expire, back.getEntries().get(2).getEntry());
        assertEquals(KeyDataExpireInput.class, back.getEntries().get(2).getEntry().getClass());

        assertEquals(heartbeat, back.getEntries().get(3).getEntry());
        assertEquals(String.class, back.getEntries().get(3).getEntry().getClass());
    }

    @Test
    void appendEntriesRoundTripPreservesPersistEntry() throws Exception {
        final AppendEntries.RaftLog entry = new AppendEntries.RaftLog(new TermIndex(3, 13),
                new KeyDataPersistInput("k"));
        final Object back = roundTripEntry(entry);
        assertEquals(new KeyDataPersistInput("k"), back);
        assertEquals(KeyDataPersistInput.class, back.getClass());
    }

    @Test
    void appendEntriesRejectsAnEntryTypeTheStateMachineDoesNotApply() {
        // The RaftLog oneof is the closed set the state machine applies
        // (KeyDataInput / KeyDataDeleteInput / KeyDataExpireInput / String). A POJO
        // that must ride the log must fail loudly here, not silently on the wire.
        AppendEntries bad = new AppendEntries(3, new TermIndex(2, 8), new TermIndex(3, 12),
                List.of(new AppendEntries.RaftLog(new TermIndex(3, 9), new java.util.ArrayList<>())));
        assertThrows(IllegalArgumentException.class, () -> WireCodec.serialize(bad));
    }

    @Test
    void emptyAppendEntriesHeartbeatRoundTrip() throws Exception {
        AppendEntries ae = new AppendEntries(5, new TermIndex(4, 100), new TermIndex(5, 100), List.of());
        AppendEntries back = roundTrip(ae);
        assertEquals(5, back.getTerm());
        assertTrue(back.getEntries().isEmpty());
    }

    @Test
    void envelopeKeepsMessageOrderPerFrame() throws Exception {
        // Each frame is one WireMessage envelope; a stream of frames keeps both order and
        // per-frame class identity (the receiver's instanceof dispatch chain).
        List<Object> wire = List.of(
                new Introduction("n1", new NodeAddress("127.0.0.1:1"), new TermIndex(1, 1)),
                new VoteRequest(2, "n2", new TermIndex(2, 5)),
                new Handshake(new NodeAddress("c:1"), new NodeAddress("t:1")),
                new AcknowledgeEntries(2, true, new TermIndex(2, 6)),
                new Acknowledgement());

        List<Object> back = new java.util.ArrayList<>(wire.size());
        for (Object message : wire) {
            back.add(WireCodec.deserialize(WireCodec.serialize(message)));
        }
        assertEquals(wire.size(), back.size());
        assertSame(wire.get(0).getClass(), back.get(0).getClass());
        assertEquals("n1", ((Introduction) back.get(0)).getId());
        assertEquals("n2", ((VoteRequest) back.get(1)).getCandidateId());
        assertEquals("t:1", ((Handshake) back.get(2)).getTarget().getAddress());
        AcknowledgeEntries ack = (AcknowledgeEntries) back.get(3);
        assertEquals(2, ack.getTerm());
        assertTrue(ack.isSuccess());
        assertTermIndexFields(2, 6, ack.getCurrentTermIndex());
        assertSame(wire.get(4).getClass(), back.get(4).getClass());
    }

    @Test
    void unknownFieldsFromANewerSenderAreTolerated() throws Exception {
        // Protocol Buffers is versioned by design: a field a receiver does not know
        // (added by a newer sender, or a different implementation of the IDL) must not
        // break the decode. The receiver still recovers every field it does know.
        WireMessage base = WireMessage.newBuilder()
                .setIntroduction(com.github.jocull.raftcache.lib.raft.messages.proto.Introduction.newBuilder()
                        .setId("n1")
                        .build())
                .build();
        // Unknown extension field 900 (varint) + the real envelope bytes. Tag = 900<<3|0.
        ByteArrayOutputStream frame = new ByteArrayOutputStream();
        CodedOutputStream output = CodedOutputStream.newInstance(frame);
        output.writeRawVarint64(7200L);
        output.writeRawVarint64(7L);
        frame.write(base.toByteArray());

        Object back = WireCodec.deserialize(frame.toByteArray());
        assertTrue(back instanceof Introduction, "unknown fields must not disturb the envelope");
        assertEquals("n1", ((Introduction) back).getId());
    }

    @Test
    void closedWireSetMatchesTheEnvelopeVariants() throws Exception {
        // (1) The envelope is a closed set of exactly 33 variants, field numbers 1..33 —
        // this pin freezes the numbering a cross-language sender (the Task 2 client)
        // would rely on. 22 (cache_flush_request) was added by FLUSHALL (2026-12-07);
        // 23/24 (failover_request/failover_response) by FAILOVER (2026-12-08);
        // 25/26 (log_fetch_request/log_fetch_response) by LEADER-CATCHUP (2026-12-21);
        // 27 (cache_persist_request) by PERSIST; 28/29 (cache_ttl_request/response) by TTL/PTTL;
        // 30–33 (cache_keys_request/response, cache_scan_request/response) by KEYS/SCAN.
        WireMessage.MessageCase[] variants = WireMessage.MessageCase.values();
        assertEquals(34, variants.length, "MESSAGE_NOT_SET + 33 frozen variants");
        Map<WireMessage.MessageCase, Integer> expected = new java.util.EnumMap<>(WireMessage.MessageCase.class);
        expected.put(WireMessage.MessageCase.ACKNOWLEDGE_ENTRIES, 1);
        expected.put(WireMessage.MessageCase.ANNOUNCE_CLUSTER_TOPOLOGY, 2);
        expected.put(WireMessage.MessageCase.APPEND_ENTRIES, 3);
        expected.put(WireMessage.MessageCase.INSTALL_SNAPSHOT, 4);
        expected.put(WireMessage.MessageCase.INSTALL_SNAPSHOT_RESPONSE, 5);
        expected.put(WireMessage.MessageCase.INTRODUCTION, 6);
        expected.put(WireMessage.MessageCase.PRE_VOTE_REQUEST, 7);
        expected.put(WireMessage.MessageCase.PRE_VOTE_RESPONSE, 8);
        expected.put(WireMessage.MessageCase.STATE_REQUEST, 9);
        expected.put(WireMessage.MessageCase.STATE_RESPONSE, 10);
        expected.put(WireMessage.MessageCase.VOTE_REQUEST, 11);
        expected.put(WireMessage.MessageCase.VOTE_RESPONSE, 12);
        expected.put(WireMessage.MessageCase.HANDSHAKE, 13);
        expected.put(WireMessage.MessageCase.ACKNOWLEDGEMENT, 14);
        expected.put(WireMessage.MessageCase.CACHE_DELETE_REQUEST, 15);
        expected.put(WireMessage.MessageCase.CACHE_EXPIRE_REQUEST, 16);
        expected.put(WireMessage.MessageCase.CACHE_PUT_REQUEST, 17);
        expected.put(WireMessage.MessageCase.CACHE_READ_REQUEST, 18);
        expected.put(WireMessage.MessageCase.CACHE_READ_RESPONSE, 19);
        expected.put(WireMessage.MessageCase.CACHE_WRITE_RESPONSE, 20);
        expected.put(WireMessage.MessageCase.CLUSTER_JOIN_REQUEST, 21);
        expected.put(WireMessage.MessageCase.CACHE_FLUSH_REQUEST, 22);
        expected.put(WireMessage.MessageCase.FAILOVER_REQUEST, 23);
        expected.put(WireMessage.MessageCase.FAILOVER_RESPONSE, 24);
        expected.put(WireMessage.MessageCase.LOG_FETCH_REQUEST, 25);
        expected.put(WireMessage.MessageCase.LOG_FETCH_RESPONSE, 26);
        expected.put(WireMessage.MessageCase.CACHE_PERSIST_REQUEST, 27);
        expected.put(WireMessage.MessageCase.CACHE_TTL_REQUEST, 28);
        expected.put(WireMessage.MessageCase.CACHE_TTL_RESPONSE, 29);
        expected.put(WireMessage.MessageCase.CACHE_KEYS_REQUEST, 30);
        expected.put(WireMessage.MessageCase.CACHE_KEYS_RESPONSE, 31);
        expected.put(WireMessage.MessageCase.CACHE_SCAN_REQUEST, 32);
        expected.put(WireMessage.MessageCase.CACHE_SCAN_RESPONSE, 33);
        assertEquals(33, expected.size());
        for (WireMessage.MessageCase variant : variants) {
            if (variant == WireMessage.MessageCase.MESSAGE_NOT_SET) {
                continue;
            }
            assertEquals((int) expected.get(variant), variant.getNumber(),
                    "frozen field number for " + variant.name() + " drifted");
        }

        // (2) Every POJO frame type round-trips to its exact class through
        // the codec (the receiver's instanceof dispatch chain).
        for (Object frame : List.of(
                new Introduction("n1", new NodeAddress("127.0.0.1:1"), new TermIndex(1, 1)),
                new AnnounceClusterTopology(List.of(
                        new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier("a", new NodeAddress("127.0.0.1:1")))),
                new StateRequest(),
                new StateResponse(new StateRequest(), "n1", new NodeAddress("127.0.0.1:1"),
                        NodeStates.FOLLOWER, 1, new TermIndex(1, 1), new TermIndex(1, 1)),
                new StateResponse(new StateRequest(), "n1", new NodeAddress("127.0.0.1:1"),
                        NodeStates.FOLLOWER, 1, new TermIndex(1, 1), new TermIndex(1, 1),
                        List.of(new NodeAddress("127.0.0.1:1"), new NodeAddress("127.0.0.1:2"))),
                new VoteRequest(1, "n1", new TermIndex(1, 1)),
                new VoteResponse(1, new TermIndex(1, 1), false),
                new PreVoteRequest(1, "n1", new TermIndex(1, 1)),
                new PreVoteResponse(1, false),
                new AcknowledgeEntries(1, true, new TermIndex(1, 1)),
                new AppendEntries(1, new TermIndex(1, 1), new TermIndex(1, 1), List.of()),
                new InstallSnapshot(1, "leader", 1, 1, 0L, new byte[]{1, 2, 3}, true),
                new InstallSnapshotResponse(1, 1, 0L),
                new Handshake(new NodeAddress("c:1"), new NodeAddress("t:1")),
                new Acknowledgement(),
                // B1 (2026-11-25): the client verb frames. The responses carry the
                // request's id, so the loop's round-trip check covers their correlation pin too.
                new CachePutRequest(new KeyDataInput("k", Map.of("f", new byte[]{1}))),
                new CacheDeleteRequest(new KeyDataDeleteInput("k")),
                new CacheExpireRequest(new KeyDataExpireInput("k", Duration.ofSeconds(30))),
                new CachePersistRequest(new KeyDataPersistInput("k")),
                new CacheTtlRequest("k"),
                new CacheTtlResponse(new StateRequest(), CacheStatus.OK, 1234L, null),
                new CacheTtlResponse(new StateRequest(), CacheStatus.NOT_LEADER, CacheTtlResponse.NO_KEY, null),
                new CacheKeysRequest("user:*"),
                new CacheKeysResponse(new StateRequest(), CacheStatus.OK, List.of("user:1"), null),
                new CacheScanRequest("0", "user:*", 10),
                new CacheScanResponse(new StateRequest(), CacheStatus.OK, "0", List.of("user:1"), null),
                // FLUSHALL (2026-12-07): the empty-marker verb frame (variant 22).
                new CacheFlushRequest(new KeyDataFlushInput()),
                new CacheReadRequest("k"),
                new CacheWriteResponse(new StateRequest(), CacheStatus.OK, new NodeAddress("127.0.0.1:9")),
                new CacheWriteResponse(new StateRequest(), CacheStatus.NOT_LEADER, null),
                new CacheReadResponse(new StateRequest(), true,
                        new KeyDataOutput("k", Map.of("f", new byte[]{1}), 7L)),
                new CacheReadResponse(new StateRequest(), false, null),
                // MEMBERSHIP Stage 1 (2026-11-27): the membership verb (one frame, both
                // halves — JOIN carries the member's address; LEAVE may omit it).
                new ClusterJoinRequest().setNodeId("node-2")
                        .setNodeAddress(new NodeAddress("127.0.0.1:7002"))
                        .setOperation(ClusterOperation.JOIN),
                new ClusterJoinRequest().setNodeId("node-3").setOperation(ClusterOperation.LEAVE),
                // FAILOVER (2026-12-08): the handover verb frames (variants 23/24).
                // The response carries the request's id, so the round-trip check covers
                // its correlation pin too — each status value gets its own frame.
                new FailoverRequest(),
                new FailoverResponse(new FailoverRequest(), FailoverStatus.INITIATED),
                new FailoverResponse(new FailoverRequest(), FailoverStatus.ALREADY_LEADER),
                new FailoverResponse(new FailoverRequest(), FailoverStatus.REJECTED),
                // LEADER-CATCHUP (2026-12-21): the fetch pair (variants 25/26) — the
                // committed prefix the leader is missing and the holder's honest reply
                // (covered true with its entries, or covered false when it compacted
                // the range away — each coverage shape gets its own frame).
                new LogFetchRequest(new TermIndex(1, 41), new TermIndex(2, 45)),
                new LogFetchResponse(new LogFetchRequest(new TermIndex(1, 41), new TermIndex(2, 45)), true,
                        List.of(new AppendEntries.RaftLog(new TermIndex(1, 42),
                                new KeyDataInput("k", Map.of("f", new byte[]{1})))),
                        new TermIndex(2, 45)),
                new LogFetchResponse(new LogFetchRequest(new TermIndex(1, 41), new TermIndex(2, 45)), false,
                        List.of(), new TermIndex(2, 40)),
                // The compaction-edge fallback (2026-12-22): covered false but the
                // holder offers its in-memory state — the payload rides as opaque bytes
                // with its applied boundary.
                new LogFetchResponse(new LogFetchRequest(new TermIndex(1, 41), new TermIndex(2, 45)), false,
                        List.of(), new TermIndex(2, 40), new byte[]{1, 2, 3}, 40L),
                // PERSIST: the TTL-clear verb (variant 27).
                new CachePersistRequest(new KeyDataPersistInput("k")),
                // TTL/PTTL: the server-computed remaining-TTL read verb (variants 28/29).
                new CacheTtlRequest("k"),
                new CacheTtlResponse(new CacheTtlRequest("k"), CacheStatus.OK, 1234L, null),
                // KEYS/SCAN: the enumeration verb frames (variants 30–33).
                new CacheKeysRequest("user:*"),
                new CacheKeysResponse(new CacheKeysRequest("user:*"), CacheStatus.OK, List.of("user:1"), null),
                new CacheScanRequest("0", "user:*", 10),
                new CacheScanResponse(new CacheScanRequest("0", "user:*", 10), CacheStatus.OK, "0",
                        List.of("user:1"), null))) {
            Object back = WireCodec.deserialize(WireCodec.serialize(frame));
            assertEquals(frame.getClass(), back.getClass(),
                    frame.getClass().getName() + " must round-trip to its exact class");
            // The envelope's type tag must be a valid frozen variant (no drift outside 1..33).
            int number = WireMessage.parseFrom(WireCodec.serialize(frame)).getMessageCase().getNumber();
            assertTrue(number >= 1 && number <= 33,
                    frame.getClass().getName() + " must carry a valid envelope tag, got " + number);
        }
        // The 1:1 wire value mapping pins (field values, not just the class): the request's
        // exact requestId must come back so NodeRequests#completeRequest can correlate.
        {
            // Note (same as the PUT pin above): KeyDataInput/Output #equals compares byte[]
            // values by identity, so compare key, keySet and bytes field-by-field.
            CachePutRequest put = new CachePutRequest(new KeyDataInput("k", Map.of("f", new byte[]{1})));
            CachePutRequest putBack = (CachePutRequest) WireCodec.deserialize(WireCodec.serialize(put));
            assertEquals(put.getRequestId(), putBack.getRequestId(), "request id must round-trip exactly");
            assertKeyDataInput("k", Map.of("f", new byte[]{1}), putBack.getPayload());

            CacheWriteResponse ok = new CacheWriteResponse(put, CacheStatus.OK, new NodeAddress("127.0.0.1:9"));
            CacheWriteResponse okBack = (CacheWriteResponse) WireCodec.deserialize(WireCodec.serialize(ok));
            assertEquals(ok.getRequestId(), okBack.getRequestId());
            assertEquals(CacheStatus.OK, okBack.getStatus());
            assertEquals(new NodeAddress("127.0.0.1:9"), okBack.getLeaderHint());

            Map<String, byte[]> readData = Map.of("f", new byte[]{1});
            CacheReadResponse read = new CacheReadResponse(put, true, new KeyDataOutput("k", readData, 7L));
            CacheReadResponse readBack = (CacheReadResponse) WireCodec.deserialize(WireCodec.serialize(read));
            assertEquals(read.getRequestId(), readBack.getRequestId());
            assertTrue(readBack.isFound());
            KeyDataOutput readValue = readBack.getValue();
            assertEquals("k", readValue.getKey());
            assertEquals(readData.keySet(), readValue.getData().keySet());
            for (Map.Entry<String, byte[]> e : readData.entrySet()) {
                assertTrue(java.util.Arrays.equals(e.getValue(), readValue.getData().get(e.getKey())),
                        "value for " + e.getKey() + " must match byte-for-byte");
            }
            assertEquals(7L, readValue.getVersion());

            // UNSPECIFIED (proto zero value) round-trips 1:1 too, but a null leader hint
            // must stay null (has-bit is the discriminator on the wire).
            CacheWriteResponse unspecified = new CacheWriteResponse(put, CacheStatus.UNSPECIFIED, null);
            CacheWriteResponse unspecifiedBack = (CacheWriteResponse) WireCodec.deserialize(WireCodec.serialize(unspecified));
            assertEquals(CacheStatus.UNSPECIFIED, unspecifiedBack.getStatus());
            assertEquals(null, unspecifiedBack.getLeaderHint());

            // MEMBERSHIP Stage 1 (2026-11-27): the membership frame round-trips its value
            // fields 1:1 — JOIN names the member and its address; LEAVE's absent
            // address must stay absent (has-bit is the discriminator), not turn into "".
            ClusterJoinRequest join = new ClusterJoinRequest()
                    .setNodeId("member-2")
                    .setNodeAddress(new NodeAddress("127.0.0.1:7002"))
                    .setOperation(ClusterOperation.JOIN);
            ClusterJoinRequest joinBack = (ClusterJoinRequest) WireCodec.deserialize(WireCodec.serialize(join));
            assertEquals("member-2", joinBack.nodeId());
            assertEquals(new NodeAddress("127.0.0.1:7002"), joinBack.nodeAddress());
            assertEquals(ClusterOperation.JOIN, joinBack.operation());

            ClusterJoinRequest leave = new ClusterJoinRequest()
                    .setNodeId("member-2")
                    .setOperation(ClusterOperation.LEAVE);
            ClusterJoinRequest leaveBack = (ClusterJoinRequest) WireCodec.deserialize(WireCodec.serialize(leave));
            assertEquals("member-2", leaveBack.nodeId());
            assertEquals(ClusterOperation.LEAVE, leaveBack.operation());
            assertEquals(null, leaveBack.nodeAddress(), "an absent member address must not materialize");
        }

        // (3) Anything OUTSIDE the closed set is rejected with a clear error — including the
        // value types and payloads that must ride INSIDE their frames (not as envelope variants).
        assertThrows(IllegalArgumentException.class, () -> WireCodec.serialize(new TermIndex(1, 1)),
                "TermIndex is a value type, not a frame");
        assertThrows(IllegalArgumentException.class, () -> WireCodec.serialize(new NodeAddress("127.0.0.1:1")),
                "NodeAddress is a value type, not a frame");
        assertThrows(IllegalArgumentException.class,
                () -> WireCodec.serialize(new KeyDataInput("k", Map.of("f", new byte[]{1}))),
                "KeyDataInput rides inside an AppendEntries entry, not as an envelope variant");
        assertThrows(IllegalArgumentException.class, () -> WireCodec.serialize(new Snapshot(1, 1, Map.of())),
                "a state-machine type never rides a raw wire frame");
    }

    // OQ-6 = (i): the mixed-version boundary, pinned as behavior. A pre-MEMBERSHIP
    // binary's envelope knows variants 1..20 only — it cannot name variant 21, so
    // a membership frame parses under its definition as nothing-at-all. It is a
    // loud refusal, not a guess; this test freezes both halves of that.

    @Test
    void aMembershipFrameIsInvisibleToAPreMembershipDefinition() throws Exception {
        // (1) The current codec ships variant 21 — the frame carries the membership verb.
        ClusterJoinRequest join = new ClusterJoinRequest()
                .setNodeId("member-2")
                .setNodeAddress(new NodeAddress("127.0.0.1:7002"))
                .setOperation(ClusterOperation.JOIN);
        byte[] frame = WireCodec.serialize(join);
        WireMessage fresh = WireMessage.parseFrom(frame);
        assertEquals(WireMessage.MessageCase.CLUSTER_JOIN_REQUEST, fresh.getMessageCase());
        assertTrue(fresh.hasClusterJoinRequest());

        // (2) The same bytes, decoded the way a 1..20-only envelope definition parses:
        // field 21 exists only as an unknown field — the oneof stays empty
        // (the MESSAGE_NOT_SET state), and nothing is invented for it.
        Descriptors.Descriptor oldEnvelope = preMembershipFile()
                .findMessageTypeByName("WireMessage");
        Descriptors.OneofDescriptor oldMessageOneof = oldEnvelope.getOneofs().get(0);
        assertEquals("message", oldMessageOneof.getName(), "the old envelope still declares its 'message' oneof");
        DynamicMessage oldView = DynamicMessage.newBuilder(oldEnvelope).mergeFrom(frame).build();
        assertFalse(oldView.hasOneof(oldMessageOneof),
                "a 21-frame under the 1..20 definition leaves the oneof unset (MESSAGE_NOT_SET)");
        assertTrue(oldView.getUnknownFields().hasField(21),
                "the variant-21 payload really rides the wire — the old binary can only see it as unknown");

        // (3) And the codec refuses a MESSAGE_NOT_SET envelope loudly — that is the
        // decided boundary (OQ-6 = (i)): throw, never guess which frame was meant.
        byte[] emptyEnvelope = WireMessage.getDefaultInstance().toByteArray();
        InvalidProtocolBufferException refusal = assertThrows(InvalidProtocolBufferException.class,
                () -> WireCodec.deserialize(emptyEnvelope));
        assertTrue(refusal.getMessage().contains("MESSAGE_NOT_SET"),
                "the refusal must say which variant is missing, got: " + refusal.getMessage());
    }

    /**
     * The wire's own file descriptor, rebuilt exactly as a pre-MEMBERSHIP binary
     * carries it: the same {@code WireMessage} envelope, minus the
     * {@code cluster_join_request} field (variant 21) — so its number is unknown
     * to it and it parses out as an unknown field.
     */
    private static Descriptors.FileDescriptor preMembershipFile() throws Exception {
        Descriptors.FileDescriptor current = WireMessage.getDescriptor().getFile();
        DescriptorProtos.FileDescriptorProto.Builder file = current.toProto().toBuilder();
        for (int i = 0; i < file.getMessageTypeCount(); i++) {
            DescriptorProtos.DescriptorProto type = file.getMessageType(i);
            if (!type.getName().equals("WireMessage")) {
                continue;
            }
            ArrayList<DescriptorProtos.FieldDescriptorProto> kept = new ArrayList<>();
            for (DescriptorProtos.FieldDescriptorProto field : type.getFieldList()) {
                if (field.getNumber() != 21) {
                    kept.add(field);
                }
            }
            file.setMessageType(i, type.toBuilder().clearField().addAllField(kept));
        }
        Descriptors.FileDescriptor[] dependencies =
                current.getDependencies().toArray(new Descriptors.FileDescriptor[0]);
        return Descriptors.FileDescriptor.buildFrom(file.build(), dependencies);
    }
}