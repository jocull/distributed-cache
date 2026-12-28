package com.github.jocull.raftcache.lib.raft.messages;

import com.github.jocull.raftcache.lib.communication.KeyDataDeleteInput;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;
import com.github.jocull.raftcache.lib.communication.KeyDataFlushInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.communication.KeyDataReadInput;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.middleware.Acknowledgement;
import com.github.jocull.raftcache.lib.raft.middleware.Handshake;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.raft.messages.proto.WireMessage;
import com.google.protobuf.ByteString;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The wire codec (Task 1, Step B): the single boundary between the JVM message
 * types of {@code lib/raft/messages} (+ the two channel frames) and the Protocol
 * Buffers contract in {@code src/main/proto/wire.proto}. Everything the node
 * dispatches on crosses this class — and only this class.
 *
 * <h2>Frame contract</h2>
 * One {@link WireMessage} per frame (the envelope {@code oneof} in
 * {@code wire.proto}). The 4-byte big-endian length prefix, the 64 MB frame cap,
 * and the framing itself stay in {@code SocketChannelMiddleware}; this codec maps
 * the bytes inside one frame. The envelope is the wire-level type tag: a receiver
 * picks the message decoder from it WITHOUT loading any JVM class, which is the
 * cross-language property the remote client (Task 2) needs.
 *
 * <h2>Closed set</h2>
 * Exactly 22 types ride the wire as frames:
 * {@link Introduction}, {@link AnnounceClusterTopology}, {@link StateRequest},
 * {@link StateResponse}, {@link VoteRequest}, {@link VoteResponse},
 * {@link PreVoteRequest}, {@link PreVoteResponse}, {@link AppendEntries},
 * {@link AcknowledgeEntries}, {@link InstallSnapshot}, {@link InstallSnapshotResponse},
 * {@link Handshake}, {@link Acknowledgement} — and, since client B step B1
 * (2026-11-25, B §3.1), the seven client cache verbs: {@link CachePutRequest},
 * {@link CacheDeleteRequest}, {@link CacheExpireRequest}, {@link CacheReadRequest},
 * {@link CacheWriteResponse}, {@link CacheReadResponse}, {@link CacheFlushRequest}
 * (since FLUSHALL, 2026-12-07 — an empty marker payload; the same payload also
 * rides as a {@code RaftLog} entry) — and, since MEMBERSHIP Stage 1 (2026-11-27),
 * the membership verb {@link ClusterJoinRequest} (join/leave of one named member;
 * the same payload also rides as a {@code RaftLog} entry), the handover pair
 * {@link FailoverRequest}/{@link FailoverResponse} (since FAILOVER, 2026-12-08),
 * and the fetch pair {@link LogFetchRequest}/{@link LogFetchResponse} (since
 * LEADER-CATCHUP, 2026-12-21 — the takeover catch-up's missing committed prefix;
 * its entries ride the same {@code RaftLog} oneof).
 * Value types ({@link TermIndex}, both {@code NodeIdentifier}s, {@link NodeAddress})
 * and the {@code KeyData*} payloads are NOT frame types — they travel as nested
 * fields of the messages that carry them ({@code RaftLog.oneof entry} and
 * {@code InstallSnapshot.payload} bytes). Anything else handed to
 * {@link #serialize(Object)} is rejected with a clear error, so a POJO that must
 * cross the wire gets a loud failure here rather than a silent wire miss.
 *
 * <h2>Fidelity notes</h2>
 * <ul>
 *   <li>A {@link StateRequest} round-trips its exact {@link UUID}: the receiver
 *       correlates the {@link StateResponse} by request id
 *       ({@code NodeRequests#completeRequest}), so the id is reconstructed via the
 *       package-private {@code Request(UUID)} factories, not re-drawn.</li>
 *   <li>{@link AppendEntries.RaftLog#getEntry()} is typed {@code Object}; the codec
 *       dispatches on the six entry types the state machine applies
 *       ({@link KeyDataInput} / {@link KeyDataDeleteInput} / {@link KeyDataExpireInput}
 *       / {@link KeyDataFlushInput} / {@link String} / {@link ClusterJoinRequest})
 *       — the same closed set as the proto {@code RaftLog} oneof — and preserves
 *       the nested-class identity of the entry.</li>
 *   <li>{@link InstallSnapshot#getPayload()} must be a {@code byte[]} chunk on the
 *       way out (it is the leader's serialized state-machine capture) and comes
 *       back byte-for-byte.</li>
 *   <li>{@code map<string, bytes>}: the POJO side copies values ({@code Map.copyOf}
 *       / immutable lists), so a round-tripped {@code Map} is a fresh immutable
 *       instance with equal contents, byte-for-byte values — not the same arrays.</li>
 * </ul>
 *
 * <p>This class lives in {@code lib.raft.messages} so it can call the
 * package-private wire-reconstruction factories on {@code Request}/{@code StateRequest}.
 */
public final class WireCodec {
    private static final int FRAME_VARIANTS = 33;

    private WireCodec() {
    }

    /**
     * Force one serialize + deserialize round-trip of every closed-set frame type (plus
     * the raw {@code KeyDataOutput} payload), purely to pay the one-time cost of the
     * protocol-buffers machinery: the generated message classes are lazily initialized,
     * so the FIRST call that touches any of them pays for class loading and the
     * descriptor-pool bootstrap — a few hundred ms on a cold JVM.
     *
     * <p>Moves that cost to whichever thread runs it — {@code SocketChannelMiddleware}'s
     * static initializer calls it on setup, before the first wire frame can be encoded —
     * so no hot-path thread ever pays it. Idempotent (class-initialization is
     * once-per-classloader): on a warm JVM it is a handful of trivial round-trips.
     * A failure here is a codec regression (self-produced frames always round-trip), so
     * it fails fast on setup rather than inheriting the cost mid-replication later.
     */
    public static void warmUp() {
        try {
            warmUpOrThrow();
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            throw new IllegalStateException("WireCodec warm-up round-trip failed", e);
        }
    }

    private static void warmUpOrThrow() throws com.google.protobuf.InvalidProtocolBufferException {
        roundTrip(new Introduction("warm", new NodeAddress("loopback:1"), new TermIndex(0, 0L)));
        roundTrip(new AnnounceClusterTopology(
                List.of(new NodeIdentifier("warm", new NodeAddress("loopback:1")))));
        roundTrip(new StateRequest());
        roundTrip(new StateResponse(new Request(), "warm", new NodeAddress("loopback:1"),
                NodeStates.LEADER, 1, new TermIndex(1, 1L), new TermIndex(1, 1L),
                List.of(new NodeAddress("loopback:1"))));
        // COMMITTED-INDEX VOTE RULE (defect #6): both presence paths — a reported committed
        // point and a legacy frame (null -> absent on the wire, back to null, not (0,0)).
        roundTrip(new VoteRequest(1, "warm", new TermIndex(0, 0L), new TermIndex(0, 0L)));
        roundTrip(new VoteRequest(1, "warm", new TermIndex(0, 0L), null));
        roundTrip(new VoteResponse(1, new TermIndex(1, 1L), true));
        roundTrip(new PreVoteRequest(2, "warm", new TermIndex(0, 0L)));
        roundTrip(new PreVoteResponse(2, true));
        roundTrip(new AcknowledgeEntries(1, true, new TermIndex(1, 1L)));
        // The replication frame is the hot path that paid the cold cost — exercise it with
        // ALL eight RaftLog entry variants so every nested type (KeyData* payloads, String,
        // membership) is class-loaded, not just the one the cluster happens to send first.
        roundTrip(new AppendEntries(1, new TermIndex(0, 0L), new TermIndex(1, 1L), List.of(
                new AppendEntries.RaftLog(new TermIndex(1, 1L),
                        new KeyDataInput("warm", Map.of("d", new byte[]{1}))),
                new AppendEntries.RaftLog(new TermIndex(1, 2L),
                        new KeyDataDeleteInput("warm")),
                new AppendEntries.RaftLog(new TermIndex(1, 3L),
                        new KeyDataExpireInput("warm", Duration.ofMillis(1))),
                new AppendEntries.RaftLog(new TermIndex(1, 4L),
                        new KeyDataFlushInput()),
                new AppendEntries.RaftLog(new TermIndex(1, 5L), "warm-string-entry"),
                new AppendEntries.RaftLog(new TermIndex(1, 6L),
                        clusterJoinSample()),
                // READS-VIA-RAFT (2026-12-09): the read-only entry variant.
                new AppendEntries.RaftLog(new TermIndex(1, 7L),
                        new KeyDataReadInput("warm")),
                // PERSIST: the TTL-clear entry variant.
                new AppendEntries.RaftLog(new TermIndex(1, 8L),
                        new KeyDataPersistInput("warm")))));
        roundTrip(new InstallSnapshot(1, "warm", 1L, 1, 0L, new byte[]{1, 2, 3}, true));
        roundTrip(new InstallSnapshotResponse(1, 1L, 0L));
        roundTrip(new Handshake(new NodeAddress("loopback:1"), new NodeAddress("loopback:2")));
        roundTrip(new Handshake(new NodeAddress("loopback:1"), new NodeAddress("loopback:2"), "s3cret"));
        roundTrip(new Acknowledgement());
        roundTrip(new CachePutRequest(new KeyDataInput("warm", Map.of("d", new byte[]{1}))));
        roundTrip(new CacheDeleteRequest(new KeyDataDeleteInput("warm")));
        roundTrip(new CacheExpireRequest(new KeyDataExpireInput("warm", Duration.ofMillis(1))));
        roundTrip(new CachePersistRequest(new KeyDataPersistInput("warm")));
        roundTrip(new CacheTtlRequest("warm"));
        roundTrip(new CacheTtlResponse(new Request(), CacheStatus.OK, 1234L, new NodeAddress("loopback:1")));
        roundTrip(new CacheTtlResponse(new Request(), CacheStatus.NOT_LEADER, CacheTtlResponse.NO_KEY,
                new NodeAddress("loopback:3")));
        roundTrip(new CacheKeysRequest("warm:*"));
        roundTrip(new CacheKeysResponse(new Request(), CacheStatus.OK, List.of("warm:1", "warm:2"),
                new NodeAddress("loopback:1")));
        roundTrip(new CacheScanRequest("0", "warm:*", 10));
        roundTrip(new CacheScanResponse(new Request(), CacheStatus.OK, "2", List.of("warm:1", "warm:2"), null));
        roundTrip(new CacheReadRequest("warm"));
        roundTrip(new CacheWriteResponse(new Request(), CacheStatus.OK, new NodeAddress("loopback:1")));
        roundTrip(new CacheReadResponse(new Request(), true,
                new KeyDataOutput("warm", Map.of("d", new byte[]{1}), 1L)));
        // READS-VIA-RAFT (2026-12-09): the NOT_LEADER reply shape (found/value must be
        // absent — the client rotates on the status, never trusts the payload).
        roundTrip(new CacheReadResponse(new Request(), CacheStatus.NOT_LEADER, false, null,
                new NodeAddress("loopback:3")));
        roundTrip(new CacheFlushRequest(new KeyDataFlushInput()));
        roundTrip(clusterJoinSample());
        // FAILOVER (2026-12-08, FAILOVER.md): the operator-initiated handover frame pair.
        roundTrip(new FailoverRequest());
        roundTrip(new FailoverResponse(new Request(), FailoverStatus.INITIATED));
        // LEADER-CATCHUP (2026-12-21, LEADER-CATCHUP-SPEC.md): the fetch pair —
        // the covered path (entries ride the shared RaftLog oneof) and the
        // compacted-edge path (covered=false, no entries).
        roundTrip(new LogFetchRequest(new TermIndex(1, 1L), new TermIndex(1, 3L)));
        roundTrip(new LogFetchResponse(new Request(), true, List.of(
                new AppendEntries.RaftLog(new TermIndex(1, 2L),
                        new KeyDataInput("warm", Map.of("d", new byte[]{1}))),
                new AppendEntries.RaftLog(new TermIndex(1, 3L),
                        new KeyDataDeleteInput("warm"))), new TermIndex(1, 3L)));
        roundTrip(new LogFetchResponse(new Request(), false, List.of(), new TermIndex(1, 2L)));
        // The compaction-edge fallback (2026-12-22): covered=false but the
        // holder offers its in-memory state — the payload crosses as opaque
        // bytes (the same shape InstallSnapshot's payload takes).
        roundTrip(new LogFetchResponse(new Request(), false, List.of(), new TermIndex(1, 2L),
                new byte[]{1, 2, 3, 4}, 2L));
        // The read payload is not a frame variant — it crosses as raw bytes (B §3.2),
        // so round-trip it through its own pair.
        decodeKeyDataOutput(serialize(new KeyDataOutput("warm", Map.of("d", new byte[]{1}), 1L)));
    }

    private static ClusterJoinRequest clusterJoinSample() {
        ClusterJoinRequest request = new ClusterJoinRequest();
        request.setNodeId("warm");
        request.setNodeAddress(new NodeAddress("loopback:1"));
        request.setOperation(ClusterOperation.JOIN);
        return request;
    }

    private static void roundTrip(Object message) throws com.google.protobuf.InvalidProtocolBufferException {
        deserialize(serialize(message));
    }

    /**
     * Encode one wire frame (one of the 24 frame types) to its protocol-buffers bytes.
     *
     * @param message a wire message — one of the closed set above, or one of the
     *                {@code KeyData*} payloads (for the read response, B §3.2)
     * @return the frame bytes (the length prefix is added by the transport)
     * @throws IllegalArgumentException if the type is not in the closed set — the
     *                                  message names the unsupported type
     */
    public static byte[] serialize(Object message) {
        if (message instanceof Introduction) {
            return WireMessage.newBuilder().setIntroduction(toProto((Introduction) message)).build().toByteArray();
        }
        if (message instanceof AnnounceClusterTopology) {
            return WireMessage.newBuilder().setAnnounceClusterTopology(toProto((AnnounceClusterTopology) message)).build().toByteArray();
        }
        if (message instanceof StateRequest) {
            return WireMessage.newBuilder().setStateRequest(toProto((StateRequest) message)).build().toByteArray();
        }
        if (message instanceof StateResponse) {
            return WireMessage.newBuilder().setStateResponse(toProto((StateResponse) message)).build().toByteArray();
        }
        if (message instanceof VoteRequest) {
            return WireMessage.newBuilder().setVoteRequest(toProto((VoteRequest) message)).build().toByteArray();
        }
        if (message instanceof VoteResponse) {
            return WireMessage.newBuilder().setVoteResponse(toProto((VoteResponse) message)).build().toByteArray();
        }
        if (message instanceof PreVoteRequest) {
            return WireMessage.newBuilder().setPreVoteRequest(toProto((PreVoteRequest) message)).build().toByteArray();
        }
        if (message instanceof PreVoteResponse) {
            return WireMessage.newBuilder().setPreVoteResponse(toProto((PreVoteResponse) message)).build().toByteArray();
        }
        if (message instanceof AcknowledgeEntries) {
            return WireMessage.newBuilder().setAcknowledgeEntries(toProto((AcknowledgeEntries) message)).build().toByteArray();
        }
        if (message instanceof AppendEntries) {
            return WireMessage.newBuilder().setAppendEntries(toProto((AppendEntries) message)).build().toByteArray();
        }
        if (message instanceof InstallSnapshot) {
            return WireMessage.newBuilder().setInstallSnapshot(toProto((InstallSnapshot) message)).build().toByteArray();
        }
        if (message instanceof InstallSnapshotResponse) {
            return WireMessage.newBuilder().setInstallSnapshotResponse(toProto((InstallSnapshotResponse) message)).build().toByteArray();
        }
        if (message instanceof Handshake) {
            return WireMessage.newBuilder().setHandshake(toProto((Handshake) message)).build().toByteArray();
        }
        if (message instanceof Acknowledgement) {
            return WireMessage.newBuilder().setAcknowledgement(com.github.jocull.raftcache.lib.raft.messages.proto.Acknowledgement.getDefaultInstance()).build().toByteArray();
        }
        if (message instanceof CachePutRequest) {
            return WireMessage.newBuilder().setCachePutRequest(toProto((CachePutRequest) message)).build().toByteArray();
        }
        if (message instanceof CacheDeleteRequest) {
            return WireMessage.newBuilder().setCacheDeleteRequest(toProto((CacheDeleteRequest) message)).build().toByteArray();
        }
        if (message instanceof CacheExpireRequest) {
            return WireMessage.newBuilder().setCacheExpireRequest(toProto((CacheExpireRequest) message)).build().toByteArray();
        }
        if (message instanceof CachePersistRequest) {
            return WireMessage.newBuilder().setCachePersistRequest(toProto((CachePersistRequest) message)).build().toByteArray();
        }
        if (message instanceof CacheTtlRequest) {
            return WireMessage.newBuilder().setCacheTtlRequest(toProto((CacheTtlRequest) message)).build().toByteArray();
        }
        if (message instanceof CacheTtlResponse) {
            return WireMessage.newBuilder().setCacheTtlResponse(toProto((CacheTtlResponse) message)).build().toByteArray();
        }
        if (message instanceof CacheKeysRequest) {
            return WireMessage.newBuilder().setCacheKeysRequest(toProto((CacheKeysRequest) message)).build().toByteArray();
        }
        if (message instanceof CacheKeysResponse) {
            return WireMessage.newBuilder().setCacheKeysResponse(toProto((CacheKeysResponse) message)).build().toByteArray();
        }
        if (message instanceof CacheScanRequest) {
            return WireMessage.newBuilder().setCacheScanRequest(toProto((CacheScanRequest) message)).build().toByteArray();
        }
        if (message instanceof CacheScanResponse) {
            return WireMessage.newBuilder().setCacheScanResponse(toProto((CacheScanResponse) message)).build().toByteArray();
        }
        if (message instanceof CacheReadRequest) {
            return WireMessage.newBuilder().setCacheReadRequest(toProto((CacheReadRequest) message)).build().toByteArray();
        }
        if (message instanceof CacheWriteResponse) {
            return WireMessage.newBuilder().setCacheWriteResponse(toProto((CacheWriteResponse) message)).build().toByteArray();
        }
        if (message instanceof CacheReadResponse) {
            return WireMessage.newBuilder().setCacheReadResponse(toProto((CacheReadResponse) message)).build().toByteArray();
        }
        if (message instanceof CacheFlushRequest) {
            return WireMessage.newBuilder().setCacheFlushRequest(toProto((CacheFlushRequest) message)).build().toByteArray();
        }
        if (message instanceof ClusterJoinRequest) {
            return WireMessage.newBuilder().setClusterJoinRequest(toProto((ClusterJoinRequest) message)).build().toByteArray();
        }
        if (message instanceof FailoverRequest) {
            return WireMessage.newBuilder().setFailoverRequest(toProto((FailoverRequest) message)).build().toByteArray();
        }
        if (message instanceof FailoverResponse) {
            return WireMessage.newBuilder().setFailoverResponse(toProto((FailoverResponse) message)).build().toByteArray();
        }
        if (message instanceof LogFetchRequest) {
            return WireMessage.newBuilder().setLogFetchRequest(toProto((LogFetchRequest) message)).build().toByteArray();
        }
        if (message instanceof LogFetchResponse) {
            return WireMessage.newBuilder().setLogFetchResponse(toProto((LogFetchResponse) message)).build().toByteArray();
        }
        if (message instanceof KeyDataOutput) {
            // The read response (B §3.2) — a payload, not a frame: no envelope variant,
            // so the raw protocol-buffers bytes are the wire form. The transport
            // distinguishes it by call site (the reply to a registered read), not by type tag.
            return toProto((KeyDataOutput) message).toByteArray();
        }
        throw new IllegalArgumentException(
                "Not a wire type (none of the " + FRAME_VARIANTS + " frame variants): "
                        + message.getClass().getName()
                        + " — the closed wire set is documented on WireCodec");
    }

    /**
     * Decode one wire frame back to a JVM message of the exact wire type.
     *
     * @param bytes the frame bytes (as produced by {@link #serialize(Object)})
     * @return the decoded message — always one of the closed-set types
     * @throws com.google.protobuf.InvalidProtocolBufferException if the bytes are not a
     *                                                            well-formed wire message
     */
    @SuppressWarnings("deprecation")
    public static Object deserialize(byte[] bytes) throws com.google.protobuf.InvalidProtocolBufferException {
        WireMessage message = WireMessage.parseFrom(bytes);
        switch (message.getMessageCase()) {
            case INTRODUCTION:
                return fromProto(message.getIntroduction());
            case ANNOUNCE_CLUSTER_TOPOLOGY:
                return fromProto(message.getAnnounceClusterTopology());
            case STATE_REQUEST:
                return fromProto(message.getStateRequest());
            case STATE_RESPONSE:
                return fromProto(message.getStateResponse());
            case VOTE_REQUEST:
                return fromProto(message.getVoteRequest());
            case VOTE_RESPONSE:
                return fromProto(message.getVoteResponse());
            case PRE_VOTE_REQUEST:
                return fromProto(message.getPreVoteRequest());
            case PRE_VOTE_RESPONSE:
                return fromProto(message.getPreVoteResponse());
            case ACKNOWLEDGE_ENTRIES:
                return fromProto(message.getAcknowledgeEntries());
            case APPEND_ENTRIES:
                return fromProto(message.getAppendEntries());
            case INSTALL_SNAPSHOT:
                return fromProto(message.getInstallSnapshot());
            case INSTALL_SNAPSHOT_RESPONSE:
                return fromProto(message.getInstallSnapshotResponse());
            case HANDSHAKE:
                return fromProto(message.getHandshake());
            case ACKNOWLEDGEMENT:
                return new Acknowledgement();
            case CACHE_PUT_REQUEST:
                return fromProto(message.getCachePutRequest());
            case CACHE_DELETE_REQUEST:
                return fromProto(message.getCacheDeleteRequest());
            case CACHE_EXPIRE_REQUEST:
                return fromProto(message.getCacheExpireRequest());
            case CACHE_PERSIST_REQUEST:
                return fromProto(message.getCachePersistRequest());
            case CACHE_TTL_REQUEST:
                return fromProto(message.getCacheTtlRequest());
            case CACHE_TTL_RESPONSE:
                return fromProto(message.getCacheTtlResponse());
            case CACHE_KEYS_REQUEST:
                return fromProto(message.getCacheKeysRequest());
            case CACHE_KEYS_RESPONSE:
                return fromProto(message.getCacheKeysResponse());
            case CACHE_SCAN_REQUEST:
                return fromProto(message.getCacheScanRequest());
            case CACHE_SCAN_RESPONSE:
                return fromProto(message.getCacheScanResponse());
            case CACHE_READ_REQUEST:
                return fromProto(message.getCacheReadRequest());
            case CACHE_WRITE_RESPONSE:
                return fromProto(message.getCacheWriteResponse());
            case CACHE_READ_RESPONSE:
                return fromProto(message.getCacheReadResponse());
            case CACHE_FLUSH_REQUEST:
                return fromProto(message.getCacheFlushRequest());
            case CLUSTER_JOIN_REQUEST:
                return fromProto(message.getClusterJoinRequest());
            case FAILOVER_REQUEST:
                return fromProto(message.getFailoverRequest());
            case FAILOVER_RESPONSE:
                return fromProto(message.getFailoverResponse());
            case LOG_FETCH_REQUEST:
                return fromProto(message.getLogFetchRequest());
            case LOG_FETCH_RESPONSE:
                return fromProto(message.getLogFetchResponse());
            case MESSAGE_NOT_SET:
            default:
                throw new com.google.protobuf.InvalidProtocolBufferException(
                        "wire frame carried no message variant (MESSAGE_NOT_SET)");
        }
    }

    /**
     * Decode a {@code KeyDataOutput} frame (the read reply, B §3.2) — the counterpart
     * of the {@link #serialize(Object)} branch for the read payload.
     */
    public static KeyDataOutput decodeKeyDataOutput(byte[] bytes) throws com.google.protobuf.InvalidProtocolBufferException {
        return fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataOutput.parseFrom(bytes));
    }

    // to proto

    private static com.github.jocull.raftcache.lib.raft.messages.proto.NodeAddress toProto(NodeAddress address) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.NodeAddress.newBuilder()
                .setAddress(address.getAddress())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.TermIndex toProto(TermIndex termIndex) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.TermIndex.newBuilder()
                .setTerm(termIndex.getTerm())
                .setIndex(termIndex.getIndex())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.NodeIdentifier toProto(NodeIdentifier id) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.NodeIdentifier.newBuilder()
                .setId(id.getId())
                .setNodeAddress(toProto(id.getNodeAddress()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.NodeState toProto(NodeStates state) {
        return switch (state) {
            case FOLLOWER -> com.github.jocull.raftcache.lib.raft.messages.proto.NodeState.NODE_STATE_FOLLOWER;
            case CANDIDATE -> com.github.jocull.raftcache.lib.raft.messages.proto.NodeState.NODE_STATE_CANDIDATE;
            case LEADER -> com.github.jocull.raftcache.lib.raft.messages.proto.NodeState.NODE_STATE_LEADER;
        };
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataInput toProto(KeyDataInput input) {
        com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataInput.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataInput.newBuilder().setKey(input.getKey());
        input.getData().forEach((name, value) ->
                builder.putData(name, ByteString.copyFrom(value == null ? new byte[0] : value)));
        // IDEMPOTENCY (BUG-2, 2026-12-10): the token rides the wire only when present;
        // absent (null) is encoded as the proto3 default "" — see fromProto's inverse.
        if (input.getIdempotencyToken() != null && !input.getIdempotencyToken().isEmpty()) {
            builder.setIdempotencyToken(input.getIdempotencyToken());
        }
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataDeleteInput toProto(KeyDataDeleteInput input) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataDeleteInput.newBuilder()
                .setKey(input.getKey())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataExpireInput toProto(KeyDataExpireInput input) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataExpireInput.newBuilder()
                .setKey(input.getKey())
                .setTtlNanos(input.getTtl().toNanos())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataPersistInput toProto(KeyDataPersistInput input) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataPersistInput.newBuilder()
                .setKey(input.getKey())
                .build();
    }

    // FLUSHALL (2026-12-07): the empty marker payload — nothing to map, the default
    // instance IS the wire form.
    private static com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataFlushInput toProto(KeyDataFlushInput input) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataFlushInput.getDefaultInstance();
    }

    // READS-VIA-RAFT (2026-12-09, JEPSEN.md §6): the read-only entry — key only.
    private static com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataReadInput toProto(KeyDataReadInput input) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataReadInput.newBuilder()
                .setKey(input.getKey())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataOutput toProto(KeyDataOutput output) {
        com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataOutput.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataOutput.newBuilder()
                        .setKey(output.getKey())
                        .setVersion(output.getVersion());
        output.getData().forEach((name, value) ->
                builder.putData(name, ByteString.copyFrom(value == null ? new byte[0] : value)));
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.RaftLog toProto(AppendEntries.RaftLog entry) {
        com.github.jocull.raftcache.lib.raft.messages.proto.RaftLog.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.RaftLog.newBuilder()
                        .setTermIndex(toProto(entry.getTermIndex()));
        Object value = entry.getEntry();
        if (value instanceof KeyDataInput) {
            builder.setKeyDataPut(toProto((KeyDataInput) value));
        } else if (value instanceof KeyDataDeleteInput) {
            builder.setKeyDataDelete(toProto((KeyDataDeleteInput) value));
        } else if (value instanceof KeyDataExpireInput) {
            builder.setKeyDataExpire(toProto((KeyDataExpireInput) value));
        } else if (value instanceof KeyDataFlushInput) {
            // FLUSHALL (2026-12-07): the replicated flush entry — the empty marker.
            builder.setKeyDataFlush(toProto((KeyDataFlushInput) value));
        } else if (value instanceof String) {
            builder.setStringEntry((String) value);
        } else if (value instanceof ClusterJoinRequest) {
            // MEMBERSHIP Stage 1 (OQ-2 = (a)): the replicated membership entry.
            builder.setClusterJoinRequest(toProto((ClusterJoinRequest) value));
        } else if (value instanceof KeyDataReadInput) {
            // READS-VIA-RAFT (2026-12-09, JEPSEN.md §6): the read-only entry.
            builder.setKeyDataRead(toProto((KeyDataReadInput) value));
        } else if (value instanceof KeyDataPersistInput) {
            builder.setKeyDataPersist(toProto((KeyDataPersistInput) value));
        } else {
            throw new IllegalArgumentException(
                    "Unsupported RaftLog entry type: " + value.getClass().getName()
                            + " — the state machine applies KeyDataInput / KeyDataDeleteInput /"
                            + " KeyDataExpireInput / KeyDataFlushInput / KeyDataReadInput / KeyDataPersistInput / String /"
                            + " ClusterJoinRequest entries only (see wire.proto RaftLog.oneof entry)");
        }
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.Introduction toProto(Introduction introduction) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.Introduction.newBuilder()
                .setId(introduction.getId())
                .setNodeAddress(toProto(introduction.getNodeAddress()))
                .setLastReceivedTermIndex(toProto(introduction.getLastReceivedTermIndex()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.AnnounceClusterTopology toProto(AnnounceClusterTopology announce) {
        com.github.jocull.raftcache.lib.raft.messages.proto.AnnounceClusterTopology.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.AnnounceClusterTopology.newBuilder();
        announce.getNodeIdentifierStates().forEach(id -> builder.addIdentifiers(toProto(id)));
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.StateRequest toProto(StateRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.StateRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.StateResponse toProto(StateResponse response) {
        com.github.jocull.raftcache.lib.raft.messages.proto.StateResponse.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.StateResponse.newBuilder()
                        .setRequestId(response.getRequestId().toString())
                        .setIdentifier(toProto(new NodeIdentifier(
                                response.getIdentifier().getId(),
                                response.getIdentifier().getNodeAddress())))
                        .setState(toProto(response.getState()))
                        .setTerm(response.getTerm())
                        .setCurrentTermIndex(toProto(response.getCurrentTermIndex()))
                        .setCommittedTermIndex(toProto(response.getCommittedTermIndex()));
        // Client B §4.2 (2026-11-25): share the cluster view (additive proto field 7).
        response.getCluster().forEach(address -> builder.addCluster(toProto(address)));
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.VoteRequest toProto(VoteRequest vote) {
        com.github.jocull.raftcache.lib.raft.messages.proto.VoteRequest.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.VoteRequest.newBuilder()
                        .setTerm(vote.getTerm())
                        .setCandidateId(vote.getCandidateId())
                        .setLastLogTermIndex(toProto(vote.getLastLogTermIndex()));
        // COMMITTED-INDEX VOTE RULE (defect #6): the committed point is presence-optional —
        // a legacy frame (null) is left ABSENT so a receiver can tell "not reported" from
        // "reported at (0,0)" (the tail-only compatibility clause, keyed on absence).
        if (vote.getCommittedTermIndex() != null) {
            builder.setCommittedTermIndex(toProto(vote.getCommittedTermIndex()));
        }
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.VoteResponse toProto(VoteResponse response) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.VoteResponse.newBuilder()
                .setTerm(response.getTerm())
                .setCommittedTermIndex(toProto(response.getCommittedTermIndex()))
                .setVoteGranted(response.isVoteGranted())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.PreVoteRequest toProto(PreVoteRequest preVote) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.PreVoteRequest.newBuilder()
                .setTerm(preVote.getTerm())
                .setCandidateId(preVote.getCandidateId())
                .setLastLogTermIndex(toProto(preVote.getLastLogTermIndex()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.PreVoteResponse toProto(PreVoteResponse response) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.PreVoteResponse.newBuilder()
                .setTerm(response.getTerm())
                .setPreVoteGranted(response.isPreVoteGranted())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.AcknowledgeEntries toProto(AcknowledgeEntries ack) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.AcknowledgeEntries.newBuilder()
                .setTerm(ack.getTerm())
                .setSuccess(ack.isSuccess())
                .setCurrentTermIndex(toProto(ack.getCurrentTermIndex()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.AppendEntries toProto(AppendEntries append) {
        com.github.jocull.raftcache.lib.raft.messages.proto.AppendEntries.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.AppendEntries.newBuilder()
                        .setTerm(append.getTerm())
                        .setPreviousLogTermIndex(toProto(append.getPreviousLogTermIndex()))
                        .setLeaderCommitTermIndex(toProto(append.getLeaderCommitTermIndex()));
        append.getEntries().forEach(entry -> builder.addEntries(toProto(entry)));
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.InstallSnapshot toProto(InstallSnapshot snapshot) {
        if (!(snapshot.getPayload() instanceof byte[])) {
            throw new IllegalArgumentException(
                    "InstallSnapshot payload must be a byte[] chunk (the leader's serialized state-machine"
                    + " capture). Got: " + snapshot.getPayload().getClass().getName());
        }
        return com.github.jocull.raftcache.lib.raft.messages.proto.InstallSnapshot.newBuilder()
                .setTerm(snapshot.getTerm())
                .setLeaderId(snapshot.getLeaderId())
                .setLastIncludedIndex(snapshot.getLastIncludedIndex())
                .setLastIncludedTerm(snapshot.getLastIncludedTerm())
                .setOffset(snapshot.getOffset())
                .setPayload(ByteString.copyFrom((byte[]) snapshot.getPayload()))
                .setDone(snapshot.isDone())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.InstallSnapshotResponse toProto(InstallSnapshotResponse response) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.InstallSnapshotResponse.newBuilder()
                .setTerm(response.getTerm())
                .setIndex(response.getIndex())
                .setOffset(response.getOffset())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.Handshake toProto(Handshake handshake) {
        final com.github.jocull.raftcache.lib.raft.messages.proto.Handshake.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.Handshake.newBuilder()
                        .setClient(toProto(handshake.getClient()))
                        .setTarget(toProto(handshake.getTarget()));
        if (handshake.getPassword() != null) {
            builder.setPassword(handshake.getPassword());
        }
        return builder.build();
    }

    // Client B §3.1 (2026-11-25): the six client cache verb frames.

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheStatus toProto(CacheStatus status) {
        return switch (status) {
            case UNSPECIFIED -> com.github.jocull.raftcache.lib.raft.messages.proto.CacheStatus.CACHE_STATUS_UNSPECIFIED;
            case OK -> com.github.jocull.raftcache.lib.raft.messages.proto.CacheStatus.CACHE_STATUS_OK;
            case NOT_LEADER -> com.github.jocull.raftcache.lib.raft.messages.proto.CacheStatus.CACHE_STATUS_NOT_LEADER;
        };
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CachePutRequest toProto(CachePutRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CachePutRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setPayload(toProto(request.getPayload()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheDeleteRequest toProto(CacheDeleteRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CacheDeleteRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setPayload(toProto(request.getPayload()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheExpireRequest toProto(CacheExpireRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CacheExpireRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setPayload(toProto(request.getPayload()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CachePersistRequest toProto(CachePersistRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CachePersistRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setPayload(toProto(request.getPayload()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheFlushRequest toProto(CacheFlushRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CacheFlushRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setPayload(toProto(request.getPayload()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheReadRequest toProto(CacheReadRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CacheReadRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setKey(request.getKey())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheWriteResponse toProto(CacheWriteResponse response) {
        com.github.jocull.raftcache.lib.raft.messages.proto.CacheWriteResponse.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.CacheWriteResponse.newBuilder()
                        .setRequestId(response.getRequestId().toString())
                        .setStatus(toProto(response.getStatus()));
        if (response.getLeaderHint() != null) {
            builder.setLeaderHint(toProto(response.getLeaderHint()));
        }
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheReadResponse toProto(CacheReadResponse response) {
        com.github.jocull.raftcache.lib.raft.messages.proto.CacheReadResponse.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.CacheReadResponse.newBuilder()
                        .setRequestId(response.getRequestId().toString())
                        .setFound(response.isFound())
                        .setStatus(toProto(response.getStatus()));
        if (response.getValue() != null) {
            builder.setValue(toProto(response.getValue()));
        }
        if (response.getLeaderHint() != null) {
            builder.setLeaderHint(toProto(response.getLeaderHint()));
        }
        return builder.build();
    }

    // from proto

    private static NodeAddress fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.NodeAddress address) {
        return new NodeAddress(address.getAddress());
    }

    private static TermIndex fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.TermIndex termIndex) {
        return new TermIndex(termIndex.getTerm(), termIndex.getIndex());
    }

    private static NodeStates fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.NodeState state) {
        return switch (state) {
            case NODE_STATE_FOLLOWER -> NodeStates.FOLLOWER;
            case NODE_STATE_CANDIDATE -> NodeStates.CANDIDATE;
            case NODE_STATE_LEADER -> NodeStates.LEADER;
            default -> throw new IllegalArgumentException(
                    "Unknown node state on the wire: " + state + " — a well-formed StateResponse carries one of FOLLOWER/CANDIDATE/LEADER");
        };
    }

    private static Map<String, byte[]> fromProto(Map<String, ByteString> data) {
        Map<String, byte[]> result = new java.util.LinkedHashMap<>();
        data.forEach((name, bytes) -> result.put(name, bytes.toByteArray()));
        return Map.copyOf(result);
    }

    private static com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.NodeIdentifier id) {
        return new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier(id.getId(), fromProto(id.getNodeAddress()));
    }

    private static Introduction fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.Introduction introduction) {
        return new Introduction(introduction.getId(), fromProto(introduction.getNodeAddress()),
                fromProto(introduction.getLastReceivedTermIndex()));
    }

    private static AnnounceClusterTopology fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.AnnounceClusterTopology announce) {
        List<NodeIdentifier> identifiers = new ArrayList<>(announce.getIdentifiersCount());
        announce.getIdentifiersList().forEach(id -> identifiers.add(fromProto(id)));
        return new AnnounceClusterTopology(identifiers);
    }

    private static StateRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.StateRequest request) {
        return new StateRequest(UUID.fromString(request.getRequestId()));
    }

    private static StateResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.StateResponse response) {
        // The constructor derives the lib.topology NodeIdentifier from id+address — mirror
        // the construction, not the fields (there is no setter surface to fill).
        com.github.jocull.raftcache.lib.raft.messages.proto.NodeIdentifier wireId = response.getIdentifier();
        // Client B §4.2 (2026-11-25): cluster view (additive proto field 7; absent on
        // a pre-B sender, and the POJO constructor then defaults to an empty list).
        List<NodeAddress> cluster = new ArrayList<>(response.getClusterCount());
        response.getClusterList().forEach(address -> cluster.add(fromProto(address)));
        return new StateResponse(new Request(UUID.fromString(response.getRequestId())),
                wireId.getId(), fromProto(wireId.getNodeAddress()),
                fromProto(response.getState()),
                response.getTerm(),
                fromProto(response.getCurrentTermIndex()),
                fromProto(response.getCommittedTermIndex()),
                cluster);
    }

    // Client B §3.1 (2026-11-25): the six client cache verb frames.

    private static CacheStatus fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheStatus status) {
        return switch (status) {
            case CACHE_STATUS_UNSPECIFIED -> CacheStatus.UNSPECIFIED;
            case CACHE_STATUS_OK -> CacheStatus.OK;
            case CACHE_STATUS_NOT_LEADER -> CacheStatus.NOT_LEADER;
            default -> throw new IllegalArgumentException(
                    "Unknown cache status on the wire: " + status + " — a well-formed CacheWriteResponse carries UNSPECIFIED/OK/NOT_LEADER");
        };
    }

    private static CachePutRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CachePutRequest request) {
        return new CachePutRequest(UUID.fromString(request.getRequestId()), fromProto(request.getPayload()));
    }

    private static CacheDeleteRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheDeleteRequest request) {
        return new CacheDeleteRequest(UUID.fromString(request.getRequestId()), fromProto(request.getPayload()));
    }

    private static CacheExpireRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheExpireRequest request) {
        return new CacheExpireRequest(UUID.fromString(request.getRequestId()), fromProto(request.getPayload()));
    }

    private static CachePersistRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CachePersistRequest request) {
        return new CachePersistRequest(UUID.fromString(request.getRequestId()), fromProto(request.getPayload()));
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheTtlRequest toProto(CacheTtlRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CacheTtlRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setKey(request.getKey())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheTtlResponse toProto(CacheTtlResponse response) {
        com.github.jocull.raftcache.lib.raft.messages.proto.CacheTtlResponse.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.CacheTtlResponse.newBuilder()
                        .setRequestId(response.getRequestId().toString())
                        .setRemainingMillis(response.getRemainingMillis())
                        .setStatus(toProto(response.getStatus()));
        if (response.getLeaderHint() != null) {
            builder.setLeaderHint(toProto(response.getLeaderHint()));
        }
        return builder.build();
    }

    private static CacheTtlRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheTtlRequest request) {
        return new CacheTtlRequest(UUID.fromString(request.getRequestId()), request.getKey());
    }

    private static CacheTtlResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheTtlResponse response) {
        return new CacheTtlResponse(new Request(UUID.fromString(response.getRequestId())),
                fromProto(response.getStatus()),
                response.getRemainingMillis(),
                response.hasLeaderHint() ? fromProto(response.getLeaderHint()) : null);
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheKeysRequest toProto(CacheKeysRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CacheKeysRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setPattern(request.getPattern())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheKeysResponse toProto(CacheKeysResponse response) {
        com.github.jocull.raftcache.lib.raft.messages.proto.CacheKeysResponse.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.CacheKeysResponse.newBuilder()
                        .setRequestId(response.getRequestId().toString())
                        .setStatus(toProto(response.getStatus()))
                        .addAllKeys(response.getKeys());
        if (response.getLeaderHint() != null) {
            builder.setLeaderHint(toProto(response.getLeaderHint()));
        }
        return builder.build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheScanRequest toProto(CacheScanRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.CacheScanRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setCursor(request.getCursor())
                .setPattern(request.getPattern())
                .setCount(request.getCount())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.CacheScanResponse toProto(CacheScanResponse response) {
        com.github.jocull.raftcache.lib.raft.messages.proto.CacheScanResponse.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.CacheScanResponse.newBuilder()
                        .setRequestId(response.getRequestId().toString())
                        .setNextCursor(response.getNextCursor())
                        .setStatus(toProto(response.getStatus()))
                        .addAllKeys(response.getKeys());
        if (response.getLeaderHint() != null) {
            builder.setLeaderHint(toProto(response.getLeaderHint()));
        }
        return builder.build();
    }

    private static CacheKeysRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheKeysRequest request) {
        return new CacheKeysRequest(UUID.fromString(request.getRequestId()), request.getPattern());
    }

    private static CacheKeysResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheKeysResponse response) {
        return new CacheKeysResponse(new Request(UUID.fromString(response.getRequestId())),
                fromProto(response.getStatus()),
                response.getKeysList(),
                response.hasLeaderHint() ? fromProto(response.getLeaderHint()) : null);
    }

    private static CacheScanRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheScanRequest request) {
        return new CacheScanRequest(UUID.fromString(request.getRequestId()), request.getCursor(),
                request.getPattern(), request.getCount());
    }

    private static CacheScanResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheScanResponse response) {
        return new CacheScanResponse(new Request(UUID.fromString(response.getRequestId())),
                fromProto(response.getStatus()),
                response.getNextCursor(),
                response.getKeysList(),
                response.hasLeaderHint() ? fromProto(response.getLeaderHint()) : null);
    }

    private static CacheFlushRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheFlushRequest request) {
        return new CacheFlushRequest(UUID.fromString(request.getRequestId()), fromProto(request.getPayload()));
    }

    private static CacheReadRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheReadRequest request) {
        return new CacheReadRequest(UUID.fromString(request.getRequestId()), request.getKey());
    }

    private static CacheWriteResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheWriteResponse response) {
        return new CacheWriteResponse(new Request(UUID.fromString(response.getRequestId())),
                fromProto(response.getStatus()),
                response.hasLeaderHint() ? fromProto(response.getLeaderHint()) : null);
    }

    private static CacheReadResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.CacheReadResponse response) {
        return new CacheReadResponse(new Request(UUID.fromString(response.getRequestId())),
                fromProto(response.getStatus()),
                response.getFound(),
                response.hasValue() ? fromProto(response.getValue()) : null,
                response.hasLeaderHint() ? fromProto(response.getLeaderHint()) : null);
    }

    // MEMBERSHIP Stage 1 (2026-11-27): the membership verb frame + its op discriminator.

    private static com.github.jocull.raftcache.lib.raft.messages.proto.ClusterOperation toProto(ClusterOperation operation) {
        return switch (operation) {
            case UNSPECIFIED -> com.github.jocull.raftcache.lib.raft.messages.proto.ClusterOperation.CLUSTER_OPERATION_UNSPECIFIED;
            case JOIN -> com.github.jocull.raftcache.lib.raft.messages.proto.ClusterOperation.CLUSTER_OPERATION_JOIN;
            case LEAVE -> com.github.jocull.raftcache.lib.raft.messages.proto.ClusterOperation.CLUSTER_OPERATION_LEAVE;
        };
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.ClusterJoinRequest toProto(ClusterJoinRequest request) {
        com.github.jocull.raftcache.lib.raft.messages.proto.ClusterJoinRequest.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.ClusterJoinRequest.newBuilder()
                        .setNodeId(request.nodeId())
                        .setOperation(toProto(request.operation()));
        if (request.nodeAddress() != null) {
            builder.setNodeAddress(toProto(request.nodeAddress()));
        }
        return builder.build();
    }

    private static ClusterOperation fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.ClusterOperation operation) {
        return switch (operation) {
            case CLUSTER_OPERATION_UNSPECIFIED -> ClusterOperation.UNSPECIFIED;
            case CLUSTER_OPERATION_JOIN -> ClusterOperation.JOIN;
            case CLUSTER_OPERATION_LEAVE -> ClusterOperation.LEAVE;
            default -> throw new IllegalArgumentException(
                    "Unknown membership operation on the wire: " + operation + " — a well-formed ClusterJoinRequest carries UNSPECIFIED/JOIN/LEAVE");
        };
    }

    private static ClusterJoinRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.ClusterJoinRequest request) {
        ClusterJoinRequest frame = new ClusterJoinRequest();
        frame.setNodeId(request.getNodeId());
        if (request.hasNodeAddress()) {
            frame.setNodeAddress(fromProto(request.getNodeAddress()));
        }
        frame.setOperation(fromProto(request.getOperation()));
        return frame;
    }

    // FAILOVER (2026-12-08, FAILOVER.md): the operator-initiated handover frame pair.

    private static com.github.jocull.raftcache.lib.raft.messages.proto.FailoverStatus toProto(FailoverStatus status) {
        return switch (status) {
            case UNSPECIFIED -> com.github.jocull.raftcache.lib.raft.messages.proto.FailoverStatus.FAILOVER_STATUS_UNSPECIFIED;
            case INITIATED -> com.github.jocull.raftcache.lib.raft.messages.proto.FailoverStatus.FAILOVER_STATUS_INITIATED;
            case ALREADY_LEADER -> com.github.jocull.raftcache.lib.raft.messages.proto.FailoverStatus.FAILOVER_STATUS_ALREADY_LEADER;
            case REJECTED -> com.github.jocull.raftcache.lib.raft.messages.proto.FailoverStatus.FAILOVER_STATUS_REJECTED;
        };
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.FailoverRequest toProto(FailoverRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.FailoverRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.FailoverResponse toProto(FailoverResponse response) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.FailoverResponse.newBuilder()
                .setRequestId(response.getRequestId().toString())
                .setStatus(toProto(response.getStatus()))
                .build();
    }

    private static FailoverStatus fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.FailoverStatus status) {
        return switch (status) {
            case FAILOVER_STATUS_UNSPECIFIED -> FailoverStatus.UNSPECIFIED;
            case FAILOVER_STATUS_INITIATED -> FailoverStatus.INITIATED;
            case FAILOVER_STATUS_ALREADY_LEADER -> FailoverStatus.ALREADY_LEADER;
            case FAILOVER_STATUS_REJECTED -> FailoverStatus.REJECTED;
            default -> throw new IllegalArgumentException(
                    "Unknown failover status on the wire: " + status + " — a well-formed FailoverResponse carries UNSPECIFIED/INITIATED/ALREADY_LEADER/REJECTED");
        };
    }

    private static FailoverRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.FailoverRequest request) {
        return new FailoverRequest(UUID.fromString(request.getRequestId()));
    }

    private static FailoverResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.FailoverResponse response) {
        return new FailoverResponse(new Request(UUID.fromString(response.getRequestId())),
                fromProto(response.getStatus()));
    }

    // LEADER-CATCHUP (2026-12-21, LEADER-CATCHUP-SPEC.md): the fetch pair. The
    // entries reuse the AppendEntries RaftLog conversion verbatim (the same
    // closed-set oneof); the response's committed point rides the same TermIndex
    // shape as StateResponse's field 6.

    private static com.github.jocull.raftcache.lib.raft.messages.proto.LogFetchRequest toProto(LogFetchRequest request) {
        return com.github.jocull.raftcache.lib.raft.messages.proto.LogFetchRequest.newBuilder()
                .setRequestId(request.getRequestId().toString())
                .setFrom(toProto(request.getFrom()))
                .setTo(toProto(request.getTo()))
                .build();
    }

    private static com.github.jocull.raftcache.lib.raft.messages.proto.LogFetchResponse toProto(LogFetchResponse response) {
        com.github.jocull.raftcache.lib.raft.messages.proto.LogFetchResponse.Builder builder =
                com.github.jocull.raftcache.lib.raft.messages.proto.LogFetchResponse.newBuilder()
                        .setRequestId(response.getRequestId().toString())
                        .setCovered(response.isCovered())
                        .setCommittedTermIndex(toProto(response.getCommittedTermIndex()));
        response.getEntries().forEach(entry -> builder.addEntries(toProto(entry)));
        final byte[] snapshotPayload = response.getSnapshotPayload();
        if (snapshotPayload != null) {
            builder.setSnapshotPayload(ByteString.copyFrom(snapshotPayload))
                    .setSnapshotAppliedIndex(response.getSnapshotAppliedIndex());
        }
        return builder.build();
    }

    private static LogFetchRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.LogFetchRequest request) {
        // A well-formed request carries both bounds; no old sender exists (variant 25
        // is new), so absence means a malformed or hostile frame — fail closed
        // instead of decoding to a phantom (0,0) EPOCH range.
        if (!request.hasFrom() || !request.hasTo()) {
            throw new IllegalArgumentException(
                    "LogFetchRequest is missing its from/to bounds — a malformed or hostile frame: " + request);
        }
        return new LogFetchRequest(UUID.fromString(request.getRequestId()),
                fromProto(request.getFrom()), fromProto(request.getTo()));
    }

    private static LogFetchResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.LogFetchResponse response)
            throws com.google.protobuf.InvalidProtocolBufferException {
        List<AppendEntries.RaftLog> entries = new ArrayList<>(response.getEntriesCount());
        for (com.github.jocull.raftcache.lib.raft.messages.proto.RaftLog entry : response.getEntriesList()) {
            entries.add(fromProto(entry));
        }
        // The offered state (compaction-edge fallback): absence decodes to no
        // offer (null payload) — the pre-2026-12-22 frame shape — so an old
        // holder degrades exactly as before.
        final byte[] snapshotPayload = response.getSnapshotPayload().isEmpty()
                ? null
                : response.getSnapshotPayload().toByteArray();
        return new LogFetchResponse(new Request(UUID.fromString(response.getRequestId())),
                response.getCovered(), entries, fromProto(response.getCommittedTermIndex()),
                snapshotPayload, response.getSnapshotAppliedIndex());
    }

    private static VoteRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.VoteRequest vote) {
        // Absence (an old sender's frame) decodes to null, never to a phantom (0,0) —
        // the voter's compatibility clause is keyed on exactly that distinction.
        final TermIndex committed = vote.hasCommittedTermIndex()
                ? fromProto(vote.getCommittedTermIndex())
                : null;
        return new VoteRequest(vote.getTerm(), vote.getCandidateId(), fromProto(vote.getLastLogTermIndex()), committed);
    }

    private static VoteResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.VoteResponse response) {
        return new VoteResponse(response.getTerm(), fromProto(response.getCommittedTermIndex()), response.getVoteGranted());
    }

    private static PreVoteRequest fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.PreVoteRequest preVote) {
        return new PreVoteRequest(preVote.getTerm(), preVote.getCandidateId(), fromProto(preVote.getLastLogTermIndex()));
    }

    private static PreVoteResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.PreVoteResponse response) {
        return new PreVoteResponse(response.getTerm(), response.getPreVoteGranted());
    }

    private static AcknowledgeEntries fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.AcknowledgeEntries ack) {
        return new AcknowledgeEntries(ack.getTerm(), ack.getSuccess(), fromProto(ack.getCurrentTermIndex()));
    }

    private static AppendEntries.RaftLog fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.RaftLog entry)
            throws com.google.protobuf.InvalidProtocolBufferException {
        com.github.jocull.raftcache.lib.raft.messages.proto.RaftLog.EntryCase entryCase = entry.getEntryCase();
        Object value;
        switch (entryCase) {
            case KEY_DATA_PUT:
                value = fromProto(entry.getKeyDataPut());
                break;
            case KEY_DATA_DELETE:
                value = fromProto(entry.getKeyDataDelete());
                break;
            case KEY_DATA_EXPIRE:
                value = fromProto(entry.getKeyDataExpire());
                break;
            case KEY_DATA_FLUSH:
                value = fromProto(entry.getKeyDataFlush());
                break;
            case STRING_ENTRY:
                value = entry.getStringEntry();
                break;
            case CLUSTER_JOIN_REQUEST:
                value = fromProto(entry.getClusterJoinRequest());
                break;
            case KEY_DATA_READ:
                value = fromProto(entry.getKeyDataRead());
                break;
            case KEY_DATA_PERSIST:
                value = fromProto(entry.getKeyDataPersist());
                break;
            case ENTRY_NOT_SET:
            default:
                throw new com.google.protobuf.InvalidProtocolBufferException(
                        "RaftLog entry carried no value (ENTRY_NOT_SET)");
        }
        return new AppendEntries.RaftLog(fromProto(entry.getTermIndex()), value);
    }

    private static KeyDataInput fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataInput input) {
        // IDEMPOTENCY (BUG-2, 2026-12-10): proto3 has no absence for scalars, so the
        // wire's "" (legacy sender, or a non-idempotent put) maps back to null — the
        // state machine treats "no token" as "apply again on retry", exactly as before.
        final String token = input.getIdempotencyToken();
        return new KeyDataInput(input.getKey(), fromProto(input.getDataMap()), token.isEmpty() ? null : token);
    }

    private static KeyDataDeleteInput fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataDeleteInput input) {
        return new KeyDataDeleteInput(input.getKey());
    }

    private static KeyDataReadInput fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataReadInput input) {
        return new KeyDataReadInput(input.getKey());
    }

    private static KeyDataExpireInput fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataExpireInput input) {
        return new KeyDataExpireInput(input.getKey(), Duration.ofNanos(input.getTtlNanos()));
    }

    private static KeyDataPersistInput fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataPersistInput input) {
        return new KeyDataPersistInput(input.getKey());
    }

    private static KeyDataFlushInput fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataFlushInput input) {
        return new KeyDataFlushInput();
    }

    private static KeyDataOutput fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataOutput output) {
        return new KeyDataOutput(output.getKey(), fromProto(output.getDataMap()), output.getVersion());
    }

    private static AppendEntries fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.AppendEntries append)
            throws com.google.protobuf.InvalidProtocolBufferException {
        List<AppendEntries.RaftLog> entries = new ArrayList<>(append.getEntriesCount());
        for (com.github.jocull.raftcache.lib.raft.messages.proto.RaftLog entry : append.getEntriesList()) {
            entries.add(fromProto(entry));
        }
        return new AppendEntries(append.getTerm(),
                fromProto(append.getPreviousLogTermIndex()),
                fromProto(append.getLeaderCommitTermIndex()),
                entries);
    }

    private static InstallSnapshot fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.InstallSnapshot snapshot) {
        return new InstallSnapshot(snapshot.getTerm(), snapshot.getLeaderId(),
                snapshot.getLastIncludedIndex(), snapshot.getLastIncludedTerm(),
                snapshot.getOffset(), snapshot.getPayload().toByteArray(), snapshot.getDone());
    }

    private static InstallSnapshotResponse fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.InstallSnapshotResponse response) {
        return new InstallSnapshotResponse(response.getTerm(), response.getIndex(), response.getOffset());
    }

    private static Handshake fromProto(com.github.jocull.raftcache.lib.raft.messages.proto.Handshake handshake) {
        final String password = handshake.getPassword().isEmpty() ? null : handshake.getPassword();
        return new Handshake(fromProto(handshake.getClient()), fromProto(handshake.getTarget()), password);
    }
}
