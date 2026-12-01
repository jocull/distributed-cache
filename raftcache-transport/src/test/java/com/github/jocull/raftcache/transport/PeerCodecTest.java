package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.MemberInfo;
import com.github.jocull.raftcache.core.Membership;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.proto.peer.v1.RaftMessage;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PeerCodecTest {
    private static final Membership MEMBERS = new Membership(new TreeSet<>(List.of("n1", "n2", "n3")),
            new TreeSet<>(List.of("n4#2")), new java.util.TreeMap<>(java.util.Map.of(
                    "n2", new MemberInfo("10.0.0.2:7000", "10.0.0.2:8000", 0),
                    "n4#2", new MemberInfo("node4:7000", "node4:8000", 40))));

    static List<Message> samples() {
        return List.of(
                new Message.RequestVote("n1", "n2", 7, 42, 6, true, false),
                new Message.RequestVote("n1", "n2", 8, 42, 6, false, true),
                new Message.RequestVoteResponse("n1", "n2", 7, true, true),
                new Message.AppendEntries("n1", "n2", 7, 41, 6, List.of(
                        new Entry(42, 7, new Entry.Noop()),
                        new Entry(43, 7, new Entry.Command("cmd".getBytes(StandardCharsets.UTF_8))),
                        new Entry(44, 7, new Entry.ConfigChange(MEMBERS))), 41),
                new Message.AppendEntries("n1", "n2", 7, 0, 0, List.of(), 0),
                new Message.AppendEntriesResponse("n1", "n2", 7, true, 44, 0, 0, 0),
                new Message.AppendEntriesResponse("n1", "n2", 9, false, 0, -1, 0, 0),
                new Message.AppendEntriesResponse("n1", "n2", 7, false, 0, 41, 30, 5),
                new Message.Heartbeat("n1", "n2", 7, 43, 12),
                new Message.HeartbeatResponse("n1", "n2", 7, 12),
                new Message.InstallSnapshot("n1", "n2", 7, 40, 6, MEMBERS, 10, 1234, 4, "efgh".getBytes(StandardCharsets.UTF_8)),
                new Message.InstallSnapshot("n1", "n2", 7, 40, 6, MEMBERS, 0, 0, 0, new byte[0]),
                new Message.InstallSnapshotResponse("n1", "n2", 7, 40, 8, 0),
                new Message.TimeoutNow("n1", "n2", 7));
    }

    @Test
    void everyMessageTypeSurvivesTheRoundTrip() throws Exception {
        for (Message m : samples()) {
            final RaftMessage wire = RaftMessage.parseFrom(PeerCodec.encode(m).toByteArray());
            final Message back = PeerCodec.decode(wire, "n1", "n2");
            assertEquals(m.getClass(), back.getClass());
            assertEquals(PeerCodec.encode(m), PeerCodec.encode(back), m.toString());
        }
    }

    private static RaftMessage.Builder append() {
        return PeerCodec.encode(samples().get(3)).toBuilder();
    }

    private static void rejects(String why, RaftMessage.Builder b) {
        final PeerCodec.InvalidMessageException e = assertThrows(PeerCodec.InvalidMessageException.class,
                () -> PeerCodec.decode(b.build(), "n1", "n2"), why);
        assertTrue(e.getMessage() != null && !e.getMessage().isEmpty());
    }

    private static RaftMessage.Builder withEntry(int i, UnaryOperator<com.github.jocull.raftcache.proto.peer.v1.Entry.Builder> f) {
        final RaftMessage.Builder b = append();
        b.getAppendEntriesBuilder().setEntries(i, f.apply(b.getAppendEntries().getEntries(i).toBuilder()));
        return b;
    }

    private static RaftMessage.Builder snapshot() {
        return PeerCodec.encode(samples().get(10)).toBuilder();
    }

    @Test
    void rejectsWhatNoCorrectNodeSends() {
        rejects("sender is not the stream's peer", append().setFrom("n3"));
        rejects("addressed elsewhere", append().setTo("n3"));
        rejects("term past 2^63", append().setTerm(-1L));
        rejects("no body", append().clearBody());
        rejects("gap in entries", withEntry(1, e -> e.setIndex(50)));
        rejects("entry term above message term", withEntry(2, e -> e.setTerm(8)));
        rejects("entry terms going backwards", withEntry(2, e -> e.setTerm(6)).setTerm(7));
        rejects("entry term zero", withEntry(0, e -> e.setTerm(0)));
        rejects("entry without payload", withEntry(0, e -> e.clearPayload()));
        rejects("prev term above message term", append().setAppendEntries(
                append().getAppendEntries().toBuilder().setPrevLogTerm(8)));
        rejects("voter is also learner", withEntry(2, e -> e.setConfigChange(
                e.getConfigChange().toBuilder().addLearners("n1"))));
        rejects("duplicate voter", withEntry(2, e -> e.setConfigChange(e.getConfigChange().toBuilder().addVoters("n2"))));
        rejects("no voters", withEntry(2, e -> e.setConfigChange(e.getConfigChange().toBuilder().clearVoters())));
        rejects("id with a space", withEntry(2, e -> e.setConfigChange(e.getConfigChange().toBuilder().addLearners("n 5"))));
        rejects("empty id", withEntry(2, e -> e.setConfigChange(e.getConfigChange().toBuilder().addLearners(""))));
        rejects("address for a non-member", withEntry(2, e -> e.setConfigChange(e.getConfigChange().toBuilder()
                .addMembers(com.github.jocull.raftcache.proto.peer.v1.MemberInfo.newBuilder().setId("n9")))));
        rejects("two address entries for one member", withEntry(2, e -> e.setConfigChange(e.getConfigChange()
                .toBuilder().addMembers(e.getConfigChange().getMembers(0)))));
        rejects("address with a space", withEntry(2, e -> e.setConfigChange(e.getConfigChange().toBuilder()
                .setMembers(0, e.getConfigChange().getMembers(0).toBuilder().setPeerAddress("a b:1")))));
        rejects("added_at past 2^63", withEntry(2, e -> e.setConfigChange(e.getConfigChange().toBuilder()
                .setMembers(0, e.getConfigChange().getMembers(0).toBuilder().setAddedAt(-1L)))));
        rejects("chunk past the end", snapshot().setInstallSnapshot(
                snapshot().getInstallSnapshot().toBuilder().setOffset(8)));
        rejects("snapshot past 2 GiB", snapshot().setInstallSnapshot(
                snapshot().getInstallSnapshot().toBuilder().setTotalBytes(1L << 40)));
        rejects("snapshot index 0", snapshot().setInstallSnapshot(
                snapshot().getInstallSnapshot().toBuilder().setIndex(0)));
        rejects("snapshot without membership", snapshot().setInstallSnapshot(
                snapshot().getInstallSnapshot().toBuilder().clearMembership()));
        rejects("rejected index below -1", PeerCodec.encode(samples().get(6)).toBuilder().setAppendEntriesResponse(
                PeerCodec.encode(samples().get(6)).getAppendEntriesResponse().toBuilder().setRejectedIndex(-2)));
        rejects("vote request with last term above its term", PeerCodec.encode(samples().get(0)).toBuilder()
                .setRequestVote(PeerCodec.encode(samples().get(0)).getRequestVote().toBuilder().setLastLogTerm(9)));
    }

    /**
     * A quick in-process fuzz (the coverage-guided one is the Jazzer target in the fuzz suite):
     * corrupted encodings either fail to parse, decode to a valid message, or are rejected. Any
     * other exception would reach the node.
     */
    @Test
    void corruptedBytesNeverEscapeAsAnythingButARejection() {
        final Random random = new Random(42);
        final List<byte[]> seeds = samples().stream().map(m -> PeerCodec.encode(m).toByteArray()).toList();
        int decoded = 0;
        int rejected = 0;
        for (int i = 0; i < 50_000; i++) {
            final byte[] bytes = seeds.get(random.nextInt(seeds.size())).clone();
            for (int flips = 1 + random.nextInt(3); flips > 0 && bytes.length > 0; flips--) {
                bytes[random.nextInt(bytes.length)] = (byte) random.nextInt(256);
            }
            final RaftMessage wire;
            try {
                wire = RaftMessage.parseFrom(ByteString.copyFrom(bytes));
            } catch (InvalidProtocolBufferException e) {
                continue;
            }
            try {
                PeerCodec.decode(wire, wire.getFrom(), wire.getTo());
                decoded++;
            } catch (PeerCodec.InvalidMessageException e) {
                rejected++;
            }
        }
        assertTrue(decoded > 1_000 && rejected > 1_000, "decoded=" + decoded + " rejected=" + rejected);
    }

    @Test
    void aJoinNamesARunningNodeAndRealAddresses() throws Exception {
        PeerCodec.checkMemberId("n2#977c239adc24");
        PeerCodec.checkAddress("peer address", "n2:7000");
        PeerCodec.checkAddress("peer address", "10.0.0.2:7000");
        PeerCodec.checkAddress("peer address", "[::1]:7000");
        for (String id : List.of("n2", "n2#", "#abc", "n 2#abc", "n2#ab-c", "n2#abc#def")) {
            assertThrows(PeerCodec.InvalidMessageException.class, () -> PeerCodec.checkMemberId(id), id);
        }
        for (String a : List.of("n2", "n2:", ":7000", "n2:0", "n2:65536", "n2:70x", "::1:7000", "[]:7000", "n2:7000 ")) {
            assertThrows(PeerCodec.InvalidMessageException.class, () -> PeerCodec.checkAddress("peer address", a), a);
        }
    }
}
