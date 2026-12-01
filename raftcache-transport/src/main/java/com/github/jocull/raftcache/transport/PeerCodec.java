package com.github.jocull.raftcache.transport;

import com.github.jocull.raftcache.core.Entry;
import com.github.jocull.raftcache.core.MemberInfo;
import com.github.jocull.raftcache.core.Membership;
import com.github.jocull.raftcache.core.Message;
import com.github.jocull.raftcache.proto.peer.v1.AppendEntries;
import com.github.jocull.raftcache.proto.peer.v1.AppendEntriesResponse;
import com.github.jocull.raftcache.proto.peer.v1.Heartbeat;
import com.github.jocull.raftcache.proto.peer.v1.HeartbeatResponse;
import com.github.jocull.raftcache.proto.peer.v1.InstallSnapshot;
import com.github.jocull.raftcache.proto.peer.v1.InstallSnapshotResponse;
import com.github.jocull.raftcache.proto.peer.v1.Noop;
import com.github.jocull.raftcache.proto.peer.v1.RaftMessage;
import com.github.jocull.raftcache.proto.peer.v1.RequestVote;
import com.github.jocull.raftcache.proto.peer.v1.RequestVoteResponse;
import com.github.jocull.raftcache.proto.peer.v1.TimeoutNow;
import com.google.protobuf.ByteString;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Converts between the Raft core's messages and the peer protocol (raftcache.peer.v1), and
 * validates everything decoded. The core enforces its invariants by throwing, which is right for
 * its own bugs but wrong for bytes from the network: a corrupt or misdirected message must be
 * dropped here, never thrown into the core (docs/PLAN.md hardening item H8).
 *
 * <p>Validation is structural: whatever this accepts is a message some correct node could have
 * sent. Whether its content makes sense for the receiver's state is Raft's job.
 */
public final class PeerCodec {
    /** Node ids: 1 to 255 printable, non-space ASCII characters. */
    public static final int MAX_ID_LENGTH = 255;
    /** More entries than any sane append batch; a guard against absurd allocations. */
    public static final int MAX_ENTRIES_PER_MESSAGE = 100_000;
    /** More members than any sane cluster. */
    public static final int MAX_MEMBERS = 1_000;

    private PeerCodec() {
    }

    /** A message that failed validation; it must be dropped. */
    public static final class InvalidMessageException extends Exception {
        InvalidMessageException(String message) {
            super(message);
        }
    }

    // region Encoding

    public static RaftMessage encode(Message m) {
        final RaftMessage.Builder b = RaftMessage.newBuilder().setFrom(m.from()).setTo(m.to()).setTerm(m.term());
        if (m instanceof Message.RequestVote rv) {
            b.setRequestVote(RequestVote.newBuilder().setLastLogIndex(rv.lastLogIndex())
                    .setLastLogTerm(rv.lastLogTerm()).setPreVote(rv.preVote()).setLeaderTransfer(rv.leaderTransfer()));
        } else if (m instanceof Message.RequestVoteResponse r) {
            b.setRequestVoteResponse(RequestVoteResponse.newBuilder().setGranted(r.granted()).setPreVote(r.preVote()));
        } else if (m instanceof Message.AppendEntries ae) {
            final AppendEntries.Builder ab = AppendEntries.newBuilder().setPrevLogIndex(ae.prevLogIndex())
                    .setPrevLogTerm(ae.prevLogTerm()).setLeaderCommit(ae.leaderCommit());
            for (Entry e : ae.entries()) {
                ab.addEntries(encode(e));
            }
            b.setAppendEntries(ab);
        } else if (m instanceof Message.AppendEntriesResponse r) {
            b.setAppendEntriesResponse(AppendEntriesResponse.newBuilder().setSuccess(r.success())
                    .setMatchIndex(r.matchIndex()).setRejectedIndex(r.rejectedIndex())
                    .setHintIndex(r.hintIndex()).setHintTerm(r.hintTerm()));
        } else if (m instanceof Message.Heartbeat hb) {
            b.setHeartbeat(Heartbeat.newBuilder().setCommit(hb.commit()).setReadContext(hb.readContext()));
        } else if (m instanceof Message.HeartbeatResponse r) {
            b.setHeartbeatResponse(HeartbeatResponse.newBuilder().setReadContext(r.readContext()));
        } else if (m instanceof Message.InstallSnapshot is) {
            b.setInstallSnapshot(InstallSnapshot.newBuilder().setIndex(is.index()).setSnapshotTerm(is.snapshotTerm())
                    .setMembership(encode(is.membership())).setTotalBytes(is.totalBytes())
                    .setChecksum(is.checksum()).setOffset(is.offset()).setChunk(ByteString.copyFrom(is.chunk())));
        } else if (m instanceof Message.InstallSnapshotResponse r) {
            b.setInstallSnapshotResponse(InstallSnapshotResponse.newBuilder().setSnapshotIndex(r.snapshotIndex())
                    .setReceivedBytes(r.receivedBytes()).setLastIndex(r.lastIndex()));
        } else if (m instanceof Message.TimeoutNow) {
            b.setTimeoutNow(TimeoutNow.getDefaultInstance());
        } else {
            throw new IllegalArgumentException("unknown message type " + m.getClass());
        }
        return b.build();
    }

    static com.github.jocull.raftcache.proto.peer.v1.Entry encode(Entry e) {
        final var b = com.github.jocull.raftcache.proto.peer.v1.Entry.newBuilder().setIndex(e.index()).setTerm(e.term());
        if (e.payload() instanceof Entry.Command c) {
            b.setCommand(ByteString.copyFrom(c.data()));
        } else if (e.payload() instanceof Entry.Noop) {
            b.setNoop(Noop.getDefaultInstance());
        } else if (e.payload() instanceof Entry.ConfigChange cc) {
            b.setConfigChange(encode(cc.membership()));
        }
        return b.build();
    }

    static com.github.jocull.raftcache.proto.peer.v1.Membership encode(Membership m) {
        final var b = com.github.jocull.raftcache.proto.peer.v1.Membership.newBuilder()
                .addAllVoters(m.voters()).addAllLearners(m.learners());
        m.info().forEach((id, info) -> {
            if (!info.equals(MemberInfo.UNKNOWN)) {
                b.addMembers(com.github.jocull.raftcache.proto.peer.v1.MemberInfo.newBuilder().setId(id)
                        .setPeerAddress(info.peerAddress()).setClientAddress(info.clientAddress())
                        .setAddedAt(info.addedAt()));
            }
        });
        return b.build();
    }

    // endregion

    // region Decoding and validation

    /**
     * Decodes and validates one message arriving on a stream opened by {@code streamFrom} to
     * {@code localId}.
     */
    public static Message decode(RaftMessage p, String streamFrom, String localId) throws InvalidMessageException {
        if (!p.getFrom().equals(streamFrom)) {
            throw new InvalidMessageException("from " + quote(p.getFrom()) + " on a stream opened by " + streamFrom);
        }
        if (!p.getTo().equals(localId)) {
            throw new InvalidMessageException("addressed to " + quote(p.getTo()) + ", not " + localId);
        }
        final String from = p.getFrom();
        final String to = p.getTo();
        final long term = unsigned("term", p.getTerm());
        try {
            return switch (p.getBodyCase()) {
                case REQUEST_VOTE -> {
                    final RequestVote rv = p.getRequestVote();
                    final long lastTerm = unsigned("last_log_term", rv.getLastLogTerm());
                    atMost("last_log_term", lastTerm, term);
                    yield new Message.RequestVote(from, to, term, unsigned("last_log_index", rv.getLastLogIndex()),
                            lastTerm, rv.getPreVote(), rv.getLeaderTransfer());
                }
                case REQUEST_VOTE_RESPONSE -> new Message.RequestVoteResponse(from, to, term,
                        p.getRequestVoteResponse().getGranted(), p.getRequestVoteResponse().getPreVote());
                case APPEND_ENTRIES -> decodeAppend(from, to, term, p.getAppendEntries());
                case APPEND_ENTRIES_RESPONSE -> {
                    final AppendEntriesResponse r = p.getAppendEntriesResponse();
                    if (r.getRejectedIndex() < -1) {
                        throw new InvalidMessageException("rejected_index " + r.getRejectedIndex() + " < -1");
                    }
                    final long hintTerm = unsigned("hint_term", r.getHintTerm());
                    atMost("hint_term", hintTerm, term);
                    yield new Message.AppendEntriesResponse(from, to, term, r.getSuccess(),
                            unsigned("match_index", r.getMatchIndex()), r.getRejectedIndex(),
                            unsigned("hint_index", r.getHintIndex()), hintTerm);
                }
                case HEARTBEAT -> new Message.Heartbeat(from, to, term, unsigned("commit", p.getHeartbeat().getCommit()),
                        unsigned("read_context", p.getHeartbeat().getReadContext()));
                case HEARTBEAT_RESPONSE -> new Message.HeartbeatResponse(from, to, term,
                        unsigned("read_context", p.getHeartbeatResponse().getReadContext()));
                case INSTALL_SNAPSHOT -> decodeSnapshot(from, to, term, p.getInstallSnapshot());
                case INSTALL_SNAPSHOT_RESPONSE -> {
                    final InstallSnapshotResponse r = p.getInstallSnapshotResponse();
                    yield new Message.InstallSnapshotResponse(from, to, term,
                            unsigned("snapshot_index", r.getSnapshotIndex()),
                            unsigned("received_bytes", r.getReceivedBytes()), unsigned("last_index", r.getLastIndex()));
                }
                case TIMEOUT_NOW -> new Message.TimeoutNow(from, to, term);
                case BODY_NOT_SET -> throw new InvalidMessageException("no message body (unknown type?)");
            };
        } catch (IllegalArgumentException e) {
            // Defense in depth: the core's constructors found something the checks above missed.
            throw new InvalidMessageException("rejected by the core's constructors: " + e.getMessage());
        }
    }

    private static Message decodeAppend(String from, String to, long term, AppendEntries ae)
            throws InvalidMessageException {
        final long prevIndex = unsigned("prev_log_index", ae.getPrevLogIndex());
        final long prevTerm = unsigned("prev_log_term", ae.getPrevLogTerm());
        atMost("prev_log_term", prevTerm, term);
        if (ae.getEntriesCount() > MAX_ENTRIES_PER_MESSAGE) {
            throw new InvalidMessageException(ae.getEntriesCount() + " entries in one message");
        }
        final List<Entry> entries = new ArrayList<>(ae.getEntriesCount());
        long expectedIndex = prevIndex + 1;
        long lastTerm = prevTerm;
        for (com.github.jocull.raftcache.proto.peer.v1.Entry e : ae.getEntriesList()) {
            final long index = unsigned("entry index", e.getIndex());
            final long entryTerm = unsigned("entry term", e.getTerm());
            if (index != expectedIndex) {
                throw new InvalidMessageException("entry index " + index + " where " + expectedIndex + " was expected");
            }
            if (entryTerm < 1 || entryTerm < lastTerm || entryTerm > term) {
                throw new InvalidMessageException("entry " + index + " has term " + entryTerm + " (previous "
                        + lastTerm + ", message term " + term + ")");
            }
            entries.add(new Entry(index, entryTerm, decodePayload(e)));
            expectedIndex++;
            lastTerm = entryTerm;
        }
        return new Message.AppendEntries(from, to, term, prevIndex, prevTerm, entries,
                unsigned("leader_commit", ae.getLeaderCommit()));
    }

    private static Entry.Payload decodePayload(com.github.jocull.raftcache.proto.peer.v1.Entry e)
            throws InvalidMessageException {
        return switch (e.getPayloadCase()) {
            case COMMAND -> new Entry.Command(e.getCommand().toByteArray());
            case NOOP -> new Entry.Noop();
            case CONFIG_CHANGE -> new Entry.ConfigChange(decode(e.getConfigChange()));
            case PAYLOAD_NOT_SET -> throw new InvalidMessageException("entry " + e.getIndex() + " has no payload");
        };
    }

    private static Message decodeSnapshot(String from, String to, long term, InstallSnapshot is)
            throws InvalidMessageException {
        final long index = unsigned("index", is.getIndex());
        final long snapshotTerm = unsigned("snapshot_term", is.getSnapshotTerm());
        if (index < 1 || snapshotTerm < 1) {
            throw new InvalidMessageException("snapshot index and term must be >= 1");
        }
        atMost("snapshot_term", snapshotTerm, term);
        final long total = unsigned("total_bytes", is.getTotalBytes());
        final long offset = unsigned("offset", is.getOffset());
        if (total > Integer.MAX_VALUE - 8 || offset > total || is.getChunk().size() > total - offset) {
            throw new InvalidMessageException("chunk [" + offset + ", +" + is.getChunk().size()
                    + ") outside a snapshot of " + total + " bytes");
        }
        if (!is.hasMembership()) {
            throw new InvalidMessageException("snapshot without membership");
        }
        return new Message.InstallSnapshot(from, to, term, index, snapshotTerm, decode(is.getMembership()), total,
                is.getChecksum(), offset, is.getChunk().toByteArray());
    }

    static Membership decode(com.github.jocull.raftcache.proto.peer.v1.Membership m) throws InvalidMessageException {
        if (m.getVotersCount() + m.getLearnersCount() > MAX_MEMBERS) {
            throw new InvalidMessageException("membership of " + (m.getVotersCount() + m.getLearnersCount()));
        }
        if (m.getVotersCount() == 0) {
            throw new InvalidMessageException("membership without voters");
        }
        final TreeSet<String> voters = ids("voter", m.getVotersList());
        final TreeSet<String> learners = ids("learner", m.getLearnersList());
        for (String v : voters) {
            if (learners.contains(v)) {
                throw new InvalidMessageException(quote(v) + " is both voter and learner");
            }
        }
        if (m.getMembersCount() > voters.size() + learners.size()) {
            throw new InvalidMessageException(m.getMembersCount() + " address book entries for "
                    + (voters.size() + learners.size()) + " members");
        }
        final TreeMap<String, MemberInfo> book = new TreeMap<>();
        for (com.github.jocull.raftcache.proto.peer.v1.MemberInfo mi : m.getMembersList()) {
            final String id = mi.getId();
            if (!voters.contains(id) && !learners.contains(id)) {
                throw new InvalidMessageException("address book entry for non-member " + quote(id));
            }
            checkAddress(mi.getPeerAddress());
            checkAddress(mi.getClientAddress());
            final MemberInfo info = new MemberInfo(mi.getPeerAddress(), mi.getClientAddress(),
                    unsigned("added_at", mi.getAddedAt()));
            if (book.put(id, info) != null) {
                throw new InvalidMessageException("duplicate address book entry for " + quote(id));
            }
        }
        return new Membership(voters, learners, book);
    }

    /** An advertised address: empty, or printable ASCII up to the id length limit. */
    private static void checkAddress(String address) throws InvalidMessageException {
        if (!address.isEmpty()) {
            checkId("address", address);
        }
    }

    private static TreeSet<String> ids(String what, List<String> list) throws InvalidMessageException {
        final TreeSet<String> set = new TreeSet<>();
        for (String id : list) {
            checkId(what, id);
            if (!set.add(id)) {
                throw new InvalidMessageException("duplicate " + what + " " + quote(id));
            }
        }
        return set;
    }

    /** Throws unless {@code id} is a well-formed node id. */
    public static void checkId(String what, String id) throws InvalidMessageException {
        if (id.isEmpty() || id.length() > MAX_ID_LENGTH) {
            throw new InvalidMessageException(what + " id of length " + id.length());
        }
        for (int i = 0; i < id.length(); i++) {
            final char c = id.charAt(i);
            if (c <= ' ' || c > '~') {
                throw new InvalidMessageException(what + " id " + quote(id) + " has a forbidden character");
            }
        }
    }

    /**
     * Throws unless {@code id} is a process's member id, {@code name#incarnation}: a name of 1 to
     * 63 letters, digits, '-', '_' or '.', and an incarnation of letters and digits. A node picks
     * its own id at start, so an id without an incarnation can't be a running process.
     */
    public static void checkMemberId(String id) throws InvalidMessageException {
        checkId("joining node", id);
        if (!id.matches("[A-Za-z0-9._-]{1,63}#[A-Za-z0-9]+")) {
            throw new InvalidMessageException("joining node id " + quote(id)
                    + " is not name#incarnation (a running node's id, as `members` shows it)");
        }
    }

    /** Throws unless {@code address} is {@code host:port} (or {@code [ipv6]:port}), port 1-65535. */
    public static void checkAddress(String what, String address) throws InvalidMessageException {
        checkId(what, address);
        final int colon = address.lastIndexOf(':');
        final String host = colon < 0 ? "" : address.substring(0, colon);
        final String port = colon < 0 ? "" : address.substring(colon + 1);
        final boolean hostOk = host.startsWith("[") ? host.length() > 2 && host.endsWith("]")
                : !host.isEmpty() && host.indexOf(':') < 0;
        final boolean portOk = port.matches("[0-9]{1,5}") && Integer.parseInt(port) >= 1 && Integer.parseInt(port) <= 65535;
        if (!hostOk || !portOk) {
            throw new InvalidMessageException(what + " " + quote(address) + " is not host:port");
        }
    }

    /** protobuf uint64 arrives as a Java long; values of 2^63 and up are negative and invalid here. */
    private static long unsigned(String field, long value) throws InvalidMessageException {
        if (value < 0) {
            throw new InvalidMessageException(field + " " + Long.toUnsignedString(value) + " is out of range");
        }
        return value;
    }

    private static void atMost(String field, long value, long term) throws InvalidMessageException {
        if (value > term) {
            throw new InvalidMessageException(field + " " + value + " exceeds the message term " + term);
        }
    }

    private static String quote(String s) {
        final String cut = s.length() > 40 ? s.substring(0, 40) + "..." : s;
        return '"' + cut.replaceAll("[^\\x21-\\x7e]", "?") + '"';
    }

    // endregion
}
