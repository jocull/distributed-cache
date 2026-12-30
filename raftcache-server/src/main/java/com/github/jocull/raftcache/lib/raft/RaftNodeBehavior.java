package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.data.Snapshot;
import com.github.jocull.raftcache.lib.raft.messages.*;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.topology.NodeIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

abstract class RaftNodeBehavior implements NodeCommunicationReceiver {
    final Logger LOGGER = LoggerFactory.getLogger(this.getClass());

    final RaftNodeImpl self;
    final NodeStates state;
    final int term;
    private volatile boolean terminated = false;

    public RaftNodeBehavior(RaftNodeImpl self, NodeStates state, int term) {
        this.self = self;
        this.state = state;
        this.term = term;
    }

    boolean isTerminated() {
        return terminated;
    }

    void close() {
        terminated = true;
        closeInternal();
    }

    abstract void closeInternal();

    @Override
    public void onIntroduction(NodeConnectionOutbound sender, Introduction introduction) {
        // Stage 6(k) (SNAPSHOTS.md stage 6(k)): a well-formed introduction is the only
        // shape this handler acts on. The message carrier is bare, so a hostile intro can
        // carry a missing id or a missing address; both are refused here, BEFORE the
        // connection is bound, the node is registered, or a reply is sent: an unbound
        // connection and an unchanged topology, with a log -- exactly the no-reply
        // refusal shape the family uses where the handler has no ack to carry one.
        if (introduction == null
                || isInvalidNodeIdentifier(introduction.getId(), introduction.getNodeAddress())) {
            LOGGER.warn("{} Introduction from {} carries a missing node identifier ({}) - refusing; "
                            + "the connection stays unbound, nothing is registered, no topology is announced",
                    self.getId(), sender.getRemoteNodeAddress(), introduction);
            return;
        }

        // MEMBERSHIP.md stage 3 gate (a): an introducing node that is NOT yet in the
        // topology map is admitted only when no membership decision is still in flight
        // for it -- a commit-pending JOIN for that id means the newcomer's link must
        // wait for the fold (the RaftManager link bridge creates it on commit), so
        // refuse BEFORE binding: no setRemoteNodeId, no registration, no announce
        // reply. Scoped refusal (not "unknown id -> refuse": a rogue naming itself is
        // still admitted, the stage-2 contrast).
        final String introSender = resolveGateSenderIdentity(sender, introduction.getId());
        if (isPendingJoinNotAdmitted(introSender)) {
            LOGGER.warn("{} Introduction from {} (id {}) names a member a pending join has not yet "
                            + "committed ({}) - refusing; the connection stays unbound",
                    self.getId(), sender.getRemoteNodeAddress(), introSender, introduction);
            return;
        }

        // A5 policy fix (design/AUTO-RECONNECT-SPEC.md §8.1, the bind-time
        // reconciliation): the §8.1 double-dial decision is keyed on the Introduction's
        // sender — the only trustworthy identity on this channel (the presented socket
        // address at accept time is untrustworthy: a client may present a member's
        // address, so the accept-time, address-keyed close misfired on live clients and
        // could strand a racing member re-dial). Only a connection that introduces a
        // MEMBER reaches this point — a client never does (its first frame is a cache
        // verb, no Introduction) — so clients are never closed or evicted by it,
        // exactly the flag-OFF shape for them (spec §5.4). THE LIVE ONE WINS THE BIND
        // (an existing working link to this member is kept; the redundant incoming is
        // torn down without a reply or a bind); otherwise this node's not-live (limbo)
        // links to the member are torn down so the fresh, path-proven link wins. The
        // in-flight handshake is protected on both sides (the ping-pong breaker).
        if (!self.reconcileIncomingBind(sender, introduction.getNodeAddress())) {
            return;
        }

        // Mark the connection with the identifying node
        sender.setRemoteNodeId(introduction.getId());

        // We register data about the node that has introduced itself
        self.clusterTopology.register(new NodeIdentifier(
                introduction.getId(),
                introduction.getNodeAddress()));

        // And reply with the cluster topology as we know it
        final AnnounceClusterTopology response = new AnnounceClusterTopology(
                self.clusterTopology.getTopology().stream()
                        .map(i -> new com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier(
                                i.getId(),
                                i.getNodeAddress()
                        ))
                        .collect(Collectors.toList()));

        sender.sendAnnounceClusterTopology(response);
    }

    @Override
    public void onAnnounceClusterTopology(NodeConnectionOutbound sender, AnnounceClusterTopology announceClusterTopology) {
        // Stage 6(k) (SNAPSHOTS.md stage 6(k)): the announced topology is admitted as ONE
        // transaction. Both node-identifier carriers are bare, so the list can hold an
        // entry with a missing id (a null map key: legal for HashMap, but it inflates
        // getMajorityCount() and votes can never target it -- quorum DoS) or a missing
        // address (NPEs the first locate()). Refuse the WHOLE announce before registering
        // any of it, rather than registering the valid entries and throwing on the bad one.
        final List<com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier> announced =
                announceClusterTopology == null
                        ? List.of()
                        : announceClusterTopology.getNodeIdentifierStates();
        if (announceClusterTopology == null
                || announced.stream().anyMatch(i -> i == null
                        || isInvalidNodeIdentifier(i.getId(), i.getNodeAddress()))) {
            LOGGER.warn("{} AnnounceClusterTopology from {} carries a missing node identifier ({}) - refusing; "
                            + "nothing is registered and the sender stays unbound",
                    self.getId(), sender.getRemoteNodeAddress(), announceClusterTopology);
            return;
        }

        // Still unbound? The address must already be resolvable -- against what we hold or
        // what the announce lists (a node announces itself, so its own view contains its
        // own address). Checked BEFORE registering so a miss refuses the transaction
        // instead of throwing out of locate() after the topology has already moved.
        if (sender.getRemoteNodeId() == null
                && !canResolveAddress(sender.getRemoteNodeAddress(), announced)) {
            LOGGER.warn("{} AnnounceClusterTopology from unresolvable address {} - the announce does not "
                            + "name the sender and we do not hold it - refusing",
                    self.getId(), sender.getRemoteNodeAddress());
            return;
        }

        // MEMBERSHIP.md stage 2 (the OQ-5 realization of learning one is gone): an
        // announce naming a member a committed LEAVE removed is stale -- check it BEFORE
        // registering anything, 6(k) whole-refusal style, so neither the departed entry
        // nor the rest of the announce list is admitted and the sender stays unbound.
        // (A member re-admitted by a later committed JOIN clears its departed record in
        // the fold, so its announces pass again.)
        final boolean departedAnnounced = announced.stream()
                .anyMatch(i -> self.membershipFold.isDeparted(i.getId()));
        if (departedAnnounced) {
            LOGGER.warn("{} AnnounceClusterTopology from {} names member(s) removed by a committed LEAVE "
                            + "({}) - refusing; nothing is registered and the sender stays unbound",
                    self.getId(), sender.getRemoteNodeId(),
                    announced.stream().map(i -> i.getId()).toList());
            return;
        }

        // MEMBERSHIP.md stage 3 gate (a): same refusal as onIntroduction, for the
        // announce direction -- a sender not yet in the map with a pending join for it
        // must not push its topology in before the fold runs either. Resolved from the
        // binding, the map (address), or the announced self-entry (a node announces
        // itself); unresolvable skips the gate, the 6(k) whole-refusal family already
        // handled the null shapes above.
        final String announceSender = resolveGateSenderIdentity(sender, announcedSelfId(announced, sender.getRemoteNodeAddress()));
        if (isPendingJoinNotAdmitted(announceSender)) {
            LOGGER.warn("{} AnnounceClusterTopology from {} (id {}) names a member a pending join has not yet "
                            + "committed ({}) - refusing; nothing is registered and the sender stays unbound",
                    self.getId(), sender.getRemoteNodeAddress(), announceSender, announceClusterTopology);
            return;
        }

        // When the topology has been received we can update our local view of the world
        self.clusterTopology.register(announced.stream()
                .map(i -> new NodeIdentifier(
                        i.getId(),
                        i.getNodeAddress()
                ))
                .collect(Collectors.toList()));

        if (sender.getRemoteNodeId() == null) {
            // canResolveAddress proved the address is present before we mutated anything,
            // so this locate is guaranteed to hit -- the throw is an invariant tripwire,
            // not a reachable refusal path.
            final String remoteNodeId = self.clusterTopology.locate(sender.getRemoteNodeAddress())
                    .map(com.github.jocull.raftcache.lib.topology.NodeIdentifier::getId)
                    .orElseThrow(() -> new IllegalStateException("Remote address " + sender.getRemoteNodeAddress() + " not found in cluster topology: {}" + self.clusterTopology.getTopology()));
            sender.setRemoteNodeId(remoteNodeId);
        }
    }

    /**
     * Stage 6(j) (SNAPSHOTS.md stage 6(j)): is this wire term/index structurally hostile —
     * {@code null}, or carrying a negative term or index? The wire {@code messages.TermIndex}
     * is a bare carrier: none of those can be constructed into it, and feeding one into a
     * domain comparison would NPE out of the wire getters or IAE out of the domain
     * constructor (the stage 6(g) root mechanism), mid-handler after any side effects the
     * accept path already performed. Every accept path checks its wire tails with this
     * BEFORE use and refuses on a hit.
     */
    static boolean isHostileWireTermIndex(com.github.jocull.raftcache.lib.raft.messages.TermIndex wire) {
        return wire == null || wire.getTerm() < 0 || wire.getIndex() < 0;
    }

    /**
     * Stage 6(k) (SNAPSHOTS.md stage 6(k)): is this wire node-identifier structurally
     * invalid — a missing (null) id, or a missing (null) address? The bootstrap carriers
     * ({@code messages.Introduction}, {@code messages.NodeIdentifier}) are bare, so —
     * unlike the term/index family, whose invalid shapes are rejected by the domain
     * constructors — a bootstrap message can reach the handler carrying either. A null id
     * becomes a NULL KEY in the topology map: legal for {@code HashMap}, but it inflates
     * {@link com.github.jocull.raftcache.lib.topology.ClusterTopology#getMajorityCount()}
     * and votes can never target the unnameable member (quorum DoS); a null address NPEs
     * the first {@code locate()} and propagates to peers in the announce replies both
     * handlers build. Every bootstrap path checks its identifiers with this BEFORE
     * binding the connection, registering, or replying.
     */
    static boolean isInvalidNodeIdentifier(String id, NodeAddress nodeAddress) {
        return id == null || nodeAddress == null;
    }

    /**
     * Stage 6(k) (SNAPSHOTS.md stage 6(k)): can {@code address} be resolved — against the
     * topology we already hold, or the announced list we are about to admit? Null-safe:
     * a null sender address and a null address inside an entry resolve to nothing. A
     * {@code true} result is what makes the post-registration {@code locate} in
     * {@link #onAnnounceClusterTopology} a reachable hit: nothing else between the check
     * and the locate can change the topology on this executor.
     */
    private boolean canResolveAddress(NodeAddress address, List<com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier> announced) {
        if (address == null) {
            return false;
        }
        boolean hit = self.clusterTopology.getTopology().stream()
                .anyMatch(i -> i.getNodeAddress() != null
                        && address.getAddress().equals(i.getNodeAddress().getAddress()));
        if (!hit) {
            hit = announced.stream()
                    .anyMatch(i -> i != null && i.getNodeAddress() != null
                            && address.getAddress().equals(i.getNodeAddress().getAddress()));
        }
        return hit;
    }

    /**
     * MEMBERSHIP.md stage 3 gate (a): the identity the refusal is scoped against --
     * what the binding already carries, else what the topology map holds for the
     * sender's address, else the announced self-entry (a node announces itself, so its
     * own view name-lists its own address). Null-safe throughout: an unresolvable
     * sender yields null and the gate skips.
     */
    private String resolveGateSenderIdentity(NodeConnectionOutbound sender, String announcedSelf) {
        if (sender != null) {
            if (sender.getRemoteNodeId() != null) {
                return sender.getRemoteNodeId();
            }
            final NodeAddress address = sender.getRemoteNodeAddress();
            if (address != null) {
                final java.util.Optional<String> byAddress = self.clusterTopology.locate(address)
                        .map(com.github.jocull.raftcache.lib.topology.NodeIdentifier::getId);
                if (byAddress.isPresent()) {
                    return byAddress.get();
                }
            }
        }
        return announcedSelf;
    }

    /**
     * MEMBERSHIP.md stage 3 gate (a): is the announced list naming the sender itself?
     * Matched on the exact address string -- the same comparison {@link #canResolveAddress}
     * uses -- so the self-entry is the one a node carries for itself in the view it
     * announces. Null-safe.
     */
    private String announcedSelfId(List<com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier> announced, NodeAddress senderAddress) {
        if (announced == null || senderAddress == null) {
            return null;
        }
        return announced.stream()
                .filter(i -> i != null && i.getId() != null
                        && i.getNodeAddress() != null
                        && senderAddress.getAddress().equals(i.getNodeAddress().getAddress()))
                .map(com.github.jocull.raftcache.lib.raft.messages.NodeIdentifier::getId)
                .findFirst()
                .orElse(null);
    }

    /**
     * MEMBERSHIP.md stage 3 scope rule -- the load-bearing part, shared by gate (a)
     * (announce refusal) and gate (b) (quorum-witness exclusion in
     * {@link RaftNodeBehaviorLeader#updateCommittedIndex}): an identity is a
     * not-yet-admitted joiner only when BOTH (i) the topology map does not yet hold
     * it AND (ii) the uncommitted log tail still carries a join for it. One condition
     * alone is not enough: an unknown non-join id (a stage-2 rogue) stays admitted,
     * and a known member with a stale pending entry is already a member.
     */
    boolean isPendingJoinNotAdmitted(String nodeId) {
        return nodeId != null
                && self.clusterTopology.getTopology().stream().noneMatch(i -> nodeId.equals(i.getId()))
                && self.membershipFold.isJoinPending(self.logs, nodeId);
    }

    /**
     * Raft §5.4.2 up-to-date rule evaluated against a candidate's last log entry from a
     * Pre-Vote request: grant iff the candidate's last entry is at least as up-to-date as
     * our own (higher term, or equal term and higher-or-equal index).
     *
     * <p>Pure read: the comparison is made against our CURRENT, unmutated log — exactly as
     * the vote-grant path requires (see {@code convertToFollowerForVote}). The term/index
     * comparison deliberately excludes any state mutation; pre-vote handling must never
     * change term, {@code votedFor}, or timers.
     *
     * <p>Fails closed (stage 6(i)): a hostile/missing tail is a denial, not an exception —
     * this is the single feed-in point all three pre-vote handlers use, so all of them
     * refuse such a request without any handler-side change.
     */
    boolean isUpToDate(PreVoteRequest preVoteRequest) {
        if (isHostileWireTermIndex(preVoteRequest.getLastLogTermIndex())) {
            LOGGER.warn("{} Pre-vote request from {} carries a hostile or missing last-log term/index ({}) - refusing",
                    self.getId(), preVoteRequest.getCandidateId(), preVoteRequest.getLastLogTermIndex());
            return false;
        }
        final TermIndex incomingTermIndex = new TermIndex(
                preVoteRequest.getLastLogTermIndex().getTerm(),
                preVoteRequest.getLastLogTermIndex().getIndex());
        final TermIndex currentIndex = self.logs.getCurrentTermIndex();
        LOGGER.trace("{} Pre-vote up-to-date check: candidate {} vs own log {} -> {}",
                self.getId(), incomingTermIndex, currentIndex, incomingTermIndex.compareTo(currentIndex) >= 0);
        return incomingTermIndex.compareTo(currentIndex) >= 0;
    }

    StateResponse getStateResponse(StateRequest request) {
        final TermIndex current = self.logs.getCurrentTermIndex();
        final TermIndex committed = self.logs.getCommittedTermIndex();
        // Client B §4.2 (2026-11-25): share our cluster view so a probing client
        // learns the node set to fan out StateRequest to. Empty for an unknown view.
        final List<NodeAddress> cluster = self.clusterTopology.getTopology().stream()
                .map(NodeIdentifier::getNodeAddress)
                .collect(Collectors.toList());
        return new StateResponse(
                request,
                self.getId(),
                self.getNodeAddress(),
                state,
                term,
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                        current.getTerm(),
                        current.getIndex()),
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                        committed.getTerm(),
                        committed.getIndex()),
                cluster);
    }

    @Override
    public void onStateRequest(NodeConnectionOutbound sender, StateRequest stateRequest) {
        final StateResponse response =getStateResponse(stateRequest);
        sender.sendStateResponse(response);
    }

    // LEADER-CATCHUP (2026-12-21, LEADER-CATCHUP-SPEC.md §8.6): serve the requested
    // committed range read-only. No term bump, no vote, no state change — the handler
    // touches only the in-memory log's read surface, so it is safe in every role and
    // re-entrant with an in-flight AppendEntries (the synchronized reads serialize on
    // the log lock, then release before any mutation could run).
    @Override
    public void onLogFetchRequest(NodeConnectionOutbound sender, LogFetchRequest request) {
        final LogFetchResponse response = getLogFetchResponse(request);
        sender.sendLogFetchResponse(response);
    }

    LogFetchResponse getLogFetchResponse(LogFetchRequest request) {
        final long fromIndex = request.getFrom().getIndex();
        final long toIndex = request.getTo().getIndex();
        final TermIndex start = self.logs.getStartTermIndex();
        final TermIndex committed = self.logs.getCommittedTermIndex();
        // The holder serves [from..to] only if the whole range is present content AND
        // already committed: the start seed (epoch or snapshot boundary) is never served
        // as content, so the boundary must sit strictly BELOW `from` — a boundary at or
        // past `from` means the holder compacted the range away (the §11.4 compaction
        // edge: answer covered=false and let the leader degrade).
        final boolean covered = start.getIndex() < fromIndex && committed.getIndex() >= toIndex;
        final List<AppendEntries.RaftLog> entries = new ArrayList<>();
        byte[] snapshotPayload = null;
        long snapshotAppliedIndex = 0;
        if (covered) {
            final long count = toIndex - fromIndex + 1;
            for (RaftLog<?> record : self.logs.getLogRange(new TermIndex(0, fromIndex - 1), (int) count)) {
                entries.add(new AppendEntries.RaftLog(
                        new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                                record.getTermIndex().getTerm(), record.getTermIndex().getIndex()),
                        record.getEntry()));
            }
        } else {
            // LEADER-CATCHUP §4 (compaction-edge fallback, 2026-12-22): the range is
            // compacted away, but this node's state machine still HOLDS that state in
            // memory (it applied past `from`). Offer it: capture is a pure read (the §8.6
            // side-effect rule holds by construction) and nothing is written anywhere —
            // the leader adopts in memory, disk-write-free. Only a state this leader
            // can adopt (a Snapshot) is offered; a foreign payload would just burn bytes.
            final Object state = self.snapshotSupplier() == null ? null : self.snapshotSupplier().get();
            if (state instanceof Snapshot snapshot) {
                snapshotPayload = serializeSnapshotPayload(snapshot);
                snapshotAppliedIndex = snapshot.index();
                // Combined fetch (applied < to): the snapshot alone is below `to`,
                // but the entries past its applied boundary are still in the log
                // (the compaction gate only compacts to a boundary the payload
                // covers, so `applied >= start` and nothing past it was dropped).
                // Serve (applied+1 .. to] alongside the snapshot — the leader
                // adopts the snapshot then appends the tail. Only when the tail
                // is servable in full and contiguous; any doubt degrades to the
                // snapshot-only offer, which the leader already handles.
                if (snapshotAppliedIndex >= fromIndex - 1 && snapshotAppliedIndex < toIndex
                        && committed.getIndex() >= toIndex && start.getIndex() <= snapshotAppliedIndex) {
                    final long count = toIndex - snapshotAppliedIndex;
                    final List<AppendEntries.RaftLog> trailing = new ArrayList<>();
                    for (RaftLog<?> record : self.logs.getLogRange(
                            new TermIndex(0, snapshotAppliedIndex), (int) count)) {
                        trailing.add(new AppendEntries.RaftLog(
                                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(
                                        record.getTermIndex().getTerm(), record.getTermIndex().getIndex()),
                                record.getEntry()));
                    }
                    boolean contiguous = trailing.size() == count;
                    for (int i = 0; contiguous && i < trailing.size(); i++) {
                        contiguous = trailing.get(i).getTermIndex().getIndex() == snapshotAppliedIndex + 1 + i;
                    }
                    if (contiguous) {
                        entries.addAll(trailing);
                    }
                }
            }
        }
        final com.github.jocull.raftcache.lib.raft.messages.TermIndex committedWire =
                new com.github.jocull.raftcache.lib.raft.messages.TermIndex(committed.getTerm(), committed.getIndex());
        LogFetchResponse response = new LogFetchResponse(request, covered, entries, committedWire,
                snapshotPayload, snapshotAppliedIndex);
        if (!covered && snapshotPayload != null && !entries.isEmpty()) {
            // Frame cap (64 MiB): if snapshot + trailing entries cannot ride one
            // frame, drop the tail and degrade to the snapshot-only offer —
            // no worse than before the combined fetch.
            try {
                if (WireCodec.serialize(response).length > 64 * 1024 * 1024) {
                    response = new LogFetchResponse(request, covered, List.of(), committedWire,
                            snapshotPayload, snapshotAppliedIndex);
                }
            } catch (RuntimeException e) {
                response = new LogFetchResponse(request, covered, List.of(), committedWire,
                        snapshotPayload, snapshotAppliedIndex);
            }
        }
        return response;
    }

    // Same masking rule as the leader's copy: manual close, Throwable
    // wrapped, so an OOM during serialization reaches the caller as an
    // IllegalStateException with the real cause, never as a
    // self-suppression IllegalArgumentException from try-with-resources.
    static byte[] serializeSnapshotPayload(Snapshot snapshot) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        ObjectOutputStream oos = null;
        try {
            oos = new ObjectOutputStream(out);
            oos.writeObject(snapshot);
        } catch (Throwable failure) {
            throw new IllegalStateException("Failed to serialize snapshot payload " + snapshot, failure);
        } finally {
            if (oos != null) {
                try {
                    oos.close();
                } catch (Throwable ignore) {
                    // See the leader's copy.
                }
            }
        }
        return out.toByteArray();
    }

    /**
     * Default: an InstallSnapshot is only meaningful to a follower that accepts it (SNAPSHOTS.md
     * stage 4); other roles never act on one. Warn and ignore so an unexpected copy (e.g. a
     * leader message racing a role change) is logged, not fatal.
     */
    @Override
    public void onInstallSnapshot(NodeConnectionOutbound sender, InstallSnapshot installSnapshot) {
        LOGGER.warn("{} Ignoring InstallSnapshot from {} (term={}, lastIncluded {} @ {}) — {} does not install snapshots",
                self.getId(), sender.getRemoteNodeId(), installSnapshot.getTerm(),
                installSnapshot.getLastIncludedIndex(), installSnapshot.getLastIncludedTerm(), state);
    }

    /**
     * Default: InstallSnapshotResponse is only meaningful to the leader that sent the
     * InstallSnapshot (SNAPSHOTS.md stage 5). Ignore with a warning elsewhere.
     */
    @Override
    public void onInstallSnapshotResponse(NodeConnectionOutbound sender, InstallSnapshotResponse installSnapshotResponse) {
        LOGGER.warn("{} Ignoring InstallSnapshotResponse from {} (term={}, index={}) — {} does not track snapshot installs",
                self.getId(), sender.getRemoteNodeId(), installSnapshotResponse.getTerm(),
                installSnapshotResponse.getIndex(), state);
    }

    /**
     * The leader this node's OWN view names, when it does (JEPSEN.md §6 hardening, 2026-12-09):
     * a follower installs it from AppendEntries, so the NOT_LEADER reply's hint can be
     * resolved with ZERO RPC instead of a whole-cluster poll. Overridden by
     * {@link RaftNodeBehaviorFollower}; the other roles name no leader from their own view.
     */
    Optional<String> knownLeaderId() {
        return Optional.empty();
    }

    /**
     * The NOT_LEADER reply's leader hint (C §5 DECISION, 2026-11-25 — Redirect variant):
     * this node's current leader view, resolved ASYNCHRONOUSLY — the node executor runs
     * the fan-out, so the dispatch thread that invoked the handler never blocks (no
     * {@code join()} on the client path's thread). The hint carries the leader's
     * {@link NodeAddress} so a remote client can re-target immediately instead of
     * re-discovering; when the view names no leader (or resolution itself fails) the hint
     * is {@code null} and the client falls back to re-discovery.
     *
     * <p>JEPSEN.md §6 hardening (2026-12-09): a node that already KNOWS its leader
     * (a follower, via AppendEntries) resolves the hint straight from the local topology
     * view — zero RPC, and immune to the whole-cluster state poll failing all-or-nothing
     * on any single non-responding connection (a killed peer whose 5 s request timeout
     * fires, or a client side that never answers a {@code StateRequest} at all). The
     * tolerant cluster poll is the fallback for roles with no local leader (a candidate)
     * or a stale/unresolvable one.
     */
    private CompletableFuture<NodeAddress> leaderHint() {
        final Optional<String> localLeader = knownLeaderId();
        if (localLeader.isPresent()) {
            final String leaderId = localLeader.get();
            final NodeAddress resolved = self.clusterTopology.getTopology().stream()
                    .filter(i -> leaderId.equals(i.getId()))
                    .map(NodeIdentifier::getNodeAddress)
                    .findFirst()
                    .orElse(null);
            if (resolved != null) {
                return CompletableFuture.completedFuture(resolved);
            }
            // Known leader id but no address in the topology view (a peer never
            // introduced/announced it): fall through to the cluster poll below.
        }
        return self.getLeader()
                .thenApply(opt -> opt
                        .map(s -> s.getIdentifier().getNodeAddress())
                        .orElse(null))
                .exceptionally(failure -> null);
    }

    /**
     * Client B first cut (B §3.4, 2026-11-25): a cache write reaching a node that is not
     * the leader is a typed retryable error, not a failure — reply NOT_LEADER (and warn),
     * so the client re-discovers a leader and retries. The leader-side handler (B2)
     * overrides this and applies the verb instead.
     *
     * <p>C §5 (2026-11-25, Redirect variant): the reply now ALSO carries a leader hint
     * when this node's view names one ({@link #leaderHint()}), so the client can re-target
     * straight to the named leader; a {@code null} hint (no leader visible, or a
     * resolution failure) means "re-discover" and is indistinguishable from the B shape to
     * such a client.
     */
    @Override
    public void onCachePut(NodeConnectionOutbound sender, CachePutRequest request) {
        LOGGER.warn("{} CachePutRequest from {} (key={}) — {} does not serve writes; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), request.getPayload().getKey(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, hint)));
    }

    @Override
    public void onCacheDelete(NodeConnectionOutbound sender, CacheDeleteRequest request) {
        LOGGER.warn("{} CacheDeleteRequest from {} (key={}) — {} does not serve writes; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), request.getPayload().getKey(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, hint)));
    }

    @Override
    public void onCacheExpire(NodeConnectionOutbound sender, CacheExpireRequest request) {
        LOGGER.warn("{} CacheExpireRequest from {} (key={}) — {} does not serve writes; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), request.getPayload().getKey(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, hint)));
    }

    @Override
    public void onCachePersist(NodeConnectionOutbound sender, CachePersistRequest request) {
        LOGGER.warn("{} CachePersistRequest from {} (key={}) — {} does not serve writes; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), request.getPayload().getKey(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, hint)));
    }

    // FLUSHALL (2026-12-07): no key to name in the log line — the payload is the empty marker.
    @Override
    public void onCacheFlush(NodeConnectionOutbound sender, CacheFlushRequest request) {
        LOGGER.warn("{} CacheFlushRequest from {} — {} does not serve writes; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheWriteResponse(new CacheWriteResponse(request, CacheStatus.NOT_LEADER, hint)));
    }

    /**
     * A cache read reaching a node that is NOT the leader is a typed retryable error —
     * only the leader can resolve a read (a quorum round at its committed state by
     * default; the readIndex opt-out's committed read entry), so a read served here
     * would trail the log the cluster has already agreed on: a demoted-but-undiscovered
     * leader (or any lagging follower) serving its own view is the stale-read hole this
     * contract closes.
     *
     * <p>Reply NOT_LEADER (and warn), with a leader hint when this node's view names one
     * ({@link #leaderHint()}), mirroring the write verbs' contract; the client abandons
     * the leadership claim and rotates to the next candidate. The leader-side handler
     * overrides this and resolves the read instead ({@code RaftNodeBehaviorLeader}).
     */
    @Override
    public void onCacheRead(NodeConnectionOutbound sender, CacheReadRequest request) {
        LOGGER.warn("{} CacheReadRequest from {} (key={}) — {} does not serve reads; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), request.getKey(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheReadResponse(new CacheReadResponse(request, CacheStatus.NOT_LEADER, false, null, hint)));
    }

    @Override
    public void onCacheTtl(NodeConnectionOutbound sender, CacheTtlRequest request) {
        LOGGER.warn("{} CacheTtlRequest from {} (key={}) — {} does not serve reads; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), request.getKey(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheTtlResponse(new CacheTtlResponse(request, CacheStatus.NOT_LEADER,
                        CacheTtlResponse.NO_KEY, hint)));
    }

    @Override
    public void onCacheKeys(NodeConnectionOutbound sender, CacheKeysRequest request) {
        LOGGER.warn("{} CacheKeysRequest from {} (pattern={}) — {} does not serve reads; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), request.getPattern(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheKeysResponse(new CacheKeysResponse(request, CacheStatus.NOT_LEADER,
                        List.of(), hint)));
    }

    @Override
    public void onCacheScan(NodeConnectionOutbound sender, CacheScanRequest request) {
        LOGGER.warn("{} CacheScanRequest from {} (cursor={}, pattern={}) — {} does not serve reads; replying NOT_LEADER (leader hint when discoverable)",
                self.getId(), sender.getRemoteNodeId(), request.getCursor(), request.getPattern(), state);
        leaderHint().thenAccept(hint ->
                sender.sendCacheScanResponse(new CacheScanResponse(request, CacheStatus.NOT_LEADER,
                        "0", List.of(), hint)));
    }

    /**
     * FAILOVER (2026-12-08, design/FAILOVER.md): the base (non-triggering) outcome of an
     * operator-initiated leader handover reaching a node that does not trigger a pre-vote
     * round itself. A leader replying to "promote me" is a no-op — {@code ALREADY_LEADER}
     * (asking the leader to take its own place changes nothing, so it is not an error);
     * a candidate (a round already in flight) or any other state replying is
     * {@code REJECTED} — the operator can retry once the round resolves. The follower
     * overrides this and actually triggers its pre-vote round (replying {@code INITIATED}),
     * so this default is the "did nothing" path only.
     */
    @Override
    public void onFailoverRequest(NodeConnectionOutbound sender, FailoverRequest request) {
        if (state == NodeStates.LEADER) {
            LOGGER.info("{} FailoverRequest from {} — {} already leads; replying ALREADY_LEADER (no-op)",
                    self.getId(), sender.getRemoteNodeId(), self.getId());
            sender.sendFailoverResponse(new FailoverResponse(request, FailoverStatus.ALREADY_LEADER));
            return;
        }
        LOGGER.warn("{} FailoverRequest from {} — {} (state={}) cannot trigger a handover here; replying REJECTED",
                self.getId(), sender.getRemoteNodeId(), self.getId(), state);
        sender.sendFailoverResponse(new FailoverResponse(request, FailoverStatus.REJECTED));
    }
}
