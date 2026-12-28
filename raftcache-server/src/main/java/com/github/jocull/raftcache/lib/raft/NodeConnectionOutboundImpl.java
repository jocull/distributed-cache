package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.raft.messages.*;
import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

class NodeConnectionOutboundImpl implements NodeConnectionOutbound {
    private static final Logger LOGGER = LoggerFactory.getLogger(NodeConnectionOutboundImpl.class);

    // A peer is a commit witness only while it is actually reachable and acknowledging: with
    // 50 ms heartbeats a live follower acks every 50 ms, so four missed heartbeats (200 ms)
    // means the peer is dead (killed, network cut) or wedged (half-open TCP, frozen process)
    // -- either way its retained last-reported tail must not count toward the commit quorum
    // (that tail could commit entries no live quorum holds) nor block the leader's compaction
    // forever. 200 ms stays generous for a healthy ack (scheduling, GC) while a truly wedged
    // peer is excluded within one election-timeout band (150-300 ms).
    private static final Duration COMMIT_WITNESS_WINDOW = Duration.ofMillis(200L);

    // NOT-LIVE PERIOD (design/AUTO-RECONNECT-SPEC.md §5.1): the bounded window after which a
    // peer that HAS acknowledged and then gone silent is declared not-live (a "limbo" channel —
    // kernel retransmit limbo / a healed split — or a persistent split). Deliberately a
    // SEPARATE, LARGER constant than the 200 ms COMMIT_WITNESS_WINDOW above, which is tuned for
    // the commit-quorum role and is a FLOOR here, not the value: the not-live period must be
    // >> the 50 ms heartbeat cadence (a healthy follower acks every 50 ms, so staleness is a
    // split/limbo signal, not an idle-cluster artifact) and >> the worst observed GC pause
    // (a 2 s STW must not flap a healthy pair — spec §8.3), while staying << any test window
    // that asserts a split still holds. Five seconds is the candidate order-of-seconds default.
    // Package-visible (and volatile) so same-package unit tests can shrink it to a few
    // milliseconds to exercise the eviction deterministically, and restore it in a try/finally
    // (same precedent as RaftNodeBehaviorLeader's SNAPSHOT_RESEND_PACE_MS / COMPACTION_TRIGGER_ENTRIES).
    static volatile Duration NOT_LIVE_PERIOD = Duration.ofMillis(5000L);

    // CATCH-UP WITNESS WINDOW (2026-12-17, two-kill-storm A3 staging): how long a peer's last
    // snapshot-install activity (leader side: a chunk reply, or the install starting) keeps it
    // a valid COMMIT WITNESS even while its ack stamp is outside the 200 ms COMMIT_WITNESS_WINDOW
    // — see NodeCommunicationState#isCatchingUp for why the gate must not misread a catching-up
    // follower's chunk-cadence acks as death. Deliberately the SAME ORDER as NOT_LIVE_PERIOD
    // (five seconds) so the two clocks align: a WEDGED peer (no replies) is excluded from the
    // quorum and evicted/re-dialed on the same five-second horizon — the exemption can never
    // outlive the connection's own eviction discipline, so it can never pin a stale commit cap
    // in place. A healthy install replies every chunk (paced at ~500 ms), so its stamp is
    // continuously fresh and the exemption holds for the whole catch-up.
    static volatile Duration CATCH_UP_WINDOW = Duration.ofMillis(5000L);

    // WITNESS-EXCLUSION RE-WARN PERIOD (spec §8.7, A4): how long after the last emitted
    // "Witness … is not live — excluding from commit quorum" WARN for this peer another one
    // may be emitted. One warn per not-live TRANSITION (the first exclusion of an episode)
    // + a periodic re-warn while the exclusion persists (a split can last 28+ minutes — the
    // defect-#8 run — and the exclusion must stay visible, not go silent), NOT per-tick:
    // before this, the exclusion fired on every ~50 ms heartbeat tick per excluded witness
    // (up to ~120 WARNs/s/node/peer — the spec §8.7 named flood). Thirty seconds keeps a
    // 28-minute split at ~56 lines per excluded witness instead of ~33,000, while a fresh
    // exclusion is always announced on its first tick. Package-visible (and volatile) so
    // same-package unit tests can shrink it to milliseconds and restore it in a try/finally
    // (same precedent as NOT_LIVE_PERIOD above).
    static volatile Duration WITNESS_WARN_PERIOD = Duration.ofSeconds(30L);

    private String remoteNodeId;
    // True once an Introduction or AnnounceClusterTopology handler has been dispatched on this
    // connection. The bind those handlers perform (setRemoteNodeId) runs ASYNCHRONOUSLY on the
    // node executor, so a laggard's InstallSnapshot/AppendEntries can be read off the wire and
    // hit the remoteNodeId guard below BEFORE the bind lands. This flag tells that benign
    // "introduction still in flight" case (drop the one frame, keep the channel up, let the
    // sender retransmit once the bind completes) apart from a true rogue that never introduced
    // (still fails closed). See the guard in receive() below.
    private boolean introductionDispatched = false;
    // SEND-DIRECTION handshake stamp (see isStuckHandshake): the instant this connection first
    // sent its Introduction. Only a dialer sets it (RaftNodeImpl#newConnection is the sole
    // caller of sendIntroduction — an incoming connection never sends one, and neither does a
    // B4 wire client), so the stuck-handshake rule below can never flag a client or an
    // incoming link. EPOCH = never sent (the fail-closed default, like lastEntriesSent).
    private Instant introductionSentAt = Instant.EPOCH;
    private TermIndex currentTermIndex = new TermIndex(0, 0L);
    // VERIFIED MATCH INDEX (endurance-hot WGL, 2026-12-13): the furthest (term,index) the
    // leader has VERIFIED this peer holds — advanced only by the leader's own verification
    // (success ack reporting a tail the leader's log contains, or snapshot-install completion
    // to the boundary), never by a self-report alone, and forward-only. The commit quorum
    // counts THIS, not currentTermIndex: a divergent follower's self-reported tail can sit
    // at an index under a conflicting term and, under term-first ordering, distort the quorum
    // minimum into a commit the peer never truly backed. Starts at the epoch (unverified),
    // like a fresh production connection: it earns its place in the quorum one verified
    // position at a time.
    private TermIndex verifiedMatchIndex = TermIndex.EPOCH;
    private Instant lastEntriesSent = Instant.EPOCH;
    private Instant lastEntriesAcknowledged = Instant.EPOCH;
    // CATCH-UP STAMP (see isCatchingUp / the CATCH_UP_WINDOW above): the instant the leader
    // last observed this peer actively exchanging snapshot-install bytes (transfer start or a
    // chunk reply). Written by the leader's install path, read by the commit-quorum filter —
    // both on the node executor, like the other stamps on this object. Starts at the epoch:
    // a connection that never had an install in flight is never "catching up" (fail-closed,
    // exactly like lastEntriesAcknowledged).
    private Instant lastSnapshotInstallActivity = Instant.EPOCH;
    // WITNESS-EXCLUSION WARN STAMP (see shouldWarnWitnessExclusion / WITNESS_WARN_PERIOD):
    // the instant this peer's exclusion WARN last went out, for rate-limiting (spec §8.7).
    // Written by the leader's commit-quorum filter, read by the same filter — both on the
    // node executor, like the other stamps on this object. Starts at the epoch: the first
    // exclusion of an episode always warns (one warn per not-live transition).
    private Instant lastWitnessExclusionWarn = Instant.EPOCH;

    private final NodeCommunicationReceiverProvider receiverProvider;
    private final ChannelMiddleware.ChannelSide channel;
    private final NodeRequests requests = new NodeRequests();

    public NodeConnectionOutboundImpl(NodeCommunicationReceiverProvider receiverProvider,
                                      ChannelMiddleware.ChannelSide channel) {
        this.receiverProvider = receiverProvider;
        this.channel = channel;

        this.channel.setReceiver(this::receive);
    }

    @Override
    public String getRemoteNodeId() {
        return remoteNodeId;
    }

    @Override
    public void setRemoteNodeId(String remoteNodeId) {
        this.remoteNodeId = remoteNodeId;
    }

    @Override
    public NodeAddress getRemoteNodeAddress() {
        return channel.getAddress();
    }

    @Override
    public TermIndex getTermIndex() {
        return currentTermIndex;
    }

    @Override
    public void setTermIndex(TermIndex termIndex) {
        currentTermIndex = termIndex;
    }

    @Override
    public TermIndex getVerifiedMatchIndex() {
        return verifiedMatchIndex;
    }

    @Override
    public void setVerifiedMatchIndex(TermIndex verifiedMatchIndex) {
        // Forward-only, mirroring the stored-tail NO-REWIND guard: the verified position of
        // a peer the leader remains leader for only ever moves forward (rewinding it would
        // un-commit evidence; a lower value arriving is a stale verification, not a fact).
        if (verifiedMatchIndex.compareTo(this.verifiedMatchIndex) >= 0) {
            this.verifiedMatchIndex = verifiedMatchIndex;
            return;
        }
        LOGGER.warn("Peer {} verified at {} but a lower verified position {} was offered - keeping the higher",
                remoteNodeId, this.verifiedMatchIndex, verifiedMatchIndex);
    }

    @Override
    public Instant getLastEntriesSent() {
        return lastEntriesSent;
    }

    @Override
    public void setLastEntriesSent(Instant lastEntriesSent) {
        this.lastEntriesSent = lastEntriesSent;
    }

    @Override
    public Instant getLastEntriesAcknowledged() {
        return lastEntriesAcknowledged;
    }

    @Override
    public void setLastEntriesAcknowledged(Instant lastEntriesAcknowledged) {
        this.lastEntriesAcknowledged = lastEntriesAcknowledged;
    }

    /* package-private-for-test: lets same-package tests place the handshake stamp in the past
       without a real sleep (same precedent as the NOT_LIVE_PERIOD shrink in the tests) */
    void setIntroductionSentAt(Instant t) {
        this.introductionSentAt = t;
    }

    private void receive(Object message) {
        // Introductions must be completed first to establish node IDs
        if (message instanceof Introduction) {
            introductionDispatched = true;
            receiverProvider.run(receiver -> receiver.onIntroduction(this, (Introduction) message));
            return;
        }
        if (message instanceof AnnounceClusterTopology) {
            introductionDispatched = true;
            receiverProvider.run(receiver -> receiver.onAnnounceClusterTopology(this, (AnnounceClusterTopology) message));
            return;
        }
        if (message instanceof StateRequest) {
            receiverProvider.run(receiver -> receiver.onStateRequest(this, (StateRequest) message));
            return;
        }
        if (message instanceof StateResponse) {
            receiverProvider.run(receiver -> requests.completeRequest((StateResponse) message));
            return;
        }
        // Client B §4.1 (2026-11-25): client verbs are pre-introduction traffic — a
        // client never performs Introduction, so these must dispatch (like StateRequest)
        // BEFORE the remoteNodeId guard below, not after it.
        if (message instanceof CachePutRequest) {
            receiverProvider.run(receiver -> receiver.onCachePut(this, (CachePutRequest) message));
            return;
        }
        if (message instanceof CacheDeleteRequest) {
            receiverProvider.run(receiver -> receiver.onCacheDelete(this, (CacheDeleteRequest) message));
            return;
        }
        if (message instanceof CacheExpireRequest) {
            receiverProvider.run(receiver -> receiver.onCacheExpire(this, (CacheExpireRequest) message));
            return;
        }
        if (message instanceof CachePersistRequest) {
            receiverProvider.run(receiver -> receiver.onCachePersist(this, (CachePersistRequest) message));
            return;
        }
        // FLUSHALL (2026-12-07): the replicated flush verb — same pre-introduction lane as the others.
        if (message instanceof CacheFlushRequest) {
            receiverProvider.run(receiver -> receiver.onCacheFlush(this, (CacheFlushRequest) message));
            return;
        }
        if (message instanceof CacheReadRequest) {
            receiverProvider.run(receiver -> receiver.onCacheRead(this, (CacheReadRequest) message));
            return;
        }
        if (message instanceof CacheTtlRequest) {
            receiverProvider.run(receiver -> receiver.onCacheTtl(this, (CacheTtlRequest) message));
            return;
        }
        if (message instanceof CacheKeysRequest) {
            receiverProvider.run(receiver -> receiver.onCacheKeys(this, (CacheKeysRequest) message));
            return;
        }
        if (message instanceof CacheScanRequest) {
            receiverProvider.run(receiver -> receiver.onCacheScan(this, (CacheScanRequest) message));
            return;
        }
        // FAILOVER (2026-12-08): the operator-initiated handover verb — same pre-introduction
        // lane as the other client verbs.
        if (message instanceof FailoverRequest) {
            receiverProvider.run(receiver -> receiver.onFailoverRequest(this, (FailoverRequest) message));
            return;
        }
        if (message instanceof CacheWriteResponse) {
            receiverProvider.run(receiver -> requests.completeRequest((CacheWriteResponse) message));
            return;
        }
        if (message instanceof CacheReadResponse) {
            receiverProvider.run(receiver -> requests.completeRequest((CacheReadResponse) message));
            return;
        }
        if (message instanceof CacheTtlResponse) {
            receiverProvider.run(receiver -> requests.completeRequest((CacheTtlResponse) message));
            return;
        }
        if (message instanceof CacheKeysResponse) {
            receiverProvider.run(receiver -> requests.completeRequest((CacheKeysResponse) message));
            return;
        }
        if (message instanceof CacheScanResponse) {
            receiverProvider.run(receiver -> requests.completeRequest((CacheScanResponse) message));
            return;
        }
        if (message instanceof FailoverResponse) {
            receiverProvider.run(receiver -> requests.completeRequest((FailoverResponse) message));
            return;
        }
        if (remoteNodeId == null) {
            if (introductionDispatched) {
                // The Introduction/Announce handler for this connection was already dispatched,
                // so the bind (setRemoteNodeId) is IN FLIGHT on the node executor -- it simply
                // has not run yet because this frame was read off the wire first. This is a
                // laggard's InstallSnapshot/AppendEntries racing the in-flight bind, NOT a rogue.
                // Drop this one frame and keep the channel alive: the bind will complete and the
                // sender retransmits (RaftNodeBehaviorLeader's laggard path is an explicit
                // retransmit), so the follower still converges. Throwing here (the pre-fix
                // behavior) propagated to runReaderLoop, which dead-marked the channel and closed
                // the socket -- permanently stranding a rejoining laggard behind the leader.
                LOGGER.warn("Dropping {} from {} - introduction still in flight (bind not yet "
                                + "complete); the channel stays up and the sender will retransmit",
                        message.getClass().getSimpleName(), getRemoteNodeAddress());
                return;
            }
            throw new IllegalStateException("Cannot process " + message.getClass().getSimpleName()
                    + " before introduction! remoteNodeId is null");
        }

        // After introductions, any message can process
        if (message instanceof VoteRequest) {
            receiverProvider.run(receiver -> receiver.onVoteRequest(this, (VoteRequest) message));
            return;
        }
        if (message instanceof VoteResponse) {
            receiverProvider.run(receiver -> receiver.onVoteResponse(this, (VoteResponse) message));
            return;
        }
        if (message instanceof PreVoteRequest) {
            receiverProvider.run(receiver -> receiver.onPreVoteRequest(this, (PreVoteRequest) message));
            return;
        }
        if (message instanceof PreVoteResponse) {
            receiverProvider.run(receiver -> receiver.onPreVoteResponse(this, (PreVoteResponse) message));
            return;
        }
        if (message instanceof AppendEntries) {
            receiverProvider.run(receiver -> receiver.onAppendEntries(this, (AppendEntries) message));
            return;
        }
        if (message instanceof AcknowledgeEntries) {
            receiverProvider.run(receiver -> receiver.onAcknowledgeEntries(this, (AcknowledgeEntries) message));
            return;
        }
        if (message instanceof InstallSnapshot) {
            receiverProvider.run(receiver -> receiver.onInstallSnapshot(this, (InstallSnapshot) message));
            return;
        }
        if (message instanceof InstallSnapshotResponse) {
            receiverProvider.run(receiver -> receiver.onInstallSnapshotResponse(this, (InstallSnapshotResponse) message));
            return;
        }
        // LEADER-CATCHUP (2026-12-21): the fetch pair — peer traffic between introduced
        // nodes (post-introduction, like the replication frames), response completes the
        // leader's pending request.
        if (message instanceof LogFetchRequest) {
            receiverProvider.run(receiver -> receiver.onLogFetchRequest(this, (LogFetchRequest) message));
            return;
        }
        if (message instanceof LogFetchResponse) {
            receiverProvider.run(receiver -> requests.completeRequest((LogFetchResponse) message));
            return;
        }

        throw new UnsupportedOperationException("Unknown message type: " + message.getClass().getName());
    }

    private void send(Object message) {
        channel.send(message);
    }

    /**
     * Closes the underlying channel side — see {@link ChannelMiddleware.ChannelSide#close()}.
     * Deliberately NOT on the four-line {@link NodeConnectionOutbound} interface: it is an
     * implementation-level teardown used by the owning node, reached via a same-package
     * instanceof guard in {@code RaftNodeImpl#disconnectFromInternal} (not a cast: interface
     * stubs without a channel must tear down cleanly, with no channel to close).
     */
    void close() {
        channel.close();
    }

    @Override
    public void sendIntroduction(Introduction introduction) {
        // Stamp the handshake start (the first Introduction on this connection is the dialer's
        // own — a dialer re-introduces after a bind only if the pair re-handshakes from scratch,
        // which is exactly when the stuck-clock should restart too). The guard keeps a null
        // payload from resetting the stamp (a null send drops below in send(), but the
        // handshake-attempt this connection made still stands).
        if (introduction != null && introductionSentAt.equals(Instant.EPOCH)) {
            introductionSentAt = Instant.now();
        }
        send(introduction);
    }

    @Override
    public void sendAnnounceClusterTopology(AnnounceClusterTopology announceClusterTopology) {
        send(announceClusterTopology);
    }

    @Override
    public CompletableFuture<StateResponse> sendStateRequest(StateRequest stateRequest) {
        final CompletableFuture<StateResponse> response = requests.getRequestFuture(stateRequest, StateResponse.class);
        send(stateRequest);
        return response;
    }

    @Override
    public void sendStateResponse(StateResponse stateResponse) {
        send(stateResponse);
    }

    @Override
    public void sendVoteRequest(VoteRequest voteRequest) {
        send(voteRequest);
    }

    @Override
    public void sendVoteResponse(VoteResponse voteResponse) {
        send(voteResponse);
    }

    @Override
    public void sendPreVoteRequest(PreVoteRequest preVoteRequest) {
        send(preVoteRequest);
    }

    @Override
    public void sendPreVoteResponse(PreVoteResponse preVoteResponse) {
        send(preVoteResponse);
    }

    @Override
    public void sendAppendEntries(AppendEntries appendEntries) {
        send(appendEntries);
    }

    @Override
    public void sendAcknowledgeEntries(AcknowledgeEntries acknowledgeEntries) {
        send(acknowledgeEntries);
    }

    @Override
    public void sendInstallSnapshot(InstallSnapshot installSnapshot) {
        send(installSnapshot);
    }

    @Override
    public void sendInstallSnapshotResponse(InstallSnapshotResponse installSnapshotResponse) {
        send(installSnapshotResponse);
    }

    @Override
    public CompletableFuture<CacheWriteResponse> sendCachePut(CachePutRequest request) {
        final CompletableFuture<CacheWriteResponse> response = requests.getRequestFuture(request, CacheWriteResponse.class);
        send(request);
        return response;
    }

    @Override
    public CompletableFuture<CacheWriteResponse> sendCacheDelete(CacheDeleteRequest request) {
        final CompletableFuture<CacheWriteResponse> response = requests.getRequestFuture(request, CacheWriteResponse.class);
        send(request);
        return response;
    }

    @Override
    public CompletableFuture<CacheWriteResponse> sendCacheExpire(CacheExpireRequest request) {
        final CompletableFuture<CacheWriteResponse> response = requests.getRequestFuture(request, CacheWriteResponse.class);
        send(request);
        return response;
    }

    @Override
    public CompletableFuture<CacheWriteResponse> sendCachePersist(CachePersistRequest request) {
        final CompletableFuture<CacheWriteResponse> response = requests.getRequestFuture(request, CacheWriteResponse.class);
        send(request);
        return response;
    }

    @Override
    public CompletableFuture<CacheWriteResponse> sendCacheFlush(CacheFlushRequest request) {
        final CompletableFuture<CacheWriteResponse> response = requests.getRequestFuture(request, CacheWriteResponse.class);
        send(request);
        return response;
    }

    @Override
    public CompletableFuture<CacheReadResponse> sendCacheRead(CacheReadRequest request) {
        final CompletableFuture<CacheReadResponse> response = requests.getRequestFuture(request, CacheReadResponse.class);
        send(request);
        return response;
    }

    @Override
    public void sendCacheWriteResponse(CacheWriteResponse response) {
        send(response);
    }

    @Override
    public void sendCacheReadResponse(CacheReadResponse response) {
        send(response);
    }

    @Override
    public CompletableFuture<CacheTtlResponse> sendCacheTtl(CacheTtlRequest request) {
        final CompletableFuture<CacheTtlResponse> response = requests.getRequestFuture(request, CacheTtlResponse.class);
        send(request);
        return response;
    }

    @Override
    public void sendCacheTtlResponse(CacheTtlResponse response) {
        send(response);
    }

    @Override
    public CompletableFuture<CacheKeysResponse> sendCacheKeys(CacheKeysRequest request) {
        final CompletableFuture<CacheKeysResponse> response = requests.getRequestFuture(request, CacheKeysResponse.class);
        send(request);
        return response;
    }

    @Override
    public void sendCacheKeysResponse(CacheKeysResponse response) {
        send(response);
    }

    @Override
    public CompletableFuture<CacheScanResponse> sendCacheScan(CacheScanRequest request) {
        final CompletableFuture<CacheScanResponse> response = requests.getRequestFuture(request, CacheScanResponse.class);
        send(request);
        return response;
    }

    @Override
    public void sendCacheScanResponse(CacheScanResponse response) {
        send(response);
    }

    // FAILOVER (2026-12-08, design/FAILOVER.md): operator-initiated leader handover.
    @Override
    public CompletableFuture<FailoverResponse> sendFailoverRequest(FailoverRequest request) {
        final CompletableFuture<FailoverResponse> response = requests.getRequestFuture(request, FailoverResponse.class);
        send(request);
        return response;
    }

    @Override
    public void sendFailoverResponse(FailoverResponse response) {
        send(response);
    }

    // LEADER-CATCHUP (2026-12-21, LEADER-CATCHUP-SPEC.md): the fetch pair.
    @Override
    public CompletableFuture<LogFetchResponse> sendLogFetchRequest(LogFetchRequest request) {
        final CompletableFuture<LogFetchResponse> response = requests.getRequestFuture(request, LogFetchResponse.class);
        send(request);
        return response;
    }

    @Override
    public void sendLogFetchResponse(LogFetchResponse response) {
        send(response);
    }

    @Override
    public boolean isDead() {
        return channel.isDead();
    }

    @Override
    public boolean isCommitWitness(Instant now) {
        // Dead transports never witness (their retained tail is unbacked), and a live one
        // witnesses only while its last ack is inside the window: lastEntriesAcknowledged
        // starts at EPOCH, so a bound-but-never-acked connection fails the window too --
        // which is correct, since its tail is still unknown (the probe-first gate's target).
        return !isDead() && lastEntriesAcknowledged.plus(COMMIT_WITNESS_WINDOW).isAfter(now);
    }

    @Override
    public boolean isStuckHandshake(Instant now) {
        // The handshake is stuck when this connection SENT its Introduction (a dialer — an
        // incoming link or a B4 wire client never does, so both stay protected) but is STILL
        // unbound after the not-live period: the peer was half-open when the re-dial landed,
        // so the Introduction or the announce reply was dropped and the bind ran on neither
        // side. Such a link is skipped by the send loop (no remoteNodeId) and can never
        // deliver raft messages; reporting it notLive is what frees hasUsableConnectionTo to
        // schedule the pair's next re-dial, and with both sides up that bind completes.
        // In-flight is protected: a healthy bind is one round trip, far inside the window.
        return remoteNodeId == null
                && !introductionSentAt.equals(Instant.EPOCH)
                && introductionSentAt.plus(NOT_LIVE_PERIOD).isBefore(now);
    }

    @Override
    public boolean notLive(Instant now) {
        if (isDead()) {
            return true;
        }
        if (isStuckHandshake(now)) {
            return true;
        }
        // A connection that has NEVER acknowledged is not a "was-healthy-then-silent" limbo —
        // it is either still being established (the leader's probe-first handshake, where
        // lastEntriesSent advances but lastEntriesAcknowledged stays at the epoch until the
        // first ack lands) or an unbound client that never acks. Evicting either would tear
        // down a live handshake, so the staleness test applies only to connections that have
        // acknowledged at least once (the defect-#8 shape: healthy, then silent).
        if (!lastEntriesAcknowledged.isAfter(Instant.EPOCH)) {
            return false;
        }
        return lastEntriesAcknowledged.plus(NOT_LIVE_PERIOD).isBefore(now);
    }

    @Override
    public void noteSnapshotInstallActivity(Instant now) {
        // Monotonic on the node executor (the leader's install path is the only writer, and
        // it always stamps Instant.now()); a lower value would be a stale activity report,
        // which by construction cannot occur — simple assignment, like the other stamps.
        this.lastSnapshotInstallActivity = now;
    }

    @Override
    public boolean isCatchingUp(Instant now) {
        // A dead transport never witnesses, catching up or not: if the channel is dead the
        // install bytes are no longer reaching the peer, and its retained position is as
        // unbacked as any other dead peer's (the bug #2 premise applies in full).
        if (isDead()) {
            return false;
        }
        // Never stamped (the default) is not catching up: the fail-closed shape, exactly
        // like the never-ack'd guard in notLive() above — the predicate only ever relaxes
        // for a peer the leader actively observed installing.
        if (!lastSnapshotInstallActivity.isAfter(Instant.EPOCH)) {
            return false;
        }
        // The stamp decays on the CATCH_UP_WINDOW: a wedged peer stops replying, goes stale,
        // and is excluded (and, on the same five-second horizon, evicted/re-dialed by the
        // not-live discipline) — the exemption never outlives the connection's own liveness.
        return lastSnapshotInstallActivity.plus(CATCH_UP_WINDOW).isAfter(now);
    }

    @Override
    public boolean shouldWarnWitnessExclusion(Instant now) {
        // Rate-limited per spec §8.7: the FIRST exclusion of an episode (the stamp at the
        // epoch) always warns, then at most one WARN per WITNESS_WARN_PERIOD while the
        // exclusion persists. The decision + the stamp move together (the caller invokes
        // this only when it is about to log the exclusion), on the node executor with the
        // other stamps on this object — simple comparison, like isCatchingUp above.
        if (now.minus(WITNESS_WARN_PERIOD).isAfter(lastWitnessExclusionWarn)) {
            lastWitnessExclusionWarn = now;
            return true;
        }
        return false;
    }
}
