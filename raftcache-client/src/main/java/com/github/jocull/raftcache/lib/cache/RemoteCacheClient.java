package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.communication.KeyDataDeleteInput;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataFlushInput;
import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.middleware.ChannelMiddleware;
import com.github.jocull.raftcache.lib.raft.middleware.SocketChannelMiddleware;
import com.github.jocull.raftcache.lib.raft.middleware.TransportSecurity;
import com.github.jocull.raftcache.lib.raft.messages.CacheDeleteRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheExpireRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheFlushRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheKeysRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheKeysResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheScanRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheScanResponse;
import com.github.jocull.raftcache.lib.raft.messages.CachePersistRequest;
import com.github.jocull.raftcache.lib.raft.messages.CachePutRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheReadResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheTtlRequest;
import com.github.jocull.raftcache.lib.raft.messages.CacheTtlResponse;
import com.github.jocull.raftcache.lib.raft.messages.CacheStatus;
import com.github.jocull.raftcache.lib.raft.messages.CacheWriteResponse;
import com.github.jocull.raftcache.lib.raft.messages.FailoverRequest;
import com.github.jocull.raftcache.lib.raft.messages.FailoverResponse;
import com.github.jocull.raftcache.lib.raft.messages.FailoverStatus;
import com.github.jocull.raftcache.lib.raft.messages.Request;
import com.github.jocull.raftcache.lib.raft.messages.Response;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.TermIndex;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The REMOTE client for the distributed cache (client B, {@code REMOTE-CLIENT-B-CLIENT-RPC.md}):
 * the same verb surface as the in-process {@link DistributedCache} facade
 * ({@link #put}, {@link #delete}, {@link #expire}, {@link #get}) plus FLUSHALL
 * ({@link #flush}, {@code design/FLUSHALL.md} — the one verb the facade does not have) and
 * FAILOVER ({@link #failover}, {@link #failover(NodeAddress)}, {@code design/FAILOVER.md} —
 * the operator-initiated leader handover), delivered over real sockets —
 * and holding <em>no</em> {@code RaftNode} reference anywhere (acceptance: "real client over
 * sockets, no RaftNode ref"). The client speaks the frozen wire POJOs of
 * {@code lib.raft.messages} (envelopes 15–20 plus the pre-existing {@code StateRequest}/
 * {@code StateResponse}) directly over a {@link SocketChannelMiddleware} channel (B §4.1: the
 * first frame may be a client verb — no Introduction).
 *
 * <h3>Construction</h3>
 * <p>Configured with a <b>bootstrap node list</b> (B §3.5): the dialable {@code host:port}s the
 * client can reach up front; they may be a <em>partial</em> view of the cluster — discovery
 * widens it. The client owns one {@link SocketChannelMiddleware} purely as a dial fabric: it
 * binds an ephemeral socket on {@code 127.0.0.1} for the client's own identity and parks an
 * idle daemon acceptor (nothing dials back at a client); every thread is a daemon so a JVM can
 * always exit. {@link #close()} tears the fabric and every channel down and fails any in-flight
 * request.
 *
 * <h3>Leader discovery (B §4.2 decision, 2026-11-25)</h3>
 * <p>Hybrid topology discovery: fan out {@code StateRequest} over the bootstrap list, UNION
 * the cluster views the replies report (the extended {@code StateResponse.cluster}), fan out
 * again over that union, and pick the LEADER (tie-break: highest term). The discovered leader
 * is cached and reused; any NOT_LEADER reply or any dial failure to it abandons the claim —
 * the SAME verb may re-target straight to the leader the NOT_LEADER reply names (Redirect,
 * C §5 decision, 2026-11-25) before a subsequent verb re-discovers.
 *
 * <h3>Error policy (B doc §5 acceptance)</h3>
 * <ul>
 *   <li><b>no leader</b> (all probed views lack a LEADER) ⇒ {@link NoLeaderException} — a
 *       clean, TYPED, RETRYABLE error that mirrors the facade's {@code IllegalStateException}
 *       refusal; a subsequent attempt re-discovers (bounded: every attempt re-probes, no
 *       unbounded loop).</li>
 *   <li><b>NOT_LEADER write reply</b> ⇒ re-target straight to the leader the reply NAMES
 *       (the Redirect hint, C §5 decision 2026-11-25); when it names none — or that node
 *       was already refused — one re-discovery + ONE retry on the fresh leader (B §3.5
 *       bounded retry / anti-loop: no node dialed twice per verb call, so a scripted
 *       not-leader loop terminates in a clean {@link NoLeaderException}).</li>
 *   <li><b>unresponsive peer</b> ⇒ the per-request timeout (B §4.6 decision, 2026-11-25):
 *       every request is bounded by {@code requestTimeout} via {@link
 *       CompletableFuture#orTimeout}, so a silent peer surfaces as a typed
 *       {@link java.util.concurrent.TimeoutException}, not a hang — as the <em>terminal</em>
 *       cause of the failed future (it is checked, and completion-chain lambdas may only
 *       rethrow unchecked exceptions, so the terminal is carried in an unchecked wrapper
 *       whose cause chain ends at the {@code TimeoutException}). The NodeRequests 5 s peer
 *       cancel (in-raft) is a different path and stays untouched.</li>
 * </ul>
 *
 * <h3>Write &amp; read semantics (B §4.3 / §4.5 decisions)</h3>
 * <p>Writes go to the current leader and complete only after it has ACKed — which the leader
 * behavior does only after commit by a majority <em>and</em> leader-local apply (apply-then-
 * acknowledge), so a completed write is durable and <b>read-your-own-write holds</b> the moment
 * the future completes. The cache is last-writer-wins by key, <b>unless the write carries an
 * idempotency token</b> (BUG-2, 2026-12-10): a write whose first attempt's ack is lost and
 * which the caller therefore re-sends is a fresh log entry applied at a LATER position, and
 * last-writer-wins would then revert the key past whatever was written in between — an
 * observed non-linearizable read under Jepsen. A token fixes that: the state machine
 * remembers every applied token and a re-sent (same key, same data, same token) put is a
 * no-op on every node, no matter what happened in between. A token-less put keeps the old
 * last-writer-wins-on-retry behavior (see {@link #put(String, Map)}). Reads are
 * <b>leader-committed and linearizable by default via <b>read-index</b></b>
 * (<code>design/READ-INDEX-SPEC.md</code>, the A4 gate passed 2026-12-19;
 * <code>design/JEPSEN.md</code> §6): only the leader answers a read — it confirms it still
 * holds a quorum via a fresh confirmation round, then serves its local committed state (no
 * per-read log entry, no clock assumption) — and a non-leader answers NOT_LEADER with a leader
 * hint, which this client follows (the redirect fast path) or rotates around; on the minority
 * side of a partition the read <b>fails</b>, it never serves stale. (Opt out per node JVM with
 * <code>-Dnode.readIndex=false</code> for the reads-via-Raft log-entry path — still strictly
 * linearizable.) An absent (or expired) key is
 * a miss, not an error. A read the leader never answers (a silent partition, a hung process)
 * does not pin the client to it: the failed hop abandons the leadership claim (and drops the
 * cached side when it timed out), and the same call rotates to the next known candidate —
 * leader first (read-your-own-write preference), then bootstrap order, each node at most once
 * (B §3.5 anti-loop) — surfacing the last hop's typed failure only when every candidate has
 * failed (2026-12-05).
 */
public final class RemoteCacheClient implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(RemoteCacheClient.class);

    /** B §4.6 (2026-11-25): the client-request path's default per-request timeout. */
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(10);

    private final List<NodeAddress> bootstrap;
    private final Duration requestTimeout;
    /** Dial fabric only (see class javadoc): binds the client's identity socket and dials. */
    private final SocketChannelMiddleware channelFactory;
    /** The handshake's client identity: the dial fabric's bound address. */
    private final NodeAddress clientAddress;
    /** The client's live view of the cluster: bootstrap ∪ every reported {@code cluster} view. */
    private final Set<NodeAddress> knownNodes;
    /** One dialed side per target address (handshake done, receiver installed). */
    private final Map<NodeAddress, ChannelMiddleware.ChannelSide> channels = new ConcurrentHashMap<>();
    /** Per-address dial single-flight locks (see {@link #dialLock}). */
    private final Map<NodeAddress, Object> dialLocks = new ConcurrentHashMap<>();
    /**
     * Every in-flight request, keyed by its wire {@code requestId}; the reply frame (which the
     * server echoes by id) removes and completes it — the correlation book-keeping every sender
     * needs, without reusing the in-raft {@code NodeRequests} machinery.
     */
    private final Map<UUID, CompletableFuture<Object>> pending = new ConcurrentHashMap<>();
    /** The leader the client last confirmed (abandoned on NOT_LEADER / dial failure). */
    private final java.util.concurrent.atomic.AtomicReference<NodeAddress> currentLeader =
            new java.util.concurrent.atomic.AtomicReference<>();
    private volatile boolean closed = false;

    /**
     * @param bootstrap the dialable {@code host:port}s of one or more cluster nodes — a partial
     *                  list is fine, discovery widens it (B §4.2)
     * @throws NullPointerException     if {@code bootstrap} or any address is null
     * @throws IllegalArgumentException if {@code bootstrap} is empty
     */
    public RemoteCacheClient(List<NodeAddress> bootstrap) {
        this(bootstrap, DEFAULT_REQUEST_TIMEOUT);
    }

    /**
     * @param bootstrap     as {@link #RemoteCacheClient(List)}
     * @param requestTimeout the per-request budget applied on the client's sender path (B §4.6);
     *                       an unresponsive peer then fails the request with a typed
     *                       {@link java.util.concurrent.TimeoutException} instead of hanging
     * @throws NullPointerException     if {@code bootstrap} or any address is null
     * @throws IllegalArgumentException if {@code bootstrap} is empty or {@code requestTimeout}
     *                                  is null, zero or negative
     */
    public RemoteCacheClient(List<NodeAddress> bootstrap, Duration requestTimeout) {
        this(bootstrap, requestTimeout, TransportSecurity.plaintext());
    }

    /**
     * @param security TLS / static-password settings for every dial (self-signed
     *                 certificates are accepted when TLS is on); null is a
     *                 {@link NullPointerException}
     */
    public RemoteCacheClient(List<NodeAddress> bootstrap, Duration requestTimeout,
                             TransportSecurity security) {
        Objects.requireNonNull(bootstrap, "bootstrap must not be null");
        Objects.requireNonNull(requestTimeout, "requestTimeout must not be null");
        Objects.requireNonNull(security, "security must not be null");
        if (bootstrap.isEmpty()) {
            throw new IllegalArgumentException("bootstrap must not be empty");
        }
        for (final NodeAddress address : bootstrap) {
            Objects.requireNonNull(address, "bootstrap addresses must not be null");
        }
        if (requestTimeout.isZero() || requestTimeout.isNegative()) {
            throw new IllegalArgumentException("requestTimeout must be positive");
        }
        this.bootstrap = List.copyOf(bootstrap);
        this.requestTimeout = requestTimeout;
        this.channelFactory = new SocketChannelMiddleware(security);
        this.clientAddress = channelFactory.getAddress();
        this.knownNodes = ConcurrentHashMap.newKeySet();
        knownNodes.addAll(bootstrap);
    }

    // Verb API — mirrors the DistributedCache facade (client B §3.5)

    /**
     * Puts {@code data} under {@code key}, routed to the current leader (discovered if none is
     * known yet). The returned future completes only after the entry has been committed by a
     * majority AND applied on the leader (apply-then-acknowledge) — a completed
     * put is durable and immediately readable (read-your-own-write).
     *
     * <p>Failure modes (all retryable, see class javadoc): {@link NoLeaderException} when
     * discovery finds no leader; {@link java.util.concurrent.TimeoutException} when a peer is
     * silent past {@code requestTimeout}; {@link IllegalStateException} on a refused write.
     */
    public CompletableFuture<Void> put(String key, Map<String, byte[]> data) {
        return put(key, data, null);
    }

    /**
     * Puts {@code data} under {@code key} with an idempotency token (BUG-2, 2026-12-10).
     *
     * <p>Use this for any write you may need to RE-SEND after a failure: generate ONE token
     * per logical write (e.g. {@code UUID.randomUUID().toString()}), and send the SAME token
     * on every attempt, even
     * if the key or value of a lost write is being re-applied. The state machine on every
     * node remembers the tokens it has applied; a put whose token was already applied is a
     * no-op, even if an intervening write to the same key (or a delete, or a flush) has
     * changed the key's state in the meantime. A different token is a different logical
     * write and applies normally.
     *
     * <p>A token-less put ({@code idempotencyToken} null or empty) behaves exactly like
     * {@link #put(String, Map)}: last-writer-wins, re-applied on retry.
     *
     * <p>All other semantics (routing, commit, read-your-own-write, failure modes) are as
     * for {@link #put(String, Map)}.
     *
     * @param idempotencyToken the token identifying this logical write; null or empty is
     *                         treated as "no token"
     */
    public CompletableFuture<Void> put(String key, Map<String, byte[]> data, String idempotencyToken) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        if (data == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        return write(new CachePutRequest(new KeyDataInput(key, data, idempotencyToken)));
    }

    /**
     * Deletes {@code key}, routed to the current leader. Deleting an absent key is a no-op at
     * the state machine — the future still completes normally (retries are safe).
     */
    public CompletableFuture<Void> delete(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return write(new CacheDeleteRequest(new KeyDataDeleteInput(key)));
    }

    /**
     * Sets the expiration of {@code key} to "now + {@code ttl}", routed to the current leader.
     * "Now" resolves at apply time on each node (per-node clock); an EXPIRE on an absent key is
     * a no-op — the future still completes normally and the key is never resurrected.
     */
    public CompletableFuture<Void> expire(String key, Duration ttl) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        Objects.requireNonNull(ttl, "ttl must not be null");
        return write(new CacheExpireRequest(new KeyDataExpireInput(key, ttl)));
    }

    /**
     * Removes the expiration of {@code key}, routed to the current leader, so the entry
     * no longer expires. A PERSIST on an absent, already-expired, or already-persistent
     * key is a no-op -- the future still completes normally and the key is never
     * resurrected.
     */
    public CompletableFuture<Void> persist(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return write(new CachePersistRequest(new KeyDataPersistInput(key)));
    }

    /**
     * FLUSHALL ({@code design/FLUSHALL.md}): clears <em>every</em> key of the cache, routed
     * to the current leader. The clear is a Raft-committed log entry (the empty marker
     * {@link KeyDataFlushInput}), applied at its index on every node — a completed future
     * therefore implies majority-commit and leader-local apply, exactly like the other
     * writes. Flushing an already-empty cache is a no-op, so retries are safe, and no
     * per-key events are published.
     */
    public CompletableFuture<Void> flush() {
        return write(new CacheFlushRequest(new KeyDataFlushInput()));
    }

    /**
     * Reads {@code key} (leader-committed and linearizable — by default read-index,
     * {@code design/READ-INDEX-SPEC.md}, landed 2026-12-19; the opt-out log-entry path
     * is reads-via-Raft, {@code design/JEPSEN.md} §6, 2026-12-09): the leader resolves
     * the read against its COMMITTED state — by default via a fresh quorum-confirmation
     * round (no per-read log entry), or, when a node has opted out
     * ({@code -Dnode.readIndex=false}), as a read entry committed at a log position.
     * Only the leader can resolve a read, so a read that lands on a non-leader — or on a
     * leader that cannot confirm/commit it — is a typed NOT_LEADER reply, and this call
     * abandons the leadership claim and re-targets: straight to the leader the reply
     * NAMES when it does (the Redirect fast path — the only way a client bootstrapped on
     * a single follower ever reaches a leader), else to the next candidate like a failed
     * hop. A reply whose status is NOT_LEADER is NEVER trusted for its payload —
     * {@code found}/{@code value} carry no meaning there. Each node is dialed at most
     * once per call (the B §3.5 anti-loop bound), so the rotation terminates.
     *
     * <p>An absent or already-expired key (at the resolved read position) is an EMPTY
     * optional, not an error. Only when every known candidate has failed or refused does
     * the call surface the last hop's TYPED failure; a subsequent call re-discovers.
     *
     * <p>Leader-failure recovery (2026-12-05): a read the confirmed leader never answers —
     * a silent partition, a hung process — must not PIN the client to that node. When the
     * hop timed out the cached side is also dropped — the request went out and never came
     * back, so the side or the peer behind it is suspect (the same hygiene as the write
     * path). The confirmed leader is the FIRST candidate (read-your-own-write preference);
     * then the bootstrap order.
     */
    public CompletableFuture<Optional<KeyDataOutput>> get(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        checkOpen();
        final List<NodeAddress> candidates = new ArrayList<>(bootstrap.size());
        final NodeAddress leader = currentLeader.get();
        if (leader != null) {
            candidates.add(leader);
        }
        for (final NodeAddress candidate : bootstrap) {
            if (!candidates.contains(candidate)) {
                candidates.add(candidate);
            }
        }
        return attemptRead(key, candidates, new HashSet<>(), null);
    }

    /**
     * One hop of {@link #get(String)}: send the read to the next not-yet-tried candidate and
     * return its decoded reply; on a failed hop abandon the leadership claim, drop the
     * cached side when the hop timed out, and rotate to the next candidate — or surface
     * {@code lastFailure} as the typed terminal error when none remain.
     *
     * <p>Composed, never parked: each hop completes the rotation on whichever thread its
     * reply (or timeout relay) lands on — the same non-blocking discipline as
     * {@link #attemptWrite(Request, NodeAddress, Set)}.
     */
    private CompletableFuture<Optional<KeyDataOutput>> attemptRead(String key,
                                                                   List<NodeAddress> candidates,
                                                                   Set<NodeAddress> tried,
                                                                   RuntimeException lastFailure) {
        final NodeAddress target = nextUntried(candidates, tried);
        if (target == null) {
            // Every known candidate failed (an empty candidate set is impossible by
            // construction — bootstrap is non-empty): surface the last hop's TYPED failure
            // so the caller sees the real cause (timeout, refused dial, …), not a generic one.
            return CompletableFuture.failedFuture(lastFailure != null
                    ? lastFailure
                    : new NoLeaderException("No candidate node to serve the read — retry"));
        }
        return readHop(key, candidates, target, tried, lastFailure);
    }

    /**
     * One dial of {@link #get(String)}: send the read to {@code target} and return its
     * decoded reply; on a failed hop abandon the leadership claim, drop the cached side
     * when the hop timed out, and rotate to the next candidate — or surface
     * {@code lastFailure} as the typed terminal error when none remain.
     *
     * <p>NOT_LEADER with a usable leader hint takes the Redirect fast path (mirroring
     * {@link #attemptWrite}): the reply NAMES the only node that can commit this read, so
     * re-target straight to it — even when it is NOT among this client's own candidates.
     * Without this, a client bootstrapped on a single follower would rotate on that
     * follower forever and never reach the leader. Each distinct node is dialed at most
     * once per verb call (marked in {@code tried} on entry — the B §3.5 anti-loop bound),
     * so the redirect chain terminates.
     */
    private CompletableFuture<Optional<KeyDataOutput>> readHop(String key,
                                                               List<NodeAddress> candidates,
                                                               NodeAddress target,
                                                               Set<NodeAddress> tried,
                                                               RuntimeException lastFailure) {
        tried.add(target);
        final CompletableFuture<Response> sent;
        try {
            sent = sendTo(target, new CacheReadRequest(key));
        } catch (RuntimeException dialFailure) {
            // A refused dial is a SYNCHRONOUS failure (a hard-killed node): sendTo has already
            // abandoned the leadership claim. Rotate to the next candidate; only when none
            // remain does the typed dial failure surface.
            LOGGER.debug("Read of {} to {} failed the dial ({}); rotating to the next candidate",
                    key, target, dialFailure.toString());
            return attemptRead(key, candidates, tried, dialFailure);
        }
        return sent.handle((response, failure) -> {
            if (failure == null) {
                final CacheReadResponse reply = (CacheReadResponse) response;
                if (reply.isNotLeader()) {
                    // This node could not resolve the read — not the leader, a leader that
                    // could not confirm its quorum (read-index, the default) or commit the
                    // read entry (reads-via-Raft, JEPSEN.md §6, the opt-out). Its found/value
                    // carry NO meaning (a read's resolution is a leader-only property: a
                    // confirmed quorum / a committed index in the total order). Abandon the
                    // leadership claim; never trust the payload.
                    abandonLeaderIf(target);
                    final NodeAddress hint = reply.getLeaderHint();
                    if (hint != null && !tried.contains(hint)) {
                        // REDIRECT (JEPSEN.md §6, mirroring attemptWrite's C §5 fast path):
                        // the reply NAMES the leader — re-target straight to it, even when
                        // it is outside this client's bootstrap list (a single-follower
                        // bootstrap would otherwise never find a leader to commit the read).
                        currentLeader.set(hint);
                        LOGGER.debug("Read of {} from {} replied NOT_LEADER naming leader {}; re-targeting",
                                key, target, hint);
                        return readHop(key, candidates, hint, tried, lastFailure);
                    }
                    LOGGER.debug("Read of {} from {} replied NOT_LEADER (hint={}); rotating to the next candidate",
                            key, target, hint);
                    return attemptRead(key, candidates, tried, new NoLeaderException(
                            "Node " + target + " refused to commit the read of " + key
                                    + " (not the leader) — a leader may be electing; retry"));
                }
                return CompletableFuture.<Optional<KeyDataOutput>>completedFuture(
                        reply.isFound() ? Optional.ofNullable(reply.getValue()) : Optional.empty());
            }
            abandonLeaderIf(target);
            if (terminalCause(failure) instanceof TimeoutException) {
                dropSide(target);
            }
            LOGGER.debug("Read of {} from {} failed ({}); rotating to the next candidate",
                    key, target, failure.toString());
            return attemptRead(key, candidates, tried, unwrap(failure));
        }).thenCompose(stage -> stage);
    }

    /** The first candidate this verb call has not yet tried (marking it as tried), or {@code null}. */
    private static NodeAddress nextUntried(List<NodeAddress> candidates, Set<NodeAddress> tried) {
        for (final NodeAddress candidate : candidates) {
            if (tried.add(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    /**
     * Whether {@code key} exists (present and not expired) at the resolved read
     * position. Derived from {@link #get(String)}: an absent or expired key is an
     * empty result, so this is exactly as strongly consistent as a read.
     */
    public CompletableFuture<Boolean> exists(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        return get(key).thenApply(Optional::isPresent);
    }

    /**
     * The remaining TTL of {@code key} in seconds, computed by the leader against
     * its own clock after the read-index confirmation round: {@code -2} when the
     * key is absent or expired, {@code -1} when it has no expiration, else the
     * remaining whole seconds. The rotation and failure semantics are the same as
     * {@link #get(String)}.
     */
    public CompletableFuture<Long> ttl(String key) {
        return pttl(key).thenApply(remaining -> remaining < 0 ? remaining : Math.floorDiv(remaining, 1000L));
    }

    /**
     * The remaining TTL of {@code key} in milliseconds, computed by the leader
     * against its own clock: {@code -2} when the key is absent or expired,
     * {@code -1} when it has no expiration, else the remaining milliseconds.
     */
    public CompletableFuture<Long> pttl(String key) {
        if (key == null) {
            throw new IllegalArgumentException("key must not be null");
        }
        checkOpen();
        final List<NodeAddress> candidates = new ArrayList<>(bootstrap.size());
        final NodeAddress leader = currentLeader.get();
        if (leader != null) {
            candidates.add(leader);
        }
        for (final NodeAddress candidate : bootstrap) {
            if (!candidates.contains(candidate)) {
                candidates.add(candidate);
            }
        }
        return attemptTtl(key, candidates, new HashSet<>(), null);
    }

    private CompletableFuture<Long> attemptTtl(String key, List<NodeAddress> candidates,
                                               Set<NodeAddress> tried, RuntimeException lastFailure) {
        final NodeAddress target = nextUntried(candidates, tried);
        if (target == null) {
            return CompletableFuture.failedFuture(lastFailure != null
                    ? lastFailure
                    : new NoLeaderException("No candidate node to serve the TTL of " + key + " — retry"));
        }
        return ttlHop(key, candidates, target, tried, lastFailure);
    }

    private CompletableFuture<Long> ttlHop(String key, List<NodeAddress> candidates,
                                           NodeAddress target, Set<NodeAddress> tried,
                                           RuntimeException lastFailure) {
        tried.add(target);
        final CompletableFuture<Response> sent;
        try {
            sent = sendTo(target, new CacheTtlRequest(key));
        } catch (RuntimeException dialFailure) {
            LOGGER.debug("TTL of {} to {} failed the dial ({}); rotating to the next candidate",
                    key, target, dialFailure.toString());
            return attemptTtl(key, candidates, tried, dialFailure);
        }
        return sent.handle((response, failure) -> {
            if (failure == null) {
                final CacheTtlResponse reply = (CacheTtlResponse) response;
                if (reply.isNotLeader()) {
                    abandonLeaderIf(target);
                    final NodeAddress hint = reply.getLeaderHint();
                    if (hint != null && !tried.contains(hint)) {
                        currentLeader.set(hint);
                        return ttlHop(key, candidates, hint, tried, lastFailure);
                    }
                    return attemptTtl(key, candidates, tried, new NoLeaderException(
                            "Node " + target + " refused the TTL of " + key
                                    + " (not the leader) — a leader may be electing; retry"));
                }
                return CompletableFuture.completedFuture(reply.getRemainingMillis());
            }
            abandonLeaderIf(target);
            if (terminalCause(failure) instanceof TimeoutException) {
                dropSide(target);
            }
            return attemptTtl(key, candidates, tried, unwrap(failure));
        }).thenCompose(stage -> stage);
    }

    /**
     * Every live key matching {@code pattern} (Redis glob: {@code *}, {@code ?},
     * {@code [...]}, backslash escapes), sorted ascending. Served by the leader
     * after the read-index confirmation round, like {@link #get(String)} — the
     * same rotation and failure semantics.
     */
    public CompletableFuture<List<String>> keys(String pattern) {
        if (pattern == null) {
            throw new IllegalArgumentException("pattern must not be null");
        }
        checkOpen();
        final List<NodeAddress> candidates = new ArrayList<>(bootstrap.size());
        final NodeAddress leader = currentLeader.get();
        if (leader != null) {
            candidates.add(leader);
        }
        for (final NodeAddress candidate : bootstrap) {
            if (!candidates.contains(candidate)) {
                candidates.add(candidate);
            }
        }
        return attemptKeys(pattern, candidates, new HashSet<>(), null);
    }

    /**
     * One SCAN page over the sorted {@link #keys(String)} match set: {@code cursor}
     * is opaque ({@code "0"} starts; {@code "0"} returned = complete) and
     * {@code count} is a page-size hint. Pages are over a point-in-time match set;
     * keys written between pages may appear or shift.
     */
    public CompletableFuture<KeyScanResult> scan(String cursor, String pattern, int count) {
        if (cursor == null) {
            throw new IllegalArgumentException("cursor must not be null");
        }
        if (pattern == null) {
            throw new IllegalArgumentException("pattern must not be null");
        }
        if (count <= 0) {
            throw new IllegalArgumentException("count must be positive. Provided: " + count);
        }
        checkOpen();
        final List<NodeAddress> candidates = new ArrayList<>(bootstrap.size());
        final NodeAddress leader = currentLeader.get();
        if (leader != null) {
            candidates.add(leader);
        }
        for (final NodeAddress candidate : bootstrap) {
            if (!candidates.contains(candidate)) {
                candidates.add(candidate);
            }
        }
        return attemptScan(cursor, pattern, count, candidates, new HashSet<>(), null);
    }

    private CompletableFuture<List<String>> attemptKeys(String pattern, List<NodeAddress> candidates,
                                                        Set<NodeAddress> tried, RuntimeException lastFailure) {
        final NodeAddress target = nextUntried(candidates, tried);
        if (target == null) {
            return CompletableFuture.failedFuture(lastFailure != null
                    ? lastFailure
                    : new NoLeaderException("No candidate node to serve KEYS " + pattern + " — retry"));
        }
        tried.add(target);
        final CompletableFuture<Response> sent;
        try {
            sent = sendTo(target, new CacheKeysRequest(pattern));
        } catch (RuntimeException dialFailure) {
            return attemptKeys(pattern, candidates, tried, dialFailure);
        }
        return sent.handle((response, failure) -> {
            if (failure == null) {
                final CacheKeysResponse reply = (CacheKeysResponse) response;
                if (reply.isNotLeader()) {
                    abandonLeaderIf(target);
                    final NodeAddress hint = reply.getLeaderHint();
                    if (hint != null && !tried.contains(hint)) {
                        currentLeader.set(hint);
                        return attemptKeys(pattern, candidates, tried, lastFailure);
                    }
                    return attemptKeys(pattern, candidates, tried, new NoLeaderException(
                            "Node " + target + " refused KEYS " + pattern
                                    + " (not the leader) — a leader may be electing; retry"));
                }
                return CompletableFuture.completedFuture(reply.getKeys());
            }
            abandonLeaderIf(target);
            if (terminalCause(failure) instanceof TimeoutException) {
                dropSide(target);
            }
            return attemptKeys(pattern, candidates, tried, unwrap(failure));
        }).thenCompose(stage -> stage);
    }

    private CompletableFuture<KeyScanResult> attemptScan(String cursor, String pattern, int count,
                                                         List<NodeAddress> candidates,
                                                         Set<NodeAddress> tried, RuntimeException lastFailure) {
        final NodeAddress target = nextUntried(candidates, tried);
        if (target == null) {
            return CompletableFuture.failedFuture(lastFailure != null
                    ? lastFailure
                    : new NoLeaderException("No candidate node to serve SCAN — retry"));
        }
        tried.add(target);
        final CompletableFuture<Response> sent;
        try {
            sent = sendTo(target, new CacheScanRequest(cursor, pattern, count));
        } catch (RuntimeException dialFailure) {
            return attemptScan(cursor, pattern, count, candidates, tried, dialFailure);
        }
        return sent.handle((response, failure) -> {
            if (failure == null) {
                final CacheScanResponse reply = (CacheScanResponse) response;
                if (reply.isNotLeader()) {
                    abandonLeaderIf(target);
                    final NodeAddress hint = reply.getLeaderHint();
                    if (hint != null && !tried.contains(hint)) {
                        currentLeader.set(hint);
                        return attemptScan(cursor, pattern, count, candidates, tried, lastFailure);
                    }
                    return attemptScan(cursor, pattern, count, candidates, tried, new NoLeaderException(
                            "Node " + target + " refused SCAN (not the leader) — a leader may be electing; retry"));
                }
                return CompletableFuture.completedFuture(
                        new KeyScanResult(reply.getNextCursor(), reply.getKeys()));
            }
            abandonLeaderIf(target);
            if (terminalCause(failure) instanceof TimeoutException) {
                dropSide(target);
            }
            return attemptScan(cursor, pattern, count, candidates, tried, unwrap(failure));
        }).thenCompose(stage -> stage);
    }

    /**
     * A state probe at a NAMED node (REDIS-CLI §5): the same {@code StateRequest} the client
     * already sends privately during discovery, exposed for diagnostics. A state probe is
     * role-agnostic on the node side — every raft role answers from its own view — so no
     * leader is needed and {@link NoLeaderException} can never surface from this verb.
     * Bounded by the same per-request budget as the other verbs (B §4.6): a silent peer
     * fails the future with the typed {@link java.util.concurrent.TimeoutException}.
     *
     * @param target the node to probe — a bootstrap entry, or a node reported in another
     *               probe's {@code cluster} view (the widening the CLUSTER verbs use)
     */
    public CompletableFuture<StateResponse> state(NodeAddress target) {
        Objects.requireNonNull(target, "target must not be null");
        return sendTo(target, new StateRequest()).handle((response, failure) -> {
            if (failure != null) {
                // A probe the peer never answered within the budget either never left (silently
                // dropped on a dead side) or left and never came back: the wire — or the peer
                // behind it — is suspect. Drop the cached side so the NEXT probe dials fresh,
                // exactly as the read/write paths do.
                if (terminalCause(failure) instanceof TimeoutException) {
                    dropSide(target);
                }
                throw unwrap(failure);
            }
            if (response instanceof StateResponse reply) {
                return reply;
            }
            throw new IllegalStateException("state probe answered with " + response.getClass().getSimpleName());
        });
    }

    /**
     * FAILOVER — auto-select ({@code design/FAILOVER.md} 2026-12-08): probe every known node's
     * state, pick the most up-to-date FOLLOWER (highest {@code (lastLogTerm, lastLogIndex)}), and
     * hand leadership over to it. The election itself is asynchronous on the node (a pre-vote
     * round it fires on receipt), so this future completes only once the chosen node has been
     * confirmed as LEADER — or fails with a typed error (no follower reachable, the target
     * refused, or the election had not converged within {@code requestTimeout}).
     *
     * <p>On success the cached leader is abandoned so the next verb re-discovers the new leader
     * by its advertised identity.
     *
     * @return the address of the newly-confirmed leader
     * @throws NoLeaderException in the returned future when no follower answered the probe
     */
    public CompletableFuture<NodeAddress> failover() {
        checkOpen();
        final java.util.LinkedHashSet<NodeAddress> universe = new java.util.LinkedHashSet<>(knownNodes);
        universe.addAll(bootstrap);
        return fanOutAll(universe)
                .thenApply(RemoteCacheClient::pickFailoverTarget)
                .thenCompose(this::failover);
    }

    /**
     * FAILOVER — explicit target ({@code design/FAILOVER.md}): ask {@code target} to trigger its
     * own pre-vote round and hand over leadership. A target that already leads answers
     * {@code ALREADY_LEADER} (a no-op, not an error); a target that refuses (a round already in
     * flight, a terminating node) answers {@code REJECTED}. On {@code INITIATED} the client polls
     * {@link #state(NodeAddress)} until {@code target} reports LEADER, bounded by
     * {@code requestTimeout}.
     *
     * <p>Choosing a behind target is SAFE, not a mistake: it simply loses the pre-vote round to
     * a more up-to-date peer and never steals a commit (no double-leader, no lost write).
     *
     * @param target the node to promote — a bootstrap entry or a node reported in another
     *               probe's {@code cluster} view
     * @return the address of the newly-confirmed leader
     * @throws IllegalStateException in the returned future when the target refuses or the
     *                               election had not converged within {@code requestTimeout}
     */
    public CompletableFuture<NodeAddress> failover(NodeAddress target) {
        Objects.requireNonNull(target, "target must not be null");
        checkOpen();
        return triggerFailover(target).handle((response, failure) -> {
            if (failure != null) {
                throw unwrap(failure);
            }
            final FailoverResponse reply = (FailoverResponse) response;
            if (reply.getStatus() == FailoverStatus.ALREADY_LEADER) {
                return CompletableFuture.<NodeAddress>completedFuture(target);
            }
            if (reply.getStatus() == FailoverStatus.REJECTED) {
                return CompletableFuture.<NodeAddress>failedFuture(new IllegalStateException(
                        "Node " + target + " refused the failover (REJECTED) — a round is already in flight "
                                + "on it or it is terminating; retry once the round settles"));
            }
            // INITIATED — the election is in flight; poll until the target reports LEADER.
            return pollForLeader(target).thenApply(leader -> {
                currentLeader.set(null); // the old leader is no longer leader — force re-discovery
                return leader;
            });
        }).thenCompose(stage -> stage);
    }

    /**
     * The auto-select (design/FAILOVER.md): among the answered probes, pick the most up-to-date
     * FOLLOWER — highest {@code (lastLogTerm, lastLogIndex)}, per Raft §5.4 — and return the
     * address the client can DIAL it at.
     *
     * <p>The returned address is the reply's <em>map key</em> — the target it was probed at — NOT
     * the node's self-reported identity ({@code identifier.nodeAddress}). The two can differ (the
     * vantage split: a member dialed as {@code localhost:9102} that advertises
     * {@code 127.0.0.1:9102}); the key is both reachable (we just probed it) and the same form
     * {@link #failover(NodeAddress)} and {@link #pollForLeader(NodeAddress)} report, so the
     * follow-up {@code FailoverRequest} and the LEADER poll both land on a live, resolvable target.
     *
     * <p>The comparison runs on the reply objects themselves. It never re-looks a reply up by an
     * address, so an advertised identity that is absent from the reply map's keys can neither
     * drop a peer from consideration nor {@code NullPointerException} the selection.
     *
     * @param replies each probe that answered, keyed by the dial target it was sent to
     * @return the dial target of the most up-to-date FOLLOWER
     * @throws NoLeaderException when no reachable node answered as a FOLLOWER
     */
    static NodeAddress pickFailoverTarget(Map<NodeAddress, StateResponse> replies) {
        Map.Entry<NodeAddress, StateResponse> best = null;
        for (final Map.Entry<NodeAddress, StateResponse> entry : replies.entrySet()) {
            final StateResponse reply = entry.getValue();
            if (reply.getState() == NodeStates.FOLLOWER) {
                if (best == null || isMoreUpToDate(reply, best.getValue())) {
                    best = entry;
                }
            }
        }
        if (best == null) {
            throw new NoLeaderException(
                    "No follower to fail over to (replies from " + replies.keySet()
                            + "); is every reachable node already the leader?");
        }
        return best.getKey();
    }

    /**
     * Sends the {@code FailoverRequest} to {@code target} and returns the typed reply, mirroring
     * {@link #state(NodeAddress)}.
     */
    private CompletableFuture<FailoverResponse> triggerFailover(NodeAddress target) {
        return sendTo(target, new FailoverRequest()).handle((response, failure) -> {
            if (failure != null) {
                throw unwrap(failure);
            }
            if (response instanceof FailoverResponse reply) {
                return reply;
            }
            throw new IllegalStateException("failover answered with " + response.getClass().getSimpleName());
        });
    }

    /**
     * Polls {@link #state(NodeAddress)} at {@code target} until it reports LEADER or the
     * {@code requestTimeout} deadline elapses. Each step is composed (never parked): a short
     * delay executor paces the polls, and each step re-checks the deadline, so the whole loop is
     * bounded and non-blocking.
     */
    private CompletableFuture<NodeAddress> pollForLeader(NodeAddress target) {
        final long deadlineNanos = System.nanoTime() + requestTimeout.toNanos();
        return pollForLeaderStep(target, deadlineNanos);
    }

    private CompletableFuture<NodeAddress> pollForLeaderStep(NodeAddress target, long deadlineNanos) {
        if (System.nanoTime() >= deadlineNanos) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "Failover of " + target + " did not converge to a leader within " + requestTimeout
                            + " — the election may still be running; retry the failover"));
        }
        CompletableFuture<Optional<NodeAddress>> probe;
        try {
            probe = state(target).handle((reply, failure) ->
                    failure == null && reply.getState() == NodeStates.LEADER
                            ? Optional.of(target)
                            : Optional.empty());
        } catch (RuntimeException dialFailure) {
            // A hard-killed target cannot be confirmed — treat as "not leader yet" and retry.
            probe = CompletableFuture.completedFuture(Optional.empty());
        }
        return probe.thenCompose(found -> {
            if (found.isPresent()) {
                return CompletableFuture.completedFuture(found.get());
            }
            return CompletableFuture.<Void>supplyAsync(() -> null,
                            CompletableFuture.delayedExecutor(FAILOVER_POLL_INTERVAL.toMillis(), TimeUnit.MILLISECONDS))
                    .thenCompose(ignored -> pollForLeaderStep(target, deadlineNanos));
        });
    }

    /** The pacing between leadership polls ({@code design/FAILOVER.md}): short enough to feel
     *  instant on a 3-node cluster, long enough not to hammer the node mid-election. */
    private static final Duration FAILOVER_POLL_INTERVAL = Duration.ofMillis(50);

    /**
     * A single fan-out round over {@code targets} that waits for <em>every</em> probe to settle
     * (unlike {@link #fanOut}, which early-completes on the first LEADER): the auto-select
     * ranking needs the full set of followers, not just the first reply. Returns the replies of
     * the probes that answered; a probe that fails to dial or time out is simply absent.
     */
    private CompletableFuture<Map<NodeAddress, StateResponse>> fanOutAll(
            Collection<? extends NodeAddress> targets) {
        final Map<NodeAddress, StateResponse> replies = new ConcurrentHashMap<>();
        final CompletableFuture<Map<NodeAddress, StateResponse>> all = new CompletableFuture<>();
        final List<CompletableFuture<?>> probes = new ArrayList<>();
        final CompletableFuture<Boolean> leaderSeen = new CompletableFuture<>(); // ignored
        for (final NodeAddress target : targets) {
            if (replies.containsKey(target)) {
                continue;
            }
            probes.add(probeOne(target, replies, leaderSeen));
        }
        CompletableFuture.allOf(probes.toArray(new CompletableFuture<?>[0]))
                .whenComplete((ignored, failure) -> all.complete(replies));
        return all;
    }

    /**
     * The up-to-date ordering (Raft §5.4): {@code candidate} is at least as up-to-date as
     * {@code current} iff its last log entry is at a higher term, or the same term and a higher
     * index. The auto-select picks the most up-to-date FOLLOWER by this.
     */
    private static boolean isMoreUpToDate(StateResponse candidate, StateResponse current) {
        final TermIndex cand = candidate.getCurrentTermIndex();
        final TermIndex cur = current.getCurrentTermIndex();
        if (cand.getTerm() != cur.getTerm()) {
            return cand.getTerm() > cur.getTerm();
        }
        return cand.getIndex() > cur.getIndex();
    }

    // Discovery & write machinery

    /**
     * A confirmed leader, or a fresh discovery (B §4.2): probe the bootstrap list, UNION the
     * reported cluster views, probe the union, pick the LEADER by highest term.
     *
     * <p>Composed, not parked: the probes are SENT from the caller thread and complete the
     * round on whatever thread their replies land on (a reader thread, or the pool task that
     * timed a silent peer out). No thread on this path ever PARKS on a probe, so the pool
     * that carries the timeout relays stays free to run them — the old
     * {@code runAsync + join} chain parked every pool worker inside one another's
     * compensation chain and starved the very task that was supposed to bound the probes.
     *
     * @throws NoLeaderException (in the returned future) when no probed node reports LEADER
     */
    private CompletableFuture<NodeAddress> ensureLeader() {
        checkOpen();
        final NodeAddress cached = currentLeader.get();
        if (cached != null) {
            return CompletableFuture.completedFuture(cached);
        }
        return discoverLeader();
    }

    private CompletableFuture<NodeAddress> discoverLeader() {
        final Map<NodeAddress, StateResponse> replies = new ConcurrentHashMap<>();
        // Phase 1 — the bootstrap list, with early leader completion: the moment any probe
        // reports a LEADER, discovery commits from the replies-so-far (see fanOut). In the
        // common case (leader in bootstrap and reachable) this skips the union round entirely.
        return fanOut(bootstrap, replies)
                .thenCompose(ignored -> {
                    if (leaderOf(replies) != null) {
                        return CompletableFuture.completedFuture(commitDiscovery(replies, bootstrap));
                    }
                    // Phase 2 — no leader seen yet: widen the view (UNION of the reported
                    // clusters) and probe the union, waiting for the full fan-out before
                    // giving up.
                    final Set<NodeAddress> union = new java.util.LinkedHashSet<>(replies.keySet());
                    replies.values().forEach(reply -> union.addAll(reply.getCluster()));
                    return fanOut(union, replies)
                            .thenApply(leaderSeen -> commitDiscovery(replies, union));
                });
    }

    /**
     * One discovery round (B §4.2): SENDS a {@code StateRequest} probe at every not-yet-
     * answered target (dialing if needed — single-flighted and handshake-bounded; each probe
     * is further bounded by the per-request budget), and returns the round's verdict future:
     *
     * <ul>
     *   <li>{@code TRUE} as soon as ANY probe reports a LEADER — the early-completion case;
     *       the remaining in-flight probes are simply ABANDONED: they settle in the background,
     *       their per-probe failures are swallowed (debug log), their late replies land
     *       harmlessly in the shared map, and neither outcome can evict another waiter (the
     *       waiter eviction is identity-checked in {@link #sendTo});</li>
     *   <li>{@code FALSE} once EVERY probe has settled without one (the reaper) — the
     *       wait-for-all case, and the automatic verdict of an empty round (nothing to
     *       wait for).</li>
     * </ul>
     *
     * <p>Nothing on this path PARKS: the probes are sent from the caller thread, their replies
     * complete the round on the reader threads, and the timeout relay that bounds a silent
     * peer runs on a pool no probe has ever parked (see {@link #ensureLeader}).
     */
    private CompletableFuture<Boolean> fanOut(Collection<? extends NodeAddress> targets,
                                              Map<NodeAddress, StateResponse> replies) {
        final CompletableFuture<Boolean> leaderSeen = new CompletableFuture<>();
        final List<CompletableFuture<?>> probes = new ArrayList<>();
        for (final NodeAddress target : targets) {
            if (replies.containsKey(target)) {
                continue;
            }
            probes.add(probeOne(target, replies, leaderSeen));
        }
        // Reaper: once every probe has settled, complete the round false — a no-op when a
        // probe already reported a LEADER, and an immediate fire for an empty round.
        CompletableFuture.allOf(probes.toArray(new CompletableFuture<?>[0]))
                .whenComplete((ignored, failure) -> leaderSeen.complete(Boolean.FALSE));
        return leaderSeen;
    }

    /**
     * One probe of the fan-out, SENT (never parked) from the caller thread: dial the target
     * if needed and send the {@code StateRequest}. A target that fails its dial is SKIPPED —
     * discovery keeps probing the rest rather than aborting. The reply is harvested on the
     * reader thread that delivers it: recorded in the round's map, used to widen
     * {@code knownNodes}, and completing the round TRUE when this node claims LEADER. A probe
     * that dies (timeout, transport) is swallowed at debug — only the reaper's all-settled
     * verdict carries the round on.
     *
     * <p>What the reaper's {@code allOf} waits on is the harvest stage, NOT the raw probe
     * reply: a round must never commit (or give up) while a reply's recording is still in
     * flight, so the stage returned here completes only after the harvest has run.
     */
    private CompletableFuture<Void> probeOne(NodeAddress target, Map<NodeAddress, StateResponse> replies,
                                             CompletableFuture<Boolean> leaderSeen) {
        final CompletableFuture<Response> probe;
        try {
            probe = sendTo(target, new StateRequest());
        } catch (RuntimeException dialFailure) {
            LOGGER.debug("Discovery probe to {} failed: {}", target.getAddress(), dialFailure.toString());
            return CompletableFuture.<Void>completedFuture(null);
        }
        final CompletableFuture<Void> settled = probe.thenAccept(response -> {
            final StateResponse reply = (StateResponse) response;
            replies.put(target, reply);
            knownNodes.addAll(reply.getCluster());
            if (reply.getState() == NodeStates.LEADER) {
                leaderSeen.complete(Boolean.TRUE);
            }
        });
        settled.exceptionally(failure -> {
            LOGGER.debug("Discovery probe to {} failed: {}", target.getAddress(), failure.toString());
            return null;
        });
        return settled;
    }

    /** The LEADER reported by the replies (tie-break: highest term), or {@code null}. */
    private static NodeAddress leaderOf(Map<NodeAddress, StateResponse> replies) {
        NodeAddress leader = null;
        int bestTerm = Integer.MIN_VALUE;
        for (final StateResponse reply : replies.values()) {
            if (reply.getState() == NodeStates.LEADER && reply.getTerm() > bestTerm) {
                bestTerm = reply.getTerm();
                leader = reply.getIdentifier().getNodeAddress();
            }
        }
        return leader;
    }

    private NodeAddress commitDiscovery(Map<NodeAddress, StateResponse> replies,
                                        Collection<? extends NodeAddress> universe) {
        final NodeAddress leader = leaderOf(replies);
        if (leader == null) {
            throw new NoLeaderException("No node in " + universe + " reported LEADER (replies from "
                    + replies.keySet() + "); a leader may be electing — retry");
        }
        knownNodes.addAll(replies.keySet());
        currentLeader.set(leader);
        return leader;
    }

    /**
     * Writes one verb (C §5 DECISION, 2026-11-25 — Redirect variant): to the current leader
     * (discovered if none is confirmed yet), and on a NOT_LEADER reply FIRST re-targeting
     * straight to the leader the reply names (§5 fast path), else falling back to a fresh
     * discovery (the B §3.5 shape). A verb call tries each distinct node at most once
     * (anti-loop), so a pathological not-leader loop terminates in a clean
     * {@link NoLeaderException} rather than spinning.
     */
    private CompletableFuture<Void> write(Request writeRequest) {
        return ensureLeader()
                .thenCompose(initial -> attemptWrite(writeRequest, initial, new HashSet<>()));
    }

    /**
     * One hop of {@link #write(Request)}: send the verb to {@code target}; on a NOT_LEADER
     * reply abandon the leadership claim, then take the Redirect fast path (re-target straight
     * to the reply's leader hint) when it names a node this verb call has not already refused,
     * else one re-discovery plus retry on the fresh leader. Any other refusal is a terminal
     * {@link IllegalStateException}.
     *
     * <p>{@code refused} is this verb call's anti-loop bound (B §3.5): the hint branch and the
     * discovery branch both check it, so no node is ever dialed twice by one verb call and the
     * redirect chain terminates.
     */
    private CompletableFuture<Void> attemptWrite(Request writeRequest, NodeAddress target, Set<NodeAddress> refused) {
        refused.add(target);
        return sendTo(target, writeRequest).thenCompose(response -> {
            final CacheWriteResponse reply = (CacheWriteResponse) response;
            if (reply.getStatus() == CacheStatus.OK) {
                return CompletableFuture.<Void>completedFuture(null);
            }
            abandonLeaderIf(target);
            if (reply.getStatus() != CacheStatus.NOT_LEADER) {
                return CompletableFuture.<Void>failedFuture(new IllegalStateException(
                        "Node " + target + " refused the write: " + reply.getStatus()));
            }
            final NodeAddress hint = reply.getLeaderHint();
            if (hint != null && !refused.contains(hint)) {
                currentLeader.set(hint);
                return attemptWrite(writeRequest, hint, refused);
            }
            return ensureLeader().thenCompose(fresh -> {
                if (refused.contains(fresh)) {
                    return CompletableFuture.<Void>failedFuture(new NoLeaderException(
                            "Every node this verb named or refused was not willing to lead (tried "
                                    + refused + "); a leader may be electing — retry"));
                }
                return attemptWrite(writeRequest, fresh, refused);
            });
        }).exceptionally(failure -> {
            abandonLeaderIf(target);
            if (terminalCause(failure) instanceof TimeoutException) {
                // The request went out and never came back within the budget: the wire — or
                // the peer behind it — is suspect. Drop the cached side so the NEXT attempt
                // dials a fresh connection instead of re-using one that is wedged behind an
                // unresponsive peer.
                dropSide(target);
            }
            throw unwrap(failure);
        });
    }

    /**
     * Sends one request over (dialing if needed) the side to {@code target} and returns its
     * reply future bounded by {@code requestTimeout} (B §4.6). Correlation is by the request's
     * wire id: the reply the server echoes removes the waiter — a late-or-timed-out reply is
     * dropped, not mis-delivered.
     */
    private CompletableFuture<Response> sendTo(NodeAddress target, Request request) {
        checkOpen();
        Objects.requireNonNull(request, "request must not be null");
        final CompletableFuture<Object> waiter = new CompletableFuture<>();
        final UUID requestId = request.getRequestId();
        pending.put(requestId, waiter);
        // Identity-checked eviction: a Redirect hop (C §5) re-sends the SAME request id under a
        // fresh waiter, and CompletableFuture fires dependents in LIFO order — so the earlier
        // hop's cleanup runs AFTER the orTimeout relay has already executed the hop that
        // re-registered the id. An unguarded remove here would evict the NEW hop's waiter.
        waiter.whenComplete((ignored, failure) -> pending.remove(requestId, waiter));
        try {
            sideTo(target).send(request);
        } catch (RuntimeException dialFailure) {
            pending.remove(requestId);
            abandonLeaderIf(target);
            throw dialFailure;
        }
        @SuppressWarnings("unchecked")
        final CompletableFuture<Response> timed = (CompletableFuture<Response>) (CompletableFuture<?>)
                waiter.orTimeout(requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
        return timed;
    }

    /**
     * The dialed side to {@code target}, dialing once per address (handshake then receiver
     * install — {@code openChannel} returns only after the peer's receiver exists, framing-
     * safe both ways). Dials are single-flighted <em>per dialable form</em> (a second
     * concurrent dial to the same form reuses the first's result), while dials to DIFFERENT
     * forms run in parallel — a hung dial to one peer can no longer serialize, or park,
     * dials to its siblings.
     */
    private ChannelMiddleware.ChannelSide sideTo(NodeAddress target) {
        Objects.requireNonNull(target, "target must not be null");
        final NodeAddress dialable = dialableForm(target);
        final ChannelMiddleware.ChannelSide existing = channels.get(dialable);
        if (existing != null && !existing.isDead()) {
            return existing;
        }
        synchronized (dialLock(dialable)) {
            final ChannelMiddleware.ChannelSide current = channels.get(dialable);
            if (current != null && !current.isDead()) {
                return current;
            }
            // A dead side is still cached (the peer restarted, or the link died): its transport
            // can never deliver again — Connection.send drops every frame silently — so reusing
            // it would only burn the per-request budget on a timeout. Evict it and dial fresh
            // instead of wedging behind a channel that can never deliver. isDead() exists for
            // exactly this (the leader's send path already evicts-and-redials the same way);
            // in-memory/test sides default isDead() to false, so they are never evicted here.
            if (current != null) {
                dropSide(target);
            }
            final ChannelMiddleware.ChannelSide dialed = channelFactory.openChannel(clientAddress, dialable);
            dialed.setReceiver(this::onInbound);
            channels.put(dialable, dialed);
            return dialed;
        }
    }

    /**
     * The dialable form of {@code target}: the bootstrap entry on the same <em>port</em>,
     * when one exists — otherwise {@code target} as-is. Why the remap: the identities this
     * client learns from the cluster (the leader it recorded during discovery, the NOT_LEADER
     * redirect hint) are the node's ADVERTISED names — a container name such as
     * {@code node1:9101} on a compose network, say. A client without the node's vantage
     * (the host-side CLI reaching it through a published port) cannot resolve that name, but
     * its bootstrap entry on the same port is the same cluster member, reachable from here:
     * the transport routes on the port, and identity is the node's business, not the
     * transport's. A client that <em>does</em> share the node's vantage (an in-container CLI
     * whose bootstrap already names the nodes) is unaffected: the remap picks the same
     * string the identity already is. The channel cache and the dial lock are keyed by the
     * dialable form, so a cluster member keeps at most one live side per client no matter
     * what name it was reported under.
     */
    private NodeAddress dialableForm(NodeAddress target) {
        final Integer targetPort = portOf(target);
        if (targetPort == null) {
            return target;
        }
        for (final NodeAddress entry : bootstrap) {
            if (targetPort.equals(portOf(entry))) {
                return entry;
            }
        }
        return target;
    }

    /** The port of a {@code host:port} address, or null when it cannot be parsed as such. */
    private static Integer portOf(NodeAddress address) {
        final String raw = address.getAddress();
        final int sep = raw.lastIndexOf(':');
        if (sep <= 0 || sep == raw.length() - 1) {
            return null;
        }
        final String portPart = raw.substring(sep + 1).trim();
        if (portPart.isEmpty()) {
            return null;
        }
        try {
            return Integer.parseInt(portPart);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * One lock object per target address ever dialed (single-flight coordination for
     * {@link #sideTo}): the address set is the cluster size, so the map stays tiny and is
     * never cleaned — a stale entry only re-serializes a hypothetical re-dial to the same
     * address, which is the safe direction.
     */
    private Object dialLock(NodeAddress target) {
        return dialLocks.computeIfAbsent(target, address -> new Object());
    }

    /** Reply routing (shared by every dialed side): any response POJO completes its waiter. */
    private void onInbound(Object frame) {
        if (frame instanceof Response response) {
            final CompletableFuture<Object> waiter = pending.remove(response.getRequestId());
            if (waiter == null) {
                LOGGER.debug("Dropping late reply {} (request {})",
                        response.getClass().getSimpleName(), response.getRequestId());
                return;
            }
            waiter.complete(response);
        } else {
            LOGGER.debug("Ignoring non-response frame {}", frame.getClass().getSimpleName());
        }
    }

    private void abandonLeaderIf(NodeAddress maybeLeader) {
        if (Objects.equals(maybeLeader, currentLeader.get())) {
            currentLeader.set(null);
        }
    }

    /**
     * Removes and closes the dialed side to {@code target} (if any), so the next
     * {@link #sideTo} dials a fresh connection. Best-effort: a throwing close is logged and
     * dropped — the removal already stands.
     */
    private void dropSide(NodeAddress target) {
        final ChannelMiddleware.ChannelSide side = channels.remove(dialableForm(target));
        if (side != null) {
            try {
                side.close();
            } catch (RuntimeException closeFailure) {
                LOGGER.debug("Close of the dropped side to {} failed (removal stands)", target, closeFailure);
            }
        }
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("client is closed");
        }
    }

    /**
     * The failure's terminal cause: walk the {@link CompletionException} wrappers to the
     * bottom of the chain — the typed error the reader actually cares about.
     */
    private static Throwable terminalCause(Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    /**
     * Unwrap the transport wrapping so the typed cause travels with the failure: an unchecked
     * cause ({@link NoLeaderException}, a dial {@link IllegalStateException}, …) is rethrown
     * as-is; a checked cause — the {@code orTimeout}'s {@link TimeoutException} —
     * cannot be thrown from the completion lambdas, so it is carried as the <em>terminal</em>
     * cause of an unchecked wrapper instead. Callers walk {@code getCause()} to the terminal
     * and find the typed error either way.
     */
    private static RuntimeException unwrap(Throwable failure) {
        final Throwable cause = terminalCause(failure);
        if (cause instanceof RuntimeException re) {
            return re;
        }
        return new IllegalStateException("Request failed: " + cause, cause);
    }

    // Lifecycle

    /**
     * Fails every in-flight request with {@link IllegalStateException}, closes every dialed
     * channel and the dial fabric. Idempotent.
     */
    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
        }
        final List<CompletableFuture<Object>> waiters = new ArrayList<>(pending.values());
        pending.clear();
        for (final CompletableFuture<Object> waiter : waiters) {
            waiter.completeExceptionally(new IllegalStateException("client closed"));
        }
        for (final ChannelMiddleware.ChannelSide side : channels.values()) {
            side.close();
        }
        channels.clear();
        channelFactory.close();
    }
}
