package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.data.PartitionMap;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.RaftManager;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.raft.RaftNodeRegistry;
import com.github.jocull.raftcache.lib.raft.middleware.SocketChannelMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Test-scope harness bringing up a production-shaped N-node cluster over real sockets —
 * {@code STRESS-CHAOS.md} §9 stage 1, the generalized kit. The N = 3 pin of {@link ClusterKit}
 * (phase 3, stage C — {@code NETWORKING.md} 4/5) is a subclass of this class; every other
 * Raft node lives behind its own {@link SocketChannelMiddleware} (ephemeral port on
 * {@code 127.0.0.1}), its own {@link RaftManager} (hence its own {@link EventBus}), its own
 * {@link PartitionMap}, and its own {@link DistributedCache} — so replication and apply are
 * genuinely per-node, unlike the in-process {@code PassThruMiddleware} harness where one
 * shared middleware routes everything and a single state machine sees it all.
 *
 * <p>Construction follows the existing bootstrap discipline: each middleware binds first
 * (its bound {@code host:port} is the node's wire address), each node then knows exactly its
 * N-1 peers, and every node's {@code connectWithTopology}/{@code start} runs sequentially
 * in node order — the same ritual the mocked suite uses (see {@code DistributedCacheTest}).
 *
 * <p>Knobs: {@link #interrupt(int)} seals one node's middleware two-way (the N3 discipline —
 * the far side stays framed and never desynchronizes), {@link #restore(int)} lifts the
 * partition, and the node's own paths resume traffic over the already-established channels.
 * {@link #hardStop(int)} kills a node for good (facade, then node, then sockets — terminal),
 * and {@link #restart(int)} brings the same slot back with process-restart semantics (fresh
 * wire address, empty log, same Raft id) while the survivors keep bus and state machine
 * (the N6 scenario). {@link #awaitLeader(String, long, TimeUnit)} / {@link #awaitNewLeader}
 * re-assert at-most-one-leader-per-term on <em>every</em> poll sample (the {@code RaftNodeTest}
 * hardening rule): a per-term split-brain fails the caller on the very sample that sees it.
 *
 * <p>{@code N &ge; 3} (a Raft quorum cluster); {@code N = 5} is a one-line option for the
 * named regimes 3 cannot reach ({@code STRESS-CHAOS.md} §7), the 3-node config is the default
 * for every scenario.
 */
public class StressCluster implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(StressCluster.class);
    static final int PARTITION_MAP_SIZE = 4;
    private static final long POLL_MILLIS = 50L;

    private final int nodeCount;
    private final List<SocketChannelMiddleware> middlewares;
    private final List<InMemoryTopologyDiscovery> discoveries;
    private final List<RaftManager> managers;
    private final List<RaftNode> nodes;
    private final List<PartitionMap> maps;
    private final List<DistributedCache> caches;

    /** The kit's clock (null = system UTC), reused for any state machine built after a restart. */
    private MutableClock sharedClock;

    /**
     * The slots currently up: initially all of them; {@link #hardStop(int)} removes its slot
     * LAST (only after every close on it has completed), {@link #restart(int)} adds it back
     * only after its fresh objects are fully live. Every whole-cluster operation
     * ({@link #leaders()}, {@link #followers()}, {@link #assertAtMostOneLeaderPerTerm()},
     * {@link #awaitLeader(String, long, TimeUnit)}, {@link #awaitAppliedAll},
     * {@link #awaitCommittedAll},
     * {@link #bootstrap()}) iterates live slots only — a hard-stopped slot holds a terminal
     * executor whose async calls throw, so touching it would poison the poll loop.
     */
    private final Set<Integer> liveSlots;

    /** 3 nodes, system-UTC clocks — the {@code STRESS-CHAOS.md} scenario default. */
    public StressCluster() {
        this(3);
    }

    /** {@code nodeCount} nodes (N &ge; 3), system-UTC clocks (expiration resolves against wall clock). */
    public StressCluster(int nodeCount) {
        this(nodeCount, null);
    }

    /**
     * Builds the cluster. When {@code sharedClock} is non-null it is the clock of all
     * {@code nodeCount} {@link PartitionMap}s, so EXPIRE deadlines are cluster-wide
     * deterministic (the in-process EXPIRE tests do the same).
     *
     * @param nodeCount    the cluster size, N &ge; 3
     * @param sharedClock  null = system UTC
     * @throws IllegalArgumentException if {@code nodeCount < 3} (no Raft quorum)
     * @throws IllegalStateException    if any connect/start join during construction fails
     *         (all resources built up to that point are then closed before rethrowing)
     */
    protected StressCluster(int nodeCount, MutableClock sharedClock) {
        if (nodeCount < 3) {
            throw new IllegalArgumentException("A Raft quorum cluster needs >= 3 nodes, got " + nodeCount);
        }
        this.nodeCount = nodeCount;
        this.liveSlots = ConcurrentHashMap.newKeySet();
        for (int i = 0; i < nodeCount; i++) {
            liveSlots.add(i);
        }
        this.middlewares = new ArrayList<>(nodeCount);
        this.discoveries = new ArrayList<>(nodeCount);
        this.managers = new ArrayList<>(nodeCount);
        this.nodes = new ArrayList<>(nodeCount);
        this.maps = new ArrayList<>(nodeCount);
        this.caches = new ArrayList<>(nodeCount);
        try {
            build(sharedClock);
        } catch (RuntimeException ex) {
            closeQuietly();
            throw (ex instanceof IllegalStateException) ? ex
                    : new IllegalStateException("Failed to build a " + nodeCount + "-node socket cluster", ex);
        }
        LOGGER.info("StressCluster up ({}): {}", nodeCount,
                nodes.stream().map(node -> node.getId() + "@" + node.getNodeAddress().getAddress())
                        .collect(Collectors.joining(", ")));
    }

    private void build(MutableClock sharedClock) {
        this.sharedClock = sharedClock;

        // Phase 1 — per-node scaffolding, in node order. The node's wire address is this
        // middleware's bound host:port: self-skipping and the server-side handshake target
        // resolution both match on exactly this string.
        for (int i = 0; i < nodeCount; i++) {
            final SocketChannelMiddleware middleware = new SocketChannelMiddleware();
            final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
            final RaftManager manager = new RaftManager(discovery, middleware);
            final RaftNode node = manager.newNode("node" + (i + 1), middleware.getAddress());
            middlewares.add(middleware);
            discoveries.add(discovery);
            managers.add(manager);
            nodes.add(node);
        }

        // Phase 2 — topology: each node knows exactly its N-1 peers, and its own middleware
        // registry holds the node (required for the server-side handshake to resolve it).
        for (int i = 0; i < nodeCount; i++) {
            for (int j = 0; j < nodeCount; j++) {
                if (i != j) {
                    discoveries.get(i).addKnownNode(middlewares.get(j).getAddress());
                }
            }
            // The node's registry is its middleware's inbound dispatcher: the server-side
            // handshake resolves the dialed address to this node through it.
            final RaftNodeRegistry registry = new RaftNodeRegistry().add(nodes.get(i));
            middlewares.get(i).setInboundDispatcher(registry.asDispatcher());
        }

        // Phase 3 — per-node state machine + facade. Each DistributedCache wires its own
        // bridge onto its own node's bus and replays that node's committed entries into its
        // own map -- production shape: N independent state machines, same log.
        for (int i = 0; i < nodeCount; i++) {
            final PartitionMap map = newMapFor(managers.get(i).getEventBus());
            maps.add(map);
            caches.add(new DistributedCache(managers.get(i).getEventBus(), List.copyOf(nodes), map));
        }

        // Phase 4 — bootstrap: connect, then start, sequentially per node (the PassThru
        // ritual: both ends must not dial from their executors simultaneously).
        nodes.forEach(node -> node.connectWithTopology().join());
        nodes.forEach(node -> node.start().join());
    }

    // ---------------------------------------------------------------------------
    // Accessors
    // ---------------------------------------------------------------------------

    public int nodeCount() {
        return nodeCount;
    }

    /**
     * Whether slot {@code i} currently holds a live node: {@code false} between
     * {@link #hardStop(int)} and a successful {@link #restart(int)} of that slot.
     */
    public boolean isUp(int i) {
        return liveSlots.contains(i);
    }

    /**
     * The indices of the slots currently up, ascending — the address space every
     * whole-cluster operation iterates.
     */
    public List<Integer> liveNodes() {
        final List<Integer> live = new ArrayList<>();
        for (int i = 0; i < nodeCount; i++) {
            if (liveSlots.contains(i)) {
                live.add(i);
            }
        }
        return live;
    }

    public RaftNode node(int i) {
        return nodes.get(i);
    }

    public int indexOf(RaftNode node) {
        final int index = nodes.indexOf(node);
        if (index < 0) {
            throw new IllegalArgumentException("Not a cluster node: " + node);
        }
        return index;
    }

    public DistributedCache cache(int i) {
        return caches.get(i);
    }

    public PartitionMap map(int i) {
        return maps.get(i);
    }

    /**
     * The dialable wire addresses of the CURRENT node objects on the LIVE slots only
     * (post-restart aware, hard-stopped slots excluded) — the
     * {@code WorkloadDriver}/{@code RemoteCacheClient} bootstrap list.
     */
    public List<NodeAddress> bootstrap() {
        final List<NodeAddress> addresses = new ArrayList<>();
        for (int i = 0; i < nodeCount; i++) {
            if (liveSlots.contains(i)) {
                addresses.add(new NodeAddress(nodes.get(i).getNodeAddress().getAddress()));
            }
        }
        return addresses;
    }

    /** The local state-machine view on node {@code i} only (what its own {@code get} sees). */
    public KeyDataOutput localViewOf(int i, String key) {
        return caches.get(i).get(key)
                .orElseThrow(() -> new AssertionError("Expected key to be present on node " + i + ": " + key));
    }

    public boolean localHas(int i, String key) {
        return caches.get(i).get(key).isPresent();
    }

    // ---------------------------------------------------------------------------
    // Partition knobs (N3 discipline over real sockets)
    // ---------------------------------------------------------------------------

    /**
     * Seals node {@code i}'s middleware two-way: its outbound sends drop at the door and its
     * inbound frames are consumed but discarded, so the far side never desynchronizes. The
     * peer middlewares are untouched (a single sealing call partitions the pair).
     */
    public void interrupt(int i) {
        middlewares.get(i).interrupt(middlewares.get(i).getAddress());
    }

    /** Ends a partition started by {@link #interrupt(int)}; traffic resumes in order. */
    public void restore(int i) {
        middlewares.get(i).restore(middlewares.get(i).getAddress());
    }

    // ---------------------------------------------------------------------------
    // Hard stop / restart (N6 — crash + process-restart semantics)
    // ---------------------------------------------------------------------------

    /**
     * Hard-stops node {@code i} in crash order: its facade stops observing the bus first,
     * then its manager stops its node (terminal — the node executor is shut down), then its
     * middleware closes the server socket and channels (idempotent). The slot size is kept
     * stable: the now-terminal objects stay in the lists; {@link #restart(int)} replaces
     * them with fresh ones. Unlike {@link #interrupt(int)} nothing can be resumed — this is
     * a process crash, not a partition.
     */
    public void hardStop(int i) {
        closeQuietly(caches.get(i));       // unsubscribe from the bus before the executor dies
        closeQuietly(managers.get(i));     // terminal: stops the node
        closeQuietly(middlewares.get(i));  // idempotent: server socket + channels
        // Mark the slot down only now: until the closes return, another thread may still
        // legitimately be inside this slot's executors.
        liveSlots.remove(i);
        LOGGER.info("StressCluster hard-stopped node slot {}: {}@{}",
                i, nodes.get(i).getId(), nodes.get(i).getNodeAddress().getAddress());
    }

    /**
     * Restarts slot {@code i} with process-restart semantics — the same slot, a different
     * process: fresh {@link SocketChannelMiddleware} (binds a fresh ephemeral wire address),
     * fresh {@link InMemoryTopologyDiscovery} pre-seeded with the survivors' <em>current</em>
     * addresses, fresh {@link RaftManager} (hence a fresh event bus), a fresh Raft node with
     * the <em>same Raft id</em> ({@code node(i+1)}), and a fresh state machine + facade for
     * the slot. The survivors keep their bus and state machine, but their facades are
     * rebuilt over a fresh node list that contains the new node object — their old list still
     * holds the terminal old object, whose shut-down executor would reject any call.
     *
     * <p>Facade-swap discipline: each survivor's replacement facade is constructed
     * (bridge subscribed) <em>before</em> its old facade is closed. A commit published
     * during the swap must reach at least one state-machine bridge — a no-bridge window
     * is a data-loss hole (the entry is ACK'd, applies nowhere, and is later compacted
     * out of reach), while a two-bridge window is harmless because applies are idempotent.
     *
     * <p>Bootstrap discipline: the fresh node dials only the survivors (its discovery lists
     * exactly their current addresses, and each {@code openChannel} blocks until the peer's
     * accept handler is installed), and the survivors never re-dial. The fresh node starts
     * with an empty log at term 0, so the surviving leader's heartbeat pushes its full log
     * over the fresh connection.
     *
     * @throws IllegalStateException if any join during bootstrap fails (everything this
     *         call built is then closed before rethrowing; the terminal old-slot objects
     *         are left as-is — there is nothing to restore)
     */
    public void restart(int i) {
        final SocketChannelMiddleware middlewareNew = new SocketChannelMiddleware();
        final InMemoryTopologyDiscovery discoveryNew = new InMemoryTopologyDiscovery();
        for (int j = 0; j < nodeCount; j++) {
            if (j != i) {
                discoveryNew.addKnownNode(middlewares.get(j).getAddress());
            }
        }
        final RaftManager managerNew = new RaftManager(discoveryNew, middlewareNew);

        try {
            final RaftNode nodeNew = managerNew.newNode("node" + (i + 1), middlewareNew.getAddress());
            // required for the server-side handshake to resolve the dialed address to this node
            final RaftNodeRegistry registryNew = new RaftNodeRegistry().add(nodeNew);
            middlewareNew.setInboundDispatcher(registryNew.asDispatcher());

            // Connect, then start, both joined before any further step (same ritual as build):
            // the fresh node is a started FOLLOWER before the survivors talk to it.
            nodeNew.connectWithTopology().join();
            nodeNew.start().join();

            // Swap the slots (sizes stay stable).
            middlewares.set(i, middlewareNew);
            discoveries.set(i, discoveryNew);
            managers.set(i, managerNew);
            nodes.set(i, nodeNew);

            // Facade rebuild. For each survivor, CONSTRUCT the replacement facade first
            // (its bridge subscribes to the node's bus) and only then close the old
            // facade. The asymmetry is deliberate and is the opposite of the naive
            // "close first, so no entry is applied twice" instinct: double application is
            // HARMLESS (put/delete/expire applies into the survivors' shared PartitionMap
            // are idempotent, and each bridge's forward-only applied bookkeeping stays
            // coherent on the same ordered stream -- the snapshot install path rebinds to
            // the authoritative wire boundary anyway), but a NO-BRIDGE window is FATAL:
            // a commit published into it goes out on a bus whose only state-machine
            // subscriber is gone, applies nowhere, is still acknowledged to the client,
            // and is later compacted out of the log -- the key is lost on the leader and
            // torn cluster-wide at the next snapshot install. (S6 15:08 root cause:
            // commit(12786) k-3408 published into exactly this window, ACK'd with zero
            // retries, compacted out, and torn via the leader's snapshot.)
            final List<RaftNode> clusterNodes = List.copyOf(nodes);
            final PartitionMap mapNew = newMapFor(managerNew.getEventBus());
            maps.set(i, mapNew);
            caches.set(i, new DistributedCache(managerNew.getEventBus(), clusterNodes, mapNew));
            for (int j = 0; j < nodeCount; j++) {
                if (j != i) {
                    final DistributedCache previous = caches.get(j);
                    caches.set(j, new DistributedCache(managers.get(j).getEventBus(), clusterNodes, maps.get(j)));
                    closeQuietly(previous);
                }
            }
            // Mark the slot live once every object on it is up; a failed restart never flips it.
            liveSlots.add(i);
            LOGGER.info("StressCluster restarted slot {} as {}@{}", i, nodeNew.getId(), middlewareNew.getAddress());
        } catch (RuntimeException ex) {
            // Partial-failure cleanup: tear down what this call built; the old slot objects
            // are already terminal (hardStop), so there is nothing to restore.
            closeQuietly(managerNew);     // stops the fresh node
            closeQuietly(middlewareNew);  // idempotent: fresh sockets
            throw (ex instanceof IllegalStateException)
                    ? ex
                    : new IllegalStateException("Failed to restart cluster node slot " + i, ex);
        }
    }

    /** A new state machine for this kit: {@link #PARTITION_MAP_SIZE} partitions, the kit's clock. */
    private PartitionMap newMapFor(EventBus bus) {
        return sharedClock != null
                ? new PartitionMap(bus, PARTITION_MAP_SIZE, sharedClock)
                : new PartitionMap(bus, PARTITION_MAP_SIZE);
    }

    // ---------------------------------------------------------------------------
    // Election / convergence waits (at-most-one-leader-per-term asserted on every sample)
    // ---------------------------------------------------------------------------

    /**
     * Waits within the budget for the stable elected state: exactly one leader and the rest
     * followers. Every poll sample re-asserts the Raft safety invariant (at most one LEADER
     * per term) and throws on the very sample that sees a split-brain.
     */
    public RaftNode awaitLeader(String message, long wait, TimeUnit unit) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        while (System.currentTimeMillis() < deadline) {
            assertAtMostOneLeaderPerTerm();
            final List<RaftNode> leaders = leaders();
            if (leaders.size() == 1 && followers().size() == liveSlots.size() - 1) {
                return leaders.get(0);
            }
            sleepMillis(POLL_MILLIS);
        }
        throw new AssertionError(message);
    }

    /**
     * Waits within the budget (post leader-partition) for exactly one leader that is not
     * {@code oldLeader} and sits at a term strictly higher than {@code oldTerm} -- votes in
     * the surviving minority can only be granted at a higher term, so this is the "new,
     * authoritative leader" of the live half. Every poll sample re-asserts
     * {@link #assertAtMostOneLeaderPerTerm()}; the old leader may still be a LEADER zombie
     * at the old term alongside it, which is exactly what this check tolerates.
     */
    public RaftNode awaitNewLeader(RaftNode oldLeader, int oldTerm, String message, long wait, TimeUnit unit) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        while (System.currentTimeMillis() < deadline) {
            assertAtMostOneLeaderPerTerm();
            final List<RaftNode> fresh = leaders().stream()
                    .filter(node -> node != oldLeader && node.getCurrentTermIndex().join().getTerm() > oldTerm)
                    .collect(Collectors.toList());
            if (fresh.size() == 1) {
                return fresh.get(0);
            }
            sleepMillis(POLL_MILLIS);
        }
        throw new AssertionError(message);
    }

    /** Waits within the budget for the cluster to be back to exactly one leader (post-restore). */
    public void awaitSingleLeader(String message, long wait, TimeUnit unit) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        while (System.currentTimeMillis() < deadline) {
            assertAtMostOneLeaderPerTerm();
            if (leaders().size() == 1) {
                return;
            }
            sleepMillis(POLL_MILLIS);
        }
        throw new AssertionError(message);
    }

    /**
     * Waits within the budget for node {@code i}'s state machine to have applied up to and
     * including {@code appliedIndex} (its {@code DistributedCache#getLastAppliedIndex}).
     * Followers apply commits asynchronously via {@code LogsCommitted}, so this is the
     * convergence signal for a given entry; the leader has it before it acks any client.
     */
    public void awaitApplied(int i, long appliedIndex, String message, long wait, TimeUnit unit) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        while (System.currentTimeMillis() < deadline) {
            final long applied = caches.get(i).getLastAppliedIndex();
            if (applied >= appliedIndex) {
                return;
            }
            sleepMillis(POLL_MILLIS);
        }
        throw new AssertionError(message + " (node " + i + " applied " + caches.get(i).getLastAppliedIndex()
                + " < " + appliedIndex + ")");
    }

    /**
     * {@link #awaitApplied} across the whole cluster (the leader leg is already satisfied).
     * Iterates the live slots only — a hard-stopped slot has no state machine to apply on.
     */
    public void awaitAppliedAll(long appliedIndex, String message, long wait, TimeUnit unit) {
        for (int i = 0; i < nodeCount; i++) {
            if (liveSlots.contains(i)) {
                awaitApplied(i, appliedIndex, message, wait, unit);
            }
        }
    }

    /**
     * Waits for every live slot's <b>Raft commit position</b> to reach {@code committedIndex}
     * (leader and restarted survivors included) — the convergence signal that survives
     * facades: {@link #restart(int)} rebuilds the survivors' facades, and each rebuilt
     * facade's applied-index counter starts at 0 counting only <em>post-rebuild</em> applies,
     * so {@link #awaitApplied} on a rebuilt slot would stall at 0 forever (no entries left to
     * apply). The Raft commit position lives on the node's log and is never reset by a
     * facade swap — a slot whose committed reached {@code committedIndex} has the full log,
     * and its state machine applied those entries when the commit event fired (the
     * verifier's fold on the {@code PartitionMap} data is the final word on the state).
     *
     * <p>Iterates the live slots only (a hard-stopped slot is not required to converge — it
     * is down; its slot's log simply stops where it stopped).
     */
    public void awaitCommittedAll(long committedIndex, String message, long wait, TimeUnit unit) {
        final long deadline = System.currentTimeMillis() + unit.toMillis(wait);
        final StringBuilder lagging = new StringBuilder();
        while (System.currentTimeMillis() < deadline) {
            boolean allThere = true;
            lagging.setLength(0);
            for (int i = 0; i < nodeCount; i++) {
                if (!liveSlots.contains(i)) {
                    continue;
                }
                final long committed = nodes.get(i).getCommittedTermIndex().join().getIndex();
                if (committed < committedIndex) {
                    allThere = false;
                    lagging.append("node ").append(i).append(" committed ").append(committed).append(" ");
                }
            }
            if (allThere) {
                return;
            }
            if (System.currentTimeMillis() >= deadline) {
                break;
            }
            sleepMillis(POLL_MILLIS);
        }
        throw new AssertionError(message + " (lagging: " + lagging + ")");
    }

    // ---------------------------------------------------------------------------
    // Cluster state
    // ---------------------------------------------------------------------------

    public List<RaftNode> leaders() {
        final List<RaftNode> leaders = new ArrayList<>();
        for (int i = 0; i < nodeCount; i++) {
            final RaftNode node = nodes.get(i);
            if (liveSlots.contains(i) && NodeStates.LEADER.equals(node.getNodeState().join())) {
                leaders.add(node);
            }
        }
        return leaders;
    }

    public List<RaftNode> followers() {
        final List<RaftNode> followers = new ArrayList<>();
        for (int i = 0; i < nodeCount; i++) {
            final RaftNode node = nodes.get(i);
            if (liveSlots.contains(i) && NodeStates.FOLLOWER.equals(node.getNodeState().join())) {
                followers.add(node);
            }
        }
        return followers;
    }

    /**
     * Raft safety (the election-safety guarantee): at most one node may be in LEADER state
     * within any single term. Two leaders across different terms is legal (a partitioned
     * old leader not yet hearing the higher term); two leaders at one term is never legal --
     * a hard throw fails the caller on the very sample that sees it. (The {@code RaftNodeTest}
     * hardening rule, re-used here per {@code NETWORKING.md} 4.)
     */
    public void assertAtMostOneLeaderPerTerm() {
        final Map<Integer, List<String>> leadersByTerm = new TreeMap<>();
        for (int i = 0; i < nodeCount; i++) {
            final RaftNode node = nodes.get(i);
            if (liveSlots.contains(i) && NodeStates.LEADER.equals(node.getNodeState().join())) {
                leadersByTerm.computeIfAbsent(node.getCurrentTermIndex().join().getTerm(), term -> new ArrayList<>())
                        .add(node.getId());
            }
        }
        leadersByTerm.forEach((term, nodeIds) -> {
            if (nodeIds.size() > 1) {
                throw new AssertionError("Split brain: " + nodeIds.size() + " nodes are LEADER at term " + term
                        + " (" + nodeIds + ") -- at most one leader is allowed per term");
            }
        });
    }

    // ---------------------------------------------------------------------------
    // Cleanup
    // ---------------------------------------------------------------------------

    @Override
    public void close() {
        // Reverse construction order: facades (stop observing) first, then the nodes'
        // executors, then the sockets -- per node, highest index first.
        for (int i = nodeCount - 1; i >= 0; i--) {
            if (i < caches.size()) {
                closeQuietly(caches.get(i));
            }
            if (i < managers.size()) {
                closeQuietly(managers.get(i)); // stops the node(s); RaftManager does not join
            }
            if (i < middlewares.size()) {
                closeQuietly(middlewares.get(i)); // idempotent: server socket + channels
            }
        }
        LOGGER.info("StressCluster ({} nodes) closed", nodeCount);
    }

    private void closeQuietly() {
        close();
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception ex) {
            LOGGER.debug("StressCluster teardown of {} did not close cleanly", closeable, ex);
        }
    }

    private static void sleepMillis(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for cluster state", ex);
        }
    }
}
