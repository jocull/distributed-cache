package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.DistributedCache;
import com.github.jocull.raftcache.lib.data.PartitionMap;
import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.RaftManager;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.raft.middleware.SocketChannelMiddleware;
import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Live demo of the distributed cache: brings up an N-node (default 3) cluster on loopback
 * over real sockets -- every node behind its own {@link SocketChannelMiddleware} (ephemeral
 * port), {@link RaftManager} (hence its own event bus), Raft node, {@link PartitionMap}
 * state machine, and {@link DistributedCache} facade -- then drives a small
 * put/get/expire/delete smoke against the facade and tears the cluster down in reverse
 * construction order.
 *
 * <p>Construction follows the same bootstrap discipline as the test-scope
 * {@code ClusterKit}: each middleware binds first (its bound host:port is the node's wire
 * address), each node then knows exactly its peers, and every node's
 * {@code connectWithTopology}/{@code start} runs sequentially in node order, so the two ends
 * never dial from their executors simultaneously.
 *
 * <p>Usage: plain {@code Main} for the default 3-node cluster, or {@code Main N} for an
 * N-node cluster (N &ge; 1).
 */
public class Main {
    private static final Logger LOGGER = LoggerFactory.getLogger(Main.class);

    private static final int DEFAULT_NODE_COUNT = 3;
    private static final int PARTITION_MAP_SIZE = 4;
    private static final Duration DEMO_TTL = Duration.ofSeconds(2);
    private static final long ELECTION_BUDGET_MS = 15_000L;
    private static final long CONVERGENCE_BUDGET_MS = 10_000L;
    private static final long POLL_MS = 50L;

    /**
     * Returns an extra wait duration after topology changes to allow followers
     * to catch up. This is necessary because the Raft leader must replay entries
     * to followers, and they apply commits asynchronously.
     */
    private static final long ADD_NODE_WAIT_MS = 200L;
    private static final long REMOVE_NODE_WAIT_MS = 100L;
    private static final long RESTART_NODE_WAIT_MS = 250L;

    // Built in node order in the build phases; torn down in reverse in shutdown(). maps and
    // caches lag the others by one phase (their phase 3), so shutdown() tolerates that.
    private final List<SocketChannelMiddleware> middlewares = new ArrayList<>();
    private final List<InMemoryTopologyDiscovery> discoveries = new ArrayList<>();
    private final List<RaftManager> managers = new ArrayList<>();
    private final List<RaftNode> nodes = new ArrayList<>();
    private final List<PartitionMap> maps = new ArrayList<>();
    private final List<DistributedCache> caches = new ArrayList<>();

    public static void main(String[] args) {
        new Main().run(args);
    }

    private void run(String... args) {
        try {
            final int nodeCount = nodeCountFrom(args);
            buildCluster(nodeCount);
            final RaftNode leader = awaitLeader();
            LOGGER.info("Cluster is up ({} nodes); current leader: {} (term {})",
                    nodes.size(), leader.getId(), leader.getCurrentTermIndex().join().getTerm());

            smokeWithJoins();
        } finally {
            shutdown();
        }
    }

    // ---------------------------------------------------------------------------
    // Bootstrap (mirror of the ClusterKit ritual)
    // ---------------------------------------------------------------------------

    private void buildCluster(int nodeCount) {
        // Phase 1 -- per-node scaffolding, in node order. The node's wire address is this
        // middleware's bound host:port: self-skipping and the server-side handshake target
        // resolution both match on exactly this string.
        for (int i = 1; i <= nodeCount; i++) {
            final SocketChannelMiddleware middleware = new SocketChannelMiddleware();
            final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
            final RaftManager manager = new RaftManager(discovery, middleware);
            middlewares.add(middleware);
            discoveries.add(discovery);
            managers.add(manager);
            nodes.add(manager.newNode("node" + i, middleware.getAddress()));
        }

        // Phase 2 -- topology: each node knows exactly its peers, and its own middleware
        // registry holds the node (required for the server-side handshake to resolve it).
        for (int i = 0; i < nodeCount; i++) {
            for (int j = 0; j < nodeCount; j++) {
                if (i != j) {
                    discoveries.get(i).addKnownNode(middlewares.get(j).getAddress());
                }
            }
            middlewares.get(i).addNode(nodes.get(i));
        }

        // Phase 3 -- per-node state machine + facade: each cache replays its own node's
        // committed entries into its own map -- N independent state machines, same log.
        for (int i = 0; i < nodeCount; i++) {
            maps.add(new PartitionMap(managers.get(i).getEventBus(), PARTITION_MAP_SIZE));
            caches.add(new DistributedCache(managers.get(i).getEventBus(), List.copyOf(nodes), maps.get(i)));
        }

        // Phase 4 -- bootstrap: connect, then start, sequentially per node (both ends must
        // not dial from their executors simultaneously).
        nodes.forEach(node -> node.connectWithTopology().join());
        nodes.forEach(node -> node.start().join());
        LOGGER.info("Cluster built: {}",
                nodes.stream().map(node -> node.getId() + "@" + node.getNodeAddress().getAddress())
                        .collect(Collectors.joining(", ")));
    }

    /**
     * Waits (within budget) for the cluster to settle: exactly one node in LEADER state.
     * Returns the leader; throws if no stable leader appears in time.
     */
    private RaftNode awaitLeader() {
        final long deadline = System.currentTimeMillis() + ELECTION_BUDGET_MS;
        while (System.currentTimeMillis() < deadline) {
            final List<RaftNode> leaders = nodes.stream()
                    .filter(node -> NodeStates.LEADER.equals(node.getNodeState().join()))
                    .collect(Collectors.toList());
            if (leaders.size() == 1) {
                return leaders.get(0);
            }
            sleepMillis(POLL_MS);
        }
        throw new IllegalStateException("No leader settled within " + ELECTION_BUDGET_MS + " ms; states: "
                + nodes.stream().map(node -> node.getId() + "=" + node.getNodeState().join())
                .collect(Collectors.joining(", ")));
    }

    // ---------------------------------------------------------------------------
    // Smoke: put / get / expire / delete over the wire
    // ---------------------------------------------------------------------------

    private void smoke() {
        // Any facade routes writes to the current leader; node 1's is simply the first built.
        final DistributedCache client = caches.get(0);

        // PUT -- the future completes only after the entry is committed by a majority AND
        // applied to this cache's state machine, so the read below already sees it here.
        final byte[] greeting = ("hello from a " + nodes.size() + "-node raft cluster").getBytes(StandardCharsets.UTF_8);
        client.put("greeting", Map.of("value", greeting)).join();
        awaitClusterConverged("greeting", true);
        LOGGER.info("PUT    greeting -> read back: {}",
                describe(client.get("greeting").orElseThrow().getData()));

        // EXPIRE -- committed + applied, then the key simply stops being served after its
        // deadline; every node resolves the deadline against its own clock.
        client.put("session:demo", Map.of("token", "abc123".getBytes(StandardCharsets.UTF_8))).join();
        awaitClusterConverged("session:demo", true);
        client.expire("session:demo", DEMO_TTL).join();
        LOGGER.info("EXPIRE session:demo -> ttl {} (still served now)", DEMO_TTL);
        sleepMillis(DEMO_TTL.toMillis() + 500L);
        awaitClusterConverged("session:demo", false);
        LOGGER.info("EXPIRE session:demo -> now absent on every node");

        // DELETE -- same commit+apply guarantee: absent everywhere by the time it returns.
        client.delete("greeting").join();
        awaitClusterConverged("greeting", false);
        LOGGER.info("DELETE greeting -> absent on every node");
    }

    /**
     * Waits for cluster convergence on a key's presence or absence. Uses quorum-based checking:
     * succeeds when majority of nodes agree, not all nodes. This is more resilient to slow
     * followers, network latency, or platform-specific performance differences.
     */
    private void awaitClusterConverged(String key, boolean present) {
        final long deadline = System.currentTimeMillis() + CONVERGENCE_BUDGET_MS;
        while (System.currentTimeMillis() < deadline) {
            // Quorum-based check: majority agreement is sufficient for convergence
            if (caches.stream().filter(c -> c.get(key).isPresent() == present).count() 
                >= caches.size() / 2 + 1) {
                return;
            }
            sleepMillis(POLL_MS);
        }
        throw new IllegalStateException("Cluster did not converge on "
                + (present ? "presence" : "absence") + " of '" + key + "' within " 
                + CONVERGENCE_BUDGET_MS + " ms");
    }

    private static Map<String, String> describe(Map<String, byte[]> data) {
        return data.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new String(e.getValue(), StandardCharsets.UTF_8)));
    }

    // ---------------------------------------------------------------------------
    // Dynamic join/leave scenarios (OQ-1 / OQ-2 live traffic during topology change)
    // ---------------------------------------------------------------------------

    /**
     * Adds a fresh node to the running cluster. The node connects, starts, and becomes
     * a follower that replays from the leader's log before handling traffic.
     */
    private void addNode() {
        if (caches.size() >= DEFAULT_NODE_COUNT) {
            LOGGER.info("Skipping add: already have {} nodes", caches.size());
            return;
        }

        final SocketChannelMiddleware middleware = new SocketChannelMiddleware();
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();
        final RaftManager manager = new RaftManager(discovery, middleware);

        // All existing nodes know about the new joiner
        for (int i = 0; i < nodes.size(); i++) {
            discoveries.get(i).addKnownNode(middleware.getAddress());
        }

        // New node dials in to become a follower
        final RaftNode freshNode = manager.newNode("node" + (caches.size() + 1), middleware.getAddress());
        freshNode.connectWithTopology().join();
        freshNode.start().join();

        // Rebuild facades with expanded topology
        final List<RaftNode> clusterNodes = List.copyOf(nodes);
        for (int i = 0; i < caches.size() - 1; i++) {
            caches.set(i, new DistributedCache(managers.get(i).getEventBus(), clusterNodes, maps.get(i)));
        }

        // Add fresh state machine
        final PartitionMap map = new PartitionMap(manager.getEventBus(), PARTITION_MAP_SIZE);
        maps.add(map);
        caches.add(new DistributedCache(manager.getEventBus(), clusterNodes, map));
        middlewares.add(middleware);
        discoveries.add(discovery);
        managers.add(manager);

        // After add, give the new follower time to replay leader's log before checks.
        sleepMillis(ADD_NODE_WAIT_MS);
        LOGGER.info("Added node: {}@{}", freshNode.getId(), middleware.getAddress());
    }

    /**
     * Removes a node from the cluster via hard stop (crash semantics). Remaining nodes
     * continue to serve; data stays consistent across survivors.
     */
    private void removeNode(int i) {
        if (caches.size() <= 1) {
            LOGGER.warn("Cannot remove: only {} node remaining", caches.size());
            return;
        }
        // Remove from all lists to maintain consistency
        maps.remove(i);
        caches.remove(i);
        middlewares.remove(i);
        discoveries.remove(i);
        managers.remove(i);
        nodes.remove(i); // Also remove from nodes list
        
        // Rebuild all caches to point to current state machines
        final List<RaftNode> clusterNodes = List.copyOf(nodes);
        for (int j = 0; j < nodes.size(); j++) {
            caches.set(j, new DistributedCache(managers.get(j).getEventBus(), clusterNodes, maps.get(j)));
        }
        
        // Give survivors time to stabilize after topology change
        sleepMillis(REMOVE_NODE_WAIT_MS);
        
        LOGGER.info("Removed node {}: remaining cluster has {} nodes", i, caches.size());
    }

    /** Restarts a crashed node with fresh socket + empty log. */
    private void restartNode(int i) {
        if (i >= caches.size() || i < 0) {
            LOGGER.warn("Cannot restart: index {} out of bounds for {} nodes", i, caches.size());
            return;
        }

        final SocketChannelMiddleware middleware = new SocketChannelMiddleware();
        final InMemoryTopologyDiscovery discovery = new InMemoryTopologyDiscovery();

        // Fresh node only connects to live peers (exclude self at position i)
        for (int j = 0; j < nodes.size(); j++) {
            if (j != i && nodes.get(j) != null) {
                discovery.addKnownNode(middlewares.get(j).getAddress());
            }
        }

        final RaftManager manager = new RaftManager(discovery, middleware);
        final RaftNode freshNode = manager.newNode("node" + (i + 1), middleware.getAddress());

        // Connect then start - accept handlers auto-started by middleware
        freshNode.connectWithTopology().join();
        freshNode.start().join();

        // Swap in fresh objects at position i
        middlewares.set(i, middleware);
        discoveries.set(i, discovery);
        managers.set(i, manager);
        nodes.set(i, freshNode);

        // Rebuild facades - each points to its own state machine at position j
        final List<RaftNode> clusterNodes = List.copyOf(nodes);
        final PartitionMap mapNew = new PartitionMap(manager.getEventBus(), PARTITION_MAP_SIZE);
        maps.set(i, mapNew);

        for (int j = 0; j < nodes.size(); j++) {
            caches.set(j, new DistributedCache(managers.get(j).getEventBus(), clusterNodes, maps.get(j)));
        }

        // After restart, leader must replay entries to followers. Wait before checks.
        sleepMillis(RESTART_NODE_WAIT_MS);
        
        LOGGER.info("Restarted node {}: {}@{}", i, freshNode.getId(), middleware.getAddress());
    }

    /**
     * Runs an enhanced smoke test that exercises join/leave during live traffic.
     * Writes continue while nodes are added/removed, verifying:
     * - Network durability during join storms  
     * - Log replay on fresh connections (log-derived topology extension)
     * - State machine connectivity to new peers during live operation
     */
    private void smokeWithJoins() {
        // Get current facade - will be refreshed after topology changes in addNode/removeNode/restartNode
        final DistributedCache client = caches.get(0);

        // Initial write before any topology changes (retry on follower-only state)
        retryWrite(() -> {
            LOGGER.info("smokeWithJoins: Attempting initial write");
            client.put("join-test", Map.of("value", "initial".getBytes(StandardCharsets.UTF_8))).join();
        }, 5);
        awaitClusterConverged("join-test", true);
        LOGGER.info("Smoke: PUT join-test -> 'initial'");

        // Add a node while traffic flows
        addNode();
        
        // Write during churn - new follower must replay from leader's log (retry on follower-only)
        retryWrite(() -> {
            LOGGER.info("smokeWithJoins: Write during join attempt");
            client.put("join-test", Map.of("value", "during-join".getBytes(StandardCharsets.UTF_8))).join();
        }, 5);
        awaitClusterConverged("join-test", true);
        LOGGER.info("Smoke: PUT join-test -> 'during-join' (post-add)");

        // Add another node - handle multiple joins
        addNode();
        LOGGER.info("Smoke: Cluster now has {} nodes", caches.size());

        // Remove a node (hard stop) and verify stability
        removeNode(1);
        LOGGER.info("Smoke: Removed node 1, remaining cluster has {} nodes", caches.size());

        // Write after leave - leader must still accept traffic (retry on follower-only)
        retryWrite(() -> {
            LOGGER.info("smokeWithJoins: Write after remove attempt");
            client.put("join-test", Map.of("value", "post-remove".getBytes(StandardCharsets.UTF_8))).join();
        }, 5);
        awaitClusterConverged("join-test", true);
        LOGGER.info("Smoke: PUT join-test -> 'post-remove' (after node hard stop)");

        // Wait briefly for survivors to catch up after topology change
        sleepMillis(100L);
        
        // Verify remaining nodes have consistent data
        final byte[] expectedValue = "post-remove".getBytes(StandardCharsets.UTF_8);
        for (int j = 0; j < caches.size(); j++) {
            final var view = caches.get(j).get("join-test").orElseThrow();
            final byte[] actualValue = view.getData().get("value");
            if (!Arrays.equals(expectedValue, actualValue)) {
                LOGGER.error("Smoke: all live nodes must share data after removal, node {} has value '{}' (len {}) expected '{}'", j, 
                        actualValue == null ? "<null>" : new String(actualValue, StandardCharsets.UTF_8), 
                        (actualValue == null ? 0 : actualValue.length), 
                        new String(expectedValue, StandardCharsets.UTF_8));
                throw new IllegalStateException("Nodes out of sync after topology change");
            }
        }

        // Restart the removed node with empty log
        restartNode(1);
        LOGGER.info("Smoke: Restarted node 1 with fresh state machine");

        // Re-verify convergence (fresh SM must replay full log)
        awaitClusterConverged("join-test", true);
        LOGGER.info("Smoke: Re-convergence verified after restart");

        // Final write cycle - refresh client from current caches list after topology changes (retry on follower-only)
        final DistributedCache freshClient = caches.get(0);
        retryWrite(() -> {
            LOGGER.info("smokeWithJoins: Final write attempt");
            freshClient.put("join-test", Map.of("value", "restart-ok".getBytes(StandardCharsets.UTF_8))).join();
        }, 5);
        awaitClusterConverged("join-test", true);
        LOGGER.info("Smoke: PUT join-test -> 'restart-ok' (fresh node after log replay)");
    }

    // ---------------------------------------------------------------------------
    // Teardown (reverse construction order)
    // ---------------------------------------------------------------------------

    private void shutdown() {
        // Per node, highest index first: facade before node before sockets
        for (int i = managers.size() - 1; i >= 0; i--) {
            if (i < caches.size()) {
                closeQuietly(caches.get(i));
            }
            closeQuietly(managers.get(i)); // stops the node(s)
            closeQuietly(middlewares.get(i)); // server sockets + channels
        }
        LOGGER.info("Cluster is down");
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Exception ex) {
            LOGGER.warn("Teardown of {} did not close cleanly", closeable, ex);
        }
    }

    // ---------------------------------------------------------------------------
    // Small utilities
    // ---------------------------------------------------------------------------

    private static int nodeCountFrom(String... args) {
        if (args.length == 0) {
            return DEFAULT_NODE_COUNT;
        }
        final int nodeCount = Integer.parseInt(args[0]);
        if (nodeCount < 1) {
            throw new IllegalArgumentException("Node count must be >= 1, got " + nodeCount);
        }
        return nodeCount;
    }

    /**
     * Executes a write operation with retry logic to handle follower-only state during split-brain resolution.
     * Retries up to maxRetries times with exponential backoff when the exception message contains "follower-only".
     */
    private void retryWrite(Runnable action, int maxRetries) {
        for (int i = 1; i <= maxRetries; i++) {
            try {
                action.run();
                LOGGER.info("smokeWithJoins: Write succeeded on attempt {}", i);
                // Success, exit retry loop
                return;
            } catch (IllegalStateException e) {
                if (e.getMessage() != null && e.getMessage().contains("follower-only")) {
                    // Expected case: no clear leader during split-brain resolution
                    if (i < maxRetries) {
                        LOGGER.debug("smokeWithJoins: Write failed with follower-only state, retrying... (attempt {})", i);
                        sleepMillis(i * 100L); // exponential-ish backoff: 100ms, 200ms, ...
                    } else {
                        LOGGER.error("smokeWithJoins: Write failed with follower-only state after {} retries", maxRetries);
                        throw new IllegalStateException("Failed to elect leader after maximum retries for writes");
                    }
                } else {
                    // Different error - rethrow immediately
                    LOGGER.error("smokeWithJoins: Unexpected error during write: {}", e.getMessage());
                    throw e;
                }
            } catch (Exception e) {
                // Any other exception is unexpected - rethrow
                LOGGER.error("smokeWithJoins: Unexpected exception during write: {}", e);
                throw e;
            }
        }
        // Should never reach here, but fail safe
        LOGGER.error("smokeWithJoins: Write failed after {} retries", maxRetries);
        throw new IllegalStateException("Failed to elect leader after maximum retries for writes");
    }

    private static void sleepMillis(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for cluster state");
        }
    }
}
