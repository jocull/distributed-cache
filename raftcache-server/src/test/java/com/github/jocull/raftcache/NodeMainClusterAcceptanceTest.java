package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.cache.RemoteCacheClient;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.raft.RaftNode;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Stage 2 (REMOTE-CLIENT-D §4): three {@link NodeMain} instances on fixed loopback ports
 * {@code 127.0.0.1:42901/42902/42903} (recorded constants, no port scanning), started
 * sequentially via the test-facing API; a REAL {@link RemoteCacheClient} bootstrapped on all
 * three addresses — the out-of-process-shaped client over an in-JVM cluster.
 *
 * <ol>
 *   <li>some node's {@code isLeader()} true within 15 s;</li>
 *   <li>full verb journey: put → get byte-equal → expire → poll to absent → delete;</li>
 *   <li>fail through the leader: {@code shutdown()} the leader instance (the same path an
 *       OS kill takes), a fresh leader settles within 15 s, and the SAME client's
 *       {@code put}/{@code get} still resolve — the attempt aimed at the dead cached leader
 *       burns one request budget and fails (the B4 client has no pre-write liveness probe;
 *       every verb failure is documented retryable, exactly the D4 one-shot exit-1-and-rerun
 *       contract), the retry re-discovers and lands on the fresh leader;</li>
 *   <li>rebind all three ports (SO_REUSEADDR re-verified) + one put/get smoke;
 *       {@code shutdown()} all.</li>
 * </ol>
 *
 * <p>Split-brain guard (an honest boundary, spec §2 D3): an isolated node is a working
 * 1-of-1 leader and would superficially pass put/get. Each acceptance step therefore also
 * requires every live node to see at least one peer in its topology — a full 3-way
 * convergence, not a lone self-quorum.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Timeout(180)
class NodeMainClusterAcceptanceTest {

    private static final String HOST = "127.0.0.1";
    private static final int[] PORTS = {42901, 42902, 42903};
    private static final long BUDGET_MS = 15_000L;
    private static final long POLL_MS = 50L;

    private final NodeMain[] cluster = new NodeMain[PORTS.length];
    private RemoteCacheClient client;

    // ---------------------------------------------------------------------------
    // (1) + (2) — three nodes up, a leader, and the full verb journey over the wire
    // ---------------------------------------------------------------------------

    @Order(1)
    @Test
    void threeNodesElectALeaderAndServeTheFullVerbJourney() {
        for (int i = 0; i < PORTS.length; i++) {
            cluster[i] = new NodeMain(configFor(i));
            cluster[i].start();
        }
        // 3 s request budget (vs the 10 s default): on loopback every live reply lands in
        // milliseconds, while a verb aimed at the dead cached leader in step (3) — the
        // documented, retryable failure — burns exactly one budget and fails. A short budget
        // keeps that burn cheap so the retry loop below stays well inside the 15 s step
        // deadline; the default-timeout client is exercised by the in-JVM B4 acceptance suite.
        client = new RemoteCacheClient(allAddresses(), Duration.ofSeconds(3L));

        // (1) some node's isLeader() true within 15 s.
        final NodeMain leader = awaitAnyLeader(
                "stage2-1: no leader settled within " + BUDGET_MS + " ms");
        assertNotNull(leader);

        // Split-brain guard: every live node must see at least one peer in its topology —
        // a lone 1-of-1 self-quorum would otherwise pass the put/get below.
        awaitAllLiveNodesSeeAPeer("stage2-1: some node never saw a peer — the cluster split");

        // (2) put → get byte-equal → expire → poll to absent → delete.
        final byte[] value = "stage-2 verb journey over real sockets".getBytes(StandardCharsets.UTF_8);
        client.put("stage2", Map.of("value", value)).join();
        final KeyDataOutput got = client.get("stage2").join().orElseThrow();
        assertArrayEquals(value, got.getData().get("value"), "stage2: same value bytes on read-back");

        client.expire("stage2", Duration.ofSeconds(2L)).join();
        awaitTrue(() -> client.get("stage2").join().isEmpty(),
                "stage2-2: the expired key is still being served after the deadline");
        assertFalse(client.get("stage2").join().isPresent(), "stage2-2: the expired key must be a miss");

        client.put("stage2-del", Map.of("value", value)).join();
        client.delete("stage2-del").join();
        assertFalse(client.get("stage2-del").join().isPresent(), "stage2-2: the deleted key must be a miss");
    }

    // ---------------------------------------------------------------------------
    // (3) — fail through the leader: shutdown() is the same path an OS kill takes
    // ---------------------------------------------------------------------------

    @Order(2)
    @Test
    void failsThroughTheLeaderAndTheSameClientRecovers() {
        final NodeMain oldLeader = awaitAnyLeader("stage2-3: no live leader before the failover");

        markDead(oldLeader); // it is no longer a "live node" — the helpers below skip null slots
        oldLeader.shutdown(); // the confirmed leader dies (reverse-order teardown, sockets closed)

        final NodeMain freshLeader = awaitAnyLeader(
                "stage2-3: the surviving nodes did not elect a fresh leader within " + BUDGET_MS + " ms");
        assertNotSame(oldLeader, freshLeader, "stage2-3: the dead instance cannot be the fresh leader");
        awaitAllLiveNodesSeeAPeer("stage2-3: the surviving pair did not converge after the failover");

        // The SAME client (bootstrapped on all three, including the dead one) still
        // resolves. The attempt aimed at the dead cached leader fails: the B4 client has no
        // pre-write liveness probe — send() swallows the dead channel's IO failure
        // (SocketChannelMiddleware.Connection#send) and the waiter burns the request budget
        // — and RemoteCacheClient documents every verb failure as retryable. That is the
        // D4 one-shot contract in miniature (a failed invocation is re-run). So the
        // recovery assertion retries the put until it resolves: the first attempt burns one
        // budget on the dead leader, the retry re-discovers and lands on the fresh leader.
        final byte[] value = "post-failover write".getBytes(StandardCharsets.UTF_8);
        awaitVerb(() -> client.put("after-kill", Map.of("value", value)),
                "stage2-3: the same client's put never resolved under the fresh leader");
        // The successful put confirmed a live leader (currentLeader is set by the write
        // path), so the read-back targets that leader directly and resolves in one hop.
        final KeyDataOutput got = client.get("after-kill").join().orElseThrow();
        assertArrayEquals(value, got.getData().get("value"), "stage2-3: read-back under the fresh leader");
    }

    // ---------------------------------------------------------------------------
    // (4) — rebind all three ports (SO_REUSEADDR) + one put/get smoke; shutdown all
    // ---------------------------------------------------------------------------

    @Order(3)
    @Test
    void rebindsAllThreePortsAndServesAPutGetSmoke() {
        // Free all three ports: the two survivors come down (the leader is already down).
        for (int i = 0; i < PORTS.length; i++) {
            if (cluster[i] != null) {
                cluster[i].shutdown();
                cluster[i] = null;
            }
        }
        client.close();
        client = null;

        // Rebind safety: even after shutdown() has returned, a dying node's accept loop
        // can still complete one last handshake (kernel close/accept race). That handshake
        // then fails on the already-terminated executor (B4: no handshake timeout), and
        // the dialer blocks forever on the missing ACK. Waiting until each port REFUSES a
        // fresh connection is the happens-before the rebind needs: after a refused probe
        // no listener remains on that port, so the fresh cluster's dials are either
        // refused (tolerated by phase 4 — the peer dials us in) or reach the fresh
        // listener, never a dying one.
        awaitPortsRefused();

        // Rebind the exact same three ports — the D1 setReuseAddress behavior re-verified
        // on a full cluster — with fresh instances.
        for (int i = 0; i < PORTS.length; i++) {
            cluster[i] = new NodeMain(configFor(i));
            cluster[i].start();
        }
        client = new RemoteCacheClient(allAddresses(), Duration.ofSeconds(3L));

        awaitAnyLeader("stage2-4: no leader after the port rebind");
        awaitAllLiveNodesSeeAPeer("stage2-4: the rebound cluster never converged");

        final byte[] value = "rebound".getBytes(StandardCharsets.UTF_8);
        client.put("rebound", Map.of("value", value)).join();
        final KeyDataOutput got = client.get("rebound").join().orElseThrow();
        assertArrayEquals(value, got.getData().get("value"), "stage2-4: put/get smoke on the rebound ports");
    }

    @AfterAll
    void teardown() {
        for (int i = 0; i < PORTS.length; i++) {
            if (cluster[i] != null) {
                cluster[i].shutdown();
                cluster[i] = null;
            }
        }
        if (client != null) {
            client.close();
            client = null;
        }
    }

    // ---------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------

    private static NodeConfig configFor(int i) {
        final List<NodeAddress> peers = new ArrayList<>();
        for (int j = 0; j < PORTS.length; j++) {
            if (j == i) {
                continue;
            }
            peers.add(new NodeAddress(HOST + ":" + PORTS[j]));
        }
        // Same package as NodeConfig: the package-private constructor is available. The
        // production path is parse(); the test needs the explicit peer list per node. The
        // advertised address defaults to the bind address — this test's vantage.
        return new NodeConfig(HOST, PORTS[i], new NodeAddress(HOST + ":" + PORTS[i]),
                peers, "node-" + PORTS[i]);
    }

    private static List<NodeAddress> allAddresses() {
        final List<NodeAddress> addresses = new ArrayList<>();
        for (int port : PORTS) {
            addresses.add(new NodeAddress(HOST + ":" + port));
        }
        return addresses;
    }

    private NodeMain awaitAnyLeader(String failureMessage) {
        final long deadline = System.currentTimeMillis() + BUDGET_MS;
        while (System.currentTimeMillis() < deadline) {
            for (NodeMain node : cluster) {
                if (node != null && node.isLeader()) {
                    return node;
                }
            }
            sleep(POLL_MS);
        }
        fail(failureMessage);
        return null;
    }

    /**
     * Removes a stopped instance from the test's live set. A {@code shutdown()} NodeMain
     * deliberately throws from {@code node()} (the spec contract), so the helpers below must
     * never touch it — nulling its slot keeps "live node" unambiguous.
     */
    private void markDead(NodeMain dead) {
        for (int i = 0; i < cluster.length; i++) {
            if (cluster[i] == dead) {
                cluster[i] = null;
            }
        }
    }

    /** Every live node sees at least one peer (self + ≥1) in its registered topology. */
    private void awaitAllLiveNodesSeeAPeer(String failureMessage) {
        awaitTrue(() -> {
            for (NodeMain node : cluster) {
                if (node == null) {
                    continue;
                }
                if (node.node().getKnownNodes().join().size() < 2) {
                    return false;
                }
            }
            return true;
        }, failureMessage);
    }

    /**
     * Waits until every one of {@link #PORTS} refuses a fresh TCP connection — i.e. no
     * listener (old or dying) is left on any of them. See the step-(4) comment for why
     * the rebind needs this observation rather than just {@code shutdown()} returning.
     */
    private void awaitPortsRefused() {
        awaitTrue(() -> {
            for (int port : PORTS) {
                if (!connectionRefused(port)) {
                    return false;
                }
            }
            return true;
        }, "stage2-4: " + Arrays.toString(PORTS)
                + " were still accepting connections after the old cluster shut down");
    }

    /**
     * True iff a fresh TCP connect to the port is refused (no listener). A successful
     * connect means a (dying) listener is still present: the probe is closed and the
     * port retried; any non-refusal IO oddity is treated conservatively as "still
     * present" as well.
     */
    private static boolean connectionRefused(int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(HOST, port), 500);
            return false;
        } catch (ConnectException e) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Runs {@code verb} until its future completes normally within the budget, retrying on
     * any failure. The retry is the honest recovery model for the B4 client contract: every
     * verb failure is documented retryable, and the one attempt aimed at the just-killed
     * leader is <em>expected</em> to burn its request budget (step 3's comment).
     */
    private void awaitVerb(Supplier<CompletableFuture<?>> verb, String failureMessage) {
        final long deadline = System.currentTimeMillis() + BUDGET_MS;
        RuntimeException last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                verb.get().join();
                return;
            } catch (RuntimeException e) {
                last = e;
                sleep(POLL_MS);
            }
        }
        fail(failureMessage + " (last attempt failed: " + last + ")");
    }

    private static void awaitTrue(BooleanSupplier condition, String failureMessage) {
        final long deadline = System.currentTimeMillis() + BUDGET_MS;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(POLL_MS);
        }
        fail(failureMessage);
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for the cluster", e);
        }
    }
}
