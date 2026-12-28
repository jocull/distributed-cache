package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.topology.InMemoryTopologyDiscovery;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import com.github.jocull.raftcache.lib.raft.middleware.PassThruMiddleware;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Default band 600–900 ms; configured honoured, invalid ignored. */
class ElectionTimeoutRangeTest {

    private static RaftNodeImpl newNode(PassThruMiddleware middleware, RaftManager raftManager) {
        return (RaftNodeImpl) raftManager.newNode("node", new NodeAddress("node-addr"));
    }

    @Test
    void defaultBandIs600To900() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newNode(middleware, raftManager);
            assertEquals(600, node.electionTimeoutMinMs());
            assertEquals(900, node.electionTimeoutMaxMs());
            for (int i = 0; i < 200; i++) {
                final int draw = node.nextElectionTimeoutMs();
                assertTrue(draw >= 600 && draw <= 900, "draw " + draw + " outside the default band");
            }
        }
    }

    @Test
    void oldBandCanBeRestoredViaFlags() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newNode(middleware, raftManager);
            node.setElectionTimeoutRange(150, 300);
            assertEquals(150, node.electionTimeoutMinMs());
            assertEquals(300, node.electionTimeoutMaxMs());
            for (int i = 0; i < 200; i++) {
                final int draw = node.nextElectionTimeoutMs();
                assertTrue(draw >= 150 && draw <= 300, "draw " + draw + " outside the restored band");
            }
        }
    }

    @Test
    void configuredBandIsHonoured() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newNode(middleware, raftManager);
            node.setElectionTimeoutRange(600, 900);
            assertEquals(600, node.electionTimeoutMinMs());
            assertEquals(900, node.electionTimeoutMaxMs());
            final java.util.Set<Integer> draws = new java.util.HashSet<>();
            for (int i = 0; i < 200; i++) {
                final int draw = node.nextElectionTimeoutMs();
                assertTrue(draw >= 600 && draw <= 900, "draw " + draw + " outside the configured band");
                draws.add(draw);
            }
            assertTrue(draws.size() > 1, "the band must randomize, not pin one value");
        }
    }

    @Test
    void invalidBandIsIgnored() {
        try (final PassThruMiddleware middleware = new PassThruMiddleware();
             final RaftManager raftManager = new RaftManager(new InMemoryTopologyDiscovery(), middleware)) {
            final RaftNodeImpl node = newNode(middleware, raftManager);
            node.setElectionTimeoutRange(900, 600); // max <= min
            node.setElectionTimeoutRange(0, 900); // min < 1
            node.setElectionTimeoutRange(600, 600); // empty span
            assertEquals(600, node.electionTimeoutMinMs());
            assertEquals(900, node.electionTimeoutMaxMs());
            for (int i = 0; i < 50; i++) {
                final int draw = node.nextElectionTimeoutMs();
                assertTrue(draw >= 600 && draw <= 900, "draw " + draw + " outside the default band");
            }
        }
    }
}
