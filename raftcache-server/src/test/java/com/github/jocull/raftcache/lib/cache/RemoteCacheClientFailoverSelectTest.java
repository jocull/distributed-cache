package com.github.jocull.raftcache.lib.cache;

import com.github.jocull.raftcache.lib.raft.NodeStates;
import com.github.jocull.raftcache.lib.raft.messages.StateRequest;
import com.github.jocull.raftcache.lib.raft.messages.StateResponse;
import com.github.jocull.raftcache.lib.raft.messages.TermIndex;
import com.github.jocull.raftcache.lib.topology.NodeAddress;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the AUTO-FAILOVER selection ({@link RemoteCacheClient#failover()}, the no-args
 * {@code FAILOVER} verb) against the scenario the committed D15 tests missed: the vantage split
 * (see {@code RemoteCacheClientTest#t12}) in which a member is DIALED under one host but
 * ADVERTISES itself under another (identity {@code 127.0.0.1:9102}, host-dial
 * {@code localhost:9102}).
 *
 * <p>The selection is probed over real sockets in the OOP suite, but those runs dialed every
 * member under the SAME string it advertised, so the reply map's keys (the dial targets) always
 * matched the self-reported identities and the defect stayed hidden. Here we feed the selection
 * the raw probe-reply map directly, so a peer whose advertised identity is absent from the map's
 * keys is reproduced deterministically, with no cluster to bring up.
 *
 * <p>The contract under test: the auto-select returns the DIAL TARGET of the most up-to-date
 * FOLLOWER (reachable, the form the follow-up {@code FailoverRequest} and LEADER poll are sent
 * to), and it must neither drop a peer nor {@code NullPointerException} when an advertised
 * identity differs from its dial key. The companion ordering guards (term-first, matched form,
 * no-follower) pin the rest of the selection's behavior.
 */
class RemoteCacheClientFailoverSelectTest {

    /**
     * Builds a probe reply whose self-reported identity is {@code advertisedAddr} — independent of
     * whatever key the caller stores it under in the reply map (the dial target). That gap is the
     * whole subject of the class under test.
     */
    private static StateResponse reply(String nodeId, String advertisedAddr, NodeStates state, int term, long index) {
        final TermIndex tail = new TermIndex(term, index);
        return new StateResponse(new StateRequest(), nodeId, new NodeAddress(advertisedAddr),
                state, term, tail, tail);
    }

    /**
     * THE discriminator — the vantage split, two FOLLOWERs. The dial keys are the {@code localhost}
     * form; the self-reported identifiers are the {@code 127.0.0.1} form. The pre-fix selection
     * did {@code isMoreUpToDate(reply, replies.get(best))} where {@code best} was a self-reported
     * address — a lookup that returns null (the advertised address is not a map key) — and NPE'd on
     * {@code current.getCurrentTermIndex()}. The fix compares the reply objects and returns the
     * DIAL key of the fresher FOLLOWER.
     */
    @Test
    void vantageSplit_selectsMostUpToDateFollowerByDialTarget_withoutNpe() {
        final NodeAddress dialLeader = new NodeAddress("localhost:9101");
        final NodeAddress dialFresher = new NodeAddress("localhost:9102"); // (2,5)
        final NodeAddress dialBehind = new NodeAddress("localhost:9103");  // (2,3)

        // Leader first, then the two FOLLOWERs: the second FOLLOWER drives the comparison path
        // (best != null), which is exactly where the pre-fix NPE lived.
        final Map<NodeAddress, StateResponse> replies = new LinkedHashMap<>();
        replies.put(dialLeader, reply("n1", "127.0.0.1:9101", NodeStates.LEADER, 2, 4));
        replies.put(dialFresher, reply("n2", "127.0.0.1:9102", NodeStates.FOLLOWER, 2, 5));
        replies.put(dialBehind, reply("n3", "127.0.0.1:9103", NodeStates.FOLLOWER, 2, 3));

        final NodeAddress picked = assertDoesNotThrow(
                () -> RemoteCacheClient.pickFailoverTarget(replies),
                "the vantage split must not NPE (the advertised identity is not a reply-map key)");
        assertEquals(dialFresher, picked,
                "the most up-to-date FOLLOWER is chosen by its DIAL target, not its advertised identity");
    }

    /** Regression: the common case — dial key equals the advertised identity — still selects correctly. */
    @Test
    void matchedForm_selectsMostUpToDateFollower() {
        final NodeAddress a = new NodeAddress("127.0.0.1:9101"); // (1,9)
        final NodeAddress b = new NodeAddress("127.0.0.1:9102"); // (2,1)
        final Map<NodeAddress, StateResponse> replies = new LinkedHashMap<>();
        replies.put(a, reply("n1", "127.0.0.1:9101", NodeStates.FOLLOWER, 1, 9));
        replies.put(b, reply("n2", "127.0.0.1:9102", NodeStates.FOLLOWER, 2, 1));
        assertEquals(b, RemoteCacheClient.pickFailoverTarget(replies),
                "a higher term wins (Raft §5.4, term-first)");
    }

    /** Term-first ordering: a higher term is more up-to-date even at a lower index. */
    @Test
    void termFirstOrdering_higherTermWinsOverIndex() {
        final NodeAddress lowTermHighIndex = new NodeAddress("127.0.0.1:9101"); // (1,100)
        final NodeAddress highTermLowIndex = new NodeAddress("127.0.0.1:9102"); // (3,1)
        final Map<NodeAddress, StateResponse> replies = new LinkedHashMap<>();
        replies.put(lowTermHighIndex, reply("n1", "127.0.0.1:9101", NodeStates.FOLLOWER, 1, 100));
        replies.put(highTermLowIndex, reply("n2", "127.0.0.1:9102", NodeStates.FOLLOWER, 3, 1));
        assertEquals(highTermLowIndex, RemoteCacheClient.pickFailoverTarget(replies),
                "a higher term is more up-to-date even at a lower index");
    }

    /** Same-term tie-break on index: the higher index wins. */
    @Test
    void sameTerm_orderingHigherIndexWins() {
        final NodeAddress lowIndex = new NodeAddress("127.0.0.1:9101"); // (2,3)
        final NodeAddress highIndex = new NodeAddress("127.0.0.1:9102"); // (2,7)
        final Map<NodeAddress, StateResponse> replies = new LinkedHashMap<>();
        replies.put(lowIndex, reply("n1", "127.0.0.1:9101", NodeStates.FOLLOWER, 2, 3));
        replies.put(highIndex, reply("n2", "127.0.0.1:9102", NodeStates.FOLLOWER, 2, 7));
        assertEquals(highIndex, RemoteCacheClient.pickFailoverTarget(replies),
                "at equal term the higher log index wins");
    }

    /** No FOLLOWER answered (leader + candidate only): a typed, retryable NoLeaderException, not a crash. */
    @Test
    void noFollowerOnlyLeaderAndCandidate_isTypedNoLeader() {
        final Map<NodeAddress, StateResponse> replies = new LinkedHashMap<>();
        replies.put(new NodeAddress("127.0.0.1:9101"), reply("n1", "127.0.0.1:9101", NodeStates.LEADER, 2, 4));
        replies.put(new NodeAddress("127.0.0.1:9102"), reply("n2", "127.0.0.1:9102", NodeStates.CANDIDATE, 2, 4));

        final NoLeaderException noFollower =
                assertThrows(NoLeaderException.class, () -> RemoteCacheClient.pickFailoverTarget(replies));
        assertTrue(noFollower.getMessage().contains("No follower to fail over to"),
                "the typed error must name the condition: " + noFollower.getMessage());
        assertTrue(noFollower.getMessage().contains("9101") && noFollower.getMessage().contains("9102"),
                "the error must report which replies were seen: " + noFollower.getMessage());
    }
}
