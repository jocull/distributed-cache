package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.communication.KeyDataReadInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.raft.RaftLog;
import com.github.jocull.raftcache.lib.raft.TermIndex;
import com.github.jocull.raftcache.lib.raft.events.LogsCommitted;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * G8 (APPLIED-STATE CONSISTENCY) — the in-process discriminator for the residual
 * HOLLOW-NODE STALE READ (defect #6 residual; run-4 wounds at keys 83/84/98,
 * {@code design/KNOWN-ISSUE-RESIDUAL-HOLLOW-NODE.md}).
 *
 * <p>The invariant under test ({@code design/G8-APPLIED-STATE-CONSISTENCY-SPEC.md} §2):
 *
 * <blockquote><b>(I-APPLY)</b> On every node, at all times:
 * {@code hasAppliedWriteToken(T) ⇒ the data reflects the effect of the write whose
 * idempotency token is T}. Equivalently,
 * <b>(I-SUPPRESS)</b> {@code applyLog} may skip a write entry W (token T) <b>iff</b>
 * {@code getData(key(W))} already reflects W's effect. Otherwise it <b>must</b> apply W.</blockquote>
 *
 * <p>These tests construct the violating state in-process — token present, data absent —
 * the exact shape of the 3 run-4 wounds, and assert the suppressed re-apply is not served
 * stale. They reproduce the wound without a cluster (no nemesis, no gate, no checker —
 * all untouched) and are RED pre-fix, GREEN post-fix.
 *
 * <p>Liveness (spec §1 hard constraints, no §8.6 watermark shape): a sound suppression is a
 * NO-OP, not a persistent refusal — the applied position advances past it and legitimate
 * progress (a subsequent write, a fresh node's catch-up) is never blocked. The
 * raft-level voter pins live in {@code RaftNodeBehaviorCommittedVoteRuleTest} and must
 * stay GREEN alongside this suite.
 */
public class G8AppliedStateConsistencyTest {

    /** A self-contained state-machine pair (map + bridge) on a fresh bus. */
    private static final class SM {
        final EventBus mapEventBus = new EventBus();
        final PartitionMap map = new PartitionMap(mapEventBus, 4);
        final EventBus nodeEventBus = new EventBus();
        final StateMachineBridge bridge = new StateMachineBridge(nodeEventBus, map);

        void commit(RaftLog<?>... logs) {
            nodeEventBus.publish(new LogsCommitted(List.of(logs)));
        }
    }

    /** A token-tagged put (the 3-arg carrier the dedup guard reads). */
    private static KeyDataInput input(String key, String value, String token) {
        return new KeyDataInput(key, Map.of("value", value.getBytes(StandardCharsets.UTF_8)), token);
    }

    /** The key's current "value" field, if present. */
    private static Optional<String> value(PartitionMap map, String key) {
        return map.getData(key).map(out -> new String(out.getData().get("value"), StandardCharsets.UTF_8));
    }

    /** The "value" field of a pinned served value (a read entry's captured state). */
    private static String valueOf(KeyDataOutput output) {
        return output == null ? null : new String(output.getData().get("value"), StandardCharsets.UTF_8);
    }

    @Test
    void applyAdoptInterleave_woundState_retryIsNotServedStale() {
        // H1 (spec §3), its post-state, constructed deterministically: B's in-flight
        // apply lost its DATA to a concurrent adopt of a behind payload, but B's TOKEN
        // stayed recorded. The result is the run-4 wound shape: token present, data
        // absent. (The interleaving itself is a race; its post-state is not, and it is
        // the state the suppression guard must see.)
        final SM s = new SM();
        s.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "old", "token-A")));
        s.commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "new", "token-B")));
        assertEquals("new", value(s.map, "key1").orElseThrow(), "setup: B applied");

        // The interleaving's post-state: the data regressed to pre-B (the behind payload
        // the concurrent adopt installed), the token set still carries B.
        s.map.restore(Map.of("key1", new DataVersion(Map.of("value", "old".getBytes(StandardCharsets.UTF_8)), 1L)));
        // Wound sanity — (I-APPLY) is violated: B is recorded, its effect is not in the data.
        assertTrue(s.map.getAppliedWriteTokens().contains("token-B"), "wound setup: token B is recorded");
        assertEquals("old", value(s.map, "key1").orElseThrow(), "wound setup: the data does not reflect B");

        // A retry of the OLDER token (A) arrives first: A was superseded by B, so it must
        // stay a no-op even in the wound state (re-applying an older effect would break
        // the ordering — the 23:34 RED shape, BUG-2).
        s.commit(new RaftLog<>(new TermIndex(2, 3), input("key1", "old", "token-A")));

        // B's retry arrives as a higher-index entry (the leader re-appended it after
        // losing the ack). (I-SUPPRESS): the suppression is sound ONLY if the data
        // reflects B's effect — here it does not, so the retry must heal the state, and
        // the read pinned after it must serve B's effect, not the pre-B value.
        final KeyDataReadInput read = new KeyDataReadInput("key1");
        s.commit(new RaftLog<>(new TermIndex(2, 4), input("key1", "new", "token-B")));
        s.commit(new RaftLog<>(new TermIndex(2, 5), read));

        assertEquals("new", valueOf(read.getServedValue()),
                "A retry over a wound state must not be suppressed stale (I-SUPPRESS)");
        assertEquals(5L, s.bridge.getLastAppliedIndex(),
                "The retries and the read are committed — the applied position must advance");
    }

    @Test
    void adoptOfBehindSnapshot_tokenNotReflectedInData_retryIsNotServedStale() {
        // H2/H3 (spec §3), the adopt path: the payload's token set CLAIMS a write whose
        // data the payload does not contain (a wound sender, or a capture behind the
        // applied state), and its boundary is PAST the original entry's index — the
        // original is compacted out of the adopter's log, so a retry is the only heal,
        // and the adopter must not suppress it.
        final SM origin = new SM();
        origin.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "old", "token-A")));
        origin.commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "new", "token-B")));

        // The violating payload: pre-B data, BOTH tokens, boundary 5 (past B's index 2).
        // A 3-component capture (data + boundary) that a wounded or behind sender holds.
        final Snapshot behind = new Snapshot(2, 5,
                Map.of("key1", new DataVersion(Map.of("value", "old".getBytes(StandardCharsets.UTF_8)), 1L)),
                Set.of("token-A", "token-B"));

        final SM adopter = new SM();
        adopter.bridge.adopt(behind);
        // Wound sanity — (I-APPLY) is violated on the adopter: B is carried, its effect is not.
        assertTrue(adopter.map.getAppliedWriteTokens().contains("token-B"), "wound setup: the adopter carries token B");
        assertEquals("old", value(adopter.map, "key1").orElseThrow(), "wound setup: the adopter's data does not reflect B");

        // B's retry arrives above the boundary (the only heal — the original at index 2
        // is below the boundary and compacted out of the adopter's log):
        final KeyDataReadInput read = new KeyDataReadInput("key1");
        adopter.commit(new RaftLog<>(new TermIndex(3, 6), input("key1", "new", "token-B")));
        adopter.commit(new RaftLog<>(new TermIndex(3, 7), read));

        assertEquals("new", valueOf(read.getServedValue()),
                "An adopter that carries the token but not the data must not suppress the retry (I-SUPPRESS)");
        assertEquals(7L, adopter.bridge.getLastAppliedIndex(),
                "The retry and the read are committed — the applied position must advance");
    }

    @Test
    void suppressionIsNotAPersistentRefusal_andLegitimateProgressIsNotBlocked() {
        // LIVENESS (spec §1/§7, no §8.6 shape): a SOUND suppression is a no-op, not a
        // refusal. The applied position advances past the suppressed entry, a
        // legitimate subsequent write (a fresh token) still applies, and a fresh node's
        // catch-up (adopt of a CONSISTENT snapshot + further progress) is never blocked.
        // This pin is GREEN pre-fix and post-fix: the G8 fix must add a HEAL, never a
        // persistent refusal.
        final SM s = new SM();
        s.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "old", "token-A")));
        s.commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "new", "token-B")));

        // A sound suppression: A's retry, but B (a later write) superseded A — the key
        // holds B's effect, so A's retry must stay a no-op (BUG-2, the 23:34 RED shape).
        s.commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "old", "token-A")));
        assertEquals("new", value(s.map, "key1").orElseThrow(),
                "A sound suppression must not revert the key past the intervening write");
        assertEquals(3L, s.bridge.getLastAppliedIndex(),
                "The suppressed entry is committed — the position must advance past it");

        // A legitimate subsequent write still applies — no persistent refusal:
        s.commit(new RaftLog<>(new TermIndex(1, 4), input("key1", "newer", "token-C")));
        assertEquals("newer", value(s.map, "key1").orElseThrow(),
                "A subsequent write must not be blocked by an earlier suppression");
        assertEquals(4L, s.bridge.getLastAppliedIndex());

        // And a fresh node's catch-up is not refused: it adopts the CONSISTENT state
        // (data reflects every carried token) and continues from where it left off.
        final Snapshot consistent = s.bridge.getSnapshot();
        final SM fresh = new SM();
        fresh.bridge.adopt(consistent);
        assertEquals("newer", value(fresh.map, "key1").orElseThrow(),
                "A legitimate catch-up must adopt the consistent state");
        assertEquals(4L, fresh.bridge.getLastAppliedIndex(),
                "The catch-up must land at the origin's applied position");
        fresh.commit(new RaftLog<>(new TermIndex(1, 5), input("key1", "latest", "token-D")));
        assertEquals("latest", value(fresh.map, "key1").orElseThrow(),
                "Progress after the catch-up must not be refused");
        assertEquals(5L, fresh.bridge.getLastAppliedIndex());
    }
}
