package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.MutableClock;
import com.github.jocull.raftcache.lib.communication.KeyDataDeleteInput;
import com.github.jocull.raftcache.lib.communication.KeyDataExpireInput;
import com.github.jocull.raftcache.lib.communication.KeyDataPersistInput;
import com.github.jocull.raftcache.lib.communication.KeyDataFlushInput;
import com.github.jocull.raftcache.lib.communication.KeyDataInput;
import com.github.jocull.raftcache.lib.communication.KeyDataOutput;
import com.github.jocull.raftcache.lib.communication.KeyDataReadInput;
import com.github.jocull.raftcache.lib.event.EventBus;
import com.github.jocull.raftcache.lib.event.events.SetDataEvent;
import com.github.jocull.raftcache.lib.raft.RaftLog;
import com.github.jocull.raftcache.lib.raft.TermIndex;
import com.github.jocull.raftcache.lib.raft.events.LogsCommitted;
import com.github.jocull.raftcache.lib.raft.events.SnapshotInstalled;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class StateMachineBridgeTest {
    private EventBus nodeEventBus;
    private PartitionMap partitionMap;
    private StateMachineBridge bridge;

    @BeforeEach
    void setUp() {
        // The PartitionMap's own event bus is unrelated to the node bus the bridge watches
        partitionMap = new PartitionMap(new EventBus(), 4);
        nodeEventBus = new EventBus();
        bridge = new StateMachineBridge(nodeEventBus, partitionMap);
    }

    private KeyDataInput input(String key, String value) {
        return new KeyDataInput(key, Map.of("value", value.getBytes(StandardCharsets.UTF_8)));
    }

    private void commit(RaftLog<?>... logs) {
        nodeEventBus.publish(new LogsCommitted(List.of(logs)));
    }

    @Test
    void testKeyDataInputIsAppliedToThePartitionMap() {
        final KeyDataInput data = input("key1", "value1");
        commit(new RaftLog<>(new TermIndex(1, 1), data));

        final Optional<KeyDataOutput> output = partitionMap.getData("key1");
        assertTrue(output.isPresent(), "Expected key1 to be present after its log was committed");
        assertEquals("key1", output.get().getKey());
        assertArrayEquals("value1".getBytes(StandardCharsets.UTF_8), output.get().getData().get("value"));
        assertEquals(1L, bridge.getLastAppliedIndex());
    }

    @Test
    void testKeyDataDeleteInputRemovesTheEntry() {
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        assertTrue(partitionMap.getData("key1").isPresent(), "Setup: key1 should be present");

        commit(new RaftLog<>(new TermIndex(1, 2), new KeyDataDeleteInput("key1")));

        assertTrue(partitionMap.getData("key1").isEmpty(), "key1 should be gone after the delete entry was committed");
        assertEquals(2L, bridge.getLastAppliedIndex());
    }

    @Test
    void testDeleteOfAbsentKeyIsANoOp() {
        // Deleting a key that was never written must not fail and must not block later entries
        commit(new RaftLog<>(new TermIndex(1, 1), new KeyDataDeleteInput("never-written")));
        commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "value1")));

        assertTrue(partitionMap.getData("never-written").isEmpty());
        assertTrue(partitionMap.getData("key1").isPresent(), "Data entries after an absent-key delete should still be applied");
        assertEquals(2L, bridge.getLastAppliedIndex());
    }

    @Test
    void testDeleteThenReputAppliesInOrder() {
        // put -> delete -> put must replay to "present, latest value" (idempotent under re-delivery)
        final List<RaftLog<?>> batch = List.of(
                new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")),
                new RaftLog<>(new TermIndex(1, 2), new KeyDataDeleteInput("key1")),
                new RaftLog<>(new TermIndex(1, 3), input("key1", "v2")));
        commit(batch.toArray(new RaftLog[0]));
        final long version = partitionMap.getData("key1").get().getVersion();

        // Re-delivering the whole batch (shared in-process bus) must not re-apply any of it
        commit(batch.toArray(new RaftLog[0]));

        assertTrue(partitionMap.getData("key1").isPresent(), "Key should be present again after the re-put");
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8), partitionMap.getData("key1").get().getData().get("value"));
        assertEquals(version, partitionMap.getData("key1").get().getVersion(), "Duplicate delivery should not re-apply the put/delete/put");
        assertEquals(3L, bridge.getLastAppliedIndex());
    }

    @Test
    void testNonDataEntriesAreAcknowledgedButIgnored() {
        final KeyDataInput data = input("key1", "value1");
        commit(new RaftLog<>(new TermIndex(1, 1), "not a state machine command"));
        commit(new RaftLog<>(new TermIndex(1, 2), data));

        assertEquals(2L, bridge.getLastAppliedIndex());
        assertTrue(partitionMap.getData("key1").isPresent(), "Data entries after non-data entries should still be applied");
    }

    @Test
    void testDuplicateCommitDeliveryIsAppliedOnlyOnce() {
        final KeyDataInput data = input("key1", "value1");
        final List<RaftLog<?>> batch = List.of(new RaftLog<>(new TermIndex(1, 1), data));

        nodeEventBus.publish(new LogsCommitted(batch));
        final long version = partitionMap.getData("key1").get().getVersion();

        // The same entry being committed again (as would happen on a shared in-process bus
        // where every node emits its own commit) must not re-apply it
        nodeEventBus.publish(new LogsCommitted(batch));
        nodeEventBus.publish(new LogsCommitted(List.of(new RaftLog<>(new TermIndex(1, 1), data))));

        assertEquals(version, partitionMap.getData("key1").get().getVersion(), "Duplicate delivery should not re-apply the entry");
        assertEquals(1L, bridge.getLastAppliedIndex());
    }

    @Test
    void testOutOfOrderOlderIndexIsSkipped() {
        final KeyDataInput data1 = input("key1", "value1");
        final KeyDataInput data2 = input("key2", "value2");
        commit(new RaftLog<>(new TermIndex(1, 1), data1), new RaftLog<>(new TermIndex(1, 2), data2));

        final long version2 = partitionMap.getData("key2").get().getVersion();
        // A late/out-of-order event carrying an already-applied index must not re-apply it
        nodeEventBus.publish(new LogsCommitted(List.of(new RaftLog<>(new TermIndex(2, 1), input("key2", "stale")))));

        assertEquals(version2, partitionMap.getData("key2").get().getVersion(), "Older index should be skipped");
        assertArrayEquals("value2".getBytes(StandardCharsets.UTF_8), partitionMap.getData("key2").get().getData().get("value"));
        assertEquals(2L, bridge.getLastAppliedIndex());
    }

    @Test
    void testUnrelatedEventsAreIgnored() {
        final SetDataEvent unrelated = new SetDataEvent("key1", Map.of("value", "value1".getBytes(StandardCharsets.UTF_8)), 1L);
        nodeEventBus.publish(unrelated);

        assertTrue(partitionMap.getData("key1").isEmpty(), "Unrelated events must not touch the state machine");
        assertEquals(0L, bridge.getLastAppliedIndex());
    }

    @Test
    void testCloseUnsubscribesFromTheEventBus() {
        bridge.close();

        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));

        assertTrue(partitionMap.getData("key1").isEmpty(), "After close, committed logs should no longer be applied");
        assertEquals(0L, bridge.getLastAppliedIndex());
    }

    // ---- EXPIRE over Raft (Signed-off work plan, item 2/TTL) ----
    //
    // These tests use their own map+bridge pair built on a deterministic MutableClock: the
    // bridge test above uses a real-clock map, which is fine for SET/DELETE but makes TTL
    // timing non-deterministic. Here the clock starts at Instant.EPOCH and the test advances
    // it explicitly, so expiration is pinned with no wall-clock sleeping.

    private static KeyDataExpireInput expire(String key, long ttlMillis) {
        return new KeyDataExpireInput(key, Duration.ofMillis(ttlMillis));
    }

    /** A self-contained state-machine pair wired to a deterministic clock. */
    private static final class TimedStateMachine {
        final MutableClock clock = new MutableClock(Instant.EPOCH);
        final EventBus mapEventBus = new EventBus();
        final PartitionMap map = new PartitionMap(mapEventBus, 4, clock);
        final EventBus nodeEventBus = new EventBus();
        final StateMachineBridge bridge = new StateMachineBridge(nodeEventBus, map);

        void commit(RaftLog<?>... logs) {
            nodeEventBus.publish(new LogsCommitted(List.of(logs)));
        }

        void advanceMillis(long millis) {
            clock.advanceMillis(millis);
        }
    }

    @Test
    void testExpireMakesTheKeyAbsentOnceItsTtlHasPassed() {
        final TimedStateMachine s = new TimedStateMachine();
        s.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        assertTrue(s.map.getData("key1").isPresent(), "Setup: key1 should be present after the put");

        // EXPIRE with a 5000ms TTL applied at clock 0 -> expires at epoch-millis 5000
        s.commit(new RaftLog<>(new TermIndex(1, 2), expire("key1", 5000L)));

        // The value is unchanged by EXPIRE -- it still reads the original data before the deadline
        final KeyDataOutput before = s.map.getData("key1")
                .orElseThrow(() -> new AssertionError("key1 should still be present before its deadline"));
        assertArrayEquals("value1".getBytes(StandardCharsets.UTF_8), before.getData().get("value"),
                "EXPIRE must not alter the stored data, only its expiry");

        // At the boundary the entry is already considered expired (expiresAt <= now)
        s.advanceMillis(4999L);
        assertTrue(s.map.getData("key1").isPresent(), "key1 must still be present just before its deadline");
        s.advanceMillis(1L); // now == 5000
        assertTrue(s.map.getData("key1").isEmpty(), "key1 must be absent once its TTL has elapsed");
        assertEquals(2L, s.bridge.getLastAppliedIndex());
    }

    @Test
    void testExpireOfAbsentKeyIsANoOp() {
        final TimedStateMachine s = new TimedStateMachine();

        // An EXPIRE on a key that was never written must not fail, not create an entry,
        // and must still advance the applied index so later entries are not blocked
        s.commit(new RaftLog<>(new TermIndex(1, 1), expire("never-written", 5000L)));
        assertTrue(s.map.getData("never-written").isEmpty(), "EXPIRE of an absent key must not create an entry");
        assertEquals(1L, s.bridge.getLastAppliedIndex());
        s.advanceMillis(6000L); // far past any TTL
        assertTrue(s.map.getData("never-written").isEmpty(), "A late clock must not resurrect an absent key");

        // A genuine put afterwards must still work and be visible
        s.commit(new RaftLog<>(new TermIndex(1, 2), input("never-written", "value1")));
        assertTrue(s.map.getData("never-written").isPresent(), "A put after an absent-key EXPIRE should apply");
        assertEquals(2L, s.bridge.getLastAppliedIndex());
    }

    @Test
    void testLateExpireCannotResurrectAnAlreadyExpiredKey() {
        final TimedStateMachine s = new TimedStateMachine();
        s.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        s.commit(new RaftLog<>(new TermIndex(1, 2), expire("key1", 5000L)));

        // Let the first EXPIRE lapse: at the apply time of the late EXPIRE the entry is already expired
        s.advanceMillis(6000L);
        assertTrue(s.map.getData("key1").isEmpty(), "Setup: key1 should be expired before the late EXPIRE");

        s.commit(new RaftLog<>(new TermIndex(1, 3), expire("key1", 5000L)));
        assertTrue(s.map.getData("key1").isEmpty(),
                "A late EXPIRE on an already-expired key must not resurrect it");
        assertEquals(3L, s.bridge.getLastAppliedIndex());
    }

    @Test
    void testSecondExpireExtendsTheDeadline() {
        final TimedStateMachine s = new TimedStateMachine();
        s.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        s.commit(new RaftLog<>(new TermIndex(1, 2), expire("key1", 5000L))); // deadline -> 5000

        // Still live at 3000; a second EXPIRE of 10000ms applied there pushes the deadline to 13000
        s.advanceMillis(3000L);
        s.commit(new RaftLog<>(new TermIndex(1, 3), expire("key1", 10000L)));

        // Past the first deadline (5000) but within the extended one (13000) -> still present
        s.advanceMillis(3000L); // now == 6000
        assertTrue(s.map.getData("key1").isPresent(),
                "key1 must survive past the first deadline because the second EXPIRE extended it");
        // Past the extended deadline -> absent
        s.advanceMillis(7001L); // now == 13001
        assertTrue(s.map.getData("key1").isEmpty(), "key1 must be absent past the extended deadline");
    }

    @Test
    void testPersistClearsTheTtlSoTheKeySurvivesItsFormerDeadline() {
        final TimedStateMachine s = new TimedStateMachine();
        s.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        s.commit(new RaftLog<>(new TermIndex(1, 2), expire("key1", 5000L)));

        s.commit(new RaftLog<>(new TermIndex(1, 3), new KeyDataPersistInput("key1")));
        s.advanceMillis(6000L); // past the former deadline
        assertTrue(s.map.getData("key1").isPresent(),
                "PERSIST must clear the TTL so the key survives its former deadline");
        assertEquals(3L, s.bridge.getLastAppliedIndex());
    }

    @Test
    void testPersistOfAbsentKeyIsANoOp() {
        final TimedStateMachine s = new TimedStateMachine();
        s.commit(new RaftLog<>(new TermIndex(1, 1), new KeyDataPersistInput("never-written")));
        assertTrue(s.map.getData("never-written").isEmpty(), "PERSIST of an absent key must not create an entry");
        assertEquals(1L, s.bridge.getLastAppliedIndex());
    }

    @Test
    void testRetryOfPrePersistPutStaysSuppressedAndDoesNotRevertTheDeadline() {
        // G8 order-record case: a tokened put, a later un-tokened write, then a
        // PERSIST. Replaying the original tokened put must stay suppressed by the
        // mutation record (persist superseded it) -- it must neither revert the
        // value nor re-impose a TTL.
        final TimedStateMachine s = new TimedStateMachine();
        final KeyDataInput tokened = new KeyDataInput("key1",
                Map.of("value", "value1".getBytes(StandardCharsets.UTF_8)), "token-1");
        s.commit(new RaftLog<>(new TermIndex(1, 1), tokened));
        s.commit(new RaftLog<>(new TermIndex(1, 2), expire("key1", 5000L)));
        s.commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "value2"))); // later write supersedes
        s.commit(new RaftLog<>(new TermIndex(1, 4), new KeyDataPersistInput("key1")));
        s.commit(new RaftLog<>(new TermIndex(1, 5), tokened)); // retry of the original put

        s.advanceMillis(6000L); // past the EXPIRE deadline
        final KeyDataOutput after = s.map.getData("key1")
                .orElseThrow(() -> new AssertionError("key1 must still be present after PERSIST"));
        assertArrayEquals("value2".getBytes(StandardCharsets.UTF_8), after.getData().get("value"),
                "the retried tokened put must not revert the later write");
        assertEquals(5L, s.bridge.getLastAppliedIndex());
    }

    // ---- FLUSHALL (design/FLUSHALL.md §4) ----
    //
    // The committed flush entry applies as a bulk clear of every key (a per-key event
    // storm is deliberately not the model), advances the applied index like any other
    // entry, is idempotent under re-delivery, and leaves the shared version counter
    // monotonic so post-flush writes stamp strictly newer versions.

    @Test
    void testFlushClearsEveryKey() {
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        commit(new RaftLog<>(new TermIndex(1, 2), input("key2", "value2")));
        assertTrue(partitionMap.getData("key1").isPresent(), "Setup: key1 should be present");
        assertTrue(partitionMap.getData("key2").isPresent(), "Setup: key2 should be present");

        commit(new RaftLog<>(new TermIndex(1, 3), new KeyDataFlushInput()));

        assertTrue(partitionMap.getData("key1").isEmpty(), "key1 should be gone after the flush entry was committed");
        assertTrue(partitionMap.getData("key2").isEmpty(), "key2 should be gone after the flush entry was committed");
        assertEquals(3L, bridge.getLastAppliedIndex());
    }

    @Test
    void testFlushOfAnEmptyCacheIsANoOp() {
        // A flush on an empty cache must not fail, must not block later entries, and must
        // still advance the applied index (the entry was committed -- every node acks it)
        commit(new RaftLog<>(new TermIndex(1, 1), new KeyDataFlushInput()));
        assertEquals(1L, bridge.getLastAppliedIndex(), "A no-op flush must still advance the applied index");

        commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "value1")));
        assertTrue(partitionMap.getData("key1").isPresent(), "A put after a no-op flush should apply");
        assertEquals(2L, bridge.getLastAppliedIndex());
    }

    @Test
    void testFlushThenReputAppliesInOrder() {
        // put -> flush -> put must replay to "present, latest value" (post-flush put survives)
        final List<RaftLog<?>> batch = List.of(
                new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")),
                new RaftLog<>(new TermIndex(1, 2), new KeyDataFlushInput()),
                new RaftLog<>(new TermIndex(1, 3), input("key1", "v2")));
        commit(batch.toArray(new RaftLog[0]));
        final KeyDataOutput present = partitionMap.getData("key1").orElseThrow(
                () -> new AssertionError("key1 should be present again after the re-put"));
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8), present.getData().get("value"));
        final long version = present.getVersion();

        // Re-delivering the whole batch (shared in-process bus) must not re-apply any of it
        commit(batch.toArray(new RaftLog[0]));

        final KeyDataOutput redelivered = partitionMap.getData("key1").orElseThrow(
                () -> new AssertionError("key1 should survive the duplicate delivery"));
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8), redelivered.getData().get("value"),
                "Duplicate delivery should not re-apply the put/flush/put sequence");
        assertEquals(version, redelivered.getVersion(), "Duplicate delivery should not re-apply the put/flush/put sequence");
        assertEquals(3L, bridge.getLastAppliedIndex());
    }

    @Test
    void testFlushDoesNotResetTheVersionCounter() {
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")));
        final long versionBefore = partitionMap.getData("key1").orElseThrow().getVersion();

        commit(new RaftLog<>(new TermIndex(1, 2), new KeyDataFlushInput()));
        commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v2")));

        final long versionAfter = partitionMap.getData("key1").orElseThrow().getVersion();
        assertTrue(versionAfter > versionBefore,
                "The shared version counter must stay monotonic across a flush");
    }

    // ---- READ-VALUE-PIN (KILL-LEADER-POSTMORTEM-2026-12-09) ----
    //
    // The commit path applies the WHOLE committed batch before completing the client
    // futures, so at "ack time" every entry in the batch is already in the live map.
    // A read entry must therefore pin the state at ITS OWN index — every lower-index
    // entry applied, no higher-index one yet — and the leader's reply serves that
    // pinned value, never the live map sampled at ack time. That is exactly the
    // mechanism by which the 2026-12-09 kill-leader read at index i served a write
    // committed at j > i in the same batch and broke linearizability.

    @Test
    void testReadEntryPinsTheStateAtItsOwnIndexNotTheEndOfTheBatch() {
        // put -> read -> put in one committed batch (the postmortem shape):
        final KeyDataReadInput read = new KeyDataReadInput("key1");
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")),
                new RaftLog<>(new TermIndex(1, 2), read),
                new RaftLog<>(new TermIndex(1, 3), input("key1", "value2")));

        // At "ack time" the live map already carries the HIGHER-index write:
        assertArrayEquals("value2".getBytes(StandardCharsets.UTF_8),
                partitionMap.getData("key1").orElseThrow().getData().get("value"),
                "Setup: the whole batch must be applied by now");

        // But the read entry pinned the state at ITS index — the lower-index put, not
        // the higher-index one (serving the latter is the linearizability violation):
        assertTrue(read.hasServedValue(), "The read entry's apply must pin a served value");
        final KeyDataOutput pinned = read.getServedValue();
        assertArrayEquals("value1".getBytes(StandardCharsets.UTF_8), pinned.getData().get("value"),
                "The read at index 2 must pin the state at index 2, not the end of the batch");

        assertEquals(3L, bridge.getLastAppliedIndex(), "The read entry must still advance the applied index");
    }

    @Test
    void testReadOfAbsentKeyPinsAnExplicitAbsence() {
        // "Not found" is a captured value too: the state at the read's index, not the
        // live map at ack time (a later-index put must not leak into it).
        final KeyDataReadInput read = new KeyDataReadInput("never-written");
        commit(new RaftLog<>(new TermIndex(1, 1), read),
                new RaftLog<>(new TermIndex(1, 2), input("never-written", "value1")));

        assertTrue(read.hasServedValue(), "A read of an absent key must still pin a value (absence is a state)");
        assertNull(read.getServedValue(), "The read's index predates the put, so the pinned value is absent");
        assertTrue(partitionMap.getData("never-written").isPresent(), "The later-index put must be applied to the live map");
    }

    @Test
    void testReplayedReadEntryDoesNotOverwriteThePinnedValue() {
        // put -> read, then the live map moves on (a newer put), then the SAME batch is
        // re-delivered (a shared in-process bus emits every node's commit): the replay
        // guard must skip the re-delivered read, leaving the original pin intact.
        final KeyDataReadInput read = new KeyDataReadInput("key1");
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")),
                new RaftLog<>(new TermIndex(1, 2), read));
        final KeyDataOutput pinned = read.getServedValue();
        assertArrayEquals("v1".getBytes(StandardCharsets.UTF_8), pinned.getData().get("value"),
                "Setup: the read pinned the state at its index");
        final long pinnedVersion = pinned.getVersion();

        commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v2")));
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")),
                new RaftLog<>(new TermIndex(1, 2), read));

        assertArrayEquals("v1".getBytes(StandardCharsets.UTF_8), read.getServedValue().getData().get("value"),
                "A replayed read entry must not re-pin at the new state");
        assertEquals(pinnedVersion, read.getServedValue().getVersion(),
                "A replayed read entry must not re-stamp the pinned value");
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                partitionMap.getData("key1").orElseThrow().getData().get("value"),
                "The live map must reflect the later put");
        assertEquals(3L, bridge.getLastAppliedIndex(), "The replayed batch must not move the applied position");
    }

    // ---- SNAPSHOTS.md stage 1 (capture/replace) ----
    //
    // Bridge-level: the snapshot's boundary (term, index of the last applied entry), the
    // adopt/replace semantics, and the replay guard that makes re-delivery of the entries
    // behind the boundary idempotent. Capture/replace at the map level lives in PartitionMapTest.

    @Test
    void testSnapshotRecordGuards() {
        assertThrows(NullPointerException.class, () -> new Snapshot(1L, 1L, null));
        assertThrows(IllegalArgumentException.class, () -> new Snapshot(-1L, 1L, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> new Snapshot(1L, -1L, Map.of()));

        // The entries map is a detached copy: mutating the caller's map does not disturb the snapshot
        final Map<String, DataVersion> live = new HashMap<>();
        live.put("key1", new DataVersion(Map.of("value", new byte[]{'v'}), 1L));
        final Snapshot snapshot = new Snapshot(1L, 1L, live);
        live.clear();
        assertEquals(1, snapshot.size(), "The snapshot's entries must be a detached copy");
        assertEquals(1L, snapshot.entry("key1").getVersion());
    }

    @Test
    void testGetSnapshotReportsStateAndLastAppliedBoundary() {
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        commit(new RaftLog<>(new TermIndex(2, 2), input("key2", "value2")));

        final Snapshot snapshot = bridge.getSnapshot();
        assertEquals(2L, snapshot.term(), "boundary term = the term of the last applied entry");
        assertEquals(2L, snapshot.index(), "boundary index = the last applied index");
        assertEquals(2, snapshot.size());
        assertArrayEquals("value1".getBytes(StandardCharsets.UTF_8), snapshot.entry("key1").getData().get("value"));
        assertEquals(bridge.getLastAppliedIndex(), snapshot.index());
        assertEquals(bridge.getLastAppliedTerm(), snapshot.term());
    }

    @Test
    void testAdoptReinstallsStateAndMakesOldEntriesIdempotent() {
        final TimedStateMachine origin = new TimedStateMachine();
        origin.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")));
        origin.commit(new RaftLog<>(new TermIndex(1, 2), input("key2", "v2")));
        origin.commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v3"))); // re-put of key1

        final Snapshot snapshot = origin.bridge.getSnapshot();
        assertEquals(3L, snapshot.index());
        assertEquals(1L, snapshot.term());
        final long key1Version = snapshot.entry("key1").getVersion();
        final long key2Version = snapshot.entry("key2").getVersion();

        // Origin moves on -- the live state and the snapshot diverge
        origin.commit(new RaftLog<>(new TermIndex(1, 4), input("key2", "changed")));
        origin.commit(new RaftLog<>(new TermIndex(1, 5), new KeyDataDeleteInput("key1")));
        assertTrue(origin.map.getData("key1").isEmpty(), "Setup: origin deleted key1 after the snapshot");

        // A lagging node installing the snapshot gets exactly its state
        final TimedStateMachine laggard = new TimedStateMachine();
        laggard.bridge.adopt(snapshot);
        assertArrayEquals("v3".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key1").orElseThrow().getData().get("value"));
        assertEquals(key1Version, laggard.map.getData("key1").orElseThrow().getVersion());
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key2").orElseThrow().getData().get("value"));
        assertEquals(key2Version, laggard.map.getData("key2").orElseThrow().getVersion());
        assertEquals(3L, laggard.bridge.getLastAppliedIndex(), "adopt must re-anchor the applied position");
        assertEquals(1L, laggard.bridge.getLastAppliedTerm());

        // Re-installing a snapshot at the same boundary is an idempotent re-install
        laggard.bridge.adopt(snapshot);
        assertEquals(key1Version, laggard.map.getData("key1").orElseThrow().getVersion(),
                "Re-adopt at the same boundary must not re-stamp versions");

        // Delivering the entries behind the boundary again is a no-op (the replay guard)
        laggard.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")),
                new RaftLog<>(new TermIndex(1, 2), input("key2", "v2")),
                new RaftLog<>(new TermIndex(1, 3), input("key1", "v3")));
        assertEquals(key1Version, laggard.map.getData("key1").orElseThrow().getVersion(),
                "Entries at or below the boundary must be skipped, not re-applied");
        assertEquals(key2Version, laggard.map.getData("key2").orElseThrow().getVersion());

        // New writes after the install continue past the fast-forwarded version counter
        laggard.commit(new RaftLog<>(new TermIndex(2, 4), input("key1", "v4")));
        assertEquals(key1Version + 1, laggard.map.getData("key1").orElseThrow().getVersion(),
                "A post-adopt write must get a version above the restored ones");
        assertEquals(key2Version, laggard.map.getData("key2").orElseThrow().getVersion(),
                "An unrelated restored entry must be untouched");
    }

    @Test
    void testAdoptRefusesAStaleSnapshot() {
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        final long originalVersion = partitionMap.getData("key1").orElseThrow().getVersion();

        // The snapshot claims an older boundary (index 0) than what this node already applied
        final Snapshot stale = new Snapshot(1L, 0L, Map.of("key1", new DataVersion(Map.of("value", new byte[]{'o'}), 1L)));
        bridge.adopt(stale);

        assertEquals(1L, bridge.getLastAppliedIndex(), "A refused adopt must not move the applied position");
        assertEquals(originalVersion, partitionMap.getData("key1").orElseThrow().getVersion(),
                "A refused adopt must not re-stamp the state");
        assertArrayEquals("value1".getBytes(StandardCharsets.UTF_8),
                partitionMap.getData("key1").orElseThrow().getData().get("value"));
    }

    @Test
    void testCaptureExcludesAlreadyExpiredEntries() {
        final TimedStateMachine origin = new TimedStateMachine();
        origin.commit(new RaftLog<>(new TermIndex(1, 1), input("stay", "v1")));
        origin.commit(new RaftLog<>(new TermIndex(1, 2), input("drop", "v1")));
        origin.commit(new RaftLog<>(new TermIndex(1, 3), expire("drop", 1000L))); // deadline at epoch-millis 1000

        origin.advanceMillis(2000L); // "drop" is past its deadline at capture time
        final Snapshot snapshot = origin.bridge.getSnapshot();

        assertEquals(1, snapshot.size(), "An entry expired at capture time is not part of the state");
        assertEquals("v1", new String(snapshot.entry("stay").getData().get("value"), StandardCharsets.UTF_8));
        assertNull(snapshot.entry("drop"));

        // And a node installing it must never see the expired key
        final TimedStateMachine laggard = new TimedStateMachine();
        laggard.bridge.adopt(snapshot);
        assertTrue(laggard.map.getData("stay").isPresent());
        assertTrue(laggard.map.getData("drop").isEmpty(),
                "An entry expired at capture time must not be resurrected by the install");
    }

    @Test
    void testTtlSurvivesTheSnapshotHopAsAnAbsoluteDeadline() {
        final TimedStateMachine origin = new TimedStateMachine();
        origin.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        origin.commit(new RaftLog<>(new TermIndex(1, 2), expire("key1", 10000L))); // applied at clock 0 -> deadline 10000

        final Snapshot snapshot = origin.bridge.getSnapshot();
        assertEquals(10000L, snapshot.entry("key1").getExpiresAtEpochMillis(),
                "The captured deadline must be an absolute epoch-millis value, not a TTL");

        // The receiving node's clock is elsewhere (already 5000 in): the deadline is not
        // recomputed from its clock, so the entry is live until the absolute instant 10000
        final TimedStateMachine laggard = new TimedStateMachine();
        laggard.advanceMillis(5000L);
        laggard.bridge.adopt(snapshot);

        assertTrue(laggard.map.getData("key1").isPresent(), "Before the absolute deadline the entry must be live");
        laggard.advanceMillis(5000L); // now == 10000 (boundary-inclusive expiry)
        assertTrue(laggard.map.getData("key1").isEmpty(),
                "Past the absolute deadline the entry must be gone, regardless of the local clock's origin");
    }

    // ---- SNAPSHOTS.md stage 4 (install-snapshot wiring into the bridge) ----
    //
    // The follower that accepted an InstallSnapshot publishes SnapshotInstalled on its own
    // node event bus (see RaftNodeBehaviorFollowerInstallSnapshotTest); a bridge
    // subscribed to that bus must then adopt the payload and re-anchor its applied
    // position. A foreign payload on a shared bus is ignored, never fatal.

    @Test
    void testSnapshotInstalledEventAdoptsThePayload() {
        final TimedStateMachine origin = new TimedStateMachine();
        origin.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")));
        origin.commit(new RaftLog<>(new TermIndex(1, 2), input("key2", "v2")));
        final Snapshot snapshot = origin.bridge.getSnapshot();
        final long key1Version = snapshot.entry("key1").getVersion();
        final long key2Version = snapshot.entry("key2").getVersion();

        // The follower accepted the snapshot and published the event on its own bus;
        // the bridge subscribed to that bus must install the snapshot's state
        final TimedStateMachine laggard = new TimedStateMachine();
        laggard.nodeEventBus.publish(new SnapshotInstalled(1, 2, snapshot));

        assertTrue(laggard.map.getData("key1").isPresent(),
                "A SnapshotInstalled carrying a Snapshot must adopt the state");
        assertArrayEquals("v1".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key1").orElseThrow().getData().get("value"));
        assertEquals(key1Version, laggard.map.getData("key1").orElseThrow().getVersion(),
                "The restored entry must carry its restored version");
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key2").orElseThrow().getData().get("value"));
        assertEquals(key2Version, laggard.map.getData("key2").orElseThrow().getVersion(),
                "An unrelated restored entry must carry its restored version");
        assertEquals(2L, laggard.bridge.getLastAppliedIndex(),
                "The SnapshotInstalled event must re-anchor the applied position to the snapshot boundary");
        assertEquals(1L, laggard.bridge.getLastAppliedTerm(),
                "The applied term must be the snapshot's boundary term");

        // Delivering the entries behind the boundary again is a no-op (the replay guard)
        laggard.commit(new RaftLog<>(new TermIndex(1, 2), input("key2", "replayed")));
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key2").orElseThrow().getData().get("value"),
                "Entries at or below the boundary must be skipped, not re-applied");
        assertEquals(key2Version, laggard.map.getData("key2").orElseThrow().getVersion(),
                "Entries at or below the boundary must not re-stamp versions");
        assertEquals(2L, laggard.bridge.getLastAppliedIndex(),
                "Replaying behind the boundary must not move the applied position");
    }

    @Test
    void testSnapshotInstalledWithAForeignPayloadIsIgnored() {
        final TimedStateMachine s = new TimedStateMachine();
        s.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "value1")));
        final long originalVersion = s.map.getData("key1").orElseThrow().getVersion();

        // Another state machine on the shared bus publishes a snapshot of a type this
        // bridge does not recognise: it must be logged and ignored, never fatal
        assertDoesNotThrow(() -> s.nodeEventBus.publish(new SnapshotInstalled(9, 9, "foreign payload")));

        assertEquals(1L, s.bridge.getLastAppliedIndex(),
                "A foreign payload must not move the applied position");
        assertEquals(originalVersion, s.map.getData("key1").orElseThrow().getVersion(),
                "A foreign payload must not re-stamp the state");
        assertArrayEquals("value1".getBytes(StandardCharsets.UTF_8),
                s.map.getData("key1").orElseThrow().getData().get("value"),
                "A foreign payload must not alter the state");

        // Normal processing continues: a genuine commit after the foreign event applies
        s.commit(new RaftLog<>(new TermIndex(1, 2), input("key2", "value2")));
        assertTrue(s.map.getData("key2").isPresent(),
                "Data entries after a foreign payload should still be applied");
        assertEquals(2L, s.bridge.getLastAppliedIndex());
    }

    // ---- 6(v) intake guards (apply path + last unguarded carrier) ----
    //
    // The bridge and its intake axes (ctor, onEvent, the apply axes) used to dereference
    // a null wherever one slipped past a constructor: a deserialized or otherwise
    // construction-bypassed RaftLog/LogsCommitted reaches the same code a legitimate one
    // does. These pins refuse such carriers at the intake, before any state change.

    /**
     * Forge a log the {@link RaftLog} constructor would never produce (a null term
     * index): the same construction-bypass shape as the 6(r) TermIndex forges, applied
     * to the log's own axis -- the carrier the apply intake must refuse no matter how
     * it arrived.
     */
    private static RaftLog<?> forgeNullTermIndex(Object entry) {
        final RaftLog<?> base = new RaftLog<>(new TermIndex(1, 1L), entry);
        try {
            final java.lang.reflect.Field field = RaftLog.class.getDeclaredField("termIndex");
            field.setAccessible(true);
            field.set(base, null);
            return base;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("failed to forge the null term index", e);
        }
    }

    /**
     * Forge a log the {@link RaftLog} constructor would never produce (a null entry):
     * the carrier the apply intake must refuse before it dereferences the entry.
     */
    private static RaftLog<?> forgeNullEntry(TermIndex termIndex) {
        final RaftLog<?> base = new RaftLog<>(termIndex, "placeholder");
        try {
            final java.lang.reflect.Field field = RaftLog.class.getDeclaredField("entry");
            field.setAccessible(true);
            field.set(base, null);
            return base;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("failed to forge the null entry", e);
        }
    }

    @Test
    void testApplyIntakeGuards() {
        // Ctor intake: a null dependency must be refused before any bus wiring, naming
        // the refused argument (a bare NPE pre-guarantee is indistinguishable from a
        // failure deeper in the wiring)
        final NullPointerException busRefusal = assertThrows(NullPointerException.class,
                () -> new StateMachineBridge(null, new PartitionMap(new EventBus(), 4)));
        assertEquals("eventBus", busRefusal.getMessage(), "A null event bus must name the event bus");
        final NullPointerException mapRefusal = assertThrows(NullPointerException.class,
                () -> new StateMachineBridge(new EventBus(), null));
        assertEquals("partitionMap", mapRefusal.getMessage(), "A null partition map must name the partition map");

        // Carrier intake: LogsCommitted is the last unguarded public carrier in the
        // event family -- a null list and a nulled element (a shape List.of would itself
        // refuse) must both be refused
        assertThrows(NullPointerException.class, () -> new LogsCommitted(null));
        assertThrows(NullPointerException.class,
                () -> new LogsCommitted(Arrays.asList((RaftLog<?>) null)));

        // Event intake: a null event on the shared bus must be refused, not silently ignored
        final IllegalArgumentException eventRefusal = assertThrows(IllegalArgumentException.class,
                () -> bridge.onEvent(null));
        assertEquals("event must not be null", eventRefusal.getMessage(), "A null event must name the event");

        // Apply axes: a construction-bypassed log (null term index / null entry) must be
        // refused at the publish call site, not dereferenced (the bus is synchronous)
        final IllegalArgumentException termRefusal = assertThrows(IllegalArgumentException.class,
                () -> nodeEventBus.publish(new LogsCommitted(
                        List.of(forgeNullTermIndex(input("key1", "value1"))))));
        assertEquals("term index must not be null", termRefusal.getMessage(),
                "A null term index must name the term index");
        final IllegalArgumentException entryRefusal = assertThrows(IllegalArgumentException.class,
                () -> nodeEventBus.publish(new LogsCommitted(
                        List.of(forgeNullEntry(new TermIndex(1, 1L))))));
        assertEquals("entry must not be null", entryRefusal.getMessage(),
                "A null entry must name the entry");

        // Whole-batch semantics (the 6(t) precedent): a forged log anywhere in the
        // list refuses the entire batch with zero state change -- the legitimate
        // entries in it must not be half-applied
        final IllegalArgumentException batchRefusal = assertThrows(IllegalArgumentException.class,
                () -> nodeEventBus.publish(new LogsCommitted(
                        List.of(new RaftLog<>(new TermIndex(1, 1L), input("good", "value1")),
                               forgeNullTermIndex(input("bad", "value2"))))));
        assertEquals("term index must not be null", batchRefusal.getMessage());
        assertTrue(partitionMap.getData("good").isEmpty(),
                "A refused batch must not be partially applied");
        assertEquals(0L, bridge.getLastAppliedIndex(),
                "A refused batch must not move the applied position");

        // And the bridge remains fully usable: a legitimate commit still applies
        commit(new RaftLog<>(new TermIndex(1, 1L), input("good", "value1")));
        assertTrue(partitionMap.getData("good").isPresent(),
                "A legitimate commit after a refused batch must still apply");
        assertEquals(1L, bridge.getLastAppliedIndex());
    }

    // ---- IDEMPOTENCY (BUG-2, 2026-12-10) ----
    //
    // The 2026-12-09 23:34 RED run: proc5's write committed once (its ack was lost), the
    // client retry arrived as a FRESH log entry that the leader appended AFTER proc4's
    // write to the same key, and the state machine re-applied the old value on top of the
    // new one -- a read pinned after the re-apply served the reverted value, breaking
    // linearizability. The fix: the client tags one logical write with one idempotency
    // token and re-sends the SAME token on retry; every node suppresses a put whose token
    // it has already applied, regardless of the key's current value or any delete/flush
    // in between (the token set -- not the live state -- decides; pruning it on
    // delete/flush would let a retried write re-apply and re-break the ordering).

    /** A token-tagged put (the 3-arg carrier the dedup guard reads). */
    private static KeyDataInput input(String key, String value, String token) {
        return new KeyDataInput(key, Map.of("value", value.getBytes(StandardCharsets.UTF_8)), token);
    }

    @Test
    void testRetriedTokenAfterInterveningWriteIsASuppression() {
        // The exact shape of the 23:34 RED: the original write applies, a DIFFERENT
        // logical write (fresh token) overwrites the key, then the original's retry
        // arrives as a higher-index entry -- it must stay a no-op, not revert the key.
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1", "token-A")));
        commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "v2", "token-B")));
        final long v2Version = partitionMap.getData("key1").orElseThrow().getVersion();

        commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v1", "token-A"))); // the retry

        assertTrue(partitionMap.getData("key1").isPresent());
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                partitionMap.getData("key1").orElseThrow().getData().get("value"),
                "A retried write must not revert the key past an intervening write");
        assertEquals(v2Version, partitionMap.getData("key1").orElseThrow().getVersion(),
                "A suppressed retry must not re-stamp the key's version");
        assertEquals(3L, bridge.getLastAppliedIndex(),
                "The suppressed entry is committed -- its index must still count as applied");
        assertTrue(bridge.appliedWriteTokens().contains("token-A"));
        assertTrue(bridge.appliedWriteTokens().contains("token-B"));
    }

    @Test
    void testDistinctTokensForTheSameKeyBothApply() {
        // Two genuinely different logical writes to the same key are both honored -- the
        // guard is keyed on the token, never on (key, value) identity.
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1", "token-A")));
        commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "v1", "token-B"))); // same value, new token

        assertArrayEquals("v1".getBytes(StandardCharsets.UTF_8),
                partitionMap.getData("key1").orElseThrow().getData().get("value"));
        assertEquals(2L, bridge.getLastAppliedIndex());
        assertEquals(2, bridge.appliedWriteTokens().size());

        // Re-delivering either one is a suppression now that both tokens are applied
        commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v1", "token-A")));
        commit(new RaftLog<>(new TermIndex(1, 4), input("key1", "v1", "token-B")));
        assertEquals(2L, partitionMap.getData("key1").orElseThrow().getVersion(),
                "Re-delivered distinct tokens must not re-apply");
        assertEquals(4L, bridge.getLastAppliedIndex(), "Re-delivered entries still advance the applied index");
    }

    @Test
    void testTokenSurvivesDeleteAndFlushSuppression() {
        // The no-pruning decision: a delete (or a flush) must NOT drop the applied token,
        // or a retry of the original write would re-apply the key the client meant to
        // delete -- the token set is the record of applied writes, not of live state.
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1", "token-A")));
        commit(new RaftLog<>(new TermIndex(1, 2), new KeyDataDeleteInput("key1")));
        assertTrue(partitionMap.getData("key1").isEmpty(), "Setup: the key is deleted");
        assertTrue(bridge.appliedWriteTokens().contains("token-A"),
                "A delete must not prune the applied token");

        commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v1", "token-A"))); // the retry

        assertTrue(partitionMap.getData("key1").isEmpty(),
                "A retry of a deleted write must stay suppressed, not resurrect the key");
        assertEquals(3L, bridge.getLastAppliedIndex());

        // Same decision across a flush
        commit(new RaftLog<>(new TermIndex(1, 4), new KeyDataFlushInput()));
        commit(new RaftLog<>(new TermIndex(1, 5), input("key2", "v1", "token-C")));
        assertTrue(partitionMap.getData("key2").isPresent(), "Setup: key2 lives after the flush");
        commit(new RaftLog<>(new TermIndex(1, 6), new KeyDataFlushInput()));
        assertTrue(bridge.appliedWriteTokens().contains("token-C"),
                "A flush must not prune the applied token");
        commit(new RaftLog<>(new TermIndex(1, 7), input("key2", "v1", "token-C"))); // the retry

        assertTrue(partitionMap.getData("key2").isEmpty(),
                "A retry of a flushed write must stay suppressed, not resurrect the key");
        assertEquals(7L, bridge.getLastAppliedIndex());
    }

    @Test
    void testNullTokenPutIsNotDeduplicated() {
        // Legacy / non-idempotent callers send no token: their re-delivery re-applies
        // (the documented tradeoff -- suppression is opt-in per write, via the token).
        commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1")));
        final long firstVersion = partitionMap.getData("key1").orElseThrow().getVersion();

        commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "v1")));

        assertEquals(firstVersion + 1, partitionMap.getData("key1").orElseThrow().getVersion(),
                "A tokenless re-delivery re-applies -- no token, no suppression");
        assertEquals(0, bridge.appliedWriteTokens().size(), "Tokenless writes register no token");
    }

    @Test
    void testSuppressionIsIdenticalAcrossAnAdoptingNode() {
        // Every node applies the same suppression, so they converge: a node that adopts
        // the sender's snapshot (data AND applied-token set) must treat the same retry
        // as a no-op exactly as the origin did.
        final TimedStateMachine origin = new TimedStateMachine();
        origin.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1", "token-A")));
        origin.commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "v2", "token-B")));
        final Snapshot snapshot = origin.bridge.getSnapshot();

        final TimedStateMachine laggard = new TimedStateMachine();
        laggard.bridge.adopt(snapshot);
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key1").orElseThrow().getData().get("value"),
                "Setup: the laggard restored the origin's state");
        assertTrue(laggard.bridge.appliedWriteTokens().contains("token-A"),
                "The applied-token set must ride the snapshot onto the adopting node");

        // The origin's ack was lost for index 1 and its client retried: the fresh retry
        // entry reaches BOTH nodes after the snapshot boundary. Both must suppress it.
        origin.commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v1", "token-A")));
        laggard.commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v1", "token-A")));

        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                origin.map.getData("key1").orElseThrow().getData().get("value"),
                "The origin must suppress its own retry");
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key1").orElseThrow().getData().get("value"),
                "The adopting node must suppress the same retry identically -- diverging here re-breaks linearizability");
        assertEquals(3L, origin.bridge.getLastAppliedIndex());
        assertEquals(3L, laggard.bridge.getLastAppliedIndex());
    }

    @Test
    void testSnapshotInstalledEventCarriesTheTokenSet() {
        // The wire path: the adopting node's bridge adopts from the SnapshotInstalled
        // payload (its token set, not just its entries), so a retry of a pre-snapshot
        // write stays a no-op there too.
        final TimedStateMachine origin = new TimedStateMachine();
        origin.commit(new RaftLog<>(new TermIndex(1, 1), input("key1", "v1", "token-A")));
        origin.commit(new RaftLog<>(new TermIndex(1, 2), input("key1", "v2", "token-B")));
        final Snapshot snapshot = origin.bridge.getSnapshot();

        final TimedStateMachine laggard = new TimedStateMachine();
        laggard.nodeEventBus.publish(new SnapshotInstalled(1, 2, snapshot));
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key1").orElseThrow().getData().get("value"),
                "Setup: the SnapshotInstalled event adopted the state");
        assertTrue(laggard.bridge.appliedWriteTokens().contains("token-A"),
                "The event path must adopt the token set with the payload");

        laggard.commit(new RaftLog<>(new TermIndex(1, 3), input("key1", "v1", "token-A")));
        assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                laggard.map.getData("key1").orElseThrow().getData().get("value"),
                "A retry of a token the snapshot carries must stay a no-op after install");
        assertEquals(3L, laggard.bridge.getLastAppliedIndex());
    }

    // FACADE REBUILD (BUG-3, 2026-12-14): the StressCluster.restart shape. The
    // applied data lives in the PartitionMap that SURVIVES the restart; the bridge
    // is rebuilt fresh over it. The applied position and the applied-write tokens
    // are state of the state machine, so they must travel with the map:
    //   - a rebuilt bridge reporting (0, 0) over fully-applied data poisons every
    //     snapshot it captures (a leader trusting that boundary would install/save
    //     payload that does not reflect the boundary -- BUG-3's stranded entries);
    //   - a rebuilt bridge with an empty token set re-applies retries of
    //     pre-rebuild writes (BUG-2's hole, re-opened by the rebuild).

    @Test
    void facadeRebuild_secondBridgeOverTheSameMap_keepsPositionTokensAndSuppression() {
        final TimedStateMachine s = new TimedStateMachine();
        s.commit(new RaftLog<>(new TermIndex(2, 1), input("key1", "v1", "token-A")));
        s.commit(new RaftLog<>(new TermIndex(2, 2), input("key1", "v2", "token-B")));
        final long v2Version = s.map.getData("key1").orElseThrow().getVersion();
        assertEquals(2L, s.bridge.getLastAppliedIndex(), "setup: two entries applied");

        // The rebuild: a fresh bridge over the SAME map, subscribed AFTER the commits
        // above so it never saw those LogsCommitted events -- exactly the restart.
        try (final StateMachineBridge rebuilt = new StateMachineBridge(s.nodeEventBus, s.map)) {
            assertEquals(s.bridge.getLastAppliedIndex(), rebuilt.getLastAppliedIndex(),
                    "A rebuilt bridge must report the map's applied position, not (0, 0)");
            assertEquals(2L, rebuilt.getLastAppliedTerm(),
                    "A rebuilt bridge must report the map's applied term, not 0");
            assertTrue(rebuilt.appliedWriteTokens().contains("token-A"),
                    "Applied tokens are state-machine state -- a rebuilt bridge must see them (BUG-2)");
            assertTrue(rebuilt.appliedWriteTokens().contains("token-B"));

            // Its snapshot capture must be truthful: the boundary is exactly where the
            // payload was captured, with the tokens riding along.
            final Snapshot snapshot = rebuilt.getSnapshot();
            assertEquals(2L, snapshot.index(), "The rebuilt bridge's snapshot boundary must be the applied index, not 0");
            assertEquals(2L, snapshot.term(), "The rebuilt bridge's snapshot term must be the applied term, not 0");
            assertTrue(snapshot.appliedWriteTokens().contains("token-A"),
                    "The rebuilt bridge's snapshot must carry the token set");
            assertTrue(snapshot.appliedWriteTokens().contains("token-B"));

            // And a retry of a pre-rebuild write arriving after the rebuild must stay
            // suppressed -- the token set decides, not the rebuilt bridge's empty
            // memory. Both bridges sit on the same bus: whichever applies first must
            // suppress, and the other must skip -- exactly once, no re-apply.
            s.commit(new RaftLog<>(new TermIndex(2, 3), input("key1", "v1", "token-A")));

            assertArrayEquals("v2".getBytes(StandardCharsets.UTF_8),
                    s.map.getData("key1").orElseThrow().getData().get("value"),
                    "A post-rebuild retry of a pre-rebuild write must stay suppressed, not revert the key");
            assertEquals(v2Version, s.map.getData("key1").orElseThrow().getVersion(),
                    "A suppressed retry must not re-stamp the key's version");
            assertEquals(3L, s.bridge.getLastAppliedIndex(),
                    "The suppressed entry is committed -- its index must still count as applied");
            assertEquals(3L, rebuilt.getLastAppliedIndex(),
                    "Both views of the map must agree on the applied position");
        }
    }

    @Test
    void testSnapshotRecordTokenComponent() {
        // The record normalizes and detaches its token set exactly as it does entries:
        // a bypassed null (JDK deserialization) becomes an empty set, not null; the
        // 3-arg convenience ctor is the legacy shape with an empty set.
        final Snapshot legacy = new Snapshot(1L, 1L, Map.of());
        assertEquals(Set.of(), legacy.appliedWriteTokens(),
                "The 3-arg convenience ctor must default the token set to empty");

        // The compact ctor normalizes a null set (the deserialization-bypass shape)
        // instead of exposing it -- construct via the 4-arg record with null:
        final Snapshot bypassed = new Snapshot(1L, 1L, Map.of(), null);
        assertEquals(Set.of(), bypassed.appliedWriteTokens(),
                "A bypassed null token set must normalize to an empty set");

        // A token set is a detached, unmodifiable copy
        final Set<String> live = new HashSet<>(Set.of("token-A"));
        final Snapshot tagged = new Snapshot(1L, 1L, Map.of(), live);
        live.clear();
        assertTrue(tagged.appliedWriteTokens().contains("token-A"),
                "The snapshot's token set must be a detached copy");
        assertThrows(UnsupportedOperationException.class,
                () -> tagged.appliedWriteTokens().add("token-X"),
                "The snapshot's token set must be unmodifiable");
    }
}
