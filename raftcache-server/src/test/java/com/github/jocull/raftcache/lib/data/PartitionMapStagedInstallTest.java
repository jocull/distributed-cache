package com.github.jocull.raftcache.lib.data;

import com.github.jocull.raftcache.lib.event.EventBus;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * P4 staged install: reconciliation decisions and the per-partition
 * {@code KeyValue} maps are built off the {@link PartitionMap} monitor, the
 * commit is partition swaps + token records + boundary last. These pins
 * cover the G8 reconciliation the staging must preserve (materialize only
 * the highest un-superseded, un-reflected effect per key), zero-change
 * refusal, and that the commit section stays bounded while the staging
 * grows with the entry count.
 */
class PartitionMapStagedInstallTest {

    private static DataVersion entry(String value, long version) {
        return new DataVersion(Map.of("value", value.getBytes(StandardCharsets.UTF_8)), version);
    }

    private static TokenEffect effect(String key, String value, long version) {
        return new TokenEffect(key, Map.of("value", value.getBytes(StandardCharsets.UTF_8)), version);
    }

    private static String value(PartitionMap map, String key) {
        return new String(map.getData(key).orElseThrow().getData().get("value"), StandardCharsets.UTF_8);
    }

    @Test
    void install_materializesAMissingUnsupersededEffect() {
        // Sender's data still holds the older effect; the newer carried
        // effect is missing and nothing in the sender's order record
        // supersedes it (last mutation is the older version). The install
        // must heal the key to the newer effect before the boundary lands.
        final PartitionMap adopter = new PartitionMap(new EventBus(), 4);
        final Snapshot snapshot = new Snapshot(1L, 5L,
                Map.of("key1", entry("old", 1L)),
                Set.of("token-A", "token-B"),
                Map.of("token-A", effect("key1", "old", 1L), "token-B", effect("key1", "new", 2L)),
                Map.of("key1", 1L),
                0L);

        assertTrue(adopter.installSnapshot(snapshot));
        assertEquals("new", value(adopter, "key1"), "the missing un-superseded effect must be materialized");
        assertEquals(2L, adopter.getData("key1").orElseThrow().getVersion(),
                "materialization stamps a fresh version above the fast-forwarded counter");
        assertEquals(5L, adopter.getAppliedIndex(), "the boundary lands after reconciliation");
        assertTrue(adopter.shouldSuppressWrite("token-B", "key1"),
                "the healed effect is reflected, so a retry is a sound suppression");
        assertTrue(adopter.shouldSuppressWrite("token-A", "key1"),
                "the older effect is superseded by the materialized one");
    }

    @Test
    void install_doesNotRestampAReflectedEffect() {
        // The payload's data already reflects the highest effect: the
        // install must leave the restored version exactly as captured.
        final PartitionMap adopter = new PartitionMap(new EventBus(), 4);
        final Snapshot snapshot = new Snapshot(1L, 5L,
                Map.of("key1", entry("new", 2L)),
                Set.of("token-A", "token-B"),
                Map.of("token-A", effect("key1", "old", 1L), "token-B", effect("key1", "new", 2L)),
                Map.of("key1", 2L),
                0L);

        assertTrue(adopter.installSnapshot(snapshot));
        assertEquals("new", value(adopter, "key1"));
        assertEquals(2L, adopter.getData("key1").orElseThrow().getVersion(),
                "a reflected effect is not re-materialized or re-stamped");
    }

    @Test
    void install_materializesOnlyTheHighestEffectPerKey() {
        // Two missing effects for one key, no superseding mutation: only
        // the newest settles the key — one materialization, not two.
        final PartitionMap adopter = new PartitionMap(new EventBus(), 4);
        final Snapshot snapshot = new Snapshot(1L, 5L,
                Map.of(),
                Set.of("token-A", "token-B"),
                Map.of("token-A", effect("key1", "old", 1L), "token-B", effect("key1", "new", 2L)),
                Map.of(),
                0L);

        assertTrue(adopter.installSnapshot(snapshot));
        assertEquals("new", value(adopter, "key1"), "the newest effect wins");
        assertEquals(1L, adopter.getData("key1").orElseThrow().getVersion(),
                "exactly one materialization stamped the key");
    }

    @Test
    void install_refusesBehindWithZeroStateChange() {
        final PartitionMap adopter = new PartitionMap(new EventBus(), 4);
        adopter.setData(new com.github.jocull.raftcache.lib.communication.KeyDataInput(
                "key1", Map.of("value", "live".getBytes(StandardCharsets.UTF_8)), "token-live"));
        adopter.advanceAppliedPosition(1, 7L);

        final Snapshot behind = new Snapshot(1L, 5L, Map.of("key1", entry("stale", 1L)));

        assertFalse(adopter.installSnapshot(behind), "a snapshot below the applied index is refused");
        assertEquals("live", value(adopter, "key1"), "a refused install changes nothing");
        assertEquals(7L, adopter.getAppliedIndex());
    }

    @Test
    void install_rejectsAMalformedEntryWithZeroStateChange() {
        final PartitionMap adopter = new PartitionMap(new EventBus(), 4);
        adopter.setData(new com.github.jocull.raftcache.lib.communication.KeyDataInput(
                "key1", Map.of("value", "live".getBytes(StandardCharsets.UTF_8)), null));
        adopter.advanceAppliedPosition(1, 3L);

        final Map<String, DataVersion> malformed = new HashMap<>();
        malformed.put("key1", null);
        final Snapshot snapshot = new Snapshot(1L, 5L, malformed);

        assertThrows(IllegalArgumentException.class, () -> adopter.installSnapshot(snapshot),
                "a null entry value refuses the whole install");
        assertEquals("live", value(adopter, "key1"), "staging validates before any partition moves");
        assertEquals(3L, adopter.getAppliedIndex());
    }

    @Test
    void installCommit_staysBoundedAsTheEntryCountGrows() {
        // The commit section is O(partitions) swaps + token records, so it
        // must stay far below the O(entries) staging time for a large
        // snapshot. (Wall-clock ratio, generous: staging constructs every
        // KeyValue, the commit only re-points partition maps.)
        final int partitions = 16;
        final int entries = 100_000;
        final Map<String, DataVersion> state = new HashMap<>(entries * 2);
        for (int i = 0; i < entries; i++) {
            state.put("k-" + i, entry("v", i + 1L));
        }
        final Snapshot snapshot = new Snapshot(1L, 1L, state);

        final PartitionMap adopter = new PartitionMap(new EventBus(), partitions);
        assertTrue(adopter.installSnapshot(snapshot));
        assertEquals(entries, adopter.hotEntryCount());
        assertTrue(adopter.maxInstallCommitMillis() * 10L < adopter.maxInstallMillis(),
                "commit (monitor hold) must stay bounded: commit=" + adopter.maxInstallCommitMillis()
                        + " ms, total=" + adopter.maxInstallMillis() + " ms");
    }
}
