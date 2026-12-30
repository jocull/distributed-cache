package com.github.jocull.raftcache.lib.raft;

import com.github.jocull.raftcache.lib.data.Snapshot;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.io.NotSerializableException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins the snapshot-serialization failure contract found by the
 * large-endurance run: a serialization failure (including an Error such
 * as OutOfMemoryError) must surface as IllegalStateException with the
 * real cause, never masked by a try-with-resources self-suppression
 * IllegalArgumentException — the callers degrade to the append path on
 * RuntimeException and only see what this method throws.
 */
class RaftNodeBehaviorSerializeSnapshotTest {

    @Test
    void leader_serializesToSpoolAndRoundTrips() throws Exception {
        final List<String> payload = List.of("a", "b", "c");
        final RaftNodeBehaviorLeader.SerializedSnapshot serialized =
                RaftNodeBehaviorLeader.serializeSnapshotPayload(payload);
        try {
            assertTrue(serialized.length > 0);
            try (ObjectInputStream in = new ObjectInputStream(new FileInputStream(serialized.file.toFile()))) {
                assertEquals(payload, in.readObject());
            }
        } finally {
            java.nio.file.Files.deleteIfExists(serialized.file);
        }
    }

    @Test
    void leader_nonSerializablePayload_wrapsNotSerializableException() {
        final Object payload = new Object() {
            final Object inner = new Object();
        };
        final IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> RaftNodeBehaviorLeader.serializeSnapshotPayload(payload));
        assertTrue(failure.getCause() instanceof NotSerializableException,
                "cause should be the real NotSerializableException, was: " + failure.getCause());
    }

    @Test
    void leader_writeObjectFailure_wrapsTheIoFailure() {
        final Serializable payload = new Serializable() {
            private void writeObject(ObjectOutputStream out) throws IOException {
                throw new IOException("boom");
            }
        };
        final IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> RaftNodeBehaviorLeader.serializeSnapshotPayload(payload));
        assertEquals("boom", failure.getCause().getMessage());
    }

    @Test
    void base_serializesAnEmptySnapshot() throws Exception {
        final Snapshot snapshot = new Snapshot(1, 7L, Map.of(), Set.of(), Map.of(), Map.of(), 0L);
        final byte[] bytes = RaftNodeBehavior.serializeSnapshotPayload(snapshot);
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            final Snapshot roundTripped = (Snapshot) in.readObject();
            assertEquals(1L, roundTripped.term());
            assertEquals(7L, roundTripped.index());
            assertTrue(roundTripped.entries().isEmpty());
        }
    }

    @Test
    void base_serializesADataVersionSnapshot() throws Exception {
        final var entries = new java.util.HashMap<String, com.github.jocull.raftcache.lib.data.DataVersion>();
        entries.put("k", new com.github.jocull.raftcache.lib.data.DataVersion(
                Map.of("v", new byte[]{1, 2, 3}), 1L));
        final Snapshot snapshot = new Snapshot(1, 1L, entries, Set.of(), Map.of(), Map.of(), 0L);
        final byte[] bytes = RaftNodeBehavior.serializeSnapshotPayload(snapshot);
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            final Snapshot roundTripped = (Snapshot) in.readObject();
            assertEquals(1L, roundTripped.entries().get("k").getVersion());
            assertEquals(3, roundTripped.entries().get("k").getData().get("v").length);
        }
    }
}
