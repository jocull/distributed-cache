package com.github.jocull.raftcache.lib.communication;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

public class KeyDataInputTest {
    @Test
    void testDataIsImmutable() {
        final Map<String, byte[]> initial = new HashMap<>();
        initial.put("hello", new byte[] { 0, 1, 2, 3 });

        final KeyDataInput snapshot = new KeyDataInput("key", initial);
        assertArrayEquals(new byte[]{0, 1, 2, 3}, initial.get("hello"));
        assertEquals("key", snapshot.getKey());
        assertArrayEquals(new byte[]{0, 1, 2, 3}, snapshot.getData().get("hello"));

        initial.put("hello", new byte[] { 3, 2, 1, 0 });
        assertArrayEquals(new byte[] { 3, 2, 1, 0 }, initial.get("hello"));
        assertArrayEquals(new byte[] { 0, 1, 2, 3 }, snapshot.getData().get("hello"));

        initial.clear();
        assertNull(initial.get("hello"));
        assertArrayEquals(new byte[] { 0, 1, 2, 3 }, snapshot.getData().get("hello"));

        assertThrows(UnsupportedOperationException.class, () -> snapshot.getData().put("hello", new byte[16]));
    }

    // --- Non-happy-path intake pins (stage 7(a)): the constructor-carrier axes must be named ---

    @Test
    void testNullKeyNamesAxis() {
        // Pre-fix: NPE thrown (the guard sat in the right place) but its message is null —
        // the key axis never named.
        final NullPointerException ex = assertThrows(NullPointerException.class,
                () -> new KeyDataInput(null, Map.of("value", new byte[] { 1 })),
                "A null key must be refused at the constructor");
        assertEquals("key", ex.getMessage(),
                "A constructor carrier must name the dependency it refuses");
    }

    @Test
    void testNullDataNamesAxis() {
        // Pre-fix: NPE thrown with a null message — the data axis never named.
        final NullPointerException ex = assertThrows(NullPointerException.class,
                () -> new KeyDataInput("key-1", null),
                "A null data map must be refused at the constructor");
        assertEquals("data", ex.getMessage(),
                "A constructor carrier must name the dependency it refuses");
    }

    // --- IDEMPOTENCY (BUG-2, 2026-12-10): the token is part of the write's identity ---

    @Test
    void equalsIncludesTheIdempotencyToken() {
        // The token identifies ONE logical write: same key + data is a DIFFERENT write when
        // the tokens differ (two independent puts that happen to write the same value), and
        // the SAME write when the token repeats (a retry). Equality without the token would
        // let a retry look like its first attempt (or vice versa) to any equality-based code.
        // Note (same wart as KeyDataInputTest's siblings and the WireSerializationTest note):
        // #equals compares byte[] values by IDENTITY, so the compared instances share one
        // byte[] instance — the axis under test here is the token, not the byte values.
        final byte[] bytes = {1};
        final KeyDataInput noToken = new KeyDataInput("k", Map.of("f", bytes));
        final KeyDataInput tokenA = new KeyDataInput("k", Map.of("f", bytes), "token-a");
        final KeyDataInput tokenB = new KeyDataInput("k", Map.of("f", bytes), "token-b");
        final KeyDataInput tokenARetry = new KeyDataInput("k", Map.of("f", bytes), "token-a");

        assertNotEquals(noToken, tokenA, "a token-less put and a token'd put are different writes");
        assertNotEquals(tokenA, noToken, "equality is symmetric");
        assertNotEquals(tokenA, tokenB, "different tokens identify different logical writes");
        assertEquals(tokenA, tokenARetry, "same key + data + token is the same logical write (a retry)");
        assertEquals(noToken, new KeyDataInput("k", Map.of("f", bytes)),
                "two token-less puts stay equal (legacy callers unchanged)");
    }

    @Test
    void hashCodeIsConsistentWithTokenEquality() {
        // Objects.equals ⇒ Objects.hashCode: equal tokens (or both absent) must hash alike,
        // or the value would misbehave in hash-based collections. (Same shared byte[]
        // instance as above: #hashCode is identity-based on the byte values, and this test
        // pins the token axis.)
        final byte[] bytes = {1};
        final KeyDataInput tokenA = new KeyDataInput("k", Map.of("f", bytes), "token-a");
        final KeyDataInput tokenARetry = new KeyDataInput("k", Map.of("f", bytes), "token-a");
        final KeyDataInput noToken = new KeyDataInput("k", Map.of("f", bytes));
        final KeyDataInput noTokenAgain = new KeyDataInput("k", Map.of("f", bytes));

        assertEquals(tokenA, tokenARetry);
        assertEquals(tokenA.hashCode(), tokenARetry.hashCode());
        assertEquals(noToken, noTokenAgain);
        assertEquals(noToken.hashCode(), noTokenAgain.hashCode());
    }
}