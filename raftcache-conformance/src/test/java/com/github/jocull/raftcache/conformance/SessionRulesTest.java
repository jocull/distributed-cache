package com.github.jocull.raftcache.conformance;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The suite's own traffic checks catch what they claim to. */
class SessionRulesTest {
    private static FaultProxy.Call put(long session, long seq, byte body, long at) {
        return new FaultProxy.Call("n1", "Put", "k", session, seq, new byte[] {body}, at);
    }

    @Test
    void aSequenceNumberReusedForADifferentRequest() {
        final AssertionError e = assertThrows(AssertionError.class,
                () -> ConformanceTest.checkSessionRules(List.of(put(5, 1, (byte) 1, 1), put(5, 1, (byte) 2, 2))));
        assertTrue(e.getMessage().contains("two different requests"), e.getMessage());
    }

    @Test
    void aSequenceThatGoesBack() {
        final AssertionError e = assertThrows(AssertionError.class,
                () -> ConformanceTest.checkSessionRules(List.of(put(5, 2, (byte) 1, 1), put(5, 1, (byte) 2, 2))));
        assertTrue(e.getMessage().contains("went back"), e.getMessage());
    }

    @Test
    void aWriteWithoutASession() {
        assertThrows(AssertionError.class, () -> ConformanceTest.checkSessionRules(List.of(put(0, 0, (byte) 1, 1))));
    }

    @Test
    void retriesAndIncreasingSequencesPass() {
        ConformanceTest.checkSessionRules(List.of(put(5, 1, (byte) 1, 1), put(5, 1, (byte) 1, 2), put(5, 2, (byte) 2, 3),
                put(6, 1, (byte) 2, 4)));
    }
}
