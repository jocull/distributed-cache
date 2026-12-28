package com.github.jocull.raftcache.lib.communication;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class KeyDataPersistInputTest {

    @Test
    void testNullKeyNamesAxis() {
        final NullPointerException ex = assertThrows(NullPointerException.class,
                () -> new KeyDataPersistInput(null),
                "A null key must be refused at the constructor");
        assertEquals("key", ex.getMessage(),
                "A constructor carrier must name the dependency it refuses");
    }

    @Test
    void testValidConstructionSanity() {
        final KeyDataPersistInput input = new KeyDataPersistInput("key-1");
        assertNotNull(input);
        assertEquals("key-1", input.getKey());
        assertEquals(input, new KeyDataPersistInput("key-1"));
        assertEquals(input.hashCode(), new KeyDataPersistInput("key-1").hashCode());
    }
}
