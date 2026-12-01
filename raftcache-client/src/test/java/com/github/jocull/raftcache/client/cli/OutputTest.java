package com.github.jocull.raftcache.client.cli;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class OutputTest {
    @Test
    void textIsQuotedAndBinaryIsHex() {
        assertEquals("\"hello\"", Output.quoted("hello".getBytes(StandardCharsets.UTF_8)));
        assertEquals("\"say \\\"hi\\\"\\n\"", Output.quoted("say \"hi\"\n".getBytes(StandardCharsets.UTF_8)));
        assertEquals("\"héllo\"", Output.quoted("héllo".getBytes(StandardCharsets.UTF_8)));
        assertEquals("0x00ff", Output.quoted(new byte[] {0, (byte) 0xff}));
        assertNull(Output.text(new byte[] {(byte) 0xc3}), "a broken UTF-8 sequence is binary");
        assertNull(Output.text(new byte[] {'a', 7}), "a control character is binary");
        assertEquals("AP8=", Output.jsonValue(new byte[] {0, (byte) 0xff}));
    }

    @Test
    void json() {
        final Map<String, Object> m = new LinkedHashMap<>();
        m.put("s", "a\"b\\c\n\u0001");
        m.put("n", 42L);
        m.put("b", true);
        m.put("null", null);
        m.put("list", List.of(1, "x"));
        m.put("map", Map.of("k", "v"));
        assertEquals("{\"s\":\"a\\\"b\\\\c\\n\\u0001\",\"n\":42,\"b\":true,\"null\":null,\"list\":[1,\"x\"],"
                + "\"map\":{\"k\":\"v\"}}", Output.Json.write(m));
    }

    @Test
    void humanNumbers() {
        assertEquals("512 B", Output.bytes(512));
        assertEquals("1.5 KB", Output.bytes(1536));
        assertEquals("256 MB", Output.bytes(256L << 20));
        assertEquals("250ms", Output.duration(Duration.ofMillis(250)));
        assertEquals("1.2s", Output.duration(Duration.ofMillis(1200)));
        assertEquals("4m02s", Output.duration(Duration.ofSeconds(242)));
        assertEquals("n2", Output.name("n2#d30ff3f0c42a"));
    }
}
