package com.github.jocull.raftcache.client.cli;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ArgsTest {
    @Test
    void promptLinesSplitLikeAShell() {
        assertEquals(List.of("put", "motd", "hello world"), Args.tokenize("put motd \"hello world\""));
        assertEquals(List.of("put", "k", "it's"), Args.tokenize("put k \"it's\""));
        assertEquals(List.of("put", "k", "a \"q\" b"), Args.tokenize("put k 'a \"q\" b'"));
        assertEquals(List.of("put", "k", "line1\nline2"), Args.tokenize("put k \"line1\\nline2\""));
        assertEquals(List.of("put", "k", "a b"), Args.tokenize("  put   k a\\ b  "));
        assertEquals(List.of("put", "k", ""), Args.tokenize("put k \"\""));
        assertEquals(List.of(), Args.tokenize("   "));
        assertThrows(Args.UsageException.class, () -> Args.tokenize("put k \"open"));
    }

    @Test
    void durations() {
        assertEquals(Duration.ofMillis(500), Args.duration("t", "500ms"));
        assertEquals(Duration.ofSeconds(5), Args.duration("t", "5s"));
        assertEquals(Duration.ofMinutes(2), Args.duration("t", "2m"));
        assertEquals(Duration.ofHours(1), Args.duration("t", "1h"));
        assertEquals(Duration.ofMillis(1500), Args.duration("t", "1.5"), "a plain number is seconds");
        assertThrows(Args.UsageException.class, () -> Args.duration("t", "soon"));
        assertThrows(Args.UsageException.class, () -> Args.duration("t", "-1s"));
    }

    @Test
    void sizes() {
        assertEquals(512L << 20, Args.size("s", "512MB"));
        assertEquals(1L << 30, Args.size("s", "1GiB"));
        assertEquals(1536, Args.size("s", "1.5kb"));
        assertEquals(42, Args.size("s", "42"));
        assertEquals(42, Args.size("s", "42B"));
        assertThrows(Args.UsageException.class, () -> Args.size("s", "lots"));
    }

    @Test
    void addressMapsReplaceExactAddressesOnly() {
        final var map = Args.addressMap("n1:7001=localhost:17001, n2:7001=localhost:27001");
        assertEquals("localhost:17001", map.apply("n1:7001"));
        assertEquals("localhost:27001", map.apply("n2:7001"));
        assertEquals("n3:7001", map.apply("n3:7001"));
        assertThrows(Args.UsageException.class, () -> Args.addressMap("n1:7001"));
    }

    @Test
    void commandOptions() {
        final Args.Parsed p = Args.parse(List.of("k", "--meta", "a=1", "--meta=b=2", "--digest", "--", "--v"),
                Set.of("--meta"), Set.of("--digest"), null);
        assertEquals(List.of("k", "--v"), p.positional);
        assertEquals(List.of("a=1", "b=2"), p.all("--meta"));
        assertTrue(p.has("--digest"));
        assertThrows(Args.UsageException.class, () -> Args.parse(List.of("--nope"), Set.of(), Set.of(), null));
        assertThrows(Args.UsageException.class, () -> Args.parse(List.of("--meta"), Set.of("--meta"), Set.of(), null));
    }

    @Test
    void stdinIsTheLastArgumentAndKeepsItsBytes() {
        final byte[] binary = {(byte) 0xff, 0, 'a'};
        final Args.Parsed p = Args.parse(List.of("k"), Set.of(), Set.of(), binary);
        assertEquals(2, p.positional.size());
        assertArrayEquals(binary, p.bytes(1));
        assertArrayEquals("k".getBytes(StandardCharsets.UTF_8), p.bytes(0));
    }
}
