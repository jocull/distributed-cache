package com.github.jocull.raftcache.cache;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CacheCodecTest {
    private static List<CacheCommand> samples() {
        final TreeMap<String, String> meta = new TreeMap<>();
        meta.put("content-type", "text/plain; charset=utf-8");
        meta.put("ünïcödé", "✓");
        return List.of(
                new CacheCommand.RegisterSession(),
                new CacheCommand.Tick(),
                new CacheCommand.SetLimits(new CacheLimits(1_000, 2_000, 3, 4_000)),
                new CacheCommand.Put(0, 0, "k", new byte[0]),
                new CacheCommand.Put(7, 3, "ключ", "значение".getBytes(StandardCharsets.UTF_8), meta, 5_000, 12),
                new CacheCommand.Put(1, Long.MAX_VALUE, "k", new byte[]{0, -1, 127}, new TreeMap<>(), 0, CacheCommand.ABSENT),
                new CacheCommand.Delete(0, 0, "k", CacheCommand.ANY_VERSION),
                new CacheCommand.Delete(9, 1, "k", 44));
    }

    @Test
    void everyCommandRoundTrips() throws Exception {
        for (CacheCommand c : samples()) {
            final CacheCodec.Envelope env = CacheCodec.decode(CacheCodec.encode(123_456_789L, c));
            assertEquals(123_456_789L, env.stampMs());
            assertEquals(c, env.command());
        }
    }

    /** Pins the format: changing it breaks logs and snapshots already written, so it must be deliberate. */
    @Test
    void encodingIsStable() {
        final byte[] encoded = CacheCodec.encode(1, new CacheCommand.Delete(2, 3, "k", -1));
        assertEquals("[1, 0, 0, 0, 0, 0, 0, 0, 1, 4, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 1, 107, "
                + "-1, -1, -1, -1, -1, -1, -1, -1]", Arrays.toString(encoded));
    }

    @Test
    void malformedInputIsRejected() {
        final byte[] good = CacheCodec.encode(1, samples().get(4));
        assertThrows(CacheCodec.MalformedException.class, () -> CacheCodec.decode(new byte[0]));
        assertThrows(CacheCodec.MalformedException.class, () -> CacheCodec.decode(Arrays.copyOf(good, good.length - 1)));
        assertThrows(CacheCodec.MalformedException.class, () -> CacheCodec.decode(Arrays.copyOf(good, good.length + 1)));
        final byte[] badFormat = good.clone();
        badFormat[0] = 2;
        assertThrows(CacheCodec.MalformedException.class, () -> CacheCodec.decode(badFormat));
        final byte[] badTag = good.clone();
        badTag[9] = 99;
        assertThrows(CacheCodec.MalformedException.class, () -> CacheCodec.decode(badTag));
        final byte[] hugeLength = good.clone();
        hugeLength[26] = 127; // the key length's high byte
        assertThrows(CacheCodec.MalformedException.class, () -> CacheCodec.decode(hugeLength));
        final byte[] emptyKey = CacheCodec.encode(1, new CacheCommand.Delete(0, 0, "k", -1));
        emptyKey[29] = 0; // key length 1 -> 0, plus a trailing byte
        assertThrows(CacheCodec.MalformedException.class, () -> CacheCodec.decode(emptyKey));
    }

    /** Random corruption must only ever produce a clean rejection or a valid command, never another exception. */
    @Test
    void corruptedInputNeverThrowsAnythingElse() {
        final Random rnd = new Random(1);
        final List<CacheCommand> samples = samples();
        for (int i = 0; i < 20_000; i++) {
            final byte[] data = CacheCodec.encode(rnd.nextLong(), samples.get(rnd.nextInt(samples.size())));
            final int flips = 1 + rnd.nextInt(3);
            for (int f = 0; f < flips; f++) {
                data[rnd.nextInt(data.length)] = (byte) rnd.nextInt(256);
            }
            final byte[] input = rnd.nextInt(4) == 0 ? Arrays.copyOf(data, rnd.nextInt(data.length + 1)) : data;
            try {
                CacheCodec.decode(input);
            } catch (CacheCodec.MalformedException expected) {
                // fine
            }
        }
    }
}
