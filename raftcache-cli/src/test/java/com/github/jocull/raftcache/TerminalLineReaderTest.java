package com.github.jocull.raftcache;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * What is assertable about the terminal reader without a terminal: when stdin is not
 * a TTY the raw-mode setup must fail <em>cleanly</em> (an IOException, nothing left
 * changed) — that is exactly the REPL's fallback condition — and the Ctrl+C command
 * watcher (a reader built directly, no TTY needed) must fire its callback on the first
 * 0x03 byte and stop firing once the watch ends.
 */
final class TerminalLineReaderTest {

    @Test
    void openFailsWithoutATty() {
        assumeTrue(System.console() == null,
                "stdin is a TTY in this environment; the fallback path cannot be asserted here");
        assertThrows(IOException.class, () -> TerminalLineReader.open("x> "));
    }

    @Test
    void commandWatchFiresOnCtrlCByteAndStopsAfterEnd() throws InterruptedException {
        // The watcher only reads System.in, so a byte stream stands in for a terminal:
        // one 0x03 (Ctrl+C) while the watch is active, one after endCommandWatch().
        final InputStream originalIn = System.in;
        final AtomicInteger fired = new AtomicInteger();
        final CountDownLatch first = new CountDownLatch(1);
        final TerminalLineReader reader = new TerminalLineReader(null, null);
        try {
            System.setIn(new ByteArrayInputStream(new byte[]{0x03}));
            reader.beginCommandWatch(() -> {
                fired.incrementAndGet();
                first.countDown();
            });
            assertTrue(first.await(2, TimeUnit.SECONDS),
                    "the watcher must fire the callback on the first 0x03 byte");

            reader.endCommandWatch();
            System.setIn(new ByteArrayInputStream(new byte[]{0x03}));
            Thread.sleep(300); // generous: the drain poll is 20 ms
            assertEquals(1, fired.get(),
                    "a 0x03 byte after endCommandWatch must not re-fire the callback "
                            + "(the callback reference is cleared with the active flag)");
        } finally {
            reader.endCommandWatch();
            System.setIn(originalIn);
        }
    }
}
