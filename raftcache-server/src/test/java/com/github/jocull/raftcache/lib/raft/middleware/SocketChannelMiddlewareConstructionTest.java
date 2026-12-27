package com.github.jocull.raftcache.lib.raft.middleware;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Non-happy-path intake of the middleware's bind-host axis (stage 7(c)).
 *
 * <p>Pre-fix the host constructor spoke the pre-campaign style: bare
 * {@code Objects.requireNonNull(host)} — an NPE with a {@code null} message, so the host
 * axis was never named. The 7(c) fix moves the head to the named 2-arg form in the house
 * constructor-carrier family; the no-arg constructor delegates here with the loopback
 * default, so a refused null died before the bind with no axis named — indistinguishable
 * from a failure deep in the channel wiring.
 */
public class SocketChannelMiddlewareConstructionTest {

    // --- Non-happy-path intake pins (stage 7(c)): the constructor-carrier axes must be named ---

    @Test
    void testNullHostNamesAxis() {
        // Pre-fix: NPE thrown (the guard sat in the right place) but its message is null —
        // the host axis was never named. Zero side effects: the refusal precedes the bind,
        // so no socket exists and no acceptor thread starts.
        final NullPointerException ex = assertThrows(NullPointerException.class,
                () -> new SocketChannelMiddleware((String) null),
                "A null host must be refused at the constructor");
        assertEquals("host", ex.getMessage(),
                "A constructor carrier must name the dependency it refuses");
    }

    @Test
    void testValidConstructionSanity() {
        // The legitimate-intake discrimination: a well-formed host still binds and its
        // wire address still reads back at the loopback prefix.
        try (final SocketChannelMiddleware middleware = new SocketChannelMiddleware("127.0.0.1")) {
            assertTrue(middleware.getAddress().getAddress().startsWith("127.0.0.1:"),
                    "The bound address must be the loopback host + an ephemeral port: "
                            + middleware.getAddress());
        }
    }

    // --- Fixed-port intake (REMOTE-CLIENT-D §2 D1): the port axis must be named before the bind ---

    /*
     * The new (String host, int port) constructor validates the port axis up front: an
     * out-of-range port dies before the bind with the axis named (no socket, no acceptor
     * thread). port 0 is the legal "ephemeral" value for the host-only constructor, so it
     * is the one a caller would plausibly mis-pass to the fixed-port form and expect to
     * bind an ephemeral port — it must instead be refused, forcing the host-only form.
     */
    @Test
    void testFixedPortOutOfRangeRefusedBeforeBind() {
        for (final int badPort : new int[]{0, -1, 70000}) {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> new SocketChannelMiddleware("127.0.0.1", badPort),
                    "port " + badPort + " is outside 1..65535 and must be refused");
            assertTrue(ex.getMessage().contains("port"),
                    "The refusal must name the port axis, was: " + ex.getMessage());
        }
    }

    /*
     * A null host to the fixed-port form is refused at the same intake as the host-only form:
     * the axis is named and the refusal precedes the bind.
     */
    @Test
    void testFixedPortNullHostNamesAxis() {
        final NullPointerException ex = assertThrows(NullPointerException.class,
                () -> new SocketChannelMiddleware(null, 12345),
                "A null host must be refused at the constructor");
        assertEquals("host", ex.getMessage(),
                "A constructor carrier must name the dependency it refuses");
    }
}
