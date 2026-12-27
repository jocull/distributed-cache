package com.github.jocull.raftcache.lib.client;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The flag grammar of {@link DriverOptions#fromFlags(String...)} ({@code STRESS-CHAOS.md} §4,
 * shared by the scenario tests and the specced {@code ClientMain bench}).
 *
 * <p>The contract under test: a flag <em>not given</em> falls back to
 * {@link DriverOptions#defaults()}; a flag <em>given</em> is honored as typed, and if its
 * value fails the constructor's own validation ({@code rate}, {@code keyspace},
 * {@code threads}, {@code attempts} must be {@code >= 1}) it is <b>rejected</b> — never
 * silently replaced by the default. In particular an explicit {@code 0} (a legal spelling on
 * the command line) must not collide with the "unspecified" state, and the same must hold for
 * the seed flag, whose valid domain includes every 64-bit value.
 */
class DriverOptionsTest {

    @Test
    void it1ExplicitZeroIsRejectedRatherThanSilentlyDefaulted() {
        for (final String flag : new String[]{"--rate", "--keyspace", "--threads", "--attempts"}) {
            assertThrows(IllegalArgumentException.class,
                    () -> DriverOptions.fromFlags("--duration=30s", flag, "0"),
                    flag + " 0 must be rejected with a validation error; silently substituting "
                            + "that flag's default hides the misparse and runs a workload the "
                            + "requester never asked for");
        }
    }

    @Test
    void it2ExplicitLongMinValueSeedIsHonored() {
        // Long.MIN_VALUE is a perfectly valid seed; it must not be mistaken for
        // "seed not specified".
        final DriverOptions options = DriverOptions.fromFlags(
                "--duration=30s", "--seed", "-9223372036854775808");
        assertEquals(Long.MIN_VALUE, options.seed(),
                "--seed -9223372036854775808 must be honored verbatim; the requested "
                        + "deterministic seed was lost to the unset-sentinel check");
    }

    @Test
    void it3ExplicitValuesAreHonoredOverTheDefaults() {
        final DriverOptions options = DriverOptions.fromFlags(
                "--duration=30s", "--rate", "5", "--keyspace", "16", "--threads", "2",
                "--attempts", "7", "--seed", "42");
        assertEquals(5, options.rate());
        assertEquals(16, options.keySpace());
        assertEquals(2, options.threads());
        assertEquals(7, options.maxAttempts());
        assertEquals(42L, options.seed());
    }

    @Test
    void it5TlsAndPasswordParseWithPlaintextDefaults() {
        final DriverOptions defaults = DriverOptions.fromFlags("--duration=30s");
        assertFalse(defaults.tls(), "TLS must default to off");
        assertNull(defaults.password(), "password must default to none");

        final DriverOptions secure = DriverOptions.fromFlags(
                "--duration=30s", "--tls", "true", "--password", "s3cret");
        assertTrue(secure.tls(), "--tls true must be honored");
        assertEquals("s3cret", secure.password(), "--password must be honored");

        final DriverOptions passwordOnly = DriverOptions.fromFlags(
                "--duration=30s", "--password", "pw");
        assertFalse(passwordOnly.tls(), "password without --tls stays plaintext");
        assertEquals("pw", passwordOnly.password());

        assertThrows(IllegalArgumentException.class,
                () -> DriverOptions.fromFlags("--duration=30s", "--tls", "yes"),
                "--tls must be true or false");
    }

    @Test
    void it4ZeroBurstMeansDisabledWhileZeroDurationAndTimeoutStayRejected() {
        assertEquals(0, DriverOptions.fromFlags("--duration=30s", "--burst", "0").burstPercent(),
                "--burst 0 means 'no burst' (the documented 0-disables spelling) and must stay valid");
        assertThrows(IllegalArgumentException.class,
                () -> DriverOptions.fromFlags("--duration=0", "--rate", "5"),
                "--duration 0 must be rejected, as it is today");
        assertThrows(IllegalArgumentException.class,
                () -> DriverOptions.fromFlags("--duration=30s", "--timeout", "0"),
                "--timeout 0 must be rejected, as it is today");
    }
}
