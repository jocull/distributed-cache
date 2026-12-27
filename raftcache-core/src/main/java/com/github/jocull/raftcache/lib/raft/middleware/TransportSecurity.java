package com.github.jocull.raftcache.lib.raft.middleware;

import java.util.Objects;

/**
 * Immutable transport-security settings for a {@link SocketChannelMiddleware}: whether the
 * wire is TLS, the static password a dialer must present in its {@link Handshake}, and
 * (server side only) an optional keystore to serve the TLS identity from instead of a
 * generated self-signed certificate.
 *
 * <p>Defaults are today's plaintext, password-less wire: {@link #plaintext()}. A password
 * may be set with TLS off (checked in the handshake, over plaintext — weaker, but the
 * check still holds), and TLS with no password (encryption only). Passwords are never
 * logged; {@link #toString()} redacts them.
 */
public final class TransportSecurity {
    private final boolean tls;
    private final String password;
    private final String keystorePath;
    private final String keystorePassword;

    public TransportSecurity(boolean tls, String password, String keystorePath, String keystorePassword) {
        this.tls = tls;
        this.password = password == null || password.isEmpty() ? null : password;
        this.keystorePath = keystorePath == null || keystorePath.isBlank() ? null : keystorePath.trim();
        this.keystorePassword = keystorePassword == null || keystorePassword.isEmpty() ? null : keystorePassword;
    }

    /** The default: plaintext, no password. */
    public static TransportSecurity plaintext() {
        return new TransportSecurity(false, null, null, null);
    }

    /** TLS with a generated self-signed certificate, no password. */
    public static TransportSecurity tls() {
        return new TransportSecurity(true, null, null, null);
    }

    /** TLS (generated self-signed certificate) plus the static password. */
    public static TransportSecurity tlsWithPassword(String password) {
        return new TransportSecurity(true, password, null, null);
    }

    public boolean tlsEnabled() {
        return tls;
    }

    /** The static password, or null when none is configured. Never log this. */
    public String password() {
        return password;
    }

    /** Server-side keystore path (JKS or PKCS12), or null to generate a self-signed identity. */
    public String keystorePath() {
        return keystorePath;
    }

    public String keystorePassword() {
        return keystorePassword;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        TransportSecurity other = (TransportSecurity) o;
        return tls == other.tls
                && Objects.equals(password, other.password)
                && Objects.equals(keystorePath, other.keystorePath)
                && Objects.equals(keystorePassword, other.keystorePassword);
    }

    @Override
    public int hashCode() {
        return Objects.hash(tls, password, keystorePath, keystorePassword);
    }

    @Override
    public String toString() {
        return "TransportSecurity{tls=" + tls
                + ", password=" + (password == null ? "none" : "<redacted>")
                + ", keystorePath=" + keystorePath + '}';
    }
}
