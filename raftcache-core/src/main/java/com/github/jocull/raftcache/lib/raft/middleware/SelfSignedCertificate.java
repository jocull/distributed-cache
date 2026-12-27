package com.github.jocull.raftcache.lib.raft.middleware;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Date;

/**
 * Generates a self-signed X.509 identity for the TLS server side, in-JVM and with no
 * dependency beyond the JDK. The certificate is hand-encoded in DER (version v3,
 * SHA256withRSA, CN=raftcache, basicConstraints CA:true, keyUsage
 * digitalSignature|keyEncipherment); clients trust it by construction — the client-side
 * trust manager accepts any self-signed certificate, and hostname verification is off
 * (see {@link SocketChannelMiddleware}). Regenerated on every process start; that is
 * enough for encryption, and a shared identity is what {@code --keystore} is for.
 */
final class SelfSignedCertificate {
    private static final String ALIAS = "raftcache";
    private static final byte[] SHA256_WITH_RSA = oid("1.2.840.113549.1.1.11");

    private SelfSignedCertificate() {
    }

    static KeyStore generate() {
        try {
            final KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            final KeyPair pair = generator.generateKeyPair();

            final Instant now = Instant.now().minus(1, ChronoUnit.DAYS);
            final Instant notAfter = Instant.now().plus(3650, ChronoUnit.DAYS);
            final byte[] tbs = tbsCertificate(pair, now, notAfter);

            final Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initSign(pair.getPrivate());
            signature.update(tbs);
            final byte[] signatureBytes = signature.sign();

            final byte[] certificate = sequence(tbs, algorithmIdentifier(), bitString(signatureBytes));

            final CertificateFactory factory = CertificateFactory.getInstance("X.509");
            final X509Certificate cert = (X509Certificate) factory.generateCertificate(
                    new ByteArrayInputStream(certificate));

            final KeyStore store = KeyStore.getInstance("JKS");
            store.load(null, null);
            store.setKeyEntry(ALIAS, pair.getPrivate(),
                    new char[0], new X509Certificate[]{cert});
            return store;
        } catch (Exception e) {
            throw new IllegalStateException("Could not generate a self-signed certificate for TLS", e);
        }
    }

    private static byte[] tbsCertificate(KeyPair pair, Instant notBefore, Instant notAfter) {
        final byte[] name = name();
        final byte[] validity = sequence(utcTime(notBefore), utcTime(notAfter));
        final byte[] publicKey = publicKeyInfo(pair);
        final byte[] extensions = extensions();
        final ByteArrayOutputStream body = new ByteArrayOutputStream();
        try {
            body.write(tlv(0xA0, tlv(0x02, new byte[]{2}))); // [0] EXPLICIT version v3
            body.write(tlv(0x02, BigInteger.valueOf(1).toByteArray())); // serial 1
            body.write(algorithmIdentifier());
            body.write(name); // issuer
            body.write(validity);
            body.write(name); // subject (self-signed)
            body.write(publicKey);
            body.write(tlv(0xA3, extensions)); // [3] EXPLICIT extensions
        } catch (IOException e) {
            throw new IllegalStateException("certificate encoding failed", e);
        }
        return sequence(body.toByteArray());
    }

    private static byte[] publicKeyInfo(KeyPair pair) {
        return pair.getPublic().getEncoded(); // X.509 SubjectPublicKeyInfo encoding
    }

    private static byte[] algorithmIdentifier() {
        return sequence(tlv(0x06, SHA256_WITH_RSA), tlv(0x05, new byte[0])); // OID + NULL
    }

    private static byte[] name() {
        // CN=raftcache, as a single RDN.
        final byte[] attribute = sequence(tlv(0x06, oid("2.5.4.3")),
                tlv(0x0C, "raftcache".getBytes(StandardCharsets.UTF_8)));
        return sequence(tlv(0x31, attribute)); // SEQUENCE of SETs
    }

    private static byte[] extensions() {
        final byte[] basicConstraints = sequence(tlv(0x01, new byte[]{(byte) 0xFF})); // CA:true
        final byte[] keyUsage = tlv(0x03, new byte[]{0x05, (byte) 0xA0}); // digitalSignature + keyEncipherment
        final ByteArrayOutputStream body = new ByteArrayOutputStream();
        try {
            body.write(extension(oid("2.5.29.19"), true, basicConstraints));
            body.write(extension(oid("2.5.29.15"), true, keyUsage));
        } catch (IOException e) {
            throw new IllegalStateException("extension encoding failed", e);
        }
        return sequence(body.toByteArray());
    }

    private static byte[] extension(byte[] oid, boolean critical, byte[] value) {
        final ByteArrayOutputStream body = new ByteArrayOutputStream();
        try {
            body.write(tlv(0x06, oid));
            body.write(tlv(0x01, new byte[]{critical ? (byte) 0xFF : 0x00}));
            body.write(tlv(0x04, value)); // OCTET STRING wrapping the extension value
        } catch (IOException e) {
            throw new IllegalStateException("extension encoding failed", e);
        }
        return sequence(body.toByteArray());
    }

    private static byte[] utcTime(Instant instant) {
        final Date date = Date.from(instant);
        // UTCTime: YYMMDDHHMMSSZ, valid 1950-2049 — the 10-year window fits.
        final String text = String.format("%02d%02d%02d%02d%02d%02dZ",
                date.getYear() % 100, date.getMonth() + 1, date.getDate(),
                date.getHours(), date.getMinutes(), date.getSeconds());
        return tlv(0x17, text.getBytes(StandardCharsets.US_ASCII));
    }

    private static byte[] oid(String dotted) {
        final String[] parts = dotted.split("\\.");
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(Integer.parseInt(parts[0]) * 40 + Integer.parseInt(parts[1]));
        for (int i = 2; i < parts.length; i++) {
            int value = Integer.parseInt(parts[i]);
            final int[] base128 = new int[8];
            int count = 0;
            do {
                base128[count++] = value & 0x7F;
                value >>>= 7;
            } while (value != 0);
            for (int j = count - 1; j > 0; j--) {
                out.write(base128[j] | 0x80);
            }
            out.write(base128[0]);
        }
        return out.toByteArray();
    }

    private static byte[] sequence(byte[]... parts) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            for (byte[] part : parts) {
                out.write(part);
            }
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        return tlv(0x30, out.toByteArray());
    }

    private static byte[] bitString(byte[] bytes) {
        final byte[] wrapped = new byte[bytes.length + 1];
        wrapped[0] = 0; // zero unused bits
        System.arraycopy(bytes, 0, wrapped, 1, bytes.length);
        return tlv(0x03, wrapped);
    }

    private static byte[] tlv(int tag, byte[] content) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            out.write(tag);
            writeLength(out, content.length);
            out.write(content);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        return out.toByteArray();
    }

    private static void writeLength(OutputStream out, int length) throws IOException {
        if (length < 0x80) {
            out.write(length);
        } else if (length < 0x100) {
            out.write(0x81);
            out.write(length);
        } else {
            out.write(0x82);
            out.write((length >> 8) & 0xFF);
            out.write(length & 0xFF);
        }
    }
}
