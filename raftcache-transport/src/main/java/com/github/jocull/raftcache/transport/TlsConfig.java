package com.github.jocull.raftcache.transport;

import io.grpc.netty.GrpcSslContexts;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.SslContext;

import javax.net.ssl.SSLException;
import java.nio.file.Path;
import java.util.Objects;

/**
 * TLS material for one node, as PEM files: its certificate chain, its PKCS#8 private key, and
 * the CA certificates it trusts. Peers use mutual TLS: each side presents its certificate and
 * accepts only certificates issued by a trusted CA.
 */
public record TlsConfig(Path certificateChain, Path privateKey, Path trustedCertificates) {
    public TlsConfig {
        Objects.requireNonNull(certificateChain);
        Objects.requireNonNull(privateKey);
        Objects.requireNonNull(trustedCertificates);
    }

    /** A server context; with {@code requireClientCertificates}, mutual TLS. */
    public SslContext serverContext(boolean requireClientCertificates) throws SSLException {
        return GrpcSslContexts.forServer(certificateChain.toFile(), privateKey.toFile())
                .trustManager(trustedCertificates.toFile())
                .clientAuth(requireClientCertificates ? ClientAuth.REQUIRE : ClientAuth.OPTIONAL)
                .build();
    }

    /** A client context that presents this node's certificate and verifies the server's. */
    public SslContext clientContext() throws SSLException {
        return GrpcSslContexts.forClient()
                .keyManager(certificateChain.toFile(), privateKey.toFile())
                .trustManager(trustedCertificates.toFile())
                .build();
    }
}
