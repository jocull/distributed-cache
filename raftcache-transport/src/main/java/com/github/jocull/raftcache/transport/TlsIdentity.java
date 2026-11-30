package com.github.jocull.raftcache.transport;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;

import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import java.security.cert.Certificate;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Who is on the other end of a TLS connection, as far as its certificate says: the DNS names
 * in its subject alternative names. Certificates come from the cluster CA, so a name in one is
 * the CA's statement of who holds it.
 */
public final class TlsIdentity {
    /** The calling connection's TLS session, for handlers; null on plaintext connections. */
    static final Context.Key<SSLSession> SSL_SESSION = Context.key("raftcache-ssl-session");

    private TlsIdentity() {
    }

    /** Puts each call's TLS session into its {@link Context}. */
    static ServerInterceptor interceptor() {
        return new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
                                                               ServerCallHandler<Q, R> next) {
                final SSLSession session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
                if (session == null) {
                    return next.startCall(call, headers);
                }
                return Contexts.interceptCall(Context.current().withValue(SSL_SESSION, session), call, headers, next);
            }
        };
    }

    /**
     * The DNS names of the verified client certificate on {@code session}; empty if the client
     * presented none.
     */
    static Set<String> dnsNames(SSLSession session) {
        final Certificate[] chain;
        try {
            chain = session.getPeerCertificates();
        } catch (SSLPeerUnverifiedException e) {
            return Set.of();
        }
        if (chain.length == 0 || !(chain[0] instanceof X509Certificate leaf)) {
            return Set.of();
        }
        return dnsNames(leaf);
    }

    static Set<String> dnsNames(X509Certificate cert) {
        final TreeSet<String> names = new TreeSet<>();
        try {
            final Collection<List<?>> sans = cert.getSubjectAlternativeNames();
            if (sans != null) {
                for (List<?> san : sans) {
                    if (san.size() >= 2 && Integer.valueOf(2).equals(san.get(0)) && san.get(1) instanceof String dns) {
                        names.add(dns);
                    }
                }
            }
        } catch (CertificateParsingException e) {
            return Set.of();
        }
        return names;
    }

    /** True if the client presented a certificate the server's trust store verified. */
    static boolean hasVerifiedClientCertificate(SSLSession session) {
        try {
            return session.getPeerCertificates().length > 0;
        } catch (SSLPeerUnverifiedException e) {
            return false;
        }
    }
}
