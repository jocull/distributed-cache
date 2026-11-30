package com.github.jocull.raftcache.core;

import java.util.Objects;

/**
 * A member's entry in the replicated address book: where peers and clients reach it, and the
 * log index of the change that added it. Addresses are opaque to the core. Every node, and any
 * client that asks, sees the same entries, because they travel in the log like the rest of the
 * configuration.
 *
 * @param peerAddress   host:port for Raft traffic; empty when unknown (founding members of a test cluster)
 * @param clientAddress host:port for clients and admin calls; empty when unknown
 * @param addedAt       the index of the configuration entry that added the member; 0 for founding members.
 *                      A later addition of the same name is a newer incarnation of it.
 */
public record MemberInfo(String peerAddress, String clientAddress, long addedAt) {
    public static final MemberInfo UNKNOWN = new MemberInfo("", "", 0);

    public MemberInfo {
        Objects.requireNonNull(peerAddress);
        Objects.requireNonNull(clientAddress);
        if (addedAt < 0) {
            throw new IllegalArgumentException("addedAt must be >= 0: " + addedAt);
        }
    }

    MemberInfo addedAt(long index) {
        return new MemberInfo(peerAddress, clientAddress, index);
    }
}
