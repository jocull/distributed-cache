package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.core.MembershipPolicy;

import java.security.SecureRandom;
import java.util.HexFormat;

/**
 * Member ids: {@code name#incarnation}. The name is the node's stable configured name (its
 * certificate names it); the incarnation is new on every process start, because a process
 * that lost its memory must never vote under an id that voted before (docs/PLAN.md D1). The
 * leader tells incarnations of one name apart by when each was added (MembershipPolicy).
 */
public final class NodeIds {
    private static final SecureRandom RANDOM = new SecureRandom();

    private NodeIds() {
    }

    /** A fresh id for this process start: 48 random bits, so restarts never collide. */
    public static String newIncarnation(String name) {
        checkName(name);
        final byte[] b = new byte[6];
        RANDOM.nextBytes(b);
        return name + "#" + HexFormat.of().formatHex(b);
    }

    public static String nameOf(String id) {
        return MembershipPolicy.nameOf(id);
    }

    /** Names: 1 to 63 of letters, digits, '-', '_' and '.' (so a DNS name can be one). */
    public static void checkName(String name) {
        if (name == null || name.isEmpty() || name.length() > 63 || !name.matches("[A-Za-z0-9._-]+")) {
            throw new IllegalArgumentException("bad node name '" + name + "': use 1-63 letters, digits, '-', '_' or '.'");
        }
    }
}
