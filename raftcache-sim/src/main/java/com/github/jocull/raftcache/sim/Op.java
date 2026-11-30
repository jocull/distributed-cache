package com.github.jocull.raftcache.sim;

/**
 * One operation in a recorded history, checked by {@link LinearizabilityChecker}. Mutable while
 * in flight. Public so histories recorded against real processes (raftcache-it) can be checked
 * by the same code as simulated ones.
 */
public final class Op {
    public enum Type {
        READ, WRITE, CAS, DELETE,
        /** Synthetic: the state machine evicted or expired a key (as a side effect of a log entry). */
        REMOVE,
        /** A client registering its session; not part of the checked history. */
        REGISTER
    }

    /** OK and FAIL are definite outcomes; INFO means it may or may not have taken effect. */
    public enum Status { PENDING, OK, FAIL, INFO }

    /** Separates a value from its padding in the stored bytes. */
    public static final char PAD = '|';
    public static final int SCRIPTED = -1;
    public static final int SYSTEM = -2;

    public final int id;
    /** Client number, or {@link #SCRIPTED} / {@link #SYSTEM}. */
    public final int client;
    public final Type type;
    public final String key;
    /** WRITE, CAS: the value written. */
    public final String value;
    /** WRITE: time to live, 0 for none. */
    public final long ttlMs;
    /** CAS: the version expected. REMOVE: the version removed. */
    public final long expectedVersion;
    /**
     * WRITE, CAS: bytes of padding stored after the value (heavy workloads). The history keeps
     * only the short value; reads strip the padding (see {@link #PAD}).
     */
    public int padBytes;
    /** The client session and sequence number (0 for none). */
    public long session;
    public long seq;

    public long invokeMs = -1;
    public long completeMs = -1;
    public Status status = Status.PENDING;
    /** READ: the value and version read (null and 0 for absent). */
    public String readValue;
    public long readVersion;
    /** WRITE, successful CAS: the version written. */
    public long writtenVersion;
    /** CAS: whether it applied; if not, the version found instead. */
    public boolean casResult;
    public long observedVersion;
    /** DELETE: whether the key existed. */
    public boolean deleteExisted;
    /** The latest attempt: where it was proposed in the log (-1 if never proposed). */
    long proposedIndex = -1;
    long proposedTerm;
    int attempts;
    /** The last attempt known to be lost (so a loss is acted on once). */
    int lostAttempt;

    public Op(int id, int client, Type type, String key, String value, long ttlMs, long expectedVersion) {
        this.id = id;
        this.client = client;
        this.type = type;
        this.key = key;
        this.value = value;
        this.ttlMs = ttlMs;
        this.expectedVersion = expectedVersion;
    }

    boolean isClientOp() {
        return client >= 0 && type != Type.REGISTER;
    }

    @Override
    public String toString() {
        final boolean ok = status == Status.OK;
        final String body = switch (type) {
            case READ -> "read " + key + (ok ? " -> " + readValue + "@" + readVersion : "");
            case WRITE -> "write " + key + "=" + value + (ttlMs > 0 ? " ttl=" + ttlMs : "") + (ok ? " -> @" + writtenVersion : "");
            case CAS -> "cas " + key + "@" + expectedVersion + "->" + value
                    + (ok ? (casResult ? " -> @" + writtenVersion : " -> failed, at @" + observedVersion) : "");
            case DELETE -> "delete " + key + (ok ? " -> existed=" + deleteExisted : "");
            case REMOVE -> "removed " + key + "@" + expectedVersion;
            case REGISTER -> "register";
        };
        final String who = client >= 0 ? "c" + client + (session > 0 ? " s" + session + "/" + seq : "")
                : client == SYSTEM ? "system" : "script";
        return "op" + id + "[" + who + " " + body + " " + status + " @" + invokeMs + ".." + completeMs + "]";
    }
}
