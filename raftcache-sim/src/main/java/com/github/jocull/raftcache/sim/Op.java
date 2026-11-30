package com.github.jocull.raftcache.sim;

/** One operation in the recorded history. Mutable while in flight. */
final class Op {
    enum Type {
        READ, WRITE, CAS, DELETE,
        /** Synthetic: the state machine evicted or expired a key (as a side effect of a log entry). */
        REMOVE,
        /** A client registering its session; not part of the checked history. */
        REGISTER
    }

    /** OK and FAIL are definite outcomes; INFO means it may or may not have taken effect. */
    enum Status { PENDING, OK, FAIL, INFO }

    static final int SCRIPTED = -1;
    static final int SYSTEM = -2;

    final int id;
    /** Client number, or {@link #SCRIPTED} / {@link #SYSTEM}. */
    final int client;
    final Type type;
    final String key;
    /** WRITE, CAS: the value written. */
    final String value;
    /** WRITE: time to live, 0 for none. */
    final long ttlMs;
    /** CAS: the version expected. REMOVE: the version removed. */
    final long expectedVersion;
    /** The client session and sequence number (0 for none). */
    long session;
    long seq;

    long invokeMs = -1;
    long completeMs = -1;
    Status status = Status.PENDING;
    /** READ: the value and version read (null and 0 for absent). */
    String readValue;
    long readVersion;
    /** WRITE, successful CAS: the version written. */
    long writtenVersion;
    /** CAS: whether it applied; if not, the version found instead. */
    boolean casResult;
    long observedVersion;
    /** DELETE: whether the key existed. */
    boolean deleteExisted;
    /** The latest attempt: where it was proposed in the log (-1 if never proposed). */
    long proposedIndex = -1;
    long proposedTerm;
    int attempts;
    /** The last attempt known to be lost (so a loss is acted on once). */
    int lostAttempt;

    Op(int id, int client, Type type, String key, String value, long ttlMs, long expectedVersion) {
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
