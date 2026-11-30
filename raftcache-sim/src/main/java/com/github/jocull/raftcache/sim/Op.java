package com.github.jocull.raftcache.sim;

/** One client operation in the recorded history. Mutable while in flight. */
final class Op {
    enum Type { READ, WRITE, CAS }

    /** OK and FAIL are definite outcomes; INFO means it may or may not have taken effect. */
    enum Status { PENDING, OK, FAIL, INFO }

    final int id;
    final int client;
    final Type type;
    final String key;
    /** WRITE: value written. CAS: the new value. */
    final String value;
    /** CAS: the expected current value (null for absent). */
    final String expected;
    long invokeMs = -1;
    long completeMs = -1;
    Status status = Status.PENDING;
    /** READ: the value read (null for absent). */
    String readResult;
    /** CAS: whether it swapped. */
    boolean casResult;
    /** WRITE/CAS: where the proposal landed in the log (-1 if never proposed). */
    long proposedIndex = -1;
    long proposedTerm;

    Op(int id, int client, Type type, String key, String value, String expected) {
        this.id = id;
        this.client = client;
        this.type = type;
        this.key = key;
        this.value = value;
        this.expected = expected;
    }

    @Override
    public String toString() {
        final String body = switch (type) {
            case READ -> "read " + key + (status == Status.OK ? " -> " + readResult : "");
            case WRITE -> "write " + key + "=" + value;
            case CAS -> "cas " + key + " " + expected + "->" + value + (status == Status.OK ? " -> " + casResult : "");
        };
        return "op" + id + "[c" + client + " " + body + " " + status + " @" + invokeMs + ".." + completeMs + "]";
    }
}
