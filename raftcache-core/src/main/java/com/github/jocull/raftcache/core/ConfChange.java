package com.github.jocull.raftcache.core;

import java.util.Objects;

/** A single-server membership change. Promote a learner only once it has caught up. */
public record ConfChange(Type type, String nodeId) {
    public enum Type {
        ADD_LEARNER,
        PROMOTE,
        REMOVE,
    }

    public ConfChange {
        Objects.requireNonNull(type);
        Objects.requireNonNull(nodeId);
    }

    public static ConfChange addLearner(String nodeId) {
        return new ConfChange(Type.ADD_LEARNER, nodeId);
    }

    public static ConfChange promote(String nodeId) {
        return new ConfChange(Type.PROMOTE, nodeId);
    }

    public static ConfChange remove(String nodeId) {
        return new ConfChange(Type.REMOVE, nodeId);
    }
}
