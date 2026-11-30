package com.github.jocull.raftcache.core;

import java.util.Objects;

/**
 * A single-server membership change. Promote a learner only once it has caught up. An added
 * learner brings its addresses; {@code info.addedAt} is ignored, since the leader stamps the
 * index of the entry that carries the change.
 */
public record ConfChange(Type type, String nodeId, MemberInfo info) {
    public enum Type {
        ADD_LEARNER,
        PROMOTE,
        REMOVE,
    }

    public ConfChange {
        Objects.requireNonNull(type);
        Objects.requireNonNull(nodeId);
        Objects.requireNonNull(info);
    }

    public static ConfChange addLearner(String nodeId) {
        return new ConfChange(Type.ADD_LEARNER, nodeId, MemberInfo.UNKNOWN);
    }

    public static ConfChange addLearner(String nodeId, String peerAddress, String clientAddress) {
        return new ConfChange(Type.ADD_LEARNER, nodeId, new MemberInfo(peerAddress, clientAddress, 0));
    }

    public static ConfChange promote(String nodeId) {
        return new ConfChange(Type.PROMOTE, nodeId, MemberInfo.UNKNOWN);
    }

    public static ConfChange remove(String nodeId) {
        return new ConfChange(Type.REMOVE, nodeId, MemberInfo.UNKNOWN);
    }
}
