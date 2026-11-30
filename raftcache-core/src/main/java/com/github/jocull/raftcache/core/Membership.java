package com.github.jocull.raftcache.core;

import java.util.Collections;
import java.util.Objects;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * A cluster configuration: the voters (who elect leaders and form commit majorities) and the
 * learners (who receive the log but have no vote). Sets are sorted so iteration order is
 * deterministic.
 */
public record Membership(SortedSet<String> voters, SortedSet<String> learners) {
    public static final Membership EMPTY = new Membership(new TreeSet<>(), new TreeSet<>());

    public Membership {
        voters = Collections.unmodifiableSortedSet(new TreeSet<>(voters));
        learners = Collections.unmodifiableSortedSet(new TreeSet<>(learners));
        for (String v : voters) {
            if (learners.contains(v)) {
                throw new IllegalArgumentException(v + " cannot be both voter and learner");
            }
        }
    }

    public static Membership ofVoters(Iterable<String> voterIds) {
        final TreeSet<String> v = new TreeSet<>();
        voterIds.forEach(v::add);
        return new Membership(v, new TreeSet<>());
    }

    public boolean isVoter(String id) {
        return voters.contains(id);
    }

    public boolean contains(String id) {
        return voters.contains(id) || learners.contains(id);
    }

    /** Every member, voters first, each group sorted. */
    public SortedSet<String> members() {
        final TreeSet<String> all = new TreeSet<>(voters);
        all.addAll(learners);
        return all;
    }

    public int majority() {
        return voters.size() / 2 + 1;
    }

    /**
     * Applies a single-server change (Raft thesis §4.1), validating that it is legal against
     * this configuration.
     */
    public Membership apply(ConfChange change) {
        Objects.requireNonNull(change);
        final String id = change.nodeId();
        final TreeSet<String> v = new TreeSet<>(voters);
        final TreeSet<String> l = new TreeSet<>(learners);
        switch (change.type()) {
            case ADD_LEARNER -> {
                if (contains(id)) {
                    throw new IllegalArgumentException(id + " is already a member");
                }
                l.add(id);
            }
            case PROMOTE -> {
                if (!learners.contains(id)) {
                    throw new IllegalArgumentException(id + " is not a learner");
                }
                l.remove(id);
                v.add(id);
            }
            case REMOVE -> {
                if (!contains(id)) {
                    throw new IllegalArgumentException(id + " is not a member");
                }
                if (voters.contains(id) && voters.size() == 1) {
                    throw new IllegalArgumentException("cannot remove the last voter " + id);
                }
                v.remove(id);
                l.remove(id);
            }
        }
        return new Membership(v, l);
    }
}
