package com.github.jocull.raftcache.core;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * A cluster configuration: the voters (who elect leaders and form commit majorities), the
 * learners (who receive the log but have no vote), and the address book: one {@link MemberInfo}
 * per member. Sets and maps are sorted so iteration order is deterministic.
 */
public record Membership(SortedSet<String> voters, SortedSet<String> learners, SortedMap<String, MemberInfo> info) {
    public static final Membership EMPTY = new Membership(new TreeSet<>(), new TreeSet<>());

    /**
     * @param info entries for members only; a member without one gets {@link MemberInfo#UNKNOWN}
     */
    public Membership {
        voters = Collections.unmodifiableSortedSet(new TreeSet<>(voters));
        learners = Collections.unmodifiableSortedSet(new TreeSet<>(learners));
        for (String v : voters) {
            if (learners.contains(v)) {
                throw new IllegalArgumentException(v + " cannot be both voter and learner");
            }
        }
        final TreeMap<String, MemberInfo> full = new TreeMap<>();
        for (Map.Entry<String, MemberInfo> e : info.entrySet()) {
            if (!voters.contains(e.getKey()) && !learners.contains(e.getKey())) {
                throw new IllegalArgumentException("address book entry for non-member " + e.getKey());
            }
            full.put(e.getKey(), Objects.requireNonNull(e.getValue()));
        }
        voters.forEach(v -> full.putIfAbsent(v, MemberInfo.UNKNOWN));
        learners.forEach(l -> full.putIfAbsent(l, MemberInfo.UNKNOWN));
        info = Collections.unmodifiableSortedMap(full);
    }

    public Membership(SortedSet<String> voters, SortedSet<String> learners) {
        this(voters, learners, new TreeMap<>());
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

    /** Every member, sorted. */
    public SortedSet<String> members() {
        final TreeSet<String> all = new TreeSet<>(voters);
        all.addAll(learners);
        return all;
    }

    /** The member's address book entry, or null if it isn't a member. */
    public MemberInfo infoOf(String id) {
        return info.get(id);
    }

    public int majority() {
        return voters.size() / 2 + 1;
    }

    /**
     * Applies a single-server change (Raft thesis §4.1) carried by the entry at {@code index},
     * validating that it is legal against this configuration. An added learner's entry records
     * {@code index} as the point it was added.
     */
    public Membership apply(ConfChange change, long index) {
        Objects.requireNonNull(change);
        final String id = change.nodeId();
        final TreeSet<String> v = new TreeSet<>(voters);
        final TreeSet<String> l = new TreeSet<>(learners);
        final TreeMap<String, MemberInfo> book = new TreeMap<>(info);
        switch (change.type()) {
            case ADD_LEARNER -> {
                if (contains(id)) {
                    throw new IllegalArgumentException(id + " is already a member");
                }
                l.add(id);
                book.put(id, change.info().addedAt(index));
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
                book.remove(id);
            }
        }
        return new Membership(v, l, book);
    }

    /** Compact form for logs and status: voters, learners and addresses, without empty ones. */
    @Override
    public String toString() {
        final StringBuilder sb = new StringBuilder("voters=").append(voters).append(" learners=").append(learners);
        for (Map.Entry<String, MemberInfo> e : info.entrySet()) {
            final MemberInfo i = e.getValue();
            if (!i.equals(MemberInfo.UNKNOWN)) {
                sb.append(' ').append(e.getKey()).append("@peer=").append(i.peerAddress()).append(",client=")
                        .append(i.clientAddress()).append(",added=").append(i.addedAt());
            }
        }
        return sb.toString();
    }
}
