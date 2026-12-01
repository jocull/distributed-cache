package com.github.jocull.raftcache.client;

import java.util.List;
import java.util.Optional;

/**
 * What the cluster tells clients about itself (the {@code Topology} RPC): the answer discovery
 * believed, the highest-term one that names a leader (docs/CLIENT.md §3).
 *
 * @param clusterId the cluster's id
 * @param leaderId  the leader's member id, empty if the answer named none
 * @param term      the term of the answer
 * @param members   every member with a client address
 */
public record Topology(String clusterId, String leaderId, long term, List<Member> members) {
    public Topology {
        members = List.copyOf(members);
    }

    /** The leader, if the answer named one that it also lists. */
    public Optional<Member> leader() {
        return members.stream().filter(m -> m.id().equals(leaderId)).findFirst();
    }
}
