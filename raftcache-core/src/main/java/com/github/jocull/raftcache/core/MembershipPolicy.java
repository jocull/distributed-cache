package com.github.jocull.raftcache.core;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The membership changes a leader makes on its own, shared by the server and the simulator so
 * both run the same code (docs/PLAN.md H7). A host calls {@link #nextChange} on its leader
 * periodically and proposes what it returns; everything is derived from the leader's current
 * configuration, so a change lost in a leadership change is simply proposed again.
 *
 * <p>Two rules, in this order:
 * <ol>
 *   <li><b>Replace older incarnations.</b> Member ids have the form {@code name#incarnation}
 *   (a bare name is a founding incarnation). A process that lost its memory rejoins under a
 *   new id (docs/PLAN.md D1); once that new incarnation is a voter, every older incarnation of
 *   the same name is removed. An older incarnation that is only a learner is removed at once.
 *   "Older" means added to the configuration earlier ({@link MemberInfo#addedAt}), which every
 *   replica agrees on, so no clocks are involved. This is the only automatic removal (D10).
 *   <li><b>Promote caught-up learners.</b> A learner within {@link #PROMOTE_WITHIN} entries of
 *   the commit index becomes a voter. Waiting for an exact match never ends while the log keeps
 *   growing (Raft thesis §4.2.1 promotes once the learner has nearly caught up).
 * </ol>
 */
public final class MembershipPolicy {
    public static final long PROMOTE_WITHIN = 8;

    private MembershipPolicy() {
    }

    /** The name part of a member id: everything before the first '#'. */
    public static String nameOf(String id) {
        final int hash = id.indexOf('#');
        return hash < 0 ? id : id.substring(0, hash);
    }

    /** The next change {@code leader} should propose, or null if there is none. */
    public static ConfChange nextChange(RaftNode leader) {
        if (leader.role() != Role.LEADER) {
            return null;
        }
        final Membership m = leader.membership();
        for (String id : m.members()) {
            final String newer = newestIncarnationOf(m, nameOf(id));
            if (!newer.equals(id) && (m.isVoter(newer) || !m.isVoter(id)) && m.voters().size() > 1) {
                return ConfChange.remove(id);
            }
        }
        for (String learner : m.learners()) {
            if (leader.matchIndexOf(learner) + PROMOTE_WITHIN >= leader.commitIndex()) {
                return ConfChange.promote(learner);
            }
        }
        return null;
    }

    private static String newestIncarnationOf(Membership m, String name) {
        String newest = null;
        long newestAt = -1;
        for (Map.Entry<String, MemberInfo> e : m.info().entrySet()) {
            if (nameOf(e.getKey()).equals(name) && e.getValue().addedAt() > newestAt) {
                newest = e.getKey();
                newestAt = e.getValue().addedAt();
            }
        }
        return newest;
    }

    /**
     * Checks an operator's request to remove {@code id}: throws if it is illegal (not a member,
     * or the last voter), and returns warnings about the configuration it would leave behind.
     */
    public static List<String> checkRemoval(Membership m, String id) {
        if (!m.contains(id)) {
            throw new IllegalArgumentException(id + " is not a member");
        }
        final List<String> warnings = new ArrayList<>();
        if (!m.isVoter(id)) {
            return warnings;
        }
        if (m.voters().size() == 1) {
            throw new IllegalArgumentException("cannot remove the last voter " + id);
        }
        final int left = m.voters().size() - 1;
        if (left % 2 == 0) {
            warnings.add(left + " voters left: an even count tolerates no more failures than " + (left - 1));
        }
        if (left <= 2) {
            warnings.add(left + " voters left: losing " + (left == 1 ? "it" : "either") + " stops the cluster");
        }
        return warnings;
    }
}
