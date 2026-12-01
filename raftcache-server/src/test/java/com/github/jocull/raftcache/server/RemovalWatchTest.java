package com.github.jocull.raftcache.server;

import com.github.jocull.raftcache.proto.admin.v1.MemberStatus;
import com.github.jocull.raftcache.proto.admin.v1.MembersResponse;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** When a leaderless node may conclude it was removed: only on its cluster leader's word. */
class RemovalWatchTest {
    private static MembersResponse members(String leader, long term, boolean committed, String... ids) {
        final MembersResponse.Builder b = MembersResponse.newBuilder().setLeaderId(leader).setTerm(term)
                .setCommitted(committed);
        for (String id : ids) {
            b.addMembers(MemberStatus.newBuilder().setId(id).setVoter(true));
        }
        return b.build();
    }

    @Test
    void removedOnlyWhenTheCurrentLeaderCommittedAConfigurationWithoutIt() {
        final MembersResponse without = members("n1#a", 8, true, "n1#a", "n3#c");
        assertTrue(RemovalWatch.removed("n2#b", 7, "n1#a", without));
        assertTrue(RemovalWatch.removed("n2#b", 8, "n1#a", without));

        // Still a member.
        assertFalse(RemovalWatch.removed("n2#b", 7, "n1#a", members("n1#a", 8, true, "n1#a", "n2#b")));
        // A follower's view: it may be behind.
        assertFalse(RemovalWatch.removed("n2#b", 7, "n3#c", without));
        // A leader of an older term than this node has seen: possibly deposed, possibly behind.
        assertFalse(RemovalWatch.removed("n2#b", 9, "n1#a", without));
        // A change in flight.
        assertFalse(RemovalWatch.removed("n2#b", 7, "n1#a", members("n1#a", 8, false, "n1#a", "n3#c")));
        // Nothing known.
        assertFalse(RemovalWatch.removed("n2#b", 7, "", members("", 8, true)));
        assertFalse(RemovalWatch.removed("n2#b", 7, "n1#a", members("n1#a", 8, true)));
    }
}
