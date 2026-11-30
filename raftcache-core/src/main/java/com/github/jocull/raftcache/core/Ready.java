package com.github.jocull.raftcache.core;

import java.util.List;

/**
 * Everything a node needs its host to do, drained by {@link RaftNode#ready()}. Handle in this
 * order: persist {@code hardState} and {@code entriesToPersist} (later, with disk storage),
 * restore {@code snapshotToRestore}, apply {@code committedEntries} in order, then serve
 * {@code readStates} (all of which are covered by what was just applied), and finally send
 * {@code messages}.
 *
 * @param snapshotToRestore null unless the state machine must be replaced by a snapshot
 * @param hardState         null unless changed since the last Ready
 * @param softState         null unless changed since the last Ready
 */
public record Ready(List<Message> messages, List<Entry> entriesToPersist, Snapshot snapshotToRestore,
                    List<Entry> committedEntries, List<ReadState> readStates,
                    HardState hardState, SoftState softState) {
    public Ready {
        messages = List.copyOf(messages);
        entriesToPersist = List.copyOf(entriesToPersist);
        committedEntries = List.copyOf(committedEntries);
        readStates = List.copyOf(readStates);
    }

    public boolean isEmpty() {
        return messages.isEmpty() && entriesToPersist.isEmpty() && snapshotToRestore == null
                && committedEntries.isEmpty() && readStates.isEmpty()
                && hardState == null && softState == null;
    }
}
