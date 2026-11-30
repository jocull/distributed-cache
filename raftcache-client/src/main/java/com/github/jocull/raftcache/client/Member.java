package com.github.jocull.raftcache.client;

/**
 * A cluster member as the client last learned it from {@code Topology}.
 *
 * @param id      {@code name#incarnation}
 * @param address its client address, {@code host:port}
 * @param voter   false for a learner that is still catching up
 */
public record Member(String id, String address, boolean voter) {
}
