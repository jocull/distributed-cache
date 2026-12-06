package com.github.jocull.raftcache.lib.client;

/**
 * The four cache verbs of the workload mix, in {@code --mix} tuple order
 * ({@code put:get:delete:expire}, {@code STRESS-CHAOS.md} §4, default
 * {@code 6:2:1:1}).
 */
public enum Verb {
    PUT,
    GET,
    DELETE,
    EXPIRE
}
