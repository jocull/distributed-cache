package com.github.jocull.raftcache.core;

/** Volatile state worth observing: who this node thinks it is, and who it thinks leads. */
public record SoftState(Role role, String leaderId) {
}
