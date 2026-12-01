package com.github.jocull.raftcache.client;

import com.github.jocull.raftcache.proto.client.v1.ClusterMember;
import com.github.jocull.raftcache.proto.client.v1.TopologyRequest;
import com.github.jocull.raftcache.proto.client.v1.TopologyResponse;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.MoreExecutors;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The member list and the leader guess (docs/CLIENT.md §3 and §4). Discovery asks every known
 * address for {@code Topology} and believes the highest-term answer that names a leader.
 */
final class Router {
    /** After the first answer that names a leader, how long to wait for others (a higher term may come). */
    private static final long STRAGGLER_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long MAX_TOPOLOGY_NANOS = TimeUnit.SECONDS.toNanos(2);

    private final ClientCore core;
    private final List<String> seeds;
    private final AtomicReference<String> leader = new AtomicReference<>();
    private volatile List<Member> members = List.of();
    private volatile Topology topology;
    private volatile long topologyAtNanos;
    /** How many addresses answered the latest round. */
    private volatile int lastAnswered = -1;
    private CompletableFuture<Void> discovery; // guarded by this

    Router(ClientCore core, List<String> seeds) {
        this.core = core;
        this.seeds = List.copyOf(seeds);
    }

    /** The leader guess, or null. */
    String leader() {
        return leader.get();
    }

    List<Member> members() {
        return members;
    }

    /** The answer the latest round believed, or null if no round has had an answer yet. */
    Topology topology() {
        return topology;
    }

    /** When {@link #topology()} was last set ({@link System#nanoTime()}). */
    long topologyAtNanos() {
        return topologyAtNanos;
    }

    /** A NOT_LEADER answer named the leader. */
    void redirect(String leaderId, String address) {
        leader.set(address);
        if (!leaderId.isEmpty() && members.stream().noneMatch(m -> m.id().equals(leaderId))) {
            refresh(false);
        }
    }

    /** {@code target} failed in a way that says it may not lead: forget it, unless the guess moved on already. */
    void lost(String target, String reason) {
        if (leader.compareAndSet(target, null)) {
            core.emit(new ClientEvent.LeaderLost(target, reason));
        }
    }

    /** One rediscovery at a time; callers waiting for a leader share it. */
    synchronized CompletableFuture<Void> discover() {
        if (discovery == null || discovery.isDone()) {
            discovery = refresh(true);
        }
        return discovery;
    }

    /**
     * Asks every known address for its topology. With {@code takeLeader} the best answer's leader
     * becomes the guess; otherwise only when there is no guess.
     */
    CompletableFuture<Void> refresh(boolean takeLeader) {
        final Set<String> addresses = new LinkedHashSet<>();
        members.forEach(m -> addresses.add(m.address()));
        addresses.addAll(seeds);
        if (addresses.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        final Round round = new Round(addresses.size(), takeLeader);
        final long timeout = Math.min(core.attemptTimeoutNanos(), MAX_TOPOLOGY_NANOS);
        for (String address : addresses) {
            final FutureCallback<TopologyResponse> callback = new FutureCallback<>() {
                @Override
                public void onSuccess(TopologyResponse r) {
                    round.answered(r);
                }

                @Override
                public void onFailure(Throwable t) {
                    round.answered(null);
                }
            };
            try {
                Futures.addCallback(core.stub(address).withDeadlineAfter(timeout, TimeUnit.NANOSECONDS)
                        .topology(TopologyRequest.getDefaultInstance()), callback, MoreExecutors.directExecutor());
            } catch (RuntimeException e) {
                callback.onFailure(e);
            }
        }
        return round.done;
    }

    /** One round of topology queries; ends when all answered, or shortly after one names a leader. */
    private final class Round {
        final CompletableFuture<Void> done = new CompletableFuture<>();
        private final List<TopologyResponse> answers = new ArrayList<>();
        private final boolean takeLeader;
        private final int asked;
        private int pending;
        private boolean stragglerTimerSet;

        Round(int pending, boolean takeLeader) {
            this.pending = pending;
            this.asked = pending;
            this.takeLeader = takeLeader;
        }

        /** @param r an answer, or null for a failed query */
        void answered(TopologyResponse r) {
            final boolean last;
            final boolean startTimer;
            synchronized (this) {
                if (r != null) {
                    answers.add(r);
                }
                last = --pending == 0;
                startTimer = !last && r != null && leaderAddress(r).isPresent() && !stragglerTimerSet;
                stragglerTimerSet |= startTimer;
            }
            if (last) {
                finish();
            } else if (startTimer) {
                core.schedule(this::finish, STRAGGLER_NANOS);
            }
        }

        private void finish() {
            final List<TopologyResponse> copy;
            synchronized (this) {
                if (done.isDone()) {
                    return;
                }
                copy = new ArrayList<>(answers);
                choose(copy, takeLeader, asked);
                done.complete(null);
            }
        }
    }

    /** How many addresses answered the latest round of topology queries; -1 before the first. */
    int lastAnswered() {
        return lastAnswered;
    }

    private void choose(List<TopologyResponse> answers, boolean takeLeader, int asked) {
        lastAnswered = answers.size();
        TopologyResponse best = null;
        TopologyResponse freshest = null;
        for (TopologyResponse r : answers) {
            if (r.getMembersCount() > 0 && (freshest == null || Long.compareUnsigned(r.getTerm(), freshest.getTerm()) > 0)) {
                freshest = r;
            }
            if (leaderAddress(r).isPresent() && (best == null || Long.compareUnsigned(r.getTerm(), best.getTerm()) > 0)) {
                best = r;
            }
        }
        final TopologyResponse source = best != null ? best : freshest;
        if (source == null) {
            core.emit(new ClientEvent.Discovered("", "", "", 0, 0, answers.size(), asked, !takeLeader));
            return;
        }
        final List<Member> learned = new ArrayList<>();
        for (ClusterMember m : source.getMembersList()) {
            if (!m.getClientAddress().isEmpty()) {
                learned.add(new Member(m.getId(), m.getClientAddress(), m.getVoter()));
            }
        }
        members = List.copyOf(learned);
        topology = new Topology(source.getClusterId(), best != null ? best.getLeaderId() : "", source.getTerm(),
                learned);
        topologyAtNanos = System.nanoTime();
        core.emit(new ClientEvent.Discovered(source.getClusterId(), best != null ? best.getLeaderId() : "",
                best != null ? leaderAddress(best).orElse("") : "", source.getTerm(), learned.size(), answers.size(),
                asked, !takeLeader));
        if (best != null) {
            final String address = leaderAddress(best).orElseThrow();
            if (takeLeader) {
                leader.set(address);
            } else {
                leader.compareAndSet(null, address);
            }
        }
        final Set<String> keep = new LinkedHashSet<>(seeds);
        learned.forEach(m -> keep.add(m.address()));
        final String guess = leader.get();
        if (guess != null) {
            keep.add(guess);
        }
        core.retainChannels(keep);
    }

    private static Optional<String> leaderAddress(TopologyResponse r) {
        if (r.getLeaderId().isEmpty()) {
            return Optional.empty();
        }
        return r.getMembersList().stream().filter(m -> m.getId().equals(r.getLeaderId()))
                .map(ClusterMember::getClientAddress).filter(a -> !a.isEmpty()).findFirst();
    }
}
