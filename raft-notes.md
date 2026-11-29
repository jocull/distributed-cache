## Helpful links and documents:

- Official website, links, project repos, talks, more https://raft.github.io/
- Official paper: https://raft.github.io/raft.pdf
    - Page 4 includes the best summary, with some example data models and rules
- Apache Ratis, one Java implementation with some examples https://ratis.apache.org/
- SOFAJRaft, another Java implementation with some examples https://github.com/sofastack/sofa-jraft
- gRPC wiki, which some of the above implementations chose https://en.wikipedia.org/wiki/GRPC
    - In Java: https://github.com/grpc/grpc-java
- JSON-RPC wiki, which might be more compatible due to less complex implementation https://en.wikipedia.org/wiki/JSON-RPC
    - Spring tutorial on implementing WebSockets in Java https://spring.io/guides/gs/messaging-stomp-websocket/

## Notes from "Secret Lives of Data" demonstration

As linked from official website: http://thesecretlivesofdata.com/raft/

This helpful guide demonstrates lifecycles and phases in Raft so they are easy to see and understand.

### Leader elections

#### Election timeout
  - Amount of time a follower waits until becoming a candidate
  - Randomized to be between 150ms and 300ms
  - If a node hits election timeout a new election term starts

#### Election term

- Node hitting timeout votes for itself
    - Sends `RequestVote` message out to other nodes
- If node receiving hasn't voted yet in this term then it votes for the candidate and waits for next election timeout
- Candidate with majority of votes becomes leader
- Leader begins sending out `AppendEntries` messages to followers (heartbeats? logs?)
    - Messages are sent in intervals specified by the heartbeat timeout
    - Followers respond to append entries with an ack basically
    - On the next heartbeat, the followers are informed that the entry was committed, making it final on their end
- Election term will continue until a follower stops receiving heartbeats and becomes a candidate
    - If any leader node sees a higher term number appear it will step down

  ### Log replication

- Leaders need to replicate all changes to followers
    - Uses same append entries as for heartbeats
- Client sends a change to leader
    - Change is appended to leader's log
    - On next heartbeat, change is sent to followers
    - Entry is committed once a majority of followers acknowledge it
        - Which triggers a response to the client
        - If a majority cannot acknowledge, it doesn't move forward
- Any uncommitted logs are rolled back (discarded) if a node sees an election term change

## Spec verification: slow-follower / rejoin liveness (2026-11-20)

Context: `RaftNodeFlakySlowNodeTest.java` — in a 3-node cluster where one node (C) has
~200 ms+ round-trip latency to the others, the cluster livelocks: terms spin (observed
1 to 69 in one run), C's log never advances, and `testSlowFollower_catchesUp_afterLeaderCommits`
can never see index 8 on C before its timeout. Before changing any code we verified
exactly what the spec requires for this case. Quotes below were extracted verbatim from the
PDFs on 2026-11-20 (minor text-extraction artifacts normalized, e.g. `Pre-V ote` →
`Pre-Vote`, dropped punctuation, `Cnew` → `C_new`).

**Verdict: the implementation follows the basic Raft algorithm correctly, and the failing
liveness case is a documented limitation of the *basic* algorithm. The standard optional
fix is the Pre-Vote extension (Ongaro thesis §9.6), which production etcd uses and made
default-on in v3.5.** The paper itself already admits the disruption problem (§6) for the
membership-change case.

### 1. Bumping the term at candidacy is MANDATORY (paper §5.2)

> To begin an election, a follower increments its current term and transitions to candidate
> state. It then votes for itself and issues RequestVote RPCs in parallel to each of the
> other servers in the cluster.

> Each server will vote for at most one candidate in a given term, on a first-come-first-served
> basis (note: Section 5.4 adds an additional restriction on votes).

Source: Diego Ongaro & John Ousterhout, "In Search of an Understandable Consensus Algorithm
(Raft)", USENIX ATC 2014, §5.2 — https://raft.github.io/raft.pdf

Our code: `RaftNodeBehaviorCandidate` does exactly this (term bumped when candidacy begins).

### 2. The up-to-date vote denial is MANDATORY (paper §5.4.1 "Election restriction")

> In any leader-based consensus algorithm, the leader must eventually store all of the
> committed log entries. ... Raft uses a simpler approach where it guarantees that all the
> committed entries from previous terms are present on each new leader from the moment of its
> election, without the need to transfer those entries to the leader.

> Raft uses the voting process to prevent a candidate from winning an election unless its log
> contains all committed entries. A candidate must contact a majority of the cluster in order
> to be elected, which means that every committed entry must be present in at least one of
> those servers. If the candidate's log is at least as up-to-date as any other log in that
> majority (where "up-to-date" is defined precisely below), then it will hold all the
> committed entries. The RequestVote RPC implements this restriction: the RPC includes
> information about the candidate's log, and the voter denies its vote if its own log is more
> up-to-date than that of the candidate.

> Raft determines which of two logs is more up-to-date by comparing the index and term of the
> last entries in the logs. If the logs have last entries with different terms, then the log
> with the later term is more up-to-date. If the logs end with the same term, then whichever
> log is longer is more up-to-date.

Source: same paper, §5.4.1 — https://raft.github.io/raft.pdf

Our code: `RaftNodeBehaviorFollower` denies the vote unless the candidate's
(last term, last index) is ≥ its own — exactly this rule. In the failing test A and B have
committed entries and C's log is (0,0), so A/B denying C is *required by the paper*.

### 3. The paper itself already concedes the disruption problem (paper §6, reconfiguration)

> The third issue is that removed servers (those not in C_new) can disrupt the cluster. These
> servers will not receive heartbeats, so they will time out and start new elections. They
> will then send RequestVote RPCs with new term numbers, and this will cause the current
> leader to revert to follower state. A new leader will eventually be elected, but the removed
> servers will time out again and the process will repeat, resulting in poor availability.
> To prevent this problem, servers disregard RequestVote RPCs when they believe a current
> leader exists. Specifically, if a server receives a RequestVote RPC within the minimum
> election timeout of hearing from a current leader, it does not update its term or grant its
> vote.

Source: same paper, §6 — https://raft.github.io/raft.pdf

Note: this is a **voter-side** guard scoped to the membership-change discussion. The general
isolated-then-rejoined case is treated in the thesis below. A text search of the paper
confirms it contains **no** "Pre-Vote", no "livelock", and no discussion of a rejoining
server (its only "liveness" mention is in the Paxos introduction).

### 4. Thesis §9.6 — the exact documented case, and the standard fix (Ongaro thesis, verbatim)

> **9.6 Preventing disruptions when a server rejoins the cluster**
>
> One downside of Raft's leader election algorithm is that a server that has been partitioned
> from the cluster is likely to cause a disruption when it regains connectivity. When a server
> is partitioned, it will not receive heartbeats. It will soon increment its term to start an
> election, although it won't be able to collect enough votes to become leader. When the server
> regains connectivity sometime later, its larger term number will propagate to the rest of the
> cluster (either through the server's RequestVote requests or through its AppendEntries
> response). This will force the cluster leader to step down, and a new election will have to
> take place to select a new leader. Fortunately, such events are likely to be rare, and each
> will only cause one leader to step down.
>
> If desired, Raft's basic leader election algorithm can be extended with an additional phase
> to prevent such disruptions, forming the **Pre-Vote** algorithm. In the Pre-Vote algorithm, a
> candidate only increments its term if it first learns from a majority of the cluster that they
> would be willing to grant the candidate their votes (if the candidate's log is sufficiently
> up-to-date, and the voters have not received heartbeats from a valid leader for at least a
> baseline election timeout). This was inspired by ZooKeeper's algorithm [42], in which a server
> must receive a majority of votes before it calculates a new epoch and sends NewEpoch messages
> (however, in ZooKeeper servers do not solicit votes, other servers offer them).
>
> The Pre-Vote algorithm solves the issue of a partitioned server disrupting the cluster when
> it rejoins. While a server is partitioned, it won't be able to increment its term, since it
> can't receive permission from a majority of the cluster. Then, when it rejoins the cluster, it
> still won't be able to increment its term, since the other servers will have been receiving
> regular heartbeats from the leader. Once the server receives a heartbeat from the leader
> itself, it will return to the follower state (in the same term).
>
> We recommend the Pre-Vote extension in deployments that would benefit from additional
> robustness. We also tested it in various leader election scenarios in AvailSim, and it does
> not appear to significantly harm election performance.

Source: Diego Ongaro, "Consensus: Hoarded Gossip and Fast, Log-Structured Replication", PhD
thesis, Stanford, 2014, Chapter 9 §9.6 (pp. 136–137) —
https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf

### 5. How a production implementation handles it — etcd (live-fetched 2026-11-20)

- `raft/raft.go` (identical in v3.4.14 and v3.5.15):

  ```go
  // PreVote enables the Pre-Vote algorithm described in raft thesis section
  // 9.6. This prevents disruption when a node that has been partitioned away
  // rejoins the cluster.
  PreVote bool
  ```

  → https://github.com/etcd-io/etcd/blob/v3.5.15/raft/raft.go

- `server/embed/config.go` (v3.5.15):

  ```go
  // PreVote is true to enable Raft Pre-Vote.
  // If enabled, Raft runs an additional election phase
  // to check whether it would get enough votes to win
  // an election, thus minimizing disruptions.
  PreVote bool `json:"pre-vote"`
  ```

  → https://github.com/etcd-io/etcd/blob/v3.5.15/server/embed/config.go

- v3.5.15 defaults the flag on (`PreVote: true` in `NewConfig`); v3.4 defaults it off, so
  default-on from the v3.4 → v3.5 line.
- Op documentation: `--pre-vote 'true'` — "Enable the raft Pre-Vote algorithm to prevent
  disruption when a node that has been partitioned away rejoins the cluster." →
  https://etcd.io/docs/v3.6/op-guide/configuration

### 6. What this means for our slow-follower livelock (3-node, C slow ≥ 200 ms/hop)

1. From A/B's point of view C is effectively the thesis's "partitioned server": its
   election timeout (150–300 ms) always fires before any append can reach it (an
   A/B→C hop alone is ≥ 200 ms), so its candidacy bumps the term, its RequestVote
   propagates the higher term and forces the current leader to step down, and A/B
   re-elect each other (term keeps climbing). All 79 vote lines in the failing run are
   `grant=false` to C — consistent with the §5.4.1 rule both A and B must apply.
2. Every append C does receive carries a term ≤ C's (C NACKs / stays candidate), or
   arrives after C has already bumped its term again. C's log never leaves (0,0) and
   therefore can never be up-to-date: a chicken-and-egg livelock that lasts as long as
   the latency does.
3. This is **not** a spec deviation: the basic algorithm is faithfully implemented, and
   the liveness gap is exactly the one the thesis documents and the paper foreshadows
   (§6). Pre-Vote — the optional extension the thesis prescribes and etcd has
   default-enabled since v3.5 — removes the loop by not letting C increment its term
   while a majority would not (hypothetically) vote for it.
4. Remaining choice: (a) implement Pre-Vote in `src/main` (protocol change — needs
   sign-off), (b) re-scope the affected test to what the basic algorithm guarantees
   (A+B must still be able to commit while C is slow) and document the limitation, or
   (c) both. **Addendum (post-dating this note):** (a) was chosen and shipped — Pre-Vote
   landed in this branch as commit `f35e60d` (user sign-off 2026-11-20, delivered with
   `RaftNodeBehaviorPreVoteTest`; recorded in `SCOPE.md`'s work-plan close-out).

## Wire-codec cold start: in-flight write fails with "Stepped down from leader" (2026-11-29)

### Symptom

While repeatedly running the `Main.java` 3-node loopback smoke test, ~10 of 12 runs
died during the first `PUT` with:

```
java.util.concurrent.CompletionException: java.lang.IllegalStateException:
    Stepped down from leader before entry was committed
```

The failing client future was the *correct* liveness behavior of the in-flight write
(a leader that steps down must not claim a write it never committed) — the defect was
what made the healthy leader step down in the first place. On any given run the term-2
winner was whichever peer was quickest, i.e. the stall was on the *original* leader.

### Ruled out with evidence

- **GC** — `-Xlog:gc*`: zero pauses in the stall window.
- **Lock contention / executor starvation** — `jstack` polling (20 ms) and an in-JVM
  stack sampler (15 ms, see Diagnostic below) caught the whole window; `raft-node-0`
  was never `WAITING`, `TIMED_WAITING`, or `BLOCKED` in it.
- **Socket write stall, DELAYED_EXECUTOR starvation, fault-injection paths,
  `closeInternal`/`failUncommitted`** — none of them appear on the thread's stack in
  any sample inside the window.

### Root cause (decisive dynamic evidence)

In a failure run with the in-JVM sampler at 15 ms, stall window
`12:21:43.361 → 12:21:43.555` (~195 ms): in **every** sample of the window,
`raft-node-0` is `RUNNABLE` inside JVM class loading, e.g. at `12:21:43.367`:

```
  raft-node-0 RUNNABLE
     at java.base/java.lang.ClassLoader.defineClass1(Native Method)
     ...
     at com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataInput.toBuilder(KeyDataInput.java:379)
     at com.github.jocull.raftcache.lib.raft.messages.proto.KeyDataInput.newBuilder(KeyDataInput.java:371)
     at com.github.jocull.raftcache.lib.raft.messages.WireCodec.toProto(WireCodec.java:270)
     at com.github.jocull.raftcache.lib.raft.messages.WireCodec.toProto(WireCodec.java:305)
     at com.github.jocull.raftcache.lib.raft.messages.WireCodec.toProto(WireCodec.java:406)
     at com.github.jocull.raftcache.lib.raft.messages.WireCodec.serialize(WireCodec.java:120)
     at ...SocketChannelMiddleware.writeFrame(...) / Connection.send(...)
     at ...NodeConnectionOutboundImpl.sendAppendEntries(...)
     at ...RaftNodeBehaviorLeader.appendEntries(...)
```

i.e. the thread was *working*, not blocked: the **first** wire encoding of any
`KeyData*`-bearing message pays the one-time bootstrap of the protocol-buffers
generated classes (class load + define + descriptor pooling) — here ~190 ms. Nothing
had touched that class family before: the frames sent so far (Handshake,
Acknowledgement, vote/pre-vote frames, heartbeats) belong to a different group of
generated classes, so lazy init was still cold by the first PUT.

The cost lands on the node's single executor thread, mid leader-send-pass:

1. During the ~190 ms the leader's executor thread cannot send heartbeats or process
   replies (one message per node, sequential executor).
2. Peers' randomized election timeouts (150–300 ms) expire inside that window.
3. A healthy peer wins term 2 and becomes leader.
4. The stalled leader steps down on seeing the higher-term frames and fails its
   still-in-flight append pass — the client's `CompletableFuture` is completed
   exceptionally (`Stepped down from leader before entry was committed`). That is
   the exception above.

This is why it looked flaky yet reproduced reliably on a cold JVM: the one-time cost
only exists the first time a class family is touched, and by construction it landed
on the tightest window in the protocol — the first replicated write.

### Fix

Pay the one-time cost on the *setup* thread, before any wire frame can be encoded:

- `WireCodec.warmUp()` (`lib/raft/messages/WireCodec.java`): one
  serialize→deserialize round-trip of **every** closed-set frame type, and of the
  `AppendEntries` frame carrying **all five** `RaftLog` entry variants
  (KeyData PUT/DELETE/EXPIRE payloads, String entry, membership join), plus the raw
  `KeyDataOutput` read-payload round-trip. A failure here is a codec regression
  (self-produced frames always round-trip), so it fails fast on setup rather than
  inheriting the cost mid-replication later. Idempotent — class init is
  once-per-classloader; on a warm JVM this is a handful of trivial no-ops.
- `SocketChannelMiddleware`'s static initializer
  (`lib/raft/middleware/SocketChannelMiddleware.java`) calls `WireCodec.warmUp()`, so
  the cost is paid on the thread that constructs the first middleware — the setup
  thread — strictly before the first live `serialize` can happen.

No protocol, state-machine, or scheduling change: the Raft behavior was already
correct (this was the "don't pay one-time initialization on a liveness-critical
thread" problem, not a Raft bug).

### Verification

51/51 clean verification runs (plain `Main`), all exit 0 with zero
`Stepped down` / zero ERROR lines in the logs, each covering cluster-up →
PUT → EXPIRE(still served) → EXPIRE(absent) → DELETE(absent) → clean teardown:

- N=3: 35/35 (`/tmp/opencode/verify_3_*.log`)
- N=1: 5/5, N=2: 5/5, N=5: 5/5 (`/tmp/opencode/verify_{1,2,5}_*.log`)
- 1 sampler-on run (`-Ddumpstacks=50`, `/tmp/opencode/verify_sampler_on.log`) —
  exit 0 with the diagnostic active (64 stack samples)

Before the fix the same N=3 loop failed ~10 of 12 runs (see `run1.log`, `run5.log`,
`run16.log` in `/tmp/opencode`).

### Diagnostic kept in the tree

`Main.startStackSamplerIfRequested()` (`Main.java`): opt-in via
`-Ddumpstacks=<ms>`; a daemon thread logs all thread stacks at that interval to the
regular log. Off by default, zero effect in ordinary runs. It is what caught this
bug: external `jstack` at a 20 ms poll missed the ~190 ms window (attach overhead),
while the in-JVM sampler at 15 ms caught every sample of it. Kept for future
sub-second stall investigations.
