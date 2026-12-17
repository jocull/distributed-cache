# RaftCache Jepsen Report

> **POINT-IN-TIME SNAPSHOT — as of 2026-12-15 (G8 closeout). Superseded in
> part.** This report predates the 2026-12-15/16 higher-stress campaign: the
> three suites added since — `storm-smoke` (GREEN), `endurance-storm`
> (**RED, defect #7 — deferred**), `two-kill-storm` (**RED, defect #8 —
> deferred**) — are NOT in the table below, and the "all 15 suites GREEN"
> verdict reflects only this snapshot's suites. The current state of the
> system is the defect ledger in `design/JEPSEN.md` §7 (defects #5–#8,
> statuses and deferral decisions) — read that for the truth, this file for
> the 2026-12-15 perf/consistency evidence.

5-node Docker cluster (`node1`–`node5`), Jepsen 0.3.16.

**Consistency bar:** WGL write-linearizability over the Knossos
`Register` model, per key (both writes and read return values are
validated). The driver contract forbids `:fail` data ops; liveness
is enforced by the client (ops retry to `:ok`).

> **Throughput/latency numbers are informational only.** No SLA or
> performance target was set; the perf checker always reports
> `:valid? true` and cannot affect the consistency verdict. Treat
> every number below as an observation, not a guarantee.

## Verdict

**GREEN — all 15 suites validate linearizability** under WGL, with zero `:fail` data ops.

## Summary

| suite | verdict | linearizability | ok read/write | info ops | run (s) | data span (s) | throughput (ops/s) | read p50/p99 (ms) | write p50/p99 (ms) | fault ops |
|---|---|---|---|---|---|---|---|---|---|---|
| register | GREEN | valid | 5/5 | 0 | 0.2 | 0.2 | 46.7 | 13.3/20.2 | 10.6/81.0 | 0 |
| register-multi | GREEN | valid | 28/22 | 0 | 4.1 | 0.5 | 105.5 | 73.0/123.2 | 79.0/275.0 | 2 |
| kill-leader | GREEN | valid | 28/22 | 0 | 17.2 | 0.3 | 156.0 | 43.2/130.0 | 60.9/150.3 | 6 |
| double-kill | GREEN | valid | 27/23 | 0 | 15.1 | 0.2 | 292.1 | 22.1/108.4 | 18.4/122.6 | 8 |
| churn | GREEN | valid | 23/27 | 0 | 20.1 | 0.3 | 159.7 | 49.1/126.8 | 40.4/161.1 | 12 |
| partition-halves | GREEN | valid | 28/22 | 0 | 15.1 | 0.3 | 158.5 | 56.5/122.9 | 45.7/124.0 | 4 |
| partition-random | GREEN | valid | 23/27 | 0 | 15.0 | 0.6 | 78.7 | 71.8/263.1 | 65.1/334.2 | 4 |
| mixed | GREEN | valid | 21/29 | 0 | 14.5 | 0.3 | 156.5 | 30.0/141.5 | 46.5/150.1 | 6 |
| snapshot-install | GREEN | valid | 520/480 | 0 | 16.1 | 2.5 | 398.8 | 22.1/54.7 | 22.6/121.7 | 2 |
| soak | GREEN | valid | 50/50 | 0 | 85.8 | 10.4 | 9.6 | 21.7/10027.9 | 23.0/10267.5 | 20 |
| marathon | GREEN | valid | 1007/993 | 0 | 150.6 | 4.9 | 407.3 | 21.1/53.8 | 20.8/64.1 | 32 |
| endurance-smoke | GREEN | valid | 3983/4001 | 0 | 399.9 | 399.9 | 20.0 | 2.2/11.3 | 2.3/13.1 | 16 |
| endurance | GREEN | valid | 97843/97421 | 20 | 9899.9 | 9899.9 | 19.7 | 1.7/15.8 | 1.8/17.9 | 400 |
| endurance-hot | GREEN | valid | 446765/445641 | 20 | 9000.1 | 9000.1 | 99.2 | 1.9/160.9 | 1.9/160.1 | 348 |
| endurance-extreme | GREEN | valid | 245048/243607 | 139 | 5400.0 | 5400.0 | 90.5 | 1.7/165.2 | 1.8/160.8 | 248 |

`run` is the full wall-clock span of the run (first to last op, including fault
injection); `data span` is the span over which data ops were issued, which is the
basis of the throughput and latency numbers. Under sustained faults the client
threads block-retry, so the two differ (see `soak`).

## Per-suite detail

### register

Baseline: 1 key, concurrency 1, no faults (10 ops).

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 5 | 8.0 | 14.4 | 13.3 | 17.2 | 20.2 | 20.2 | 20.2 | 20.2 |
| write | 5 | 9.7 | 27.4 | 10.6 | 25.3 | 81.0 | 81.0 | 81.0 | 81.0 |

**Throughput over time (10 equal windows of 0.02s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 1 | 1 | 1 | 2 | 2 | 2 |
| ops/s | 0 | 0 | 0 | 46.7 | 46.7 | 46.7 | 46.7 | 93.3 | 93.3 | 93.3 |

Completions — read: 5 ok / 0 info / 0 fail; write: 5 ok / 0 info / 0 fail; nemesis ops: 0.

### register-multi

5 keys x 10 ops, concurrency 10, occasional node kill/start cycle.

Data ops were issued within a 0.5s span of a 4.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 28 | 21.3 | 71.6 | 73.0 | 103.3 | 114.7 | 123.2 | 123.2 | 123.2 |
| write | 22 | 29.7 | 87.6 | 79.0 | 102.3 | 159.3 | 275.0 | 275.0 | 275.0 |

**Throughput over time (10 equal windows of 0.05s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 6 | 9 | 0 | 4 | 7 | 6 | 10 | 8 |
| ops/s | 0 | 0 | 126.6 | 189.9 | 0 | 84.4 | 147.7 | 126.6 | 210.9 | 168.8 |

Completions — read: 28 ok / 0 info / 0 fail; write: 22 ok / 0 info / 0 fail; nemesis ops: 2.

### kill-leader

5 keys x 10 ops, concurrency 10, repeated random-node kill/start cycles.

Data ops were issued within a 0.3s span of a 17.2s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 28 | 21.9 | 54.1 | 43.2 | 63.1 | 118.8 | 130.0 | 130.0 | 130.0 |
| write | 22 | 24.2 | 71.2 | 60.9 | 68.6 | 148.0 | 150.3 | 150.3 | 150.3 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 4 | 8 | 6 | 3 | 10 | 8 | 11 |
| ops/s | 0 | 0 | 0 | 124.8 | 249.6 | 187.2 | 93.6 | 312.0 | 249.6 | 343.2 |

Completions — read: 28 ok / 0 info / 0 fail; write: 22 ok / 0 info / 0 fail; nemesis ops: 6.

### double-kill

5 keys x 10 ops, concurrency 10, two distinct nodes killed concurrently — the thinnest possible quorum (3 of 5) carries the run.

Data ops were issued within a 0.2s span of a 15.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 27 | 9.1 | 31.8 | 22.1 | 35.8 | 64.0 | 108.4 | 108.4 | 108.4 |
| write | 23 | 8.7 | 34.0 | 18.4 | 29.4 | 108.3 | 122.6 | 122.6 | 122.6 |

**Throughput over time (10 equal windows of 0.02s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 4 | 1 | 5 | 5 | 9 | 10 | 16 |
| ops/s | 0 | 0 | 0 | 233.7 | 58.4 | 292.1 | 292.1 | 525.8 | 584.2 | 934.8 |

Completions — read: 27 ok / 0 info / 0 fail; write: 23 ok / 0 info / 0 fail; nemesis ops: 8.

### churn

5 keys x 10 ops, concurrency 10, six rapid kill/start flaps with 1-2 s spacing — leadership changes faster than Raft's election timeout.

Data ops were issued within a 0.3s span of a 20.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 23 | 13.4 | 57.1 | 49.1 | 68.9 | 103.5 | 126.8 | 126.8 | 126.8 |
| write | 27 | 23.8 | 56.5 | 40.4 | 57.3 | 137.7 | 161.1 | 161.1 | 161.1 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 1 | 4 | 8 | 9 | 6 | 5 | 6 | 11 |
| ops/s | 0 | 0 | 31.9 | 127.8 | 255.6 | 287.5 | 191.7 | 159.7 | 191.7 | 351.4 |

Completions — read: 23 ok / 0 info / 0 fail; write: 27 ok / 0 info / 0 fail; nemesis ops: 12.

### partition-halves

5 keys x 10 ops, concurrency 10, two 2v3 partition/heal cycles.

Data ops were issued within a 0.3s span of a 15.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 28 | 28.6 | 62.7 | 56.5 | 102.2 | 115.1 | 122.9 | 122.9 | 122.9 |
| write | 22 | 24.0 | 53.8 | 45.7 | 53.0 | 123.3 | 124.0 | 124.0 | 124.0 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 10 | 8 | 4 | 9 | 3 | 10 | 6 |
| ops/s | 0 | 0 | 0 | 316.9 | 253.5 | 126.8 | 285.2 | 95.1 | 316.9 | 190.2 |

Completions — read: 28 ok / 0 info / 0 fail; write: 22 ok / 0 info / 0 fail; nemesis ops: 4.

### partition-random

5 keys x 10 ops, concurrency 10, two single-node isolation/heal cycles.

Data ops were issued within a 0.6s span of a 15.0s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 23 | 27.6 | 105.8 | 71.8 | 202.1 | 248.5 | 263.1 | 263.1 | 263.1 |
| write | 27 | 18.8 | 99.3 | 65.1 | 82.5 | 279.8 | 334.2 | 334.2 | 334.2 |

**Throughput over time (10 equal windows of 0.06s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 9 | 11 | 4 | 12 | 1 | 12 |
| ops/s | 0 | 0 | 0 | 15.7 | 141.6 | 173.1 | 62.9 | 188.8 | 15.7 | 188.8 |

Completions — read: 23 ok / 0 info / 0 fail; write: 27 ok / 0 info / 0 fail; nemesis ops: 4.

### mixed

5 keys x 10 ops, concurrency 10, interleaved kill/start + partition/heal.

Data ops were issued within a 0.3s span of a 14.5s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 21 | 13.2 | 55.3 | 30.0 | 91.0 | 132.5 | 141.5 | 141.5 | 141.5 |
| write | 29 | 16.7 | 65.6 | 46.5 | 92.1 | 148.1 | 150.1 | 150.1 | 150.1 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 10 | 0 | 5 | 5 | 13 | 16 |
| ops/s | 0 | 0 | 0 | 31.3 | 313.0 | 0 | 156.5 | 156.5 | 406.9 | 500.8 |

Completions — read: 21 ok / 0 info / 0 fail; write: 29 ok / 0 info / 0 fail; nemesis ops: 6.

### snapshot-install

5 keys x 200 ops (1000 data ops), concurrency 10: one node is killed at t~0 and held down 15 s so the other four commit 512+ ops and the leader compacts past its index; on restart the target's volatile log is empty, so it MUST adopt a snapshot (state + idempotency-token set) and traffic keeps flowing through it — the only suite that exercises the InstallSnapshot path end-to-end.

Data ops were issued within a 2.5s span of a 16.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 520 | 8.4 | 23.7 | 22.1 | 27.2 | 34.9 | 54.7 | 140.4 | 140.4 |
| write | 480 | 8.3 | 25.4 | 22.6 | 28.3 | 36.4 | 121.7 | 155.4 | 155.4 |

**Throughput over time (10 equal windows of 0.25s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 39 | 84 | 85 | 109 | 101 | 87 | 139 | 101 | 136 | 119 |
| ops/s | 155.5 | 335.0 | 338.9 | 434.6 | 402.7 | 346.9 | 554.3 | 402.7 | 542.3 | 474.5 |

Completions — read: 520 ok / 0 info / 0 fail; write: 480 ok / 0 info / 0 fail; nemesis ops: 2.

### soak

Long-duration soak: 5 keys x 20 ops (100 data ops), concurrency 10, 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection).

Data ops were issued within a 10.4s span of a 85.8s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 50 | 8.8 | 625.4 | 21.7 | 28.0 | 84.6 | 10027.9 | 10027.9 | 10027.9 |
| write | 50 | 10.3 | 1452.7 | 23.0 | 93.5 | 10123.5 | 10267.5 | 10267.5 | 10267.5 |

**Throughput over time (10 equal windows of 1.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 12 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 88 |
| ops/s | 11.5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 84.4 |

Completions — read: 50 ok / 0 info / 0 fail; write: 50 ok / 0 info / 0 fail; nemesis ops: 20.

### marathon

Long consistency + stress gauntlet: 5 keys x 400 ops (2000 data ops), concurrency 10, ~2.5-3 min of fault injection — every node is a fault victim at least once, three distinct nodes held down 15 s each (each forces a leader compaction + snapshot install on restart, so the token-through-snapshot path runs up to 3x per run), interleaved with double-kills at the thinnest quorum (3 of 5), 2v3 + single-node partitions, and churn bursts.

Data ops were issued within a 4.9s span of a 150.6s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 1007 | 8.0 | 23.5 | 21.1 | 27.2 | 34.7 | 53.8 | 187.7 | 190.0 |
| write | 993 | 9.6 | 24.3 | 20.8 | 27.2 | 35.2 | 64.1 | 229.2 | 229.2 |

**Throughput over time (10 equal windows of 0.49s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 69 | 130 | 156 | 190 | 209 | 213 | 259 | 259 | 264 | 251 |
| ops/s | 140.5 | 264.8 | 317.7 | 386.9 | 425.6 | 433.8 | 527.5 | 527.5 | 537.6 | 511.2 |

Completions — read: 1007 ok / 0 info / 0 fail; write: 993 ok / 0 info / 0 fail; nemesis ops: 32.

### endurance-smoke

Fast smoke of the endurance harness: 5 keys at 20 ops/s over 3 chaos rotations (kill/start cycles plus one 2v3 partition/heal), ~6.7 min — verifies the rotation loop, token propagation, and the snapshot path at realistic pace before the long runs.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 3983 | 1.2 | 2.8 | 2.2 | 3.0 | 4.3 | 11.3 | 28.0 | 93.9 |
| write | 4001 | 1.2 | 3.2 | 2.3 | 3.1 | 4.7 | 13.1 | 88.3 | 123.1 |

**Throughput over time (10 equal windows of 40.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 815 | 791 | 785 | 819 | 818 | 823 | 802 | 783 | 791 | 757 |
| ops/s | 20.4 | 19.8 | 19.6 | 20.5 | 20.5 | 20.6 | 20.1 | 19.6 | 19.8 | 18.9 |

Completions — read: 3983 ok / 0 info / 0 fail; write: 4001 ok / 0 info / 0 fail; nemesis ops: 16.

### endurance

Long-duration consistency soak: 5 keys at 20 ops/s through 80 chaos rotations with 75 s holds (single and double kills at the thinnest 3-of-5 quorum, 2v3 partitions, churn bursts, single-node isolations), ~2 h 45 m — sustained traffic across repeated leadership changes and snapshot installs.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 97843 | 0.9 | 8.2 | 1.7 | 2.2 | 3.2 | 15.8 | 213.1 | 26968.6 |
| write | 97421 | 0.9 | 6.4 | 1.8 | 2.4 | 3.4 | 17.9 | 194.5 | 25683.3 |

**Throughput over time (10 equal windows of 990.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 19858 | 19402 | 19815 | 19789 | 19683 | 19710 | 19656 | 17944 | 19821 | 19606 |
| ops/s | 20.1 | 19.6 | 20.0 | 20.0 | 19.9 | 19.9 | 19.9 | 18.1 | 20.0 | 19.8 |

Completions — read: 97843 ok / 8 info / 0 fail; write: 97421 ok / 12 info / 0 fail; nemesis ops: 400.

### endurance-hot

High-load soak: 50 keys at 120 ops/s under the same 70-rotation chaos profile as `endurance` (~2 h 30 m). Pushes throughput, memory, and network while the unbounded idempotency-token set stays sized under the 320 MB per-node heap ceiling, so an OOM kill cannot masquerade as a consistency RED.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 446765 | 0.8 | 27.1 | 1.9 | 5.9 | 17.8 | 160.9 | 5953.0 | 31689.9 |
| write | 445641 | 0.8 | 23.7 | 1.9 | 6.1 | 17.9 | 160.1 | 5666.8 | 28538.4 |

**Throughput over time (10 equal windows of 900.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 105137 | 102385 | 97857 | 89450 | 82324 | 63807 | 60008 | 105785 | 106344 | 79329 |
| ops/s | 116.8 | 113.8 | 108.7 | 99.4 | 91.5 | 70.9 | 66.7 | 117.5 | 118.2 | 88.1 |

Completions — read: 446765 ok / 9 info / 0 fail; write: 445641 ok / 11 info / 0 fail; nemesis ops: 348.

### endurance-extreme

Highest-load soak: a HUNDRED WGL-validated keys at a 180 ops/s target (1.5x `endurance-hot`) under the same 75 s-hold chaos (50 rotations, every restart a forced snapshot install), ~1 h 30 m. The write count stays inside `endurance-hot`'s proven ~540k appliedWriteTokens budget, so the token set and its snapshot-install double-hold stay under the 320 MB per-node heap ceiling.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 245048 | 0.8 | 60.4 | 1.7 | 4.0 | 12.1 | 165.2 | 13363.5 | 38783.5 |
| write | 243607 | 0.8 | 44.8 | 1.8 | 4.1 | 12.3 | 160.8 | 10069.1 | 31129.6 |

**Throughput over time (10 equal windows of 540.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 77321 | 46228 | 25858 | 27992 | 76001 | 52261 | 40751 | 77416 | 50192 | 14774 |
| ops/s | 143.2 | 85.6 | 47.9 | 51.8 | 140.7 | 96.8 | 75.5 | 143.4 | 92.9 | 27.4 |

Completions — read: 245048 ok / 84 info / 0 fail; write: 243607 ok / 55 info / 0 fail; nemesis ops: 248.

## Reproduction & evidence

Each suite's history and result are on disk under `jepsen/jepsen-data/<suite>/latest/`
(`history.edn`, `results.edn`). Run a single suite with:

```sh
CP="$(cat <jepsen-classpath>):jepsen/src/clj"
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner <suite>
```

where `<suite>` is one of: register | register-multi | kill-leader | double-kill | churn | partition-halves | partition-random | mixed | snapshot-install | soak | marathon | endurance-smoke | endurance | endurance-hot | endurance-extreme | `all`.
