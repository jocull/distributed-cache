# RaftCache Jepsen Report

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
| register | GREEN | valid | 6/4 | 0 | 0.4 | 0.4 | 27.9 | 51.5/64.5 | 11.3/11.6 | 0 |
| register-multi | GREEN | valid | 20/30 | 0 | 4.1 | 0.4 | 111.3 | 67.8/190.7 | 47.5/213.0 | 2 |
| kill-leader | GREEN | valid | 28/22 | 0 | 17.3 | 0.3 | 147.9 | 57.3/154.2 | 21.3/136.5 | 6 |
| double-kill | GREEN | valid | 27/23 | 0 | 15.1 | 0.3 | 160.8 | 59.4/139.0 | 19.4/85.5 | 8 |
| churn | GREEN | valid | 26/24 | 0 | 20.1 | 0.4 | 126.3 | 63.5/162.1 | 32.5/196.3 | 12 |
| partition-halves | GREEN | valid | 31/19 | 0 | 15.2 | 0.4 | 138.5 | 58.2/115.6 | 24.7/98.3 | 4 |
| partition-random | GREEN | valid | 23/27 | 0 | 15.0 | 0.7 | 73.3 | 86.7/320.7 | 62.5/365.5 | 4 |
| mixed | GREEN | valid | 27/23 | 0 | 14.5 | 0.3 | 146.8 | 61.6/141.7 | 24.2/107.0 | 6 |
| snapshot-install | GREEN | valid | 512/488 | 0 | 15.9 | 13.7 | 73.2 | 53.9/10056.9 | 9.7/129.3 | 2 |
| soak | GREEN | valid | 46/54 | 0 | 86.3 | 0.7 | 143.8 | 70.1/164.3 | 34.4/124.9 | 20 |
| marathon | GREEN | valid | 980/1020 | 0 | 150.8 | 16.6 | 120.2 | 53.3/101.1 | 7.9/48.9 | 32 |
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
| read | 6 | 51.3 | 53.9 | 51.5 | 53.2 | 64.5 | 64.5 | 64.5 | 64.5 |
| write | 4 | 5.5 | 8.7 | 11.3 | 11.6 | 11.6 | 11.6 | 11.6 | 11.6 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 2 | 1 | 0 | 1 | 1 | 0 | 1 | 3 |
| ops/s | 0 | 27.9 | 55.8 | 27.9 | 0 | 27.9 | 27.9 | 0 | 27.9 | 83.7 |

Completions — read: 6 ok / 0 info / 0 fail; write: 4 ok / 0 info / 0 fail; nemesis ops: 0.

### register-multi

5 keys x 10 ops, concurrency 10, occasional node kill/start cycle.

Data ops were issued within a 0.4s span of a 4.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 20 | 54.1 | 84.0 | 67.8 | 74.7 | 189.3 | 190.7 | 190.7 | 190.7 |
| write | 30 | 16.2 | 76.9 | 47.5 | 65.2 | 200.8 | 213.0 | 213.0 | 213.0 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 7 | 8 | 8 | 7 | 10 | 9 |
| ops/s | 0 | 0 | 0 | 22.3 | 155.8 | 178.1 | 178.1 | 155.8 | 222.6 | 200.3 |

Completions — read: 20 ok / 0 info / 0 fail; write: 30 ok / 0 info / 0 fail; nemesis ops: 2.

### kill-leader

5 keys x 10 ops, concurrency 10, repeated random-node kill/start cycles.

Data ops were issued within a 0.3s span of a 17.3s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 28 | 52.9 | 71.4 | 57.3 | 64.3 | 132.3 | 154.2 | 154.2 | 154.2 |
| write | 22 | 7.9 | 42.5 | 21.3 | 31.1 | 124.5 | 136.5 | 136.5 | 136.5 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 5 | 7 | 6 | 9 | 9 | 8 | 6 |
| ops/s | 0 | 0 | 0 | 147.9 | 207.0 | 177.5 | 266.2 | 266.2 | 236.6 | 177.5 |

Completions — read: 28 ok / 0 info / 0 fail; write: 22 ok / 0 info / 0 fail; nemesis ops: 6.

### double-kill

5 keys x 10 ops, concurrency 10, two distinct nodes killed concurrently — the thinnest possible quorum (3 of 5) carries the run.

Data ops were issued within a 0.3s span of a 15.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 27 | 53.6 | 73.1 | 59.4 | 95.3 | 107.6 | 139.0 | 139.0 | 139.0 |
| write | 23 | 11.1 | 24.9 | 19.4 | 26.1 | 30.7 | 85.5 | 85.5 | 85.5 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 1 | 10 | 7 | 10 | 6 | 7 | 6 | 3 |
| ops/s | 0 | 0 | 32.2 | 321.7 | 225.2 | 321.7 | 193.0 | 225.2 | 193.0 | 96.5 |

Completions — read: 27 ok / 0 info / 0 fail; write: 23 ok / 0 info / 0 fail; nemesis ops: 8.

### churn

5 keys x 10 ops, concurrency 10, six rapid kill/start flaps with 1-2 s spacing — leadership changes faster than Raft's election timeout.

Data ops were issued within a 0.4s span of a 20.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 26 | 53.7 | 75.1 | 63.5 | 66.7 | 136.7 | 162.1 | 162.1 | 162.1 |
| write | 24 | 6.7 | 60.8 | 32.5 | 128.9 | 175.8 | 196.3 | 196.3 | 196.3 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 5 | 6 | 9 | 5 | 11 | 12 | 2 |
| ops/s | 0 | 0 | 0 | 126.3 | 151.6 | 227.4 | 126.3 | 277.9 | 303.2 | 50.5 |

Completions — read: 26 ok / 0 info / 0 fail; write: 24 ok / 0 info / 0 fail; nemesis ops: 12.

### partition-halves

5 keys x 10 ops, concurrency 10, two 2v3 partition/heal cycles.

Data ops were issued within a 0.4s span of a 15.2s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 31 | 52.2 | 67.8 | 58.2 | 64.0 | 114.5 | 115.6 | 115.6 | 115.6 |
| write | 19 | 7.2 | 35.8 | 24.7 | 35.0 | 98.0 | 98.3 | 98.3 | 98.3 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 5 | 11 | 9 | 7 | 6 | 6 | 5 | 1 |
| ops/s | 0 | 0 | 138.5 | 304.7 | 249.3 | 193.9 | 166.2 | 166.2 | 138.5 | 27.7 |

Completions — read: 31 ok / 0 info / 0 fail; write: 19 ok / 0 info / 0 fail; nemesis ops: 4.

### partition-random

5 keys x 10 ops, concurrency 10, two single-node isolation/heal cycles.

Data ops were issued within a 0.7s span of a 15.0s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 23 | 59.7 | 128.0 | 86.7 | 131.5 | 294.9 | 320.7 | 320.7 | 320.7 |
| write | 27 | 22.6 | 109.8 | 62.5 | 86.5 | 344.2 | 365.5 | 365.5 | 365.5 |

**Throughput over time (10 equal windows of 0.07s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 0 | 7 | 5 | 9 | 11 | 11 | 7 |
| ops/s | 0 | 0 | 0 | 0 | 102.6 | 73.3 | 131.9 | 161.2 | 161.2 | 102.6 |

Completions — read: 23 ok / 0 info / 0 fail; write: 27 ok / 0 info / 0 fail; nemesis ops: 4.

### mixed

5 keys x 10 ops, concurrency 10, interleaved kill/start + partition/heal.

Data ops were issued within a 0.3s span of a 14.5s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 27 | 54.3 | 77.4 | 61.6 | 102.7 | 132.7 | 141.7 | 141.7 | 141.7 |
| write | 23 | 16.5 | 35.5 | 24.2 | 34.1 | 97.7 | 107.0 | 107.0 | 107.0 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 1 | 9 | 5 | 8 | 7 | 10 | 6 | 4 |
| ops/s | 0 | 0 | 29.4 | 264.2 | 146.8 | 234.8 | 205.5 | 293.5 | 176.1 | 117.4 |

Completions — read: 27 ok / 0 info / 0 fail; write: 23 ok / 0 info / 0 fail; nemesis ops: 6.

### snapshot-install

5 keys x 200 ops (1000 data ops), concurrency 10: one node is killed at t~0 and held down 15 s so the other four commit 512+ ops and the leader compacts past its index; on restart the target's volatile log is empty, so it MUST adopt a snapshot (state + idempotency-token set) and traffic keeps flowing through it — the only suite that exercises the InstallSnapshot path end-to-end.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 512 | 50.8 | 193.3 | 53.9 | 56.4 | 60.1 | 10056.9 | 10065.4 | 10065.4 |
| write | 488 | 2.7 | 74.8 | 9.7 | 14.4 | 22.3 | 129.3 | 10136.7 | 10136.7 |

**Throughput over time (10 equal windows of 1.4s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 19 | 0 | 0 | 0 | 0 | 0 | 0 | 192 | 374 | 415 |
| ops/s | 13.9 | 0 | 0 | 0 | 0 | 0 | 0 | 140.5 | 273.6 | 303.6 |

Completions — read: 512 ok / 0 info / 0 fail; write: 488 ok / 0 info / 0 fail; nemesis ops: 2.

### soak

Long-duration soak: 5 keys x 20 ops (100 data ops), concurrency 10, 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection).

Data ops were issued within a 0.7s span of a 86.3s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 46 | 51.4 | 83.1 | 70.1 | 95.6 | 123.5 | 164.3 | 164.3 | 164.3 |
| write | 54 | 18.0 | 45.8 | 34.4 | 67.8 | 93.5 | 124.9 | 124.9 | 124.9 |

**Throughput over time (10 equal windows of 0.07s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 14 | 10 | 16 | 14 | 14 | 0 | 17 | 8 | 7 |
| ops/s | 0 | 201.3 | 143.8 | 230.1 | 201.3 | 201.3 | 0 | 244.4 | 115.0 | 100.7 |

Completions — read: 46 ok / 0 info / 0 fail; write: 54 ok / 0 info / 0 fail; nemesis ops: 20.

### marathon

Long consistency + stress gauntlet: 5 keys x 400 ops (2000 data ops), concurrency 10, ~2.5-3 min of fault injection — every node is a fault victim at least once, three distinct nodes held down 15 s each (each forces a leader compaction + snapshot install on restart, so the token-through-snapshot path runs up to 3x per run), interleaved with double-kills at the thinnest quorum (3 of 5), 2v3 + single-node partitions, and churn bursts.

Data ops were issued within a 16.6s span of a 150.8s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 980 | 50.8 | 85.2 | 53.3 | 55.1 | 57.5 | 101.1 | 10109.9 | 10109.9 |
| write | 1020 | 2.2 | 74.4 | 7.9 | 11.5 | 15.5 | 48.9 | 10220.4 | 10258.6 |

**Throughput over time (10 equal windows of 1.7s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 2 | 0 | 0 | 32 | 55 | 70 | 486 | 501 | 460 | 394 |
| ops/s | 1.2 | 0 | 0 | 19.2 | 33.1 | 42.1 | 292.1 | 301.1 | 276.5 | 236.8 |

Completions — read: 980 ok / 0 info / 0 fail; write: 1020 ok / 0 info / 0 fail; nemesis ops: 32.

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
