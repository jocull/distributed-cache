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
| register | GREEN | valid | 4/6 | 0 | 0.1 | 0.1 | 71.4 | 19.4/19.5 | 9.6/27.1 | 0 |
| register-multi | GREEN | valid | 27/23 | 0 | 4.0 | 0.4 | 124.3 | 51.3/151.5 | 52.7/212.7 | 2 |
| kill-leader | GREEN | valid | 19/31 | 0 | 17.3 | 10.5 | 4.8 | 167.5/10112.1 | 65.6/10175.0 | 6 |
| double-kill | GREEN | valid | 26/24 | 0 | 15.3 | 0.2 | 232.2 | 29.8/80.3 | 23.8/105.7 | 8 |
| churn | GREEN | valid | 25/25 | 0 | 20.4 | 0.4 | 115.0 | 59.4/150.2 | 72.5/171.2 | 12 |
| partition-halves | GREEN | valid | 24/26 | 0 | 15.2 | 0.4 | 129.6 | 70.2/121.0 | 69.9/148.0 | 4 |
| partition-random | GREEN | valid | 21/29 | 0 | 15.0 | 0.6 | 85.8 | 47.2/181.3 | 55.1/372.6 | 4 |
| mixed | GREEN | valid | 24/26 | 0 | 14.8 | 0.4 | 122.5 | 52.7/186.9 | 64.5/193.8 | 6 |
| snapshot-install | GREEN | valid | 488/512 | 0 | 16.1 | 5.0 | 201.2 | 31.5/491.9 | 30.4/355.2 | 2 |
| soak | GREEN | valid | 54/46 | 0 | 86.2 | 0.8 | 123.4 | 56.1/265.0 | 42.8/263.5 | 20 |
| marathon | GREEN | valid | 975/1025 | 0 | 150.4 | 17.9 | 111.8 | 35.3/152.2 | 35.0/177.5 | 32 |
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
| read | 4 | 8.0 | 15.4 | 19.4 | 19.5 | 19.5 | 19.5 | 19.5 | 19.5 |
| write | 6 | 6.2 | 13.0 | 9.6 | 18.3 | 27.1 | 27.1 | 27.1 | 27.1 |

**Throughput over time (10 equal windows of 0.01s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 1 | 1 | 2 | 2 | 0 | 1 | 1 | 1 |
| ops/s | 0 | 71.4 | 71.4 | 71.4 | 142.8 | 142.8 | 0 | 71.4 | 71.4 | 71.4 |

Completions — read: 4 ok / 0 info / 0 fail; write: 6 ok / 0 info / 0 fail; nemesis ops: 0.

### register-multi

5 keys x 10 ops, concurrency 10, occasional node kill/start cycle.

Data ops were issued within a 0.4s span of a 4.0s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 27 | 27.4 | 71.4 | 51.3 | 89.3 | 143.5 | 151.5 | 151.5 | 151.5 |
| write | 23 | 23.7 | 62.4 | 52.7 | 57.9 | 69.5 | 212.7 | 212.7 | 212.7 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 1 | 8 | 1 | 9 | 3 | 9 | 11 | 7 |
| ops/s | 0 | 24.9 | 24.9 | 198.9 | 24.9 | 223.8 | 74.6 | 223.8 | 273.5 | 174.0 |

Completions — read: 27 ok / 0 info / 0 fail; write: 23 ok / 0 info / 0 fail; nemesis ops: 2.

### kill-leader

5 keys x 10 ops, concurrency 10, repeated random-node kill/start cycles.

Data ops were issued within a 10.5s span of a 17.3s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 19 | 29.7 | 2730.4 | 167.5 | 10068.7 | 10102.6 | 10112.1 | 10112.1 | 10112.1 |
| write | 31 | 25.5 | 1695.7 | 65.6 | 168.9 | 10143.0 | 10175.0 | 10175.0 | 10175.0 |

**Throughput over time (10 equal windows of 1.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 12 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 38 |
| ops/s | 11.5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 36.3 |

Completions — read: 19 ok / 0 info / 0 fail; write: 31 ok / 0 info / 0 fail; nemesis ops: 6.

### double-kill

5 keys x 10 ops, concurrency 10, two distinct nodes killed concurrently — the thinnest possible quorum (3 of 5) carries the run.

Data ops were issued within a 0.2s span of a 15.3s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 26 | 16.4 | 36.0 | 29.8 | 38.9 | 66.5 | 80.3 | 80.3 | 80.3 |
| write | 24 | 18.0 | 34.9 | 23.8 | 26.1 | 93.2 | 105.7 | 105.7 | 105.7 |

**Throughput over time (10 equal windows of 0.02s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 2 | 6 | 7 | 11 | 8 | 8 | 7 | 1 |
| ops/s | 0 | 0 | 92.9 | 278.7 | 325.1 | 510.9 | 371.5 | 371.5 | 325.1 | 46.4 |

Completions — read: 26 ok / 0 info / 0 fail; write: 24 ok / 0 info / 0 fail; nemesis ops: 8.

### churn

5 keys x 10 ops, concurrency 10, six rapid kill/start flaps with 1-2 s spacing — leadership changes faster than Raft's election timeout.

Data ops were issued within a 0.4s span of a 20.4s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 25 | 38.8 | 65.7 | 59.4 | 68.8 | 93.1 | 150.2 | 150.2 | 150.2 |
| write | 25 | 48.6 | 87.5 | 72.5 | 106.7 | 145.8 | 171.2 | 171.2 | 171.2 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 3 | 8 | 8 | 6 | 8 | 2 | 9 | 5 |
| ops/s | 0 | 23.0 | 69.0 | 184.0 | 184.0 | 138.0 | 184.0 | 46.0 | 207.0 | 115.0 |

Completions — read: 25 ok / 0 info / 0 fail; write: 25 ok / 0 info / 0 fail; nemesis ops: 12.

### partition-halves

5 keys x 10 ops, concurrency 10, two 2v3 partition/heal cycles.

Data ops were issued within a 0.4s span of a 15.2s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 24 | 29.9 | 67.4 | 70.2 | 84.4 | 101.3 | 121.0 | 121.0 | 121.0 |
| write | 26 | 28.9 | 65.9 | 69.9 | 82.8 | 120.1 | 148.0 | 148.0 | 148.0 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 4 | 10 | 14 | 1 | 10 | 0 | 9 | 1 |
| ops/s | 0 | 25.9 | 103.7 | 259.2 | 362.9 | 25.9 | 259.2 | 0 | 233.3 | 25.9 |

Completions — read: 24 ok / 0 info / 0 fail; write: 26 ok / 0 info / 0 fail; nemesis ops: 4.

### partition-random

5 keys x 10 ops, concurrency 10, two single-node isolation/heal cycles.

Data ops were issued within a 0.6s span of a 15.0s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 21 | 24.8 | 64.1 | 47.2 | 65.5 | 125.6 | 181.3 | 181.3 | 181.3 |
| write | 29 | 23.3 | 128.9 | 55.1 | 239.7 | 322.6 | 372.6 | 372.6 | 372.6 |

**Throughput over time (10 equal windows of 0.06s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 3 | 1 | 2 | 2 | 6 | 12 | 9 | 14 |
| ops/s | 0 | 17.2 | 51.5 | 17.2 | 34.3 | 34.3 | 103.0 | 206.0 | 154.5 | 240.3 |

Completions — read: 21 ok / 0 info / 0 fail; write: 29 ok / 0 info / 0 fail; nemesis ops: 4.

### mixed

5 keys x 10 ops, concurrency 10, interleaved kill/start + partition/heal.

Data ops were issued within a 0.4s span of a 14.8s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 24 | 29.7 | 61.3 | 52.7 | 68.2 | 90.4 | 186.9 | 186.9 | 186.9 |
| write | 26 | 23.4 | 91.5 | 64.5 | 166.9 | 190.8 | 193.8 | 193.8 | 193.8 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 10 | 2 | 10 | 11 | 5 | 11 |
| ops/s | 0 | 0 | 0 | 24.5 | 245.0 | 49.0 | 245.0 | 269.5 | 122.5 | 269.5 |

Completions — read: 24 ok / 0 info / 0 fail; write: 26 ok / 0 info / 0 fail; nemesis ops: 6.

### snapshot-install

5 keys x 200 ops (1000 data ops), concurrency 10: one node is killed at t~0 and held down 15 s so the other four commit 512+ ops and the leader compacts past its index; on restart the target's volatile log is empty, so it MUST adopt a snapshot (state + idempotency-token set) and traffic keeps flowing through it — the only suite that exercises the InstallSnapshot path end-to-end.

Data ops were issued within a 5.0s span of a 16.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 488 | 8.1 | 47.6 | 31.5 | 45.1 | 64.4 | 491.9 | 539.2 | 539.2 |
| write | 512 | 10.4 | 50.2 | 30.4 | 45.7 | 68.6 | 355.2 | 539.4 | 539.4 |

**Throughput over time (10 equal windows of 0.50s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 72 | 28 | 107 | 3 | 165 | 119 | 141 | 162 | 84 | 119 |
| ops/s | 144.9 | 56.3 | 215.3 | 6.0 | 332.0 | 239.4 | 283.7 | 325.9 | 169.0 | 239.4 |

Completions — read: 488 ok / 0 info / 0 fail; write: 512 ok / 0 info / 0 fail; nemesis ops: 2.

### soak

Long-duration soak: 5 keys x 20 ops (100 data ops), concurrency 10, 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection).

Data ops were issued within a 0.8s span of a 86.2s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 54 | 22.7 | 87.4 | 56.1 | 105.2 | 259.3 | 265.0 | 265.0 | 265.0 |
| write | 46 | 23.9 | 65.3 | 42.8 | 76.6 | 114.5 | 263.5 | 263.5 | 263.5 |

**Throughput over time (10 equal windows of 0.08s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 23 | 7 | 12 | 16 | 14 | 0 | 0 | 10 | 18 |
| ops/s | 0 | 283.8 | 86.4 | 148.1 | 197.4 | 172.8 | 0 | 0 | 123.4 | 222.1 |

Completions — read: 54 ok / 0 info / 0 fail; write: 46 ok / 0 info / 0 fail; nemesis ops: 20.

### marathon

Long consistency + stress gauntlet: 5 keys x 400 ops (2000 data ops), concurrency 10, ~2.5-3 min of fault injection — every node is a fault victim at least once, three distinct nodes held down 15 s each (each forces a leader compaction + snapshot install on restart, so the token-through-snapshot path runs up to 3x per run), interleaved with double-kills at the thinnest quorum (3 of 5), 2v3 + single-node partitions, and churn bursts.

Data ops were issued within a 17.9s span of a 150.4s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 975 | 10.6 | 79.2 | 35.3 | 44.7 | 55.5 | 152.2 | 10055.8 | 10055.8 |
| write | 1025 | 7.1 | 97.4 | 35.0 | 44.8 | 57.1 | 177.5 | 10144.5 | 10155.1 |

**Throughput over time (10 equal windows of 1.8s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 16 | 0 | 0 | 0 | 0 | 110 | 417 | 538 | 459 | 460 |
| ops/s | 8.9 | 0 | 0 | 0 | 0 | 61.5 | 233.2 | 300.8 | 256.7 | 257.2 |

Completions — read: 975 ok / 0 info / 0 fail; write: 1025 ok / 0 info / 0 fail; nemesis ops: 32.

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
