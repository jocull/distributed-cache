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

**GREEN — all 10 suites validate linearizability** under WGL, with zero `:fail` data ops.

## Summary

| suite | verdict | linearizability | ok read/write | info ops | run (s) | data span (s) | throughput (ops/s) | read p50/p99 (ms) | write p50/p99 (ms) | fault ops |
|---|---|---|---|---|---|---|---|---|---|---|
| register | GREEN | valid | 6/4 | 0 | 0.1 | 0.1 | 99.0 | 10.9/13.2 | 12.0/13.1 | 0 |
| register-multi | GREEN | valid | 31/19 | 0 | 3.9 | 0.3 | 168.5 | 37.2/147.3 | 35.4/153.5 | 2 |
| kill-leader | GREEN | valid | 22/28 | 0 | 20.2 | 20.2 | 2.5 | 52.9/20016.8 | 70.2/10156.5 | 6 |
| double-kill | GREEN | valid | 21/29 | 0 | 15.5 | 10.5 | 4.8 | 51.2/10208.7 | 50.9/10242.9 | 8 |
| churn | GREEN | valid | 29/21 | 0 | 20.8 | 0.5 | 94.5 | 58.2/235.7 | 72.2/312.0 | 12 |
| partition-halves | GREEN | valid | 25/25 | 0 | 15.1 | 0.4 | 132.8 | 40.8/96.0 | 52.8/233.0 | 4 |
| partition-random | GREEN | valid | 24/26 | 0 | 14.9 | 0.5 | 105.7 | 45.0/206.8 | 47.8/244.6 | 4 |
| mixed | GREEN | valid | 22/28 | 0 | 14.8 | 10.6 | 4.7 | 59.2/10283.4 | 47.2/10395.5 | 6 |
| snapshot-install | GREEN | valid | 461/539 | 0 | 16.3 | 4.4 | 228.0 | 35.0/124.5 | 33.9/394.1 | 2 |
| soak | GREEN | valid | 57/43 | 0 | 85.9 | 0.4 | 234.0 | 32.0/97.4 | 35.7/122.1 | 20 |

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
| read | 6 | 6.3 | 9.9 | 10.9 | 11.5 | 13.2 | 13.2 | 13.2 | 13.2 |
| write | 4 | 5.5 | 10.1 | 12.0 | 13.1 | 13.1 | 13.1 | 13.1 | 13.1 |

**Throughput over time (10 equal windows of 0.01s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 2 | 0 | 2 | 1 | 1 | 1 | 1 | 1 | 1 |
| ops/s | 0 | 197.9 | 0 | 197.9 | 99.0 | 99.0 | 99.0 | 99.0 | 99.0 | 99.0 |

Completions — read: 6 ok / 0 info / 0 fail; write: 4 ok / 0 info / 0 fail; nemesis ops: 0.

### register-multi

5 keys x 10 ops, concurrency 10, occasional node kill/start cycle.

Data ops were issued within a 0.3s span of a 3.9s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 31 | 20.0 | 48.1 | 37.2 | 49.6 | 105.2 | 147.3 | 147.3 | 147.3 |
| write | 19 | 17.6 | 48.7 | 35.4 | 41.7 | 146.0 | 153.5 | 153.5 | 153.5 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 2 | 3 | 6 | 8 | 7 | 8 | 6 | 9 |
| ops/s | 0 | 33.7 | 67.4 | 101.1 | 202.2 | 269.6 | 235.9 | 269.6 | 202.2 | 303.3 |

Completions — read: 31 ok / 0 info / 0 fail; write: 19 ok / 0 info / 0 fail; nemesis ops: 2.

### kill-leader

5 keys x 10 ops, concurrency 10, repeated random-node kill/start cycles.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 22 | 19.2 | 3679.2 | 52.9 | 10017.1 | 10062.1 | 20016.8 | 20016.8 | 20016.8 |
| write | 28 | 11.2 | 1156.1 | 70.2 | 155.4 | 10109.1 | 10156.5 | 10156.5 | 10156.5 |

**Throughput over time (10 equal windows of 2.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 25 | 0 | 0 | 0 | 0 | 24 | 0 | 0 | 0 | 1 |
| ops/s | 12.4 | 0 | 0 | 0 | 0 | 11.9 | 0 | 0 | 0 | 0.5 |

Completions — read: 22 ok / 0 info / 0 fail; write: 28 ok / 0 info / 0 fail; nemesis ops: 6.

### double-kill

5 keys x 10 ops, concurrency 10, two distinct nodes killed concurrently — the thinnest possible quorum (3 of 5) carries the run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 21 | 16.1 | 2471.3 | 51.2 | 445.9 | 10139.5 | 10208.7 | 10208.7 | 10208.7 |
| write | 29 | 9.5 | 1115.7 | 50.9 | 82.3 | 10166.6 | 10242.9 | 10242.9 | 10242.9 |

**Throughput over time (10 equal windows of 1.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 18 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 32 |
| ops/s | 17.2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 30.6 |

Completions — read: 21 ok / 0 info / 0 fail; write: 29 ok / 0 info / 0 fail; nemesis ops: 8.

### churn

5 keys x 10 ops, concurrency 10, six rapid kill/start flaps with 1-2 s spacing — leadership changes faster than Raft's election timeout.

Data ops were issued within a 0.5s span of a 20.8s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 29 | 29.0 | 75.2 | 58.2 | 77.9 | 164.1 | 235.7 | 235.7 | 235.7 |
| write | 21 | 38.4 | 117.2 | 72.2 | 223.3 | 247.4 | 312.0 | 312.0 | 312.0 |

**Throughput over time (10 equal windows of 0.05s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 2 | 1 | 6 | 5 | 9 | 7 | 10 | 10 |
| ops/s | 0 | 0 | 37.8 | 18.9 | 113.5 | 94.5 | 170.2 | 132.4 | 189.1 | 189.1 |

Completions — read: 29 ok / 0 info / 0 fail; write: 21 ok / 0 info / 0 fail; nemesis ops: 12.

### partition-halves

5 keys x 10 ops, concurrency 10, two 2v3 partition/heal cycles.

Data ops were issued within a 0.4s span of a 15.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 25 | 22.5 | 47.4 | 40.8 | 59.8 | 71.2 | 96.0 | 96.0 | 96.0 |
| write | 25 | 29.9 | 97.0 | 52.8 | 173.2 | 203.6 | 233.0 | 233.0 | 233.0 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 1 | 1 | 3 | 5 | 7 | 10 | 10 | 12 |
| ops/s | 0 | 26.6 | 26.6 | 26.6 | 79.7 | 132.8 | 185.9 | 265.6 | 265.6 | 318.7 |

Completions — read: 25 ok / 0 info / 0 fail; write: 25 ok / 0 info / 0 fail; nemesis ops: 4.

### partition-random

5 keys x 10 ops, concurrency 10, two single-node isolation/heal cycles.

Data ops were issued within a 0.5s span of a 14.9s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 24 | 24.8 | 67.5 | 45.0 | 58.5 | 198.5 | 206.8 | 206.8 | 206.8 |
| write | 26 | 21.0 | 77.0 | 47.8 | 62.9 | 229.5 | 244.6 | 244.6 | 244.6 |

**Throughput over time (10 equal windows of 0.05s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 2 | 1 | 7 | 11 | 10 | 3 | 10 | 6 |
| ops/s | 0 | 0 | 42.3 | 21.1 | 148.0 | 232.6 | 211.5 | 63.4 | 211.5 | 126.9 |

Completions — read: 24 ok / 0 info / 0 fail; write: 26 ok / 0 info / 0 fail; nemesis ops: 4.

### mixed

5 keys x 10 ops, concurrency 10, interleaved kill/start + partition/heal.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 22 | 13.4 | 1912.3 | 59.2 | 180.5 | 10279.5 | 10283.4 | 10283.4 | 10283.4 |
| write | 28 | 29.6 | 2244.2 | 47.2 | 66.8 | 10316.9 | 10395.5 | 10395.5 | 10395.5 |

**Throughput over time (10 equal windows of 1.1s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 2 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 48 |
| ops/s | 1.9 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 45.4 |

Completions — read: 22 ok / 0 info / 0 fail; write: 28 ok / 0 info / 0 fail; nemesis ops: 6.

### snapshot-install

5 keys x 200 ops (1000 data ops), concurrency 10: one node is killed at t~0 and held down 15 s so the other four commit 512+ ops and the leader compacts past its index; on restart the target's volatile log is empty, so it MUST adopt a snapshot (state + idempotency-token set) and traffic keeps flowing through it — the only suite that exercises the InstallSnapshot path end-to-end.

Data ops were issued within a 4.4s span of a 16.3s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 461 | 10.5 | 40.0 | 35.0 | 44.5 | 57.0 | 124.5 | 304.9 | 304.9 |
| write | 539 | 10.1 | 42.5 | 33.9 | 45.8 | 59.4 | 394.1 | 448.5 | 448.5 |

**Throughput over time (10 equal windows of 0.44s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 8 | 65 | 87 | 89 | 86 | 107 | 98 | 146 | 155 | 159 |
| ops/s | 18.2 | 148.2 | 198.3 | 202.9 | 196.1 | 243.9 | 223.4 | 332.9 | 353.4 | 362.5 |

Completions — read: 461 ok / 0 info / 0 fail; write: 539 ok / 0 info / 0 fail; nemesis ops: 2.

### soak

Long-duration soak: 5 keys x 20 ops (100 data ops), concurrency 10, 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection).

Data ops were issued within a 0.4s span of a 85.9s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 57 | 18.2 | 36.3 | 32.0 | 37.4 | 54.6 | 97.4 | 97.4 | 97.4 |
| write | 43 | 19.6 | 45.5 | 35.7 | 46.6 | 108.6 | 122.1 | 122.1 | 122.1 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 11 | 9 | 14 | 11 | 11 | 16 | 11 | 16 |
| ops/s | 0 | 23.4 | 257.4 | 210.6 | 327.6 | 257.4 | 257.4 | 374.4 | 257.4 | 374.4 |

Completions — read: 57 ok / 0 info / 0 fail; write: 43 ok / 0 info / 0 fail; nemesis ops: 20.

## Reproduction & evidence

Each suite's history and result are on disk under `jepsen/jepsen-data/<suite>/latest/`
(`history.edn`, `results.edn`). Run a single suite with:

```sh
CP="$(cat <jepsen-classpath>):jepsen/src/clj"
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner <suite>
```

where `<suite>` is one of: register | register-multi | kill-leader | double-kill | churn | partition-halves | partition-random | mixed | snapshot-install | soak | `all`.
