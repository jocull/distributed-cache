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

**GREEN — all 9 suites validate linearizability** under WGL, with zero `:fail` data ops.

## Summary

| suite | verdict | linearizability | ok read/write | info ops | run (s) | data span (s) | throughput (ops/s) | read p50/p99 (ms) | write p50/p99 (ms) | fault ops |
|---|---|---|---|---|---|---|---|---|---|---|
| register | GREEN | valid | 6/4 | 0 | 0.1 | 0.1 | 99.0 | 10.9/13.2 | 12.0/13.1 | 0 |
| register-multi | GREEN | valid | 31/19 | 0 | 3.9 | 0.3 | 168.5 | 37.2/147.3 | 35.4/153.5 | 2 |
| kill-leader | GREEN | valid | 22/28 | 0 | 20.2 | 20.2 | 2.5 | 52.9/20016.8 | 70.2/10156.5 | 6 |
| double-kill | GREEN | valid | 25/25 | 0 | 15.3 | 0.6 | 83.3 | 69.8/297.6 | 60.1/350.0 | 8 |
| churn | GREEN | valid | 24/26 | 0 | 20.7 | 0.5 | 100.2 | 60.0/205.0 | 68.0/300.4 | 12 |
| partition-halves | GREEN | valid | 25/25 | 0 | 15.1 | 0.4 | 132.8 | 40.8/96.0 | 52.8/233.0 | 4 |
| partition-random | GREEN | valid | 24/26 | 0 | 14.9 | 0.5 | 105.7 | 45.0/206.8 | 47.8/244.6 | 4 |
| mixed | GREEN | valid | 29/21 | 0 | 14.8 | 0.4 | 120.5 | 50.6/208.5 | 50.6/171.0 | 6 |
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

Data ops were issued within a 0.6s span of a 15.3s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 25 | 32.7 | 120.9 | 69.8 | 229.0 | 285.5 | 297.6 | 297.6 | 297.6 |
| write | 25 | 40.7 | 94.0 | 60.1 | 80.3 | 316.2 | 350.0 | 350.0 | 350.0 |

**Throughput over time (10 equal windows of 0.06s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 3 | 7 | 10 | 9 | 7 | 13 |
| ops/s | 0 | 0 | 0 | 16.7 | 50.0 | 116.6 | 166.6 | 150.0 | 116.6 | 216.6 |

Completions — read: 25 ok / 0 info / 0 fail; write: 25 ok / 0 info / 0 fail; nemesis ops: 8.

### churn

5 keys x 10 ops, concurrency 10, six rapid kill/start flaps with 1-2 s spacing — leadership changes faster than Raft's election timeout.

Data ops were issued within a 0.5s span of a 20.7s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 24 | 22.3 | 73.4 | 60.0 | 82.5 | 147.7 | 205.0 | 205.0 | 205.0 |
| write | 26 | 29.5 | 104.4 | 68.0 | 101.4 | 268.7 | 300.4 | 300.4 | 300.4 |

**Throughput over time (10 equal windows of 0.05s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 1 | 3 | 2 | 8 | 4 | 6 | 10 | 16 |
| ops/s | 0 | 0 | 20.0 | 60.1 | 40.1 | 160.4 | 80.2 | 120.3 | 200.5 | 320.8 |

Completions — read: 24 ok / 0 info / 0 fail; write: 26 ok / 0 info / 0 fail; nemesis ops: 12.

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

Data ops were issued within a 0.4s span of a 14.8s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 29 | 24.0 | 78.0 | 50.6 | 101.2 | 200.6 | 208.5 | 208.5 | 208.5 |
| write | 21 | 19.6 | 58.2 | 50.6 | 60.0 | 71.1 | 171.0 | 171.0 | 171.0 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 6 | 7 | 10 | 6 | 6 | 14 |
| ops/s | 0 | 0 | 0 | 24.1 | 144.6 | 168.7 | 241.1 | 144.6 | 144.6 | 337.5 |

Completions — read: 29 ok / 0 info / 0 fail; write: 21 ok / 0 info / 0 fail; nemesis ops: 6.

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

where `<suite>` is one of: register | register-multi | kill-leader | double-kill | churn | partition-halves | partition-random | mixed | soak | `all`.
