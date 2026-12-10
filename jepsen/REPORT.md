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

**GREEN — all 7 suites validate linearizability** under WGL, with zero `:fail` data ops.

## Summary

| suite | verdict | linearizability | ok read/write | info ops | run (s) | data span (s) | throughput (ops/s) | read p50/p99 (ms) | write p50/p99 (ms) | fault ops |
|---|---|---|---|---|---|---|---|---|---|---|
| register | GREEN | valid | 5/5 | 0 | 0.2 | 0.2 | 59.4 | 9.6/63.5 | 11.3/18.6 | 0 |
| register-multi | GREEN | valid | 23/27 | 0 | 4.0 | 0.4 | 134.0 | 38.9/161.5 | 42.4/227.0 | 2 |
| kill-leader | GREEN | valid | 24/26 | 0 | 17.2 | 0.3 | 145.6 | 48.6/163.5 | 51.3/192.5 | 6 |
| partition-halves | GREEN | valid | 20/30 | 0 | 15.3 | 0.4 | 135.9 | 47.5/143.3 | 48.3/214.6 | 4 |
| partition-random | GREEN | valid | 22/28 | 0 | 14.6 | 0.3 | 168.7 | 43.3/142.6 | 39.3/143.8 | 4 |
| mixed | GREEN | valid | 27/23 | 0 | 14.3 | 0.3 | 149.3 | 45.7/97.8 | 47.0/192.2 | 6 |
| soak | GREEN | valid | 41/59 | 0 | 85.6 | 0.5 | 207.9 | 32.6/143.3 | 35.1/166.4 | 20 |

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
| read | 5 | 6.5 | 19.5 | 9.6 | 10.1 | 63.5 | 63.5 | 63.5 | 63.5 |
| write | 5 | 8.7 | 12.9 | 11.3 | 14.8 | 18.6 | 18.6 | 18.6 | 18.6 |

**Throughput over time (10 equal windows of 0.02s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 2 | 2 | 1 | 0 | 2 | 2 |
| ops/s | 0 | 0 | 0 | 59.4 | 118.8 | 118.8 | 59.4 | 0 | 118.8 | 118.8 |

Completions — read: 5 ok / 0 info / 0 fail; write: 5 ok / 0 info / 0 fail; nemesis ops: 0.

### register-multi

5 keys x 10 ops, concurrency 10, occasional node kill/start cycle.

Data ops were issued within a 0.4s span of a 4.0s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 23 | 25.8 | 50.8 | 38.9 | 56.5 | 98.1 | 161.5 | 161.5 | 161.5 |
| write | 27 | 19.5 | 73.8 | 42.4 | 77.4 | 184.2 | 227.0 | 227.0 | 227.0 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 2 | 1 | 5 | 7 | 10 | 13 | 4 | 8 |
| ops/s | 0 | 0 | 53.6 | 26.8 | 134.0 | 187.6 | 267.9 | 348.3 | 107.2 | 214.4 |

Completions — read: 23 ok / 0 info / 0 fail; write: 27 ok / 0 info / 0 fail; nemesis ops: 2.

### kill-leader

5 keys x 10 ops, concurrency 10, repeated random-node kill/start cycles.

Data ops were issued within a 0.3s span of a 17.2s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 24 | 28.0 | 62.1 | 48.6 | 57.1 | 121.9 | 163.5 | 163.5 | 163.5 |
| write | 26 | 19.7 | 62.6 | 51.3 | 62.0 | 136.4 | 192.5 | 192.5 | 192.5 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 1 | 5 | 6 | 6 | 5 | 8 | 8 | 10 |
| ops/s | 0 | 29.1 | 29.1 | 145.6 | 174.7 | 174.7 | 145.6 | 233.0 | 233.0 | 291.2 |

Completions — read: 24 ok / 0 info / 0 fail; write: 26 ok / 0 info / 0 fail; nemesis ops: 6.

### partition-halves

5 keys x 10 ops, concurrency 10, two 2v3 partition/heal cycles.

Data ops were issued within a 0.4s span of a 15.3s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 20 | 28.2 | 54.8 | 47.5 | 55.7 | 116.2 | 143.3 | 143.3 | 143.3 |
| write | 30 | 22.7 | 75.6 | 48.3 | 67.4 | 174.9 | 214.6 | 214.6 | 214.6 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 1 | 3 | 6 | 8 | 4 | 9 | 8 | 11 |
| ops/s | 0 | 0 | 27.2 | 81.5 | 163.1 | 217.4 | 108.7 | 244.6 | 217.4 | 299.0 |

Completions — read: 20 ok / 0 info / 0 fail; write: 30 ok / 0 info / 0 fail; nemesis ops: 4.

### partition-random

5 keys x 10 ops, concurrency 10, two single-node isolation/heal cycles.

Data ops were issued within a 0.3s span of a 14.6s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 22 | 26.8 | 53.7 | 43.3 | 59.3 | 88.5 | 142.6 | 142.6 | 142.6 |
| write | 28 | 25.7 | 51.1 | 39.3 | 42.5 | 142.8 | 143.8 | 143.8 | 143.8 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 2 | 4 | 8 | 8 | 7 | 6 | 8 | 6 |
| ops/s | 0 | 33.7 | 67.5 | 134.9 | 269.9 | 269.9 | 236.2 | 202.4 | 269.9 | 202.4 |

Completions — read: 22 ok / 0 info / 0 fail; write: 28 ok / 0 info / 0 fail; nemesis ops: 4.

### mixed

5 keys x 10 ops, concurrency 10, interleaved kill/start + partition/heal.

Data ops were issued within a 0.3s span of a 14.3s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 27 | 23.6 | 48.7 | 45.7 | 57.8 | 86.1 | 97.8 | 97.8 | 97.8 |
| write | 23 | 19.6 | 75.3 | 47.0 | 133.5 | 166.3 | 192.2 | 192.2 | 192.2 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 1 | 4 | 6 | 6 | 6 | 7 | 11 | 9 |
| ops/s | 0 | 0 | 29.9 | 119.5 | 179.2 | 179.2 | 179.2 | 209.1 | 328.5 | 268.8 |

Completions — read: 27 ok / 0 info / 0 fail; write: 23 ok / 0 info / 0 fail; nemesis ops: 6.

### soak

Long-duration soak: 5 keys x 20 ops (100 data ops), concurrency 10, 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection).

Data ops were issued within a 0.5s span of a 85.6s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 41 | 19.2 | 39.8 | 32.6 | 37.0 | 55.4 | 143.3 | 143.3 | 143.3 |
| write | 59 | 20.4 | 48.4 | 35.1 | 40.1 | 147.7 | 166.4 | 166.4 | 166.4 |

**Throughput over time (10 equal windows of 0.05s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 3 | 11 | 13 | 15 | 14 | 14 | 17 | 13 |
| ops/s | 0 | 0 | 62.4 | 228.7 | 270.3 | 311.9 | 291.1 | 291.1 | 353.5 | 270.3 |

Completions — read: 41 ok / 0 info / 0 fail; write: 59 ok / 0 info / 0 fail; nemesis ops: 20.

## Reproduction & evidence

Each suite's history and result are on disk under `jepsen/jepsen-data/<suite>/latest/`
(`history.edn`, `results.edn`). Run a single suite with:

```sh
CP="$(cat <jepsen-classpath>):jepsen/src/clj"
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner <suite>
```

where `<suite>` is one of: register | register-multi | kill-leader | partition-halves | partition-random | mixed | soak | `all`.
