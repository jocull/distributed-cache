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
| register | GREEN | valid | 4/6 | 0 | 0.2 | 0.2 | 66.0 | 16.9/44.8 | 9.6/25.3 | 0 |
| register-multi | GREEN | valid | 21/29 | 0 | 10.5 | 0.4 | 118.3 | 47.4/100.8 | 43.3/231.4 | 4 |
| kill-leader | GREEN | valid | 29/21 | 0 | 10.6 | 0.3 | 146.1 | 37.6/113.9 | 49.6/203.5 | 4 |
| partition-halves | GREEN | valid | 27/23 | 0 | 15.4 | 0.3 | 147.2 | 43.5/75.1 | 53.6/175.8 | 4 |
| partition-random | GREEN | valid | 25/25 | 0 | 14.7 | 0.3 | 170.6 | 33.5/127.8 | 41.6/160.6 | 4 |
| mixed | GREEN | valid | 25/25 | 0 | 14.5 | 0.3 | 166.9 | 33.6/74.4 | 48.3/160.5 | 6 |
| soak | GREEN | valid | 54/46 | 0 | 85.6 | 0.5 | 217.8 | 28.2/65.3 | 31.2/221.9 | 20 |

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
| read | 4 | 8.3 | 19.8 | 16.9 | 44.8 | 44.8 | 44.8 | 44.8 | 44.8 |
| write | 6 | 7.6 | 11.6 | 9.6 | 11.9 | 25.3 | 25.3 | 25.3 | 25.3 |

**Throughput over time (10 equal windows of 0.02s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 1 | 0 | 1 | 2 | 1 | 2 | 2 | 1 |
| ops/s | 0 | 0 | 66.0 | 0 | 66.0 | 132.0 | 66.0 | 132.0 | 132.0 | 66.0 |

Completions — read: 4 ok / 0 info / 0 fail; write: 6 ok / 0 info / 0 fail; nemesis ops: 0.

### register-multi

5 keys x 10 ops, concurrency 10, occasional node kill/start cycle.

Data ops were issued within a 0.4s span of a 10.5s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 21 | 22.4 | 46.1 | 47.4 | 52.6 | 57.5 | 100.8 | 100.8 | 100.8 |
| write | 29 | 28.1 | 80.5 | 43.3 | 120.4 | 201.7 | 231.4 | 231.4 | 231.4 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 2 | 1 | 4 | 4 | 2 | 8 | 6 | 9 | 7 | 7 |
| ops/s | 47.3 | 23.7 | 94.6 | 94.6 | 47.3 | 189.2 | 141.9 | 212.9 | 165.6 | 165.6 |

Completions — read: 21 ok / 0 info / 0 fail; write: 29 ok / 0 info / 0 fail; nemesis ops: 4.

### kill-leader

5 keys x 10 ops, concurrency 10, repeated random-node kill/start cycles.

Data ops were issued within a 0.3s span of a 10.6s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 29 | 15.3 | 43.9 | 37.6 | 47.4 | 84.9 | 113.9 | 113.9 | 113.9 |
| write | 21 | 18.3 | 77.9 | 49.6 | 127.3 | 144.8 | 203.5 | 203.5 | 203.5 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 2 | 4 | 3 | 6 | 7 | 7 | 4 | 9 | 8 |
| ops/s | 0 | 58.4 | 116.8 | 87.6 | 175.3 | 204.5 | 204.5 | 116.8 | 262.9 | 233.7 |

Completions — read: 29 ok / 0 info / 0 fail; write: 21 ok / 0 info / 0 fail; nemesis ops: 4.

### partition-halves

5 keys x 10 ops, concurrency 10, two 2v3 partition/heal cycles.

Data ops were issued within a 0.3s span of a 15.4s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 27 | 23.1 | 43.4 | 43.5 | 50.7 | 56.6 | 75.1 | 75.1 | 75.1 |
| write | 23 | 19.5 | 81.9 | 53.6 | 136.3 | 165.0 | 175.8 | 175.8 | 175.8 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 4 | 3 | 4 | 1 | 7 | 5 | 4 | 11 | 11 |
| ops/s | 0 | 117.8 | 88.3 | 117.8 | 29.4 | 206.1 | 147.2 | 117.8 | 323.8 | 323.8 |

Completions — read: 27 ok / 0 info / 0 fail; write: 23 ok / 0 info / 0 fail; nemesis ops: 4.

### partition-random

5 keys x 10 ops, concurrency 10, two single-node isolation/heal cycles.

Data ops were issued within a 0.3s span of a 14.7s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 25 | 11.5 | 42.5 | 33.5 | 43.8 | 86.6 | 127.8 | 127.8 | 127.8 |
| write | 25 | 19.6 | 57.9 | 41.6 | 47.8 | 147.2 | 160.6 | 160.6 | 160.6 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 3 | 6 | 1 | 10 | 10 | 8 | 5 | 7 |
| ops/s | 0 | 0 | 102.4 | 204.7 | 34.1 | 341.2 | 341.2 | 273.0 | 170.6 | 238.8 |

Completions — read: 25 ok / 0 info / 0 fail; write: 25 ok / 0 info / 0 fail; nemesis ops: 4.

### mixed

5 keys x 10 ops, concurrency 10, interleaved kill/start + partition/heal.

Data ops were issued within a 0.3s span of a 14.5s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 25 | 16.1 | 37.2 | 33.6 | 46.7 | 52.7 | 74.4 | 74.4 | 74.4 |
| write | 25 | 25.8 | 69.7 | 48.3 | 119.7 | 139.4 | 160.5 | 160.5 | 160.5 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 2 | 3 | 4 | 2 | 6 | 5 | 5 | 10 | 8 | 5 |
| ops/s | 66.7 | 100.1 | 133.5 | 66.7 | 200.2 | 166.9 | 166.9 | 333.7 | 267.0 | 166.9 |

Completions — read: 25 ok / 0 info / 0 fail; write: 25 ok / 0 info / 0 fail; nemesis ops: 6.

### soak

Long-duration soak: 5 keys x 20 ops (100 data ops), concurrency 10, 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection).

Data ops were issued within a 0.5s span of a 85.6s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 54 | 13.2 | 30.9 | 28.2 | 37.8 | 46.8 | 65.3 | 65.3 | 65.3 |
| write | 46 | 8.0 | 56.0 | 31.2 | 45.8 | 155.4 | 221.9 | 221.9 | 221.9 |

**Throughput over time (10 equal windows of 0.05s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 5 | 5 | 3 | 5 | 6 | 16 | 14 | 10 | 20 | 16 |
| ops/s | 108.9 | 108.9 | 65.3 | 108.9 | 130.7 | 348.5 | 304.9 | 217.8 | 435.6 | 348.5 |

Completions — read: 54 ok / 0 info / 0 fail; write: 46 ok / 0 info / 0 fail; nemesis ops: 20.

## Reproduction & evidence

Each suite's history and result are on disk under `jepsen/jepsen-data/<suite>/latest/`
(`history.edn`, `results.edn`). Run a single suite with:

```sh
CP="$(cat <jepsen-classpath>):jepsen/src/clj"
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner <suite>
```

where `<suite>` is one of: register | register-multi | kill-leader | partition-halves | partition-random | mixed | soak | `all`.
