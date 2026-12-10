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

**RED — one or more suites failed or are missing:**
- kill-leader: not valid

## Summary

| suite | verdict | linearizability | ok read/write | info ops | run (s) | data span (s) | throughput (ops/s) | read p50/p99 (ms) | write p50/p99 (ms) | fault ops |
|---|---|---|---|---|---|---|---|---|---|---|
| register | GREEN | valid | 5/5 | 0 | 0.2 | 0.2 | 51.2 | 8.0/19.1 | 10.2/104.5 | 0 |
| register-multi | GREEN | valid | 28/22 | 0 | 4.0 | 0.5 | 107.9 | 62.7/210.3 | 63.4/211.0 | 2 |
| kill-leader | RED | INVALID | 26/24 | 0 | 17.1 | 10.4 | 4.8 | 36.9/10052.4 | 39.1/10189.4 | 6 |
| partition-halves | GREEN | valid | 17/33 | 0 | 15.4 | 0.4 | 113.2 | 52.9/228.1 | 44.5/241.4 | 4 |
| partition-random | GREEN | valid | 26/24 | 0 | 14.7 | 0.3 | 150.2 | 49.1/120.4 | 44.5/162.7 | 4 |
| mixed | GREEN | valid | 19/31 | 0 | 14.9 | 0.4 | 137.1 | 44.9/152.1 | 51.8/198.9 | 6 |
| soak | GREEN | valid | 59/41 | 0 | 85.9 | 0.4 | 238.6 | 29.2/143.3 | 31.6/162.4 | 20 |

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
| read | 5 | 5.7 | 9.8 | 8.0 | 9.0 | 19.1 | 19.1 | 19.1 | 19.1 |
| write | 5 | 8.0 | 28.6 | 10.2 | 11.2 | 104.5 | 104.5 | 104.5 | 104.5 |

**Throughput over time (10 equal windows of 0.02s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 0 | 0 | 1 | 2 | 2 | 2 | 3 |
| ops/s | 0 | 0 | 0 | 0 | 0 | 51.2 | 102.3 | 102.3 | 102.3 | 153.5 |

Completions — read: 5 ok / 0 info / 0 fail; write: 5 ok / 0 info / 0 fail; nemesis ops: 0.

### register-multi

5 keys x 10 ops, concurrency 10, occasional node kill/start cycle.

Data ops were issued within a 0.5s span of a 4.0s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 28 | 34.3 | 75.3 | 62.7 | 81.0 | 151.5 | 210.3 | 210.3 | 210.3 |
| write | 22 | 35.8 | 79.9 | 63.4 | 69.6 | 177.8 | 211.0 | 211.0 | 211.0 |

**Throughput over time (10 equal windows of 0.05s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 1 | 2 | 5 | 7 | 8 | 2 | 9 | 7 | 9 |
| ops/s | 0 | 21.6 | 43.2 | 107.9 | 151.1 | 172.7 | 43.2 | 194.3 | 151.1 | 194.3 |

Completions — read: 28 ok / 0 info / 0 fail; write: 22 ok / 0 info / 0 fail; nemesis ops: 2.

### kill-leader

5 keys x 10 ops, concurrency 10, repeated random-node kill/start cycles.

Data ops were issued within a 10.4s span of a 17.1s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 26 | 17.1 | 1204.0 | 36.9 | 107.7 | 10026.9 | 10052.4 | 10052.4 | 10052.4 |
| write | 24 | 15.1 | 2575.2 | 39.1 | 10111.9 | 10179.0 | 10189.4 | 10189.4 | 10189.4 |

**Throughput over time (10 equal windows of 1.0s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 31 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 19 |
| ops/s | 29.8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 18.2 |

Completions — read: 26 ok / 0 info / 0 fail; write: 24 ok / 0 info / 0 fail; nemesis ops: 6.

### partition-halves

5 keys x 10 ops, concurrency 10, two 2v3 partition/heal cycles.

Data ops were issued within a 0.4s span of a 15.4s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 17 | 30.4 | 76.0 | 52.9 | 57.3 | 179.0 | 228.1 | 228.1 | 228.1 |
| write | 33 | 29.8 | 76.6 | 44.5 | 60.8 | 227.4 | 241.4 | 241.4 | 241.4 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 2 | 3 | 8 | 10 | 9 | 10 | 8 |
| ops/s | 0 | 0 | 0 | 45.3 | 67.9 | 181.2 | 226.4 | 203.8 | 226.4 | 181.2 |

Completions — read: 17 ok / 0 info / 0 fail; write: 33 ok / 0 info / 0 fail; nemesis ops: 4.

### partition-random

5 keys x 10 ops, concurrency 10, two single-node isolation/heal cycles.

Data ops were issued within a 0.3s span of a 14.7s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 26 | 26.8 | 51.8 | 49.1 | 55.3 | 88.9 | 120.4 | 120.4 | 120.4 |
| write | 24 | 17.7 | 65.7 | 44.5 | 59.0 | 159.0 | 162.7 | 162.7 | 162.7 |

**Throughput over time (10 equal windows of 0.03s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 3 | 4 | 8 | 8 | 6 | 10 | 4 | 7 |
| ops/s | 0 | 0 | 90.1 | 120.2 | 240.4 | 240.4 | 180.3 | 300.5 | 120.2 | 210.3 |

Completions — read: 26 ok / 0 info / 0 fail; write: 24 ok / 0 info / 0 fail; nemesis ops: 4.

### mixed

5 keys x 10 ops, concurrency 10, interleaved kill/start + partition/heal.

Data ops were issued within a 0.4s span of a 14.9s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 19 | 28.4 | 53.9 | 44.9 | 55.9 | 108.3 | 152.1 | 152.1 | 152.1 |
| write | 31 | 24.9 | 78.5 | 51.8 | 145.6 | 170.6 | 198.9 | 198.9 | 198.9 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 0 | 0 | 1 | 7 | 13 | 2 | 8 | 11 | 8 |
| ops/s | 0 | 0 | 0 | 27.4 | 192.0 | 356.6 | 54.9 | 219.4 | 301.7 | 219.4 |

Completions — read: 19 ok / 0 info / 0 fail; write: 31 ok / 0 info / 0 fail; nemesis ops: 6.

### soak

Long-duration soak: 5 keys x 20 ops (100 data ops), concurrency 10, 8 kill/start cycles + 2 partition/heal cycles (~82 s of fault injection).

Data ops were issued within a 0.4s span of a 85.9s-long run: the clients
blocked and retried through the fault windows, then completed in bursts —
the window table below is therefore relative to the data span, not the full run.

**Latency (ms, `:ok` ops only):**

| op | n | min | mean | p50 | p75 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| read | 59 | 17.7 | 36.5 | 29.2 | 38.6 | 58.2 | 143.3 | 143.3 | 143.3 |
| write | 41 | 14.4 | 42.4 | 31.6 | 42.7 | 61.2 | 162.4 | 162.4 | 162.4 |

**Throughput over time (10 equal windows of 0.04s):**

| window | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| ops | 0 | 2 | 7 | 10 | 8 | 13 | 15 | 16 | 16 | 13 |
| ops/s | 0 | 47.7 | 167.0 | 238.6 | 190.9 | 310.2 | 357.9 | 381.8 | 381.8 | 310.2 |

Completions — read: 59 ok / 0 info / 0 fail; write: 41 ok / 0 info / 0 fail; nemesis ops: 20.

## Reproduction & evidence

Each suite's history and result are on disk under `jepsen/jepsen-data/<suite>/latest/`
(`history.edn`, `results.edn`). Run a single suite with:

```sh
CP="$(cat <jepsen-classpath>):jepsen/src/clj"
java -Xmx1g -cp "$CP" clojure.main -m raftcache.runner <suite>
```

where `<suite>` is one of: register | register-multi | kill-leader | partition-halves | partition-random | mixed | soak | `all`.
