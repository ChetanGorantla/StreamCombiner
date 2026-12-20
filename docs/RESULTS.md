# Results (phase 5)

How the joiner performs against the SLOs in DESIGN.md 3, and how the
defaults were checked. Everything here can be reproduced: `make bench`
and `make perf-sweep` (raw data: [results/sweep.csv](results/sweep.csv)).

**Verdict:** at ~49K events/s on the local stack, the spec defaults (N = 5000,
T = 2 s, K = 15) give p99 latency 1.7 s (SLO < 10 s) and recovery 13.9 s
after `kill -9` (SLO < 30 s), using about 0.15 of a core for all three
workers. 26 of 27 sweep points meet both SLOs. The one miss, and how
recovery scales to production state sizes, are below.

## Setup

- Apple M6, 12 cores, 16 GB, macOS 27.3, Apple clang 21. Benchmarks on AC
  power; the sweep ran on battery (its numbers are latency and recovery,
  set by batching and timeouts, not CPU speed).
- Kafka 4.1.1 (KRaft, one broker), Redis 7 and LocalStack 4.9.2 run in a
  Colima VM (4 vCPU, 8 GB). Workers, generator and dashboard run natively.
- 16 partitions, 3 workers (4 shard and 2 writer threads each). The live
  generator offers 48K impressions/s, plus about 1K clicks/s and heartbeats.
- Click window W = 120 s for the sweep, so the state reaches its steady
  size (~6M impressions, ~375K per partition) within the warm-up. The spec
  default (1 h) at this rate would need 180M impressions (~22 GB), more than
  this machine has; see "Recovery at production scale".

## Core benchmarks

`make bench` (release build, one thread, AC power). Partition throughput
includes merge, join, eviction, batching and a delta checkpoint every 15
batches; each state size was also run in its own process, and the two
agree within 7%. A run on battery was 30–50% slower and is not used.

| Benchmark | Result |
|---|---|
| Partition throughput, 1M stored impressions | 7.4M records/s |
| Partition throughput, 10M stored impressions | 4.2M records/s |
| State memory per stored impression (exact) | 150 B at 1M, 120 B at 10M |
| `flat_hash_map`, Id128 vs std::string key (1M insert + find) | 80M vs 51M ops/s; 120 vs 136 B/entry |
| Eviction | 15.5 ns per impression |
| Output encoder | 9.0M records/s (2.3 GiB/s) |
| Snapshot capture / capture + serialize, 1M | 79 ms / 92 ms (36 MB) |
| Snapshot restore (parse + rebuild), 1M | 68 ms (14.8M entries/s) |
| Delta of 100K impressions on a 1M state, capture + serialize | 11.5 ms (3.6 MB) |
| Restore 1M snapshot + 9 deltas of 100K | 152 ms |

State memory is the hash slot (56 bytes plus a control byte) at absl's
44–87.5% load, about 20 bytes of bin entries, and the change log for the next
delta. `StoredImpression` is 40 bytes (target ≤ 48); D-046 explains why it
was not narrowed further.

## Profiling

- **Core (bench, 10M state).** Samples are almost all hash-map probes
  (insert, find, erase: cache misses at this size), then
  `Shard::ProcessImpression` and the merge. Delta capture looks up every
  inserted id, which roughly halves throughput at 10M (10.8M → 4.2M
  records/s). That is still ~100× the per-thread need, so it was left alone.
- **Worker under load (`sample`, 48K events/s).** Nearly every sample is a
  thread waiting (condition variables, `kevent`, `poll`). The busy frames
  are spread over the join, locking, Kafka reads and protobuf parsing, with
  no hotspot. HANDOFF.md 5.1 says to keep the mutex/CondVar queues unless
  profiling shows a bottleneck; it does not.

At this rate latency is set by batching, not CPU, and the cost per event is
too small to optimize usefully.

## SLO sweep

Each point: fresh topics and LocalStack, 100 s warm-up, a 45 s window, then
`kill -9` of one worker. Latency is click event time → confirmed S3 PUT
(`e2e_latency_ms`, billable clicks, quantile interpolated within a bucket).
Recovery is wall time from the kill until every partition is RUNNING on a
survivor with both watermarks within 2 s of the head. "Worker" recovery is
the survivors' `recovery_ms` (assign → caught up). Events/CPU-s is input
records per CPU-second of all workers.

| N | T (s) | K | events/s | events/CPU-s | p50 (ms) | p99 (ms) | recovery (s) | worker recovery (s) |
|---|---|---|---|---|---|---|---|---|
| 1000 | 0.5 | 5 | 49162 | 250675 | 197 | 698 | 14.2 | 2.4 |
| 1000 | 0.5 | 15 | 49144 | 325514 | 193 | 496 | 14.2 | 2.1 |
| 1000 | 0.5 | 45 | 49150 | 308638 | 193 | 496 | 13.9 | 1.4 |
| 1000 | 2 | 5 | 49162 | 258864 | 195 | 498 | 14.2 | 1.3 |
| 1000 | 2 | 15 | 49157 | 315839 | 194 | 495 | 14.3 | 1.7 |
| 1000 | 2 | 45 | 49149 | 308228 | 194 | 496 | 14.8 | 1.7 |
| 1000 | 5 | 5 | 49180 | 274739 | 194 | 496 | 14.2 | 1.9 |
| 1000 | 5 | 15 | 49142 | 320668 | 194 | 496 | 14.8 | 2.0 |
| 1000 | 5 | 45 | 49150 | 339896 | 192 | 496 | 14.8 | 2.1 |
| 5000 | 0.5 | 5 | 49162 | 212902 | 304 | 969 | 15.0 | 1.3 |
| 5000 | 0.5 | 15 | 49177 | 294073 | 293 | 732 | 13.8 | 1.2 |
| 5000 | 0.5 | 45 | 49157 | 299149 | 293 | 734 | 15.9 | 2.6 |
| 5000 | 2 | 5 | 49171 | 329567 | 856 | 1735 | 13.9 | 1.7 |
| 5000 | 2 | 15 | 49139 | 329796 | 850 | 1735 | 13.9 | 1.2 |
| 5000 | 2 | 45 | 49172 | 309751 | 848 | 1734 | 13.8 | 1.4 |
| 5000 | 5 | 5 | 49172 | 331422 | 844 | 1734 | 14.9 | 2.2 |
| 5000 | 5 | 15 | 49132 | 330314 | 848 | 1734 | 13.9 | 1.4 |
| 5000 | 5 | 45 | 49150 | 311665 | 849 | 1736 | 15.0 | 1.1 |
| 20000 | 0.5 | 5 | 49127 | 211832 | 305 | 982 | 13.9 | 1.5 |
| 20000 | 0.5 | 15 | 49144 | 303135 | 295 | 732 | 13.8 | 1.1 |
| 20000 | 0.5 | 45 | 49148 | 297892 | 292 | 729 | 15.9 | 2.6 |
| 20000 | 2 | 5 | 49154 | 260853 | 1066 | 2403 | 14.9 | 2.5 |
| 20000 | 2 | 15 | 49137 | 307877 | 1042 | 2338 | 16.0 | 3.9 |
| 20000 | 2 | 45 | 49119 | 324909 | 1029 | 2295 | 20.9 | 8.5 |
| 20000 | 5 | 5 | 49162 | 318656 | 2543 | 5373 | 17.1 | 3.5 |
| 20000 | 5 | 15 | 49138 | 288569 | 2532 | 5269 | 21.8 | 9.8 |
| 20000 | 5 | 45 | 49164 | 277569 | 2539 | 5171 | 31.0 | 19.3 |

### Latency

Each partition gets ~3.1K records/s, so a batch is cut by N after
N / 3.1K s (0.33 s at N = 1000, 1.6 s at 5000, 6.5 s at 20000) or by T,
whichever comes first. p50 is about half the batch span and p99 about the
whole span plus 0.2–0.4 s (merge wait, delivery and the PUT). K does not
matter.

```mermaid
xychart-beta
    title "p99 e2e latency (ms) by N and T, K = 15"
    x-axis ["1k/0.5s", "1k/2s", "1k/5s", "5k/0.5s", "5k/2s", "5k/5s", "20k/0.5s", "20k/2s", "20k/5s"]
    y-axis "ms" 0 --> 10000
    bar [496, 495, 496, 732, 1735, 1734, 732, 2338, 5269]
```

### Recovery

Recovery = detection (the 10 s consumer session timeout, HANDOFF.md 5.2) +
claim and restore + replay of the input since the last checkpoint, plus the
input that arrived during detection. Restoring ~375K impressions per
partition took about 75 ms each. Replay is what grows: the checkpoint
interval is K batches, so K × batch span seconds of data.

```mermaid
xychart-beta
    title "Recovery after kill -9 (s), N = 20000"
    x-axis ["0.5s/K5", "0.5s/K15", "0.5s/K45", "2s/K5", "2s/K15", "2s/K45", "5s/K5", "5s/K15", "5s/K45"]
    y-axis "s" 0 --> 35
    bar [13.9, 13.8, 15.9, 14.9, 16.0, 20.9, 17.1, 21.8, 31.0]
```

The only miss is N = 20000, T = 5 s, K = 45: a checkpoint every 225 s of
data, longer than the run before the kill. The survivors replayed the whole
run (~9.8M events) in 19.3 s, which gives the measured replay rate:
**~500K events/s for two survivors**.

### Sizing K (DESIGN.md D7)

The recovery budget after detection is 30 − 10 = 20 s. At 500K events/s
of replay that is ~10M events, or ~200 s of input at 50K events/s. The
backlog is at most the checkpoint interval plus the 10 s of detection.
Keeping a 2× margin for restore and noise, the interval should stay under
~90 s of data. With the defaults the interval is 15 × 1.6 s = 24 s, which
is well inside: recovery measured 13.9 s, almost all of it detection.

**Defaults kept:** N = 5000, T = 2 s, K = 15, full snapshot every 10
checkpoints. N = 1000 would cut p99 to 0.5 s at the same CPU cost; the spec
default already meets the SLO with a wide margin and gives larger files.

## Recovery at production scale

The sweep's state is small (W = 120 s). At the spec's W = 1 h and 50K
events/s, the fleet holds ~180M impressions. After a kill, eager
rebalancing makes the two survivors restore *every* partition, ~90M
impressions each. At the measured rates that is ~3.2 GB of checkpoint to
fetch per survivor and ~6 s of restore CPU, and `KafkaSource` restores
partitions one after another in the assign callback. Recovery would then
be roughly 10 s + 20–25 s + replay, over 30 s. This machine cannot run that
state, so it is an estimate. Levers, none implemented: restore partitions in
parallel on assign, run more workers (state per survivor falls), or a shorter
W. Cooperative rebalancing is ruled out (invariant 10).
