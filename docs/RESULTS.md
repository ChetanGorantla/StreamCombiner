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

## On AWS (phase 6)

The same system on AWS (`deploy/terraform`, D-049), measured with
`tests/aws/measure.sh` (raw data: [results/aws.csv](results/aws.csv)). The
method is the sweep's: a 120 s warm-up, a 60 s window, then `kill -9` of
one worker and the wall time until every partition is caught up again
(lag ≤ L + 2 s). Recovery and latency run against real S3, DynamoDB and
Redis. The defaults (N = 5000, T = 2 s, K = 15) are unchanged.

- **Setup.** us-east-1, 16 partitions, one Kafka broker and Redis on a
  t4g.medium. Three workers, the generator and the dashboard share one app
  instance (2 Graviton vCPUs): t4g.medium for the first three rows, then
  t4g.large (8 GB) after the OOM described below.
- **W.** The spec's 1 h window, so state keeps growing through the run. The
  rows were taken in sequence, which is why "stored" rises.

| App instance | Offered imp/s | events/s | events/CPU-s | Worker cores | p50 (ms) | p99 (ms) | S3 write p50 / p99 (ms) | Stored | Recovery (s) | Survivor restore + replay (s) |
|---|---|---|---|---|---|---|---|---|---|---|
| t4g.medium | 2,000 | 2,200 | 13.6K | 0.16 | 1,116 | 2,596 | 39 / 392 | 4.9M | 14.6 | 0.3 |
| t4g.medium | 10,000 | 10,365 | 44.5K | 0.23 | 1,149 | 3,127 | 39 / 554 | 7.1M | 14.1 | 0.3 |
| t4g.medium | 20,000 | 20,577 | 97.0K | 0.21 | 1,107 | 2,440 | 39 / 227 | 10.9M | 21.7 | 8.1 |
| t4g.large | 20,000 | 20,601 | 93.6K | 0.22 | 1,109 | 2,434 | 39 / 232 | 15.9M | **31.5** | 12.6 |

### Against the SLOs

1. **Zero loss and duplication.** Held through every fault on AWS:
   - six `kill -9`s, an OOM crash loop, an instance resize, and the rebalances each caused;
   - with the output held still after five of them, the S3 listing and Athena agreed exactly and were clean over 24,309 files (18.1M impressions, 304,384 billable clicks);
   - after the sixth, the Lambda was clean over 25,552 files.
2. **p99 latency < 10 s.** Met at every rate: p99 2.4–3.1 s, p50 1.1 s.
   - That is about 1 s above the local sweep at the same N and T. At these rates a batch is cut by T (2 s of event time), so p50 is near the batch span.
   - Real S3 PUTs take 39 ms at the median, with a 230–550 ms tail.
3. **Recovery < 30 s.** Met up to ~11M stored impressions; missed at 15.9M (31.5 s). The survivors' logs break it down:
   - ~10 s for the session timeout;
   - ~10.5 s for each survivor to restore its 8 new partitions *one after another*, ~1.3 s each (≈1M impressions per partition, fetched from S3);
   - the replay of the input that arrived meanwhile.

   This is the sequential-restore limit RESULTS predicted for production scale ("Recovery at production scale"). It arrives at 16M stored impressions on AWS, not 90M, because a restore from real S3 on 2 vCPUs costs ~1.3 µs per impression against ~0.2 µs locally. At the full 1 h window at 20K/s (72M impressions), recovery would be several times the SLO.
4. **Events/s/core.** 14K–97K input events per worker CPU-second, rising with rate.
   - At 20K/s the three workers used 0.22 of a core in all, so fixed costs dominate here (polling, heartbeats, timers).
   - The local sweep's 330K/s/core at 49K events/s on an M-series core is the better estimate of marginal cost.
   - The rate this deployment could sustain was bounded by memory, not CPU: see below.

### Found on AWS

- **OOM at 4 GB.** After the 20K/s run on t4g.medium, the restart of the killed worker caused a second rebalance. The survivors' restores, on top of the 1 h window's ~11M impressions, exceeded 4 GB, and the kernel OOM-killed workers in a loop (each a crash, so still exactly-once). Resizing to t4g.large let them restore and catch up. The default is now t4g.large. Memory, not CPU, bounds this deployment: state at 20K/s and W = 1 h is ~72M impressions, ~9 GB.
- **Eager rebalancing costs twice per failure.** A worker coming *back* also makes every member revoke and restore everything (seen in the logs after `docker start`).
- **`rebuild-spend` does not finish under live load against S3** (D-051). Each attempt re-reads the output (~2 s at 20K files), and its transaction aborts if any partition applies a batch meanwhile. With 16 partitions cutting every 2 s, all 20 attempts lost. With the generator paused it rebuilt from 22,969 files and cleared the drift.
- **The reconcile Lambda's time grows with the run.** Athena reads every small JSON file each time: ~1.2 ms per file, 28 s at 23K files. The 300 s timeout would arrive after ~8–9 h of a run at 16 partitions.

### With parallel restore (second deploy)

The same stack was redeployed with D-052 and measured in the same sequence (docs/results/aws-parallel-restore.csv):

| App instance | Offered imp/s | events/s | p50 (ms) | p99 (ms) | Stored | Recovery (s) |
|---|---|---|---|---|---|---|
| t4g.large | 2,000 | 2,201 | 1,065 | 2,412 | 0.8M | 12.5 |
| t4g.large | 10,000 | 10,367 | 1,091 | 2,432 | 2.6M | 15.7 |
| t4g.large | 20,000 | 20,574 | 1,091 | 2,433 | 6.4M | 14.9 |
| t4g.large | 20,000 | 20,573 | 1,093 | 2,434 | 10.5M | **17.0** |

- **Faster.** Recovery at 10.5M was 17.0 s, against 21.7 s at 10.9M with sequential restores.
- **OOM.** The next rebalance OOM-killed workers in a loop, on the 8 GB instance: 7.2 GB for 10.5M stored impressions. So the 16M point that missed the SLO was not reached. Cause and fix: D-053 (glibc kept freed memory after each rebalance; a `malloc_trim` after the restores fixes it). 

### With parallel restore and the memory fix (third deploy)

Same stack and sequence, with D-052 and D-053, two more 20K/s points (docs/results/aws-memory-fix.csv):

| App instance | Offered imp/s | events/s | p50 (ms) | p99 (ms) | Stored | Recovery (s) |
|---|---|---|---|---|---|---|
| t4g.large | 2,000 | 2,202 | 1,100 | 2,422 | 0.7M | 10.9 |
| t4g.large | 10,000 | 10,368 | 1,099 | 2,436 | 2.6M | 14.3 |
| t4g.large | 20,000 | 20,574 | 1,109 | 2,444 | 6.4M | 17.2 |
| t4g.large | 20,000 | 20,579 | 1,111 | 2,432 | 10.4M | 17.7 |
| t4g.large | 20,000 | 20,566 | 1,097 | 2,422 | 14.6M | **18.9** |
| t4g.large | 20,000 | 20,571 | 1,103 | 2,441 | 18.9M | **27.5** |

- **Recovery SLO.** Met at every point: 18.9 s at 14.6M stored impressions, where sequential restores took 31.5 s at 15.9M, and 27.5 s at 18.9M.
- **No OOM.** Exactly-once held through six `kill -9`s and their rebalances. At 18.9M stored the workers held 5.8 GB, ~320 B per stored impression, as measured locally.
- **What bounds recovery now.** At 18.9M, each survivor took 9.5–10 s to restore its 8 partitions (~1.2M impressions each). With 4 at a time, each partition took 2.3–3.1 s to load and 1.2–2.0 s to restore, so about 4.5 s of CPU per partition: 8 restore threads share the app instance's 2 vCPUs. Past ~20M stored impressions on this instance, recovery would exceed 30 s. Going further needs more cores or more workers per stored impression, not more threads.

### Levers (not implemented)

- **Restore partitions in parallel on assign.** Implemented after phase 6 (D-052, D-053): up to 4 at a time. On AWS, recovery at ~15M fell from 31.5 s to 18.9 s, and the SLO now holds to 18.9M stored impressions (27.5 s). Beyond that, restores are CPU-bound on 2 vCPUs.
- **Compact the output for Athena, or reconcile incrementally.** The Lambda's cost currently grows without bound.
- **Make `rebuild-spend` live.** List only new keys per partition, or correct spend by an additive delta computed from an atomic snapshot. Either needs a DECISIONS entry, since HANDOFF.md 9 specifies RENAME.
