# StreamCombiner — Design Overview

A fault-tolerant, exactly-once streaming joiner for ad impressions and clicks. The core is written in C++, with Go tooling around it, running on Kafka, S3, DynamoDB and Redis.

---

## 1. Problem

When an ad is shown, the ad server logs an **impression** with a globally unique `impression_id`. When a user clicks that ad, a separate click server logs a **click** carrying the same `impression_id`, which it reads from the ad's click URL. The two events land in two separate logs written by different machines, each with its own delays.

Advertisers pay per click, but only for clicks that match a real impression, and at most once per impression. The joined pairs also drive **budget pacing**: the ad server must know each campaign's spend within seconds so it stops serving a campaign once the daily budget is exhausted.

So something must continuously **join** the click stream to the impression stream. Matching ids is the easy part. The hard part is doing it correctly when:

- events arrive **late and out of order**. A click may arrive before its impression.
- events are **duplicated**, through producer retries or users clicking twice.
- workers **crash, freeze, or get replaced** in the middle of a stream.
- server clocks **disagree**, and occasionally a timestamp is simply wrong.

Every mistake is money: a lost click is unbilled revenue, and a duplicate is an overcharge.

The problem is ambiguous on purpose. There is no single right answer to "how long do we wait for a late impression?" or "what does one billable click mean?" This design defines those semantics explicitly and defends them with measurements.

---

## 2. Semantics (what "correct" means)

| Term | Definition |
|---|---|
| Impression | One showing of one ad to one user. Unique `impression_id`. Carries `campaign_id`, `ad_id`, `cpc_micros`, `event_time`. |
| Click | One click event. Unique `click_id`, references one `impression_id`. |
| Valid click | Click time is within `[impression_time − skew_tolerance, impression_time + click_window]`. |
| Billable click | The **first** valid click on an impression. Later clicks on the same impression (retries or real repeat clicks) are recorded but are not billable. |
| Unjoined click | A click whose impression has not arrived by the time the impression stream's watermark passes `click_time + grace`. |
| Day | The UTC date of the **click's event time**. This decides which daily spend bucket a click counts toward. |

Two kinds of duplicates are handled at different layers:
- **Technical duplicates** (the same input processed twice because of crash replay or a zombie worker) are eliminated by deterministic, idempotent processing.
- **Semantic duplicates** (multiple real clicks on one impression) are resolved by the business rule that only the first click on an impression is billable.

---

## 3. SLOs

| # | SLO | How it is proven |
|---|---|---|
| 1 | **Zero lost or duplicate billable clicks** under random crashes, freezes and restarts | Replay test: same input, one clean run and one run with injected crashes. Output must be byte-for-byte identical. |
| 2 | **p99 end-to-end latency < 10 s** (click event time → joined record durable in S3), steady state, for clicks whose impression has arrived | Latency histogram at target load |
| 3 | **Recovery < 30 s**: a crashed worker's partitions are caught up within 30 s | Kill a worker; measure time until its partitions reach live lag |
| 4 | **Maximize events/sec/core** while 1–3 hold | Sweep batch size and core count; report the operating region |

**Priority order when they conflict:** correctness is never traded. Latency and recovery are bounds. Throughput is optimized inside those bounds. Under overload, the system gives up latency first (it applies backpressure and lets Kafka buffer) and never gives up correctness.

---

## 4. Architecture

```
 ┌──────────────────────────┐          ┌────────────────────────┐
 │ Go generator + ad server │◄ ─ ─ ─ ─ │        Dashboard       │
 │ fake traffic, budget     │  budget  │ metrics, budgets, chaos│
 │ checks against Redis     │  reads   └────────────────────────┘
 └────────────┬─────────────┘    ▲
              ▼                  │ (reads spend/budget)
 ┌──────────────────────────┐    │
 │ Kafka                    │    │
 │ impressions + clicks     │    │
 │ co-partitioned by imp_id │    │
 └────────────┬─────────────┘    │
              ▼                  │
 ┌──────────────────────────┐    │
 │ Joiner workers (C++)     │    │
 │ shards, writer, fencing  │    │
 └──┬──────────┬─────────┬──┘    │
    ▼          ▼         ▼       │
 ┌──────┐ ┌──────────┐ ┌─────────┴┐
 │  S3  │ │ DynamoDB │ │  Redis   │
 │output│ │ fenced   │ │ spend,   │
 │ckpts │ │ ckpt ptr │ │ budgets  │
 └──┬───┘ └──────────┘ └────┬─────┘
    └──────────┬────────────┘
               ▼
 ┌──────────────────────────────────────────────┐
 │ Reconciliation: EventBridge → Lambda →       │
 │ Athena → CloudWatch alarms                   │
 └──────────────────────────────────────────────┘
```

### Component roles

| Component | Role | Why this tool |
|---|---|---|
| **Kafka** | Durable, ordered, replayable input log. Two topics with identical partition counts, keyed by `impression_id`. | Partitioned, retained log with consumer groups. Replay is the basis of recovery. |
| **Joiner (C++)** | Deterministic join state machine per partition. Matching, dedup, eviction, batching. | The performance- and correctness-critical core. |
| **S3** | Joined output (immutable files) and checkpoint data. **Source of truth.** | Cheap, durable, atomic object PUTs, and conditional writes. |
| **DynamoDB** | One item per partition: the ownership **generation** and the **pointer** to the latest checkpoint. | Atomic conditional writes, which are what fencing needs. |
| **Redis** | Serving layer: live per-campaign daily spend plus budgets, read by the ad server on every request. | Sub-millisecond reads and atomic scripts. Not durable, and it doesn't need to be, because it can be rebuilt from S3. |
| **Go generator / ad server** | Produces realistic messy traffic (lateness, duplicates, skew) and enforces budgets by reading Redis. | Closes the loop and makes budget pacing visible. |
| **Dashboard (Go)** | Live metrics, budget controls, and chaos controls (kill or freeze workers, inject lag). | Makes the system demoable in two minutes. |
| **Reconciliation (AWS)** | Scheduled invariant checks that alert on drift. | Detects anything that went wrong in production. |

---

## 5. Core design decisions

### D1. Co-partition both topics by `impression_id`
A click, its impression, and every duplicate of either always land in the same partition number. One shard therefore has all the information needed to make every decision about an impression, with no cross-worker coordination. The **partition is the unit** of state, ownership, checkpointing, fencing and recovery.

### D2. Deterministic processing (functional core, imperative shell)
The join logic is a pure state machine: `(state, input record) → (state', output records)`. It never reads the wall clock and never performs I/O. All I/O lives in adapters around it. As a result, the same checkpoint plus the same input always produces the same output, which is what makes replay safe and testable.

- **Time** comes only from event timestamps and watermarks. The wall clock is used only for metrics.
- **Deterministic merge.** A shard reads two streams (impressions and clicks), and the order in which network delivery interleaves them is random. The shard therefore processes them in a defined order: it always takes whichever of the two stream heads has the smaller event time, with impressions first on ties, and waits when either stream has nothing buffered. Heartbeat records keep idle streams moving. Without this rule, join outcomes could differ between a run and its replay.
- **Batch boundaries** are cut when the batch reaches N input records *or* when event time advances T seconds. Timers are never used.

### D3. Dedup is local to the shard, not in Redis
Each stored impression carries a `billed` flag. The first valid click sets it, and later clicks are non-billable. The flag is part of the checkpointed state, so replay recomputes it identically. This keeps network calls off the per-event path and removes the "dedup store claimed it, then we crashed" failure mode.

### D4. Immutable, deterministic output
Output files are named by partition and batch sequence (plus offsets), e.g. `p007/b000001234_i81204_c40118.jsonl`, and written with S3's conditional put (`If-None-Match: *`). The first writer wins. A replay that regenerates an existing file gets `412 Precondition Failed`, which counts as success after an ETag (MD5) comparison. A mismatch means non-determinism was detected and raises an alarm.

### D5. Fencing tokens for ownership
Each partition's DynamoDB item holds a monotonically increasing `generation`. A worker claims a partition by atomically incrementing it. Checkpoint data is written under a generation-specific path, and the "latest checkpoint" pointer moves only through a conditional write (`IF generation = mine`). A frozen "zombie" worker that wakes up after reassignment gets its writes rejected and shuts itself down. The Redis spend script performs the same generation check. Zombies may still exist, but they cannot change anything that recovery or billing reads.

### D6. Checkpoints = state + offsets, together
A checkpoint stores the shard's state *and* the Kafka offsets of both topics, captured at the same batch boundary. Offsets are never committed to Kafka's consumer group. Kafka's `auto.offset.reset` is set to `error`, so a missing offset fails loudly instead of silently skipping data. Checkpoints are taken every K batches. Their position never affects output, only recovery time.

### D7. Incremental checkpoints, sized from the recovery SLO
State can reach gigabytes (rate × click window × entry size), so full snapshots on every checkpoint are infeasible. Checkpoints write **deltas** (new impressions, billed-flag changes, evictions, parked-click changes), with periodic full snapshots to cap the length of the delta chain. The checkpoint interval is *derived* from the measured replay rate so that restore plus replay fits in under 30 s.

### D8. Time buckets for eviction
Alongside the hash map, a ring buffer of 1-second bins (indexed by event time) holds ids. Expired data is removed a whole bin at a time, at O(1) amortized cost per entry, with no scans or heaps. An impression bin is evicted when `bin_end + click_window ≤ click_watermark`. A parked-click bin expires when `bin_end + grace ≤ impression_watermark`.

### D9. Shared-nothing threading
Each partition's state is owned by exactly one thread, so there are no locks on hot state. One poll thread routes records to shard threads. Shards hand finished batches to writer threads over bounded queues. A full queue pauses consumption of that partition (backpressure). Shards never perform network I/O.

### D10. Redis is a serving layer, made idempotent
Redis holds daily spend per campaign (integer micros, never floats), budgets, and per-partition `applied` batch sequence numbers. Each batch's spend is applied by one atomic Lua script that checks the generation and skips batches whose sequence number has already been applied. If Redis loses data, today's totals are rebuilt from S3.

### D11. Overprovisioned, fixed partition count
Changing a topic's partition count remaps keys and breaks co-partitioning. The system creates far more partitions than workers (e.g. 256) and scales by moving partitions between workers. A time-based cutover procedure is documented for the rare case where a re-partition is unavoidable.

### D12. Moderate batches
Batch size and checkpoint interval trade throughput against latency and recovery time. Defaults (N = 5,000 records, T = 2 s, checkpoint every ~30 s of data) are starting points. The final values come from a measured sweep that shows where all SLOs hold.

---

## 6. Failure handling summary

| Failure | Behavior |
|---|---|
| Worker crash | Partitions are reassigned. The new owner claims a new generation, restores the latest checkpoint, and replays from its offsets. Regenerated files match the existing ones. Redis skips batches it has already applied. |
| Worker freeze (zombie) | Fenced by generation: its pointer update and Redis writes are rejected, and it exits. |
| S3 down | The writer queue fills, shards pause, and Kafka buffers. No checkpoints are written. Correctness is preserved and latency is violated until S3 recovers. |
| Redis down | Output and checkpoints are unaffected. Spend updates resume from the `applied` sequence number. The ad server follows a configurable fail-open or fail-closed policy. |
| Bad future timestamp | Quarantined (not allowed to move watermarks) if it exceeds the broker timestamp by more than 60 s. |
| Offset older than Kafka retention | The worker refuses to start and alerts. Recovery uses the raw archive. |
| Code deploy | Graceful drain: checkpoint at the last completed batch boundary, then exit. Semantic logic changes go to a new versioned output prefix. |

---

## 7. Observability and reconciliation

Invariants, checked on a schedule (EventBridge → Lambda → Athena → CloudWatch):

1. No `click_id` appears twice among billable records.
2. Conservation per partition: `billable + non_billable + unjoined + quarantined + invalid = clicks consumed`.
3. Redis daily spend per campaign equals the sum of billable cost in S3 for that day (within the lateness window).
4. Watermark lag and consumer lag stay under thresholds.

---

## 8. Non-goals

- **Fraud / invalid-traffic detection.** That is a separate system. The repeat-click rate is exported as a signal for it.
- **Multi-region.** Single region only. Cross-region joins would require replicating one stream and widening the click window to absorb replication lag.
- **Per-advertiser time zones.** UTC throughout.
- **Real ad serving or auctions.** The generator stands in for the ad server only to exercise pacing.
- **Exactly-once delivery into arbitrary downstream systems.** The guarantee covers correct, immutable output files.
- **Autoscaling policies.** Moving partitions is supported, but automatic scaling is not.
- **Operating managed infrastructure** (broker replication tuning and similar).
