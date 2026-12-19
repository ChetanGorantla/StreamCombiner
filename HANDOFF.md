# StreamCombiner — Implementation Handoff

This is the build specification. `DESIGN.md` explains *why*; this file specifies *what to build and how it must behave*. When the two disagree, this file wins for implementation details, and a disagreement must be recorded in `docs/DECISIONS.md`.

---

## 0. Invariants (never violate)

These are load-bearing. Breaking any one silently breaks exactly-once.

1. **The core library is pure.** `joiner/core/` performs no I/O, reads no clocks, has no threads, and uses no randomness. Input records go in and output records come out.
2. **No wall clock in decision logic.** The wall clock (`steady_clock`) may be used only for metrics and timeouts in `joiner/io/`. CI greps `joiner/core/` for `chrono::system_clock`, `steady_clock`, `time(`, `rand`, `random_device` and fails on any match.
3. **Deterministic merge.** A shard processes its two input streams in merge order (§4.2), never in arrival order.
4. **Batch boundaries come from the N/T rule over input records** (§4.6), never from timers, rebalances, or shutdown.
5. **Output files are immutable.** S3 PUTs always use `If-None-Match: *`. Never overwrite and never delete output.
6. **Offsets live only in checkpoints.** `enable.auto.commit=false`, never call `commit()`, and set `auto.offset.reset=error`.
7. **Money is int64 micros.** No floating point anywhere money is involved.
8. **Every externally visible write is fenced or idempotent**: S3 output (conditional put), the checkpoint pointer (DynamoDB conditional on generation), and Redis spend (Lua script checking generation and `applied`).
9. **Redis is never on the correctness path.** If Redis is down, output and checkpoints keep flowing.
10. **Range assignor only.** Partition `p` of both topics must be assigned to the same worker. Never use `cooperative-sticky` or `roundrobin`.

---

## 1. Tech stack

| Area | Choice |
|---|---|
| Core language | C++20, Google C++ style, `clang-format` |
| C++ build | **CMake + vcpkg (manifest mode)**. Bazel was rejected: aws-sdk-cpp and librdkafka have poor Bazel support. Revisit only if everything else is done. |
| C++ deps | abseil, protobuf, grpc, librdkafka (C++ API `rdkafkacpp`), aws-sdk-cpp (s3, dynamodb), redis-plus-plus (+hiredis), spdlog, prometheus-cpp, GoogleTest, Google Benchmark, nlohmann_json (config only, **not** output) |
| Go | Go 1.22+, `franz-go` (Kafka), `go-redis/v9`, `aws-sdk-go-v2`, `grpc-go` |
| Schemas | Protobuf in `proto/`, shared by C++ and Go. `buf` for lint and `buf breaking` in CI. |
| Local infra | docker-compose: Kafka (apache/kafka, KRaft, single broker), Redis 7, LocalStack (S3 + DynamoDB) |
| AWS (phase 6) | S3, DynamoDB, Lambda, EventBridge, Athena, Glue, CloudWatch. Kafka and Redis self-hosted on EC2 to keep costs low. Terraform. |

**Verify early (phase 0):** LocalStack must support S3 `If-None-Match: *` conditional PUT and return 412 on an existing key. If it doesn't, use **MinIO** for S3 locally and keep LocalStack for DynamoDB only. Write a 10-line smoke test for this.

---

## 2. Repository layout

```
streamcombiner/
  DESIGN.md  HANDOFF.md  README.md
  docs/DECISIONS.md            # deviations + rationale, append-only
  proto/
    events.proto               # Envelope, Impression, Click, Heartbeat
    checkpoint.proto           # Snapshot, Delta, Manifest
    admin.proto                # gRPC admin service
  joiner/
    CMakeLists.txt  vcpkg.json
    core/                      # PURE. no I/O. (§4)
      ids.h                    # Id128
      types.h                  # records, statuses, config
      time_bins.h/.cc          # ring of bins
      watermark.h
      merger.h/.cc             # deterministic 2-stream merge
      shard.h/.cc              # join state machine
      batcher.h/.cc            # N/T batch cutting, spend aggregation
      output_codec.h/.cc       # deterministic JSONL encoding
      checkpoint_codec.h/.cc   # state <-> proto (snapshot + delta)
    io/                        # adapters (§5)
      kafka_source.*  router.*  writer.*  s3_store.*
      ckpt_store.*  fencing.*  redis_spend.*  admin_server.*  metrics.*
      failpoints.h             # FAILPOINT("name") macro
    app/main.cc
    tests/                     # gtest: unit, property, sim
    bench/                     # Google Benchmark
  generator/                   # Go: traffic + ad server (§7)
  dashboard/                   # Go: server + static web UI (§8)
  reconcile/                   # Go: check library, CLI, Lambda (§9)
  tools/                       # Go: rebuild-spend, inspect-checkpoint, diff-runs
  deploy/
    docker-compose.yml
    terraform/
  tests/e2e/                   # scripted scenarios (§10.3)
```

---

## 3. Data model

### 3.1 Protobuf (`proto/events.proto`)
```proto
syntax = "proto3";
package streamcombiner;

message Impression {
  bytes  impression_id = 1;   // 16 bytes
  int64  campaign_id   = 2;
  int64  ad_id         = 3;
  int64  cpc_micros    = 4;   // price of a billable click on this impression
}
message Click {
  bytes  click_id           = 1;   // 16 bytes
  bytes  impression_id      = 2;   // 16 bytes, join key
  int64  impression_time_ms = 3;   // from click URL; used only for re-partition cutover routing
}
message Heartbeat {}

message Envelope {
  int64 event_time_ms = 1;         // producer's event time
  oneof payload {
    Impression impression = 2;
    Click      click      = 3;
    Heartbeat  heartbeat  = 4;
  }
}
```

### 3.2 Kafka topics
| Setting | Value |
|---|---|
| Topics | `impressions`, `clicks`. Both carry `Envelope`. |
| Partitions | Identical count on both. Local: 16. Load/AWS: 256. |
| Key | `impression_id` bytes (data records), empty for heartbeats |
| Partitioning | The **generator computes the partition explicitly** for every record using one shared function `partition_for(id) = murmur2(id) % N`, and produces with a manual partitioner. Heartbeats target each partition explicitly. |
| Timestamps | `message.timestamp.type=LogAppendTime`. The broker stamps each record. This value is in the log, so replay sees the same one. |
| Retention | 3 days (`retention.ms=259200000`) |

### 3.3 In-memory types (`core/types.h`)
```cpp
struct Id128 { uint64_t hi, lo; /* ==, absl hash, hex() lowercase 32 chars */ };

struct InRecord {
  enum class Topic : uint8_t { kImpressions = 0, kClicks = 1 };
  Topic topic;
  int64_t offset;            // Kafka offset in its partition
  int64_t event_time_ms;
  int64_t broker_time_ms;    // LogAppendTime
  enum class Kind : uint8_t { kImpression, kClick, kHeartbeat } kind;
  // impression fields
  Id128 impression_id; int64_t campaign_id, ad_id, cpc_micros;
  // click fields
  Id128 click_id; int64_t impression_time_ms;
};

struct StoredImpression {     // keep compact; target <= 48 bytes
  int64_t event_time_ms, campaign_id, ad_id, cpc_micros;
  bool billed;
};

struct ParkedClick { Id128 click_id; int64_t event_time_ms; int64_t offset; };

enum class Status : uint8_t {
  kBillable, kNonBillableRepeat, kUnjoined,
  kInvalidOutsideWindow, kInvalidBeforeImpression, kQuarantinedTimestamp
};

struct OutRecord {
  Status status;
  Id128 click_id, impression_id;
  int64_t campaign_id, ad_id, cost_micros;          // cost only for kBillable, else 0
  int64_t click_time_ms, impression_time_ms;        // impression_time 0 if unjoined
  int32_t partition; int64_t click_offset;
};
```

### 3.4 Configuration (defaults)
| Key | Default | Meaning |
|---|---|---|
| `num_partitions` | 16 | Must match topics |
| `click_window_ms` (W) | 3,600,000 | Max click delay after impression. Tests use 600,000. |
| `allowed_lateness_ms` (L) | 5,000 | watermark = max_time − L |
| `grace_ms` (G) | 10,000 | Extra wait before declaring a click unjoined |
| `skew_tolerance_ms` (S) | 5,000 | Clicks up to S before their impression are valid |
| `future_clamp_ms` | 60,000 | Quarantine if event_time > broker_time + this |
| `past_clamp_ms` | 604,800,000 | Quarantine if event_time < broker_time − this (7 days) |
| `bin_width_ms` | 1,000 | Time-bin width |
| `batch_max_records` (N) | 5,000 | Input records per batch |
| `batch_max_event_span_ms` (T) | 2,000 | Event-time span per batch |
| `checkpoint_every_batches` (K) | 15 | ~30 s of data at T = 2 s |
| `full_snapshot_every_checkpoints` | 10 | Caps delta chain length |
| `shard_threads` / `writer_threads` | 4 / 2 | Per worker |
| `run_id` | "dev" | Namespaces S3 prefix, Redis keys, DynamoDB items, consumer group |
| `output_version` | "v1" | Bump on semantic logic changes |

---

## 4. Core library (pure) — exact behavior

### 4.1 Per-shard state
```
impressions      : flat_hash_map<Id128, StoredImpression>
imp_bins         : TimeBins<Id128>           // by impression event time
parked           : flat_hash_map<Id128 imp_id, small_vector<ParkedClick, 2>>
click_bins       : TimeBins<Id128 imp_id>     // by click event time
max_imp_time     : int64  (init INT64_MIN)
max_click_time   : int64  (init INT64_MIN)
next_offset[2]   : int64  // next offset to consume per topic
batch_seq        : int64  // sequence number of the current open batch
cover_start[2]   : int64  // end offsets of the last file-producing batch (§4.6)
```
Watermarks: `imp_wm = max_imp_time − L`, `click_wm = max_click_time − L`. Both are `INT64_MIN` until data arrives. Use saturating arithmetic.

### 4.2 Deterministic merge (`merger`)
The shard has one FIFO buffer per topic. Loop:
```
while both buffers non-empty (or end-of-input flag set for the empty one in tests):
    a = head(impressions), b = head(clicks)
    key(r) = r.quarantined ? r.broker_time_ms : r.event_time_ms
    take = key(a) <= key(b) ? a : b        // ties → impression first
    process(take)
```
If either buffer is empty, **stop and wait**. Never process one stream ahead of the other on the grounds that it has data. This rule makes outcomes a pure function of the two offset sequences. Heartbeats (§7.2) guarantee that idle partitions keep supplying heads.

Quarantine is decided before merging: `quarantined = event_time_ms > broker_time_ms + future_clamp_ms || event_time_ms < broker_time_ms − past_clamp_ms` (saturating).

### 4.3 Processing a record
**Common:** after processing, set `next_offset[topic] = offset + 1`.

**Quarantined (any kind):** do not update max times. A quarantined click emits `kQuarantinedTimestamp`. Quarantined impressions and heartbeats are dropped (counted in a metric).

**Ring start:** the first non-quarantined record (any kind) starts both `imp_bins` and `click_bins` (4.5).

**Heartbeat:** `max_<topic>_time = max(max_<topic>_time, event_time)`. No output.

**Impression `i`:**
1. `max_imp_time = max(max_imp_time, i.time)`.
2. If `i.id` is already in `impressions`, drop the record (metric `dup_impressions`). Stop.
3. If `parked` contains `i.id`, then for each parked click `c` in insertion order, apply the **join decision** (below) with impression `i`, and remove the parked entry. (Stale ids in `click_bins` are tolerated, see 4.5.)
4. If `i`'s bin is still live (`bin_end(i.time) + W > click_wm`) and not below `imp_bins`' frontier, insert `i` into `impressions` (with the `billed` flag possibly set in step 3) and append its id to `imp_bins`. Otherwise do not store it: no future click could be valid.
5. Run eviction (4.5).

**Click `c`:**
1. `max_click_time = max(max_click_time, c.time)`.
2. Look up `impressions[c.impression_id]`.
   - **Found:** apply the join decision.
   - **Not found:**
     - if `c.time + G <= imp_wm`, emit `kUnjoined` (the impression would already have arrived).
     - else if `c.time`'s bin is below `click_bins`' frontier, emit `kUnjoined` (too old for the ring).
     - else park it: append the impression id to `click_bins` at `c.time` (which may first slide the ring, 4.5), then append to `parked[c.impression_id]`.
3. Run eviction (4.5).

**Join decision (click `c`, impression `i`):**
```
d = c.time − i.time
if d > W            → kInvalidOutsideWindow
elif d < −S         → kInvalidBeforeImpression
elif i.billed       → kNonBillableRepeat
else                → i.billed = true; kBillable, cost = i.cpc_micros
```
Every outcome emits exactly one `OutRecord` per click. **Every consumed click produces exactly one output record.** This is the conservation invariant.

### 4.4 Duplicate click ids
The same `click_id` delivered twice is handled by the rules above: the second copy hits `billed = true` and becomes `kNonBillableRepeat`. If both copies are parked, they are resolved in insertion order when the impression arrives. If the impression never arrives, both are emitted as `kUnjoined`. This is acceptable because unjoined records are never billed. Do **not** add a click-id set.

### 4.5 Eviction (`TimeBins`)
`TimeBins<T>` is a ring of exactly `ceil((W + L + future_clamp + 2·bin_width) / bin_width)` slots, each a `std::vector<T>` that is `clear()`ed and reused (memory stays allocated). The ring never grows: memory never depends on the time span of the data, and a large gap costs only time. It tracks `frontier` (the oldest live bin) and holds the window `[frontier, frontier + slots)`.
- The first non-quarantined record starts the ring with the window ending at that record's bin.
- Inserting into a bin older than `frontier` returns `false`.
- Inserting past the window first advances the frontier so the bin fits (evicting what falls off the back, as below), then inserts.
- Advancing the frontier jumps: evict every non-empty bin below the target, oldest first, then set the frontier to the target. If the target is more than one ring-length ahead, that evicts every live bin. The cost is O(ring size), never O(span).

After every record:
```
while imp_bins.oldest_end() + W <= click_wm:
    for id in oldest bin: impressions.erase(id)
    imp_bins.pop_oldest()

while click_bins.oldest_end() + G <= imp_wm:
    for imp_id in oldest bin (in order):
        take clicks in parked[imp_id] whose time falls in this bin
        emit each as kUnjoined (in parked order); remove them
        erase parked[imp_id] if empty
    click_bins.pop_oldest()
```
Stale ids (clicks already joined) find nothing, which is correct. Bins are keyed by event time, so late events land in older bins.

### 4.6 Batching (`batcher`)
A batch is a contiguous run of merged input records. Cut the batch **after** the record that makes either condition true:
- `records_in_batch >= N`, or
- `max_event_time_seen − batch_first_max_event_time >= T`, where `max_event_time_seen` is the larger of the two max times (heartbeats count).

On a cut, emit a `Batch`:
```
partition, batch_seq,
start_offsets[2], end_offsets[2]   // next_offset at start/end
records: vector<OutRecord>          // in processing order
spend: map<(utc_day_of_click_time, campaign_id), int64 micros>   // billable only, sorted
summary: counts per status, input counts per topic/kind
```
Then `batch_seq++`. Empty batches (no output records) are still cut and numbered, so checkpoints can advance, but the writer skips their S3 file. Because every click produces an output record, an empty batch contains no clicks, only impressions and heartbeats.

So that reconciliation can still prove offsets are contiguous, the shard keeps `cover_start[2]` (checkpointed): the end offsets of the last batch that produced a file. A file's summary covers `cover_start → end_offsets`, and its input counts include any skipped empty batches since then. After a file-producing batch, set `cover_start = end_offsets`.

### 4.7 Output encoding (`output_codec`) — must be byte-deterministic
JSON Lines, UTF-8, `\n` line endings, fields in **exactly this order**, integers only, ids as 32-char lowercase hex, no whitespace:
```
{"status":"BILLABLE","click_id":"…","impression_id":"…","campaign_id":1,"ad_id":2,"cost_micros":250000,"click_time_ms":…,"impression_time_ms":…,"partition":7,"click_offset":…}
```
The last line of every file is a summary record:
```
{"status":"BATCH_SUMMARY","partition":7,"batch_seq":…,"cover_start_imp_offset":…,"cover_start_click_offset":…,"end_imp_offset":…,"end_click_offset":…,"in_impressions":…,"in_clicks":…,"in_heartbeats":…,"in_quarantined":…,"billable":…,"non_billable":…,"unjoined":…,"invalid":…,"quarantined":…}
```
Write it with a hand-rolled encoder, not a JSON library. No compression in v1. If you add gzip later, set the header mtime to 0 and omit the filename.

**Object key:** `{run_id}/output/{output_version}/p{partition:03d}/b{batch_seq:010d}_i{start_imp_offset}_c{start_click_offset}.jsonl`

### 4.8 Checkpoint codec
A checkpoint is taken **only at a batch boundary** (after a cut), so it never contains an open batch.

`checkpoint.proto`:
```proto
message ImpressionEntry { bytes id = 1; int64 event_time_ms = 2; int64 campaign_id = 3;
                          int64 ad_id = 4; int64 cpc_micros = 5; bool billed = 6; }
message ParkedEntry { bytes impression_id = 1; bytes click_id = 2; int64 event_time_ms = 3; int64 offset = 4; }
message Snapshot {
  int32 partition = 1; int64 batch_seq = 2;          // seq of the NEXT batch
  int64 next_imp_offset = 3; int64 next_click_offset = 4;
  int64 max_imp_time = 5; int64 max_click_time = 6;
  int64 imp_frontier = 7; int64 click_frontier = 8;
  repeated ImpressionEntry impressions = 9;
  repeated ParkedEntry parked = 10;
  string code_version = 11; string schema_version = 12;
  int64 cover_start_imp_offset = 13; int64 cover_start_click_offset = 14;
}
message Delta {
  // everything Snapshot has for scalars, plus changes since the previous checkpoint:
  int32 partition = 1; int64 batch_seq = 2;
  int64 next_imp_offset = 3; int64 next_click_offset = 4;
  int64 max_imp_time = 5; int64 max_click_time = 6;
  int64 imp_frontier = 7; int64 click_frontier = 8;   // bins older than frontier were evicted
  repeated ImpressionEntry inserted = 9;
  repeated bytes newly_billed = 10;                   // impressions inserted earlier, billed since
  repeated ParkedEntry parked_added = 11;
  repeated bytes parked_removed_click_ids = 12;       // joined or expired
  string code_version = 13;
  int64 cover_start_imp_offset = 14; int64 cover_start_click_offset = 15;
}
message Manifest { string snapshot_key = 1; repeated string delta_keys = 2; int64 batch_seq = 3; }
```
**Restore** = load snapshot → apply deltas in order (evict by frontier, insert, set billed, add or remove parked) → rebuild bins from entry times. **Phase 2 uses full snapshots only.** Deltas come in phase 5. Test: `restore(snapshot + deltas) == live state` for random histories.

---

## 5. I/O layer

### 5.1 Threads in one worker
```
poll thread ──(per partition, per topic bounded queue)──► shard thread (p % shard_threads)
shard thread ──(per partition bounded batch queue)──────► writer thread (p % writer_threads)
admin thread: gRPC + /metrics
```
- A shard thread owns several partitions and round-robins among those with work. Each partition's state is touched only by its owning thread.
- When a partition's input queue exceeds its high-water mark, the poll thread calls `consumer->pause()` for that topic-partition and resumes it below the low-water mark. The same applies when the writer's queue for the partition is full. Pausing never changes merge order, so it is safe.
- The writer handles batches **in order per partition**. Different partitions can proceed in parallel.
- Start with `absl::Mutex` + `CondVar` queues. Switch to SPSC rings only if profiling shows they're a bottleneck.

### 5.2 Kafka consumer (`kafka_source`)
```
group.id = streamcombiner-{run_id}
partition.assignment.strategy = range
enable.auto.commit = false
enable.auto.offset.store = false
auto.offset.reset = error
session.timeout.ms = 10000
isolation.level = read_committed   (harmless; producer isn't transactional)
```
Subscribe to both topics.

**On assign:** verify that the set of partition numbers for `impressions` equals the set for `clicks`. If not, log a fatal error and exit. For each partition, run the **claim flow** (5.4), restore, and then `assign()` with explicit offsets `next_imp_offset` / `next_click_offset` from the checkpoint (0 and 0 if none exists).

**On revoke (eager):** for each revoked partition, stop feeding its shard and **drop the open batch** (do not cut early, see invariant 4). Wait for the writer to finish completed batches, then optionally write a checkpoint at the last completed boundary (graceful), then discard the state.

**Offset-out-of-range error event** (seek offset < log start offset): mark the partition FAILED, set metric `partition_failed{reason="retention"}`, stop consuming it, and do not exit the process. This is an alert condition.

### 5.3 Writer sequence per batch (`writer`)
```
1. if batch has records:
     bytes = encode(batch); md5 = MD5(bytes)
     PUT key  with If-None-Match: *  and metadata x-amz-meta-code-version
       200            → ok
       412            → HEAD key; if ETag == md5 → ok (replay); else → metric nondeterminism_detected, log CRITICAL, continue
       5xx/timeout    → retry with backoff, forever (backpressure builds upstream)
   FAILPOINT("after_output_put")
2. if batch has spend: run Redis spend script (5.5) — on Redis error: retry in background, do NOT block steps 3+
   FAILPOINT("after_redis")
3. if batch_seq % K == K-1 (or graceful-drain request):
     write checkpoint object(s) to S3 (5.4)            FAILPOINT("after_ckpt_data")
     conditional pointer update in DynamoDB (5.4)      FAILPOINT("after_ckpt_pointer")
     on ConditionalCheckFailed → FENCED: stop this partition, release it, metric fenced_total++
```
The checkpoint payload is captured by the shard thread at the batch boundary and travels with the batch, so the shard never waits on the writer.

**Redis decoupling:** if Redis is down, the writer keeps an in-memory FIFO of pending spend updates per partition. Each update carries `(gen, batch_seq, spend)`. If that FIFO exceeds a cap, drop the oldest updates and set metric `redis_spend_gap`. Reconciliation detects the gap and `tools/rebuild-spend` repairs it.

### 5.4 Fencing and checkpoint store (`fencing`, `ckpt_store`)
**DynamoDB table** `streamcombiner-partitions`, PK `pk = "{run_id}#p{partition:03d}"`:
```
generation       N
manifest_key     S    (absent if no checkpoint yet)
batch_seq        N
code_version     S
```
**Claim flow (on assign):**
```
UpdateItem pk  SET generation = if_not_exists(generation, 0) + 1   RETURN ALL_NEW
→ my_gen, manifest_key
```
If the response is lost and the call is retried, generation increments twice and the skipped value is just never used. This is harmless.

**Checkpoint write:**
```
S3 keys under {run_id}/checkpoints/p{ppp}/g{my_gen:06d}/b{batch_seq:010d}/
   snapshot.pb  or  delta.pb, plus manifest.pb (snapshot key + ordered delta keys)
UpdateItem pk SET manifest_key=:m, batch_seq=:s, code_version=:v
   ConditionExpression: generation = :my_gen
```
The pointer update is the commit point. A delta chain is built only from checkpoints written by **this generation**. After claiming, the first checkpoint a new owner writes is always a full snapshot. This keeps a zombie's deltas from ever entering a live chain.

Unreferenced checkpoint objects (from zombies or old generations) are deleted by a lifecycle rule after 7 days.

### 5.5 Redis spend (`redis_spend`)
Keys (single Redis node; no cluster):
```
{run_id}:spend:{YYYY-MM-DD}   HASH campaign_id → micros   TTL 172800s
{run_id}:budget               HASH campaign_id → daily budget micros
{run_id}:applied:p{ppp}       STRING last applied batch_seq
{run_id}:gen:p{ppp}           STRING highest generation seen
```
Lua script (loaded with `SCRIPT LOAD`, invoked with `EVALSHA`):
```lua
-- KEYS[1]=gen key, KEYS[2]=applied key, KEYS[3..]=spend day keys
-- ARGV[1]=gen, ARGV[2]=batch_seq, then repeating (day_key_index, campaign_id, micros)
local g = tonumber(redis.call('GET', KEYS[1]) or '0')
local mygen = tonumber(ARGV[1])
if mygen < g then return 'FENCED' end
if mygen > g then redis.call('SET', KEYS[1], mygen) end
local a = tonumber(redis.call('GET', KEYS[2]) or '-1')
if tonumber(ARGV[2]) <= a then return 'DUPLICATE' end
for i = 3, #ARGV, 3 do
  local k = KEYS[2 + tonumber(ARGV[i])]
  redis.call('HINCRBY', k, ARGV[i+1], ARGV[i+2])
  redis.call('EXPIRE', k, 172800)
end
redis.call('SET', KEYS[2], ARGV[2])
return 'OK'
```
`DUPLICATE` counts as success. `FENCED` means stop this partition (same handling as a DynamoDB fence).

### 5.6 Failpoints
`FAILPOINT("name")` compiles to a check of an atomic map populated from the `STREAMCOMBINER_FAILPOINTS` env var (e.g. `after_output_put:0.01,after_ckpt_data:0.02`, as probabilities) and from the admin gRPC call `SetFailpoint`. When a failpoint fires, it calls `std::_Exit(137)` to simulate a hard crash. Required names: `mid_batch` (in the shard loop), `after_output_put`, `after_redis`, `after_ckpt_data`, `after_ckpt_pointer`.

### 5.7 Admin and metrics
`proto/admin.proto`:
```proto
service Admin {
  rpc GetStatus(StatusRequest) returns (WorkerStatus);
  rpc SetFailpoint(FailpointRequest) returns (Empty);
  rpc Drain(Empty) returns (Empty);   // graceful: checkpoint at last boundary, revoke, exit
}
message PartitionStatus { int32 partition = 1; int64 generation = 2; string state = 3;
  int64 next_imp_offset = 4; int64 next_click_offset = 5; int64 imp_wm = 6; int64 click_wm = 7;
  int64 impressions_stored = 8; int64 parked_clicks = 9; int64 batch_seq = 10; }
message WorkerStatus { string worker_id = 1; repeated PartitionStatus partitions = 2;
  map<string, double> counters = 3; }
```
Prometheus `/metrics`: counters per status, `input_records_total{topic,kind}`, `dup_impressions_total`, `fenced_total`, `nondeterminism_detected_total`, `redis_spend_gap_total`, gauges for state sizes and watermark lag (`steady wall clock − watermark`, live mode only), histograms `e2e_latency_ms` (wall time at confirmed PUT − click event time, billable records only), `batch_write_ms`, `recovery_ms` (assign → caught up to within 2 s of the head).

---

## 6. Flows

### 6.1 Happy path (one click)
generator emits impression `i` (p7) → … → generator emits click `c` (p7) → poll thread → shard p7 merge → impression `i` stored → click `c` found, `billed = false` → `kBillable` → batch cut by T → writer PUTs file → Redis script adds `cpc` to `spend:{day}[campaign]` → generator's ad server sees new spend on its next refresh.

### 6.2 Click before impression
`c` is processed first → not found, and `c.time + G > imp_wm` → parked. `i` arrives → parked clicks for `i` are resolved → `kBillable`. If instead `imp_wm` passes `c.time + G` first → the click bin expires → `kUnjoined`.

### 6.3 Crash mid-stream
Worker A dies after `after_output_put` on batch 120 (last checkpoint at batch 104) → Kafka session timeout → B is assigned p7 → claim gives gen+1 → B restores the manifest at batch 105 → seeks to the stored offsets → replays 105–120 → PUTs get 412, ETags match → Redis returns DUPLICATE for 105–119; batch 120 returns OK, because A died before its Redis step, so B applies it now → B continues at batch 121.

### 6.4 Zombie
A is frozen (`docker pause`) → B claims gen 12 and checkpoints → A resumes → A's output PUTs are 412 with matching ETags (harmless), its Redis update returns FENCED or DUPLICATE, its pointer update fails ConditionalCheckFailed → A stops all partitions it believes it owns, which triggers a rebalance or exit.

### 6.5 Graceful drain (deploy)
`Admin.Drain` → stop polling → wait for writers → checkpoint each partition at its last completed boundary → close the consumer (revoke) → exit 0. The new version starts from those checkpoints and no batch spans two versions.

---

## 7. Generator + ad server (Go)

### 7.1 Modes
- **live**: event time = wall clock. Runs indefinitely at a configured rate. The ad server enforces budgets.
- **dataset**: deterministic given `--seed`. Writes a fixed dataset once (e.g. 5M impressions) with event times starting at `now − 24h`, so they stay below broker timestamps. Ends each partition of each topic with a terminal heartbeat at `last_time + W + 60s`, which flushes everything, followed by a sentinel heartbeat at `terminal + T + 1s`. A record is processed only once the other topic also has one buffered (4.2), and a batch is cut only by N/T, so the sentinel is what lets the terminal heartbeats be processed and the batch holding the flush be cut. The clicks-topic sentinel itself is never processed. Budget enforcement is off in this mode.

### 7.2 Traffic model and knobs (HTTP JSON API `POST /knobs`)
| Knob | Default | Effect |
|---|---|---|
| `impressions_per_sec` | 20,000 | |
| `ctr` | 0.02 | Probability an impression gets ≥1 click |
| `click_delay` | exponential, mean 30 s, capped at W | |
| `repeat_click_prob` | 0.03 | Extra real click on the same impression |
| `dup_send_prob` | 0.01 | Same click record sent twice |
| `late_impression_prob` / `late_impression_delay_ms` | 0.01 / 15,000 | Impression delivered late, so the click arrives first |
| `clock_skew_ms` (clicks) | 0 | Added to click event times |
| `future_ts_prob` | 0 | Event stamped 1 year ahead |
| `heartbeat_interval_ms` | 200 | Per partition, per topic. `event_time` = the generator's current event clock. |
| `pause_partition` | none | Stop sending to one topic-partition, including its heartbeats (simulates a stuck producer) |

Campaigns come from `generator/campaigns.yaml` (`id`, `cpc_micros`, `daily_budget_micros`, `weight`). On startup, the budgets are written to `{run_id}:budget`.

### 7.3 Ad server loop
Every 500 ms, read `budget` and `spend:{today UTC}` with one pipeline. Campaigns with spend ≥ budget are excluded from impression generation. Policy when Redis is unreachable: `--fail-open` (default true; keep serving).

---

## 8. Dashboard (Go)

- Backend polls every worker's `Admin.GetStatus` (addresses from config or docker labels) and Redis every 1 s, and pushes JSON over SSE.
- Plain HTML + vanilla JS (no build step).
- **Panels:** per-partition table (owner, generation, offsets, watermark lag, state sizes); throughput and status counters; p99 latency; campaign spend vs budget bars; event log (fences, failures, nondeterminism).
- **Controls:** set a campaign budget (writes the Redis `budget` hash); generator knobs (proxied to the generator API); **kill worker** (`docker kill` via the Docker Engine API over the mounted socket); **freeze/unfreeze worker** (`docker pause`/`unpause`); **drain worker** (`Admin.Drain`); arm a failpoint.

---

## 9. Reconciliation

`reconcile/check` is a Go library that, given a run_id and a day, reads output files (an S3 listing in v1, Athena in phase 6) and Redis, and returns invariant results:
1. Duplicate billable click_ids = 0.
2. Per partition: sum of BATCH_SUMMARY `in_clicks` = billable + non_billable + unjoined + invalid + quarantined, and offsets are contiguous across files (each file's `cover_start_*` equals the previous file's `end_*`, starting from 0).
3. Per (day, campaign): Redis spend = sum of billable `cost_micros` (skip a day for its first L + G after midnight).

Delivered as: a `cmd/reconcile` CLI (local), and a Lambda on a 5-minute EventBridge schedule that publishes CloudWatch metrics `Reconcile/DuplicateBillable`, `Reconcile/ConservationMismatch`, `Reconcile/SpendDriftMicros`, with alarms on each > 0.

`tools/rebuild-spend --run-id --day` recomputes the day's spend from S3, then atomically replaces the Redis hash (write a temp key, then `RENAME`) and resets the `applied` keys to the last batch_seq included.

---

## 10. Testing

### 10.1 Unit (gtest, core only)
- `TimeBins`: insert, eviction order, frontier rejection, ring wraparound, reuse.
- Join rules: table-driven, **one case per status** plus boundary values (`d == W`, `d == −S`, `c.time + G == imp_wm`).
- Merge: ties, waiting on an empty stream, quarantined key choice.
- Output codec: golden-file tests for exact bytes.
- Checkpoint codec: round trip, and restore from snapshot + deltas equals the live state.

### 10.2 Property and simulation tests (core, no infra) — the most important tests
`tests/sim`: generate two streams with a seeded generator, including all the messiness knobs.
1. **Chunking invariance:** feed the streams to a shard in random-sized chunks with random arrival interleaving. The output batches must be identical to a run with one-record-at-a-time delivery.
2. **Crash invariance:** run uninterrupted to get reference output R. For 200 random trials: run to a random batch boundary, checkpoint, discard the shard, restore a fresh shard from the checkpoint (deltas included), and continue. The concatenated output must equal R exactly, byte for byte.
3. **Conservation:** for every run, the clicks in equal the output records out.
4. **Billing:** at most one kBillable per impression_id, and none per click_id that isn't valid.

### 10.3 End-to-end (docker-compose; scripts in `tests/e2e/`)
| Scenario | Pass criteria |
|---|---|
| `replay_diff` | Dataset mode → run A (1 worker, no faults, `run_id=A`) and run B (3 workers, `STREAMCOMBINER_FAILPOINTS` at ~1% each plus a random `kill -9` every 20 s, `run_id=B`). `tools/diff-runs A B`: same object keys, same bytes; same Redis spend; zero `nondeterminism_detected`. |
| `zombie` | `docker pause` one worker for 30 s during live traffic, then unpause. The paused worker logs FENCED and exits. Reconciliation is clean. |
| `s3_outage` | Stop S3 for 60 s. Consumer lag rises, no checkpoints are written, and after recovery the backlog drains and reconciliation is clean. |
| `redis_outage` | Stop Redis for 60 s. Output keeps flowing. After recovery, spend matches (or `redis_spend_gap` > 0 and `rebuild-spend` fixes it). |
| `stuck_partition` | `pause_partition` on impressions p3. Only shard 3's watermark stalls, and the other partitions keep their latency. |
| `future_ts` | `future_ts_prob=0.001`. Watermarks don't jump, and quarantined counts match what was injected. |
| `retention_gap` | Restore a checkpoint whose offset is below the log start (lower retention in the test). The partition goes FAILED with an alert and the process keeps running. |

### 10.4 Benchmarks and SLO measurement
- `bench/`: shard throughput (records/s/core) at state sizes of 1M and 10M; `flat_hash_map` with `Id128` vs `std::string` keys; eviction cost; encoder throughput.
- Live load test: target 50K events/s total on the local stack (or what the machine sustains). Report p99 `e2e_latency_ms`, `recovery_ms` after a kill, and events/s/core. Sweep N ∈ {1k, 5k, 20k}, T ∈ {0.5, 2, 5} s, K ∈ {5, 15, 45}. Write the results to `docs/RESULTS.md` with charts.

---

## 11. Build phases

Each phase ends with its tests passing and a short entry in `docs/PROGRESS.md`.

| Phase | Scope | Done when |
|---|---|---|
| **0 Scaffold** | Repo layout, CMake+vcpkg, Go modules, protos + `buf`, docker-compose, LocalStack/MinIO conditional-PUT smoke test, CI (build, unit tests, core purity grep, `buf breaking`) | `make up && make test` is green |
| **1 Pure core** | §4 complete with **full-snapshot** checkpoints; §10.1 and §10.2 | Chunking and crash invariance pass over 200 trials |
| **2 Pipeline** | Kafka source, router, writer, S3 store, generator dataset mode, offsets in checkpoints (no fencing yet: the generation is fixed at 1) | `replay_diff` passes with failpoints, single worker |
| **3 Ownership + serving** | DynamoDB claim/fencing, multi-worker rebalances, Redis spend script, live mode + ad server budget loop | `replay_diff` with 3 workers + kills; `zombie`; budgets stop campaigns |
| **4 Dashboard + ops** | Admin gRPC, metrics, dashboard with all controls, graceful drain, reconcile CLI, rebuild-spend | All §10.3 scenarios pass |
| **5 Performance** | Compact state, profiling, benchmarks, **incremental checkpoints**, SLO sweep, RESULTS.md | SLOs met and documented |
| **6 AWS** | Terraform: S3, DynamoDB, Lambda + EventBridge + Athena/Glue + CloudWatch alarms; EC2 for Kafka/Redis/workers | Demo runs on AWS and alarms fire on injected drift |
| Stretch | Tiered state (RocksDB for old bins), raw-impression archive + late-data correction job | |

---

## 12. Do not

- Commit offsets to Kafka or rely on consumer-group offsets.
- Use `auto.offset.reset` = earliest or latest.
- Cut a batch on a timer, on shutdown, or on rebalance.
- Overwrite or delete output objects.
- Put Redis (or any network call) on the per-record path.
- Use floats for money, or `std::string` for ids in hot state.
- Use a JSON library for output encoding.
- Let a shard process one stream ahead because the other is empty.
- Append deltas to a chain started by a different generation.
- Change these invariants without an entry in `docs/DECISIONS.md` explaining why the exactly-once argument still holds.
