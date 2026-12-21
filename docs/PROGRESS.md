# Progress

One entry per phase of HANDOFF.md section 11.

---

## Phase 0: Scaffold (2026-12-19)

**Gate:** `make up && make test`, green from a cold `make down`.

### Built
- **Repo layout** per HANDOFF.md section 2. Directories for later phases hold a `.gitkeep`.
- **Protos** (`proto/events.proto`, `checkpoint.proto`, `admin.proto`) exactly as
  specified, plus `go_package` and the three admin messages the spec leaves
  undefined (D-006). `buf lint` (STANDARD minus spec-mandated names, D-005),
  `buf format`, and `buf breaking` (FILE) in CI.
- **C++ build:** CMake presets (`dev`, `asan`, `release`, `ci`) with vcpkg in
  manifest mode at baseline `27c5bb0`. The default deps (abseil, protobuf,
  gtest, benchmark) cover the core. The I/O deps are behind the `io` feature
  (D-002). C++ protobuf code is generated at build time (`sc_proto`, D-008).
- **Go:** a single root module `streamcombiner` (Go ≥ 1.25), generated code in
  `gen/go/scpb`, codegen plugins pinned as `go.mod` tools (D-003).
- **Local infra** (`deploy/docker-compose.yml`): Kafka 4.1.1 (KRaft, single
  broker, auto-create off), Redis 7.4 (no persistence), LocalStack 4.9.2 (S3 +
  DynamoDB, pinned, D-001). `make up` waits for health checks, then creates and
  **verifies** both topics: 16 partitions each, `LogAppendTime`, 3-day
  retention. LocalStack creates the `streamcombiner` bucket and the
  `streamcombiner-partitions` table (D-007).
- **S3 conditional-PUT smoke test** (`tests/smoke/`): first PUT 200; replay
  (same bytes) 412; conflicting bytes 412; original bytes kept; ETag = MD5.
  **LocalStack passes, so MinIO is not needed.**
- **Core purity check** (`scripts/check_core_purity.sh`): the spec's five
  patterns verbatim, plus banned clock/thread/random/I/O headers and calls
  (D-004). It has a `--self-test` that proves violations are caught.
- **CI** (`.github/workflows/ci.yml`): purity, proto (lint, format, breaking,
  fresh codegen), cpp (pinned clang-format 23.1.8 check, vcpkg build with
  binary cache, ctest), go (gofmt, vet, build, test), integration (`make up` +
  smoke test).

### Test results (local, macOS arm64, Apple clang 21)
| Check | Result |
|---|---|
| `make up` (cold) | OK, ~14 s; topic verification passes; idempotent on re-run |
| Core purity self-test | 9/9 violation classes caught, clean file accepted |
| Core purity scan | OK (core has no sources yet) |
| C++ `ctest` | 3/3 pass (proto round-trip: Envelope impression/click/heartbeat, Snapshot) |
| Go `vet` + `test` | pass (smoke test skips without infra) |
| S3 conditional-PUT smoke | PASS against LocalStack 4.9.2 |
| buf lint / format | pass |
| clang-format (Google style) | clean |
| `io` feature dependency probe | all of grpc, librdkafka, aws-sdk-cpp[s3,dynamodb], redis-plus-plus, spdlog, prometheus-cpp, nlohmann-json install and resolve (~11 min cold, grpc dominates) |

### Known gaps
- **CI has not run on GitHub.** The repo has no remote yet. The workflow parses
  as YAML, and every step's command was run locally, but it has not been
  through actionlint or a real runner. First-run risks: vcpkg cold build time
  on the runner (~15-25 min before the cache warms), and the `buf breaking`
  baseline logic (skips when the base commit has no `buf.yaml`).
- The purity scan has nothing to scan until phase 1 adds `joiner/core` sources.
- Kafka 4.x also offers the KIP-848 `consumer` group protocol, where the broker
  picks the assignor. `partition.assignment.strategy=range` (invariant 10) only
  applies under the classic protocol. librdkafka defaults to classic today. In
  phase 2 the worker will set `group.protocol=classic` explicitly, so a changed
  default can't quietly break co-assignment. (Noted for phase 2, not yet verified.)
- The S3 lifecycle rule for unreferenced checkpoints (section 5.4, 7 days) is not
  configured locally yet. It's needed from phase 3, when zombies can write
  checkpoint objects.
- The smoke test leaves small objects under `smoke/` in the local bucket.
  `make down` wipes them.

---

## Phase 1: Pure core (2026-12-19)

**Gate:** chunking and crash invariance pass over 200 seeded trials. **Met.**

### Built (`joiner/core/`, 17 files, all pure)
- `ids.h` (Id128: big-endian bytes, lowercase hex, absl hash), `types.h`,
  `watermark.h` (saturating time math, `FirstLiveBin`).
- `time_bins.h/.cc`: ring of reused bin vectors, watermark-derived frontier,
  grows instead of asserting (D-011, D-016).
- `merger.h/.cc`: deterministic two-stream merge; ties go to impressions,
  quarantined records keyed by broker time, waits when either side is empty.
- `shard.h/.cc`: join state machine per HANDOFF 4.3-4.5. Expired clicks are
  emitted in click-offset order (D-010).
- `batcher.h/.cc`: N/T cuts (D-012), empty batches, `cover_start`, pending
  counts, spend per (UTC day of click, campaign), civil-date formatting.
- `output_codec.h/.cc`: hand-rolled byte-deterministic JSONL and object keys
  (D-013).
- `checkpoint_codec.h/.cc`: canonical full snapshots (D-017), validated
  restore. Proto gained `pending_in_*` fields (D-009).
- `partition.h/.cc`: `PartitionCore`, the single entry point for the I/O
  layer (D-015).

### Tests
| Suite | What | Result |
|---|---|---|
| `core_unit_test` (47 tests) | TimeBins (insert, eviction order, frontier, wraparound + memory reuse, growth); join rules table (every status, plus `d == W`, `d == −S`, `c.time + G == imp_wm` and their off-by-one neighbours); merge (ties, waiting, end of input, quarantine key); shard scenarios; batcher (N, T, empty batches, cover_start, spend across UTC midnight); output golden file (hand-written, all 6 statuses + summary); checkpoint round trip, restore-then-continue == live, pending counts, malformed snapshots, redelivery | 47/47 pass |
| `core_sim_test` | 20 seeded datasets (~1.5k impressions, ~500 clicks, ~6.5k heartbeats each, with late/very late impressions, duplicate impressions, repeat clicks, duplicate sends, orphan clicks, invalid-window clicks, future timestamps, clicks crossing UTC midnight), 3 batching regimes | |
| ↳ Chunking invariance | 200 trials, random chunk sizes (1-200), random topic interleaving, random Run() skipping vs. one-record-at-a-time arrival order | **200/200 identical** |
| ↳ Crash invariance | 200 trials, 1-3 crashes each at random boundaries, snapshot through bytes, fresh core, re-feed from checkpoint offsets; restored snapshot re-encodes byte-identically | **200/200 identical** |
| ↳ Conservation | clicks in == records out; parked == 0 after flush; per-file status sums; contiguous batch and cover offsets; Σ in_clicks + pending == clicks | pass, 20 datasets |
| ↳ Billing | ≤ 1 billable per impression and per click id; every billable valid against ground truth, charged the true cpc; every status produced at least once | pass |
| ↳ Attached checkpoints | every K-th batch's snapshot restores and re-encodes identically; offsets match the batch end | pass |
| Mutation check | 5 deliberate core bugs, each must fail the suite (see below) | 5/5 caught |
| ASan + UBSan | full suite, sanitizer-built deps (D-018) | 54/54 pass (incl. 200-trial sim), 0 sanitizer reports |

Timing: the sim suite takes 6 s in the release build and 80 s in Debug, so
`make test` now defaults to the `ci` preset (optimized, asserts on).

**Mutation check.** Each change was applied, built, run, and reverted:
M1 expire in bin order (undoes D-010) → caught by the targeted shard unit test
(the simulated traffic doesn't produce that state; see D-010). M2 pending
counts not restored (D-009) → crash invariance. M3 merger runs one stream
ahead → chunking invariance + merger test. M4 open batch cut when Run()
returns → chunking/crash invariance + batcher tests. M6 billed flag dropped
from checkpoints → crash invariance.

### Decisions logged
D-009 to D-018. Two of them fix places where the spec, followed literally,
breaks crash invariance (D-009 pending counts, D-010 expiry order). One
resolves a conflict between invariant 2's grep and the spec's own proto field
names, with the owner's approval (D-014).

### Known gaps and notes for later phases
- **The dataset generator must send a closing heartbeat (phase 2).** If the
  terminal heartbeat (HANDOFF 7.1) starts a new batch, it becomes that batch's
  T anchor. With no later record, the batch holding the final unjoined flush is
  never cut (correctly, per invariant 4), so those records are never written.
  The sim adds closing heartbeats 60 s after the terminal ones (requires
  T < 60 s). The phase-2 generator needs the same, or reconciliation's
  conservation check fails for the flushed clicks.
- **Far-past timestamps** (D-011 residual risk): no spec rule. A "past clamp"
  quarantine is an open question for the owner.
- `full_snapshot_every_checkpoints` is unused until deltas arrive (phase 5).
- The `mid_batch` failpoint belongs in the I/O shard loop (phase 2). The core
  stays failpoint-free.
- CI still has not run on GitHub (no remote). A `cpp-asan` job was added.

### Phase 1 follow-up: owner decisions on timestamps and the ring (2026-12-19)

The owner answered the two open questions from the phase 1 report:
- **Sentinel heartbeat (D-021).** Dataset streams end with the terminal
  heartbeat, then a sentinel at `terminal + T + 1 s`. HANDOFF.md 7.1 updated.
  The sim streams now use exactly that instead of a fixed 60 s gap.
- **Past clamp (D-020).** Records stamped more than 7 days before their
  broker time are quarantined. `QUARANTINED_FUTURE_TS` is now
  `QUARANTINED_TIMESTAMP` for both clamps.
- **Fixed ring (D-019, replaces D-011).** TimeBins never grows. The first
  non-quarantined record starts both rings, advances jump in O(ring), and an
  insert past the window slides it. Memory is constant whatever the input
  timestamps.

| Check | Result |
|---|---|
| `core_unit_test` | 58/58 (11 new: ring start, slide, jump across ~31 years, below-frontier rejection, quarantined records don't start the ring, past-clamp boundaries and merge key, malformed ring snapshots) |
| `core_sim_test`, 200 trials | 4/4. The datasets now add stale (1–6.9 days old) and ancient (8–400 days old, quarantined) records, a stale first record in half the datasets, and a 2 h producer outage in a fifth of them. Over the 20 datasets: 178 ring slides, 60 full-ring jumps, 12 below-frontier rejections. |
| Planted bugs | 4/4 caught: jump without evicting; frontier missing from checkpoints; slide without emitting evictions; ring started by a quarantined record (caught only by the new unit test) |
| ASan + UBSan | 65/65 pass (incl. 200-trial sim), 0 sanitizer reports |

## Phase 2: Kafka, router, writer, S3, dataset generator (2026-12-19)

**Gate met:** `replay_diff` passes with failpoints, on a single worker.

### Built
- **`joiner/io/`** (I/O adapters; the core stays pure):
  - `kafka_source`: one consumer group per run. It seeks to the offsets in
    each partition's checkpoint and never commits offsets to Kafka. It
    pauses and resumes with high and low water marks. Retention gaps fail
    the partition, and records that won't decode are skipped (D-025).
  - `router`: shard threads, each owning a set of partition cores. `Run()`
    is capped at the writer's free slots, so backpressure stops the core at
    a batch boundary.
  - `writer`: one batch at a time per partition, in this order: output PUT
    with `If-None-Match: *` (on 412, HEAD and compare the ETag with the MD5;
    a mismatch logs `nondeterminism_detected`), then checkpoint objects,
    then the DynamoDB pointer (D-022, D-023).
  - `s3_store`, `ckpt_store`, `fencing` (claims at a fixed generation 1),
    `failpoints` (5 names, exit 137), `config`, `envelope`.
- **`joiner/app/main.cc`**: the `streamcombiner-worker` binary.
- **`generator/`**: dataset mode. Seeded and deterministic; partitions with
  Kafka's murmur2, so clicks land on their impression's partition. Streams
  end with the terminal heartbeat and the sentinel (D-021). No future
  stamps in dataset mode (D-024).
- **`tools/diff-runs`**: compares two runs' output keys and bytes.
- **`tests/e2e/replay_diff.sh`** (`make e2e-replay-diff`, CI integration
  job), described in D-026.

### Tests
| Check | Result |
|---|---|
| `make test` (purity, C++, Go, S3 smoke) | 76/76 C++ tests (adds `io_unit_test`: 11), Go generator tests, S3 smoke: all pass |
| `io_unit_test` | write order (output, snapshot, manifest, pointer); replay with identical bytes is OK, different bytes are detected and never overwritten; fenced on a generation mismatch; transient retries; failpoint parsing and exit 137; threaded pipeline (2 shard and 2 writer threads, 4 partitions) equals the single-threaded core, including after a restart from a checkpoint |
| Generator | murmur2 matches Kafka's test vectors; same seed gives the same bytes; clicks on their impression's partition; every topic-partition ends terminal, then sentinel |
| **`replay_diff`**, 400k impressions, 16 partitions | run A is clean; run B crashed 135 times (after_output_put 19, after_redis 17, mid_batch 6, after_ckpt_data 5, after_ckpt_pointer 3, kill -9 85) and replayed 879 batch writes. **1066 output objects, identical keys and bytes**; 0 nondeterminism, 0 failed partitions. Run B took 15 min. |
| Planted bug | writer commits the checkpoint before the output file: `replay_diff` fails, naming 7 lost files |

### Found along the way
- **LocalStack holds an open file per S3 object over 512 KiB** (D-028).
  Snapshots are about 840 KiB, so after a few runs S3 PUTs failed and the
  worker retried forever. Fixed in compose (`nofile` 65536).
- **Harness completion.** A crash after the final checkpoint commits but
  before its `batch_done` log line left a partition looking unfinished
  forever. Restoring at the final offsets now also counts (D-026).

### Known gaps
- No fencing: two live workers on one run could both write. Phase 3 bumps
  the generation and adds the conditional pointer write that fences.
- No Redis spend yet. `after_redis` fires where spend will be applied, and
  `diff-runs` compares output files only.
- Snapshots only (no deltas). They are about 840 KiB per partition at this
  traffic.
- Restarts wait about one session timeout (10 s) to rejoin the group.
  That dominates run B's time.
- Workers run natively against the compose stack in the harness, not in
  containers.
- CI still has not run on GitHub (no remote). The integration job now
  depends on the `cpp` job's worker artifact.

## Phase 3: Ownership and serving (2026-12-19)

**Gate met:** `replay_diff` with 3 workers and kills; `zombie`; budgets stop
campaigns.

### Built
- **Fencing** (`joiner/io/fencing`, `kafka_source`, D-029, D-030):
  - Claims increment the generation (§5.4).
  - A failed pointer condition, a Redis FENCED reply, or a superseded
    generation found after librdkafka reports a lost assignment all stop
    the worker, which exits with status 5.
- **Redis spend** (`joiner/io/redis_spend`, D-031):
  - The §5.5 Lua script, loaded with `SCRIPT LOAD`, run with `EVALSHA`, and
    reloaded on `NOSCRIPT`.
  - Applied inline while Redis is up, so it lands before the checkpoint
    commits. Otherwise it goes through an ordered per-partition queue
    with a cap and `redis_spend_gap` counting.
  - Output and checkpoints never wait on Redis.
- **Generator live mode** (`generator/live.go`, D-032): wall-clock traffic,
  `POST /knobs` (all §7.2 knobs, including `pause_partition` and
  `future_ts_prob`), `GET /stats`.
- **Ad server** (`generator/adserver.go`): writes budgets at startup. Every
  500 ms it pipelines the budget and today's spend and excludes campaigns
  whose spend reached their budget. Fail-open by default.
- **`diff-runs`** also compares Redis spend, day by day.
- **Harness**:
  - `lib.sh` gains a multi-worker supervisor.
  - `replay_diff` run B uses 3 workers.
  - New `zombie.sh` (on a dataset; owner decision D-033) and `budget.sh`.
  - `make e2e` runs all three, and so does the CI integration job, at
    CI-sized settings.

### Tests
| Check | Result |
|---|---|
| `make test` | 89/89 C++ tests (`io_unit_test`: 24, 13 new: applier order after an outage, cap and gap, revoke drop, inline and queued FENCED, writer applies spend before the checkpoint, Redis down never blocks output or checkpoints, Redis FENCED stops before the checkpoint, the real Lua script against compose Redis incl. NOSCRIPT recovery), Go tests (live mode: over-budget rule, exclusions, pause hold and release order, knob validation), S3 smoke: all pass |
| **`replay_diff`**, 400k impressions, 3 workers | run B: 57 crashes (after_output_put 15, after_redis 10, after_ckpt_data 8, mid_batch 7, after_ckpt_pointer 4, kill -9 13), 60 worker lives, generations up to 23, 341 batch writes replayed. **1066 output objects and Redis spend identical**; 0 nondeterminism, 0 failed partitions, 0 fenced exits. 8.5 min. |
| **`zombie`**, 2M impressions, 3 workers | worker 0 frozen at 8 s for 30 s. On resuming it was fenced (first by Redis, then by the generation check: 24 FENCED lines) and exited 5; the other two never exited. **1885 objects and spend identical** to the clean run. Passed twice. |
| **`budget`**, live, 2000 impressions/s | campaign 4 excluded at 21.65M spend vs a 20M budget (in-flight clicks overshoot, as expected). 0 impressions for it over 10 s while campaign 1 went 21 460 → 41 600. Served again once its budget was raised. |
| Planted bug | claims stuck at generation 1: the zombie is never fenced and `zombie.sh` fails |

### Found along the way
- `cat logs | grep -q` under `set -o pipefail` fails when grep exits early
  and cat gets SIGPIPE. That made the new multi-log completion check never
  succeed. Fixed by having grep read the files itself.

### Known gaps
- No reconciliation yet (`reconcile/check`, phase 4). The zombie check
  compares against a clean run instead (D-033). A live-traffic zombie
  should be added when reconciliation exists.
- `tools/rebuild-spend` (phase 4) is needed to repair a `redis_spend_gap`.
  Until then a gap is only logged and counted.
- Workers still run as native processes. The dashboard's kill, freeze and
  drain controls (phase 4) need containers or a process manager.
- No admin gRPC or metrics yet (phase 4). Counters are only in the logs.
- A restarted or rebalanced worker reloads every partition from its last
  checkpoint (eager rebalance). Correct, but it replays up to K batches per
  partition on every rebalance.

## Phase 4: Dashboard and ops (2026-12-19)

**Gate met:** every §10.3 scenario passes: replay_diff, zombie, s3_outage,
redis_outage, stuck_partition, future_ts, retention_gap.

### Built
- **Admin gRPC** (`joiner/io/admin_server`, D-039):
  - GetStatus returns per-partition state (RUNNING, DRAINING, DRAINED,
    FAILED), offsets, watermarks, state sizes, batch_seq and counters.
  - SetFailpoint (INVALID_ARGUMENT for an unknown name) and Drain.
- **Metrics** (`joiner/io/metrics`, prometheus-cpp on `metrics_addr`):
  - Counters: per-status output, `input_records_total{topic,kind}`,
    duplicate impressions, fences, nondeterminism, spend gap.
  - Per-partition gauges for state size and watermark lag.
  - Histograms: `e2e_latency_ms`, `batch_write_ms`, `recovery_ms`.
- **Graceful drain** (router and source, D-035): each partition runs to
  its next natural cut, checkpoints there and stops. Then the worker
  revokes and exits 0, or gives up after `drain_timeout_ms`.
- **`pending_clicks` in BATCH_SUMMARY; output v2** (owner decision, D-036):
  conservation is exact at every file, even with clicks parked.
- **Reconciliation** (`reconcile/check`, `reconcile/cmd/reconcile`, D-037):
  the §9 invariants, exact during live traffic (Redis is read before S3,
  and spend is compared up to the applied marks).
- **`tools/rebuild-spend`** (D-038): rebuilds the day hashes from S3 under
  WATCH, incrementally, safe while workers keep applying.
- **Dashboard** (`dashboard/`, D-041):
  - Go backend with SSE and plain HTML/JS.
  - Workers come from docker labels or `--workers`.
  - Partition table (owner, generation, offsets, lags, sizes, zombie
    claims), throughput and status counters, p99, spend against budget,
    event log.
  - Controls: budget, generator knobs, kill/freeze/unfreeze/start,
    drain, arm a failpoint.
  - `GET /api/state` for scripts.
- **Containers** (D-043): worker image (vcpkg release triplets, cached
  dependency layer) and a Go image. `make app-up` runs 3 workers, the
  generator and the dashboard (localhost:8080).
- **Generator**: counts records sent stamped ahead (`future_impressions`,
  `future_clicks`).
- **Scenarios** (D-042): s3_outage, redis_outage, stuck_partition,
  future_ts, retention_gap, drain. replay_diff and zombie now also
  reconcile. All run in `make e2e` and in CI.

### Tests
| Check | Result |
|---|---|
| `make test` | 92/92 C++ tests. New: drain stops at the next boundary and resumes byte-identically; Admin over a real gRPC channel; metrics gauges and p99; sim conservation at every file. Go tests pass, incl. reconcile (duplicates, gaps, lost click, drift, in-flight batch, midnight skip, golden decode), rebuild plan, dashboard routes, future-stamp counts. |
| **replay_diff**, 3 workers | 47 crashes (after_output_put 15, after_redis 10, after_ckpt_pointer 5, after_ckpt_data 4, mid_batch 4, kill -9 9), 50 lives, generations up to 18. **1066 objects and spend identical; reconcile clean.** |
| **zombie** | frozen worker fenced (20 FENCED lines), exit 5. **1885 objects and spend identical; reconcile clean.** |
| **s3_outage**, 60 s | 0 batches completed during the outage; consumer lag 3.6k → 103k; the backlog drained in ~3 s after recovery; reconcile clean over 624 files. |
| **redis_outage**, 60 s, queue cap 10 | output kept flowing (64 → 544 batches); 336 updates dropped. Reconcile reported 1,093,720,000 micros of drift. `rebuild-spend` during live traffic, then **reconcile clean** over 656 files. |
| **stuck_partition**, 40 s | p3 lag 45 s; every other partition ≤ 5.1 s; p99 2028 → 2035 ms; p3 caught up at once after release; reconcile clean. |
| **future_ts**, 0.001 for 40 s | lags 5.0–5.2 s throughout. 83 impressions + 5 clicks sent ahead = `in_quarantined` 88, `QUARANTINED_TIMESTAMP` 5. Reconcile clean. |
| **retention_gap** | checkpoint at 1305, log start moved to 1730: p3 FAILED (log alert and dashboard event); the worker kept running (155 → 305 batches in 20 s); reconcile clean. |
| **drain**, 4M impressions | 6 complete drains in 10 lives. **30/30 drained partitions resumed at exactly their drain checkpoint**; output identical to the clean run; reconcile clean. |
| budget | still passes |

### Found along the way
- The Go 1.22+ mux panics if a method-less pattern overlaps `GET /`. A
  route test now covers that.
- `recovery_ms` first compared the watermark (always ≥ L behind) with a
  2 s threshold, so it never ended. It now uses watermark + L.
- Live scenarios must wait for the consumer group to settle. Otherwise a
  later joiner's rebalance shows partitions with no watermark yet.
- A FAILED partition stayed in a worker's status after a rebalance moved
  it away. Revoking now clears the set.
- On containers (`make app-up`), a drain, kill/start, freeze and failpoint
  through the dashboard all worked. A frozen worker was fenced on
  resuming (exit 5), restarted by its restart policy, and rejoined.
  Reconcile of that run was clean over 607 files. Two dashboard fixes
  came out of this:
  - Events no longer repeat every second while a worker is unreachable.
  - Exits come from Docker's event stream. A fenced worker restarted
    before any poll saw it, so the fence was missing from the log.
- After the full e2e suite, Colima's 59 GB Docker disk was full. Kafka
  could not write `__consumer_offsets`, and the app's consumer group
  never stabilized. The cause is LocalStack: it keeps every S3 object
  over 512 KiB in an unlinked temp file (D-028), about 43 GB after a day
  of e2e runs. `docker compose restart localstack` freed it, then Kafka
  was restarted. LocalStack is in-memory by design, so that wipes its S3
  and DynamoDB data. A run's Redis keys must then be reset too: they
  hold generations the new claims start below.

### Known gaps
- §9's Lambda, CloudWatch metrics and alarms are phase 6. Here reconcile is
  a CLI.
- The dashboard's kill, freeze and start controls need containers (`make
  app-up`); with native workers (`--workers`) only drain and failpoints
  work.
- A Redis update dropped for a partition's very last batch shows as drift
  only once a later batch of that partition is applied (D-037).
- Eager rebalance still reloads every partition on any membership change.
- LocalStack's held temp files grow with every e2e run. Restart LocalStack
  (`docker compose -f deploy/docker-compose.yml restart localstack`)
  between long sessions.
- The dashboard page was smoke-tested in Node (the script renders live
  state with no errors) and its API end to end, but not yet looked at in
  a browser.

## Phase 5: Performance (2026-12-19)

**Gate met:** SLOs measured and documented in `docs/RESULTS.md`. At ~49K
events/s on the local stack, the defaults give p99 1.7 s (< 10 s) and
recovery 13.9 s after `kill -9` (< 30 s). 26 of 27 sweep points meet both.

### Built
- **Benchmarks** (`joiner/bench`, `make bench`): partition throughput at
  1M and 10M stored impressions, Id128 vs std::string keys, eviction, the
  output encoder, snapshot and delta write, snapshot and chain restore.
  `Shard::StateBytes()` counts state memory exactly (120 B per impression
  at 10M).
- **Incremental checkpoints** (D-044, D-045): a full snapshot every
  `full_snapshot_every_checkpoints` (10), deltas in between. The shard logs
  changes since the last checkpoint; restore applies the chain strictly and
  rebuilds the bins. Chains never span generations; the checkpoint store
  refuses a delta for another generation's chain. Removed parked clicks are
  named by offset (`parked_removed_offsets`), since click ids repeat.
- **Profiling:** the core is bound by hash-map cache misses; a worker under
  load is almost entirely idle. No changes were warranted (RESULTS.md).
- **Compact state:** measured, already at target; no narrowing (D-046).
- **Load test and SLO sweep** (`tests/perf/sweep.sh`, `make perf-sweep`,
  D-047, D-048): 27 points over N, T and K, raw data in
  `docs/results/sweep.csv`.

### Test results
- `ctest`: 95/95 pass, including:
  - the 200-trial crash test over delta chains (2,000 trials also pass);
  - restore(snapshot + deltas) == live state at every checkpoint of all 20
    datasets;
  - targeted delta tests (re-insertion after eviction, a click delivered
    twice, the frontier passing a joined click, malformed chains).
- Dropping billed changes from the delta encoder fails both the unit and
  sim tests.
- e2e with delta checkpoints: replay_diff (45 crashes, 1066 objects
  identical, 323 deltas written), zombie, drain and retention_gap pass, all
  with clean reconciles.
- Sweep: every point sustained the offered rate. p99 0.5–5.4 s, recovery
  13.8–22 s, except N = 20000, T = 5 s, K = 45 at 31.0 s (a checkpoint every
  225 s of data). Workers used ~210K–340K events per CPU-second.

### Found along the way
- A crash test that checkpoints a boundary already carrying a checkpoint
  produces a delta that repeats a batch_seq. Restore rejects it; the test
  now does what the router does (no second checkpoint).
- The bench at first took no checkpoints, so the change log grew without
  bound and inflated memory. It now checkpoints like production.
- The first sweep was invalid: the Mac slept on battery, pausing Kafka for
  ~3 minutes at a time. The sweep now keeps the host awake (D-048).

### Known gaps
- At the spec's W = 1 h and 50K events/s, recovery would likely exceed 30 s:
  eager rebalancing makes each survivor restore every partition, one after
  another (RESULTS.md, "Recovery at production scale"). Not measurable on
  this machine. Parallel restore on assign is the main lever.
- Delta capture looks up every inserted impression, roughly halving core
  throughput at 10M state. Still ~100× the need, so not optimized.
- The sweep is not in CI (~90 min).

## Phase 6: AWS (2026-12-20)

**Gate met:** the demo ran on AWS (`tests/aws/demo.sh`, PASS), and every alarm fired on its injected fault. SLO metrics on AWS are in `docs/RESULTS.md` ("On AWS") and `docs/results/aws.csv`.

### Built
- **Terraform** (`deploy/terraform`, D-049):
  - S3 (data, ops), DynamoDB, a VPC with gateway and interface endpoints, and EC2 (Kafka and Redis; workers, generator and dashboard).
  - The reconcile Lambda on a 5-minute EventBridge schedule, the Glue table with run_id projection, an Athena workgroup, and one CloudWatch alarm per invariant.
  - `make aws-build` packages the arm64 images and the Lambda.
- **Reconciliation over Athena** (D-050): the check runs on per-file facts from an S3 listing or three Athena queries. The CLI takes `--source`; the Lambda publishes `Reconcile/DuplicateBillable`, `ConservationMismatch` and `SpendDriftMicros`.
- **`tests/aws`:** `measure.sh` (throughput, latency, S3 write time and recovery per rate) and `demo.sh`.

### Test results
- **Go:** all tests pass, including Athena rows ⇒ the same facts and results as the S3 path. Swapping two columns fails it.
- **Demo on AWS:**
  - the S3 listing and Athena agreed exactly over 24,309 files (18.1M impressions), clean;
  - alarms OK; clean after `kill -9`;
  - injected Redis drift of 12,345 µ¢ → SpendDriftMicros alarm ALARM; `rebuild-spend` → 0 → OK;
  - a forged output object → DuplicateBillable (4) and ConservationMismatch (1) alarms ALARM.
- **Measurements:** all 4 points sustained the offered rate (2K–20K impressions/s).
  - p99 2.4–3.1 s.
  - Recovery 14.1–21.7 s up to 11M stored impressions; **31.5 s at 15.9M**, over the 30 s SLO.

### Found along the way
- **Latent since phase 2:** with no endpoint, the Go S3 client had no credentials, so `reconcile` and `rebuild-spend` had never worked on AWS. Fixed (D-050).
- **Local Zones:** an account with a Local Zone enabled lists it first among AZs, which put the subnet where t4g, Lambda and interface endpoints don't exist. The AZ lookup now takes regular zones only.
- **Image hash:** a multipart S3 upload's ETag is not the file's MD5, so the image object churned the app instance on every plan. It is now tracked by `source_hash`.
- **OOM at 4 GB:** a t4g.medium app instance OOM-killed workers in a loop after a 20K/s run (every kill still a clean crash). The default is now t4g.large.
- **`rebuild-spend`** cannot win its transaction under live load against real S3 (D-051, open); it works with traffic paused.

### Known gaps
- **Recovery** exceeds 30 s past ~12M stored impressions on this deployment. Each survivor restores its new partitions one after another (~1.3 s each from S3). Parallel restore on assign is the fix; it is not built.
- **The reconcile Lambda's run time grows with the run** (~1.2 ms per output file). It reaches its 300 s timeout after ~8–9 h at 16 partitions. The output needs compaction for Athena, or the check needs to run incrementally.
- **`rebuild-spend` needs quiet traffic** (D-051). The live alternatives need an owner decision.
- **Partitions:** 16, not 256 (owner's choice of a minimal deployment, D-049).

### After phase 6: parallel restore (2026-12-20)
- **Built.** On assignment, partitions are claimed, loaded and restored up to 4 at a time, then registered and assigned on the poll thread (D-052). Each partition's `assigned` log line now carries its claim, load and restore times.
- **Tests.**
  - `ctest`: 95/95 pass.
  - replay_diff (51 and 64 crashes): byte-identical. zombie and drain pass.
  - drain's default dataset doubled (8M) so the faster run still leaves room for 3 drains.
- **Measured locally.** The restore after a kill took 1.03 s for 8 partitions, against ~1.3 s sequential; LocalStack serializes S3 reads.
- **Known gap.** The effect on AWS recovery (31.5 s at 15.9M stored impressions) is not measured; the stack was destroyed first.

### After phase 6: memory after rebalances (2026-12-20)
- **Found on AWS.** The parallel-restore build cut recovery at 10.5M stored impressions to 17.0 s (from ~21.7 s). Then a rebalance OOM-killed workers on the 8 GB instance. The sequential build had already done this on 4 GB.
- **Cause.** glibc keeps the memory a rebalance frees, and parallel restore spreads it over more arenas (D-053).
- **Fix.** A `malloc_trim(0)` after each assignment's restores (0–36 ms).
- **Measured locally** with the new `tests/perf/rebalance-memory.sh`, in resident bytes per stored impression after 4 kill/restart cycles: 302 with the fix, against 439 sequential and 489 parallel.
- **Tests.** `ctest`: 95/95.
- **Measured on AWS** (third deploy):
  - No OOM up to 18.9M stored impressions; ~320 B per stored impression.
  - Recovery 18.9 s at 14.6M, against 31.5 s at 15.9M with sequential restores; 27.5 s at 18.9M.
  - The restores are now CPU-bound on the 2-vCPU app instance.
  - The stack was destroyed afterwards.
