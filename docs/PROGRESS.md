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
