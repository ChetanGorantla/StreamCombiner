# StreamCombiner

An exactly-once streaming joiner for ad impressions and clicks: a C++ core,
Go tooling, Kafka, S3, DynamoDB and Redis.

- [DESIGN.md](DESIGN.md): why (semantics, SLOs, design decisions)
- [HANDOFF.md](HANDOFF.md): what and how (the authoritative build spec)
- [docs/DECISIONS.md](docs/DECISIONS.md): deviations and open choices, with rationale
- [docs/PROGRESS.md](docs/PROGRESS.md): build log per phase

## Prerequisites (macOS)

```sh
brew install cmake ninja go bufbuild/buf/buf protobuf clang-format pkg-config \
             colima docker docker-compose
colima start --cpu 4 --memory 8 --disk 60
git clone https://github.com/microsoft/vcpkg ~/vcpkg && ~/vcpkg/bootstrap-vcpkg.sh -disableMetrics
export VCPKG_ROOT=~/vcpkg          # the Makefile defaults to this path
```

For the `docker compose` plugin from Homebrew, `~/.docker/config.json` needs
`{"cliPluginsExtraDirs": ["/opt/homebrew/lib/docker/cli-plugins"]}`.

## Quick start

```sh
make up      # Kafka (KRaft), Redis 7, LocalStack (S3 + DynamoDB); creates topics, bucket, table
make test    # core purity check, C++ tests, Go tests, S3 conditional-PUT smoke test
make down    # stop and wipe local infra
make help    # all targets
```

The first `make test` builds the C++ dependencies with vcpkg (a few minutes).
Later builds use vcpkg's binary cache.

### Running the pipeline

```sh
make e2e-replay-diff   # dataset -> worker run A (clean) and run B (crashes) -> identical output
```

Or by hand: write a dataset with `go run ./generator --impressions 100000`,
then run `build/ci/streamcombiner-worker --config worker.json`, where the JSON
sets at least `run_id` and, for LocalStack, `s3_endpoint` and
`dynamodb_endpoint` (see `joiner/io/config.h`; `tests/e2e/lib.sh` writes
one). Failpoints come from `STREAMCOMBINER_FAILPOINTS`, e.g.
`after_output_put:0.01,after_ckpt_data:0.02`.

| Service    | Host address     | In-network address |
|------------|------------------|--------------------|
| Kafka      | `localhost:9092` | `kafka:19092`      |
| Redis      | `localhost:6379` | `redis:6379`       |
| LocalStack | `localhost:4566` | `localstack:4566`  |

### Dashboard and operations

```sh
make app-up            # 3 worker containers, live generator, dashboard: http://localhost:8080
make reconcile RUN=dev # invariant checks over S3 output and Redis spend
make app-down
```

The dashboard shows partitions, throughput, p99 latency, spend against
budget and an event log. It can set budgets, change generator knobs, and
kill, freeze, unfreeze, start, drain or arm a failpoint on a worker.
`go run ./tools/rebuild-spend --run-id dev --day YYYY-MM-DD` rebuilds a
day's Redis spend from S3 after a Redis outage. `make e2e` runs every
§10.3 scenario plus `drain`.

### Performance

```sh
make bench        # core benchmarks (release build)
make perf-sweep   # live load test at ~50K events/s over N, T and K, ~2 h
```

Results, and how the defaults were chosen, are in
[docs/RESULTS.md](docs/RESULTS.md).

### AWS

`deploy/terraform` deploys the whole system to one AWS region: S3,
DynamoDB, EC2 for Kafka, Redis and the workers, and the reconcile Lambda
(Athena) on a 5-minute schedule with an alarm per invariant. It needs
Terraform, the AWS CLI and a profile (default `streamcombiner`).

```sh
make aws-build                                  # arm64 images + Lambda zip
terraform -chdir=deploy/terraform init
terraform -chdir=deploy/terraform apply         # ~5 min; ~$6/day while up
tests/aws/measure.sh                            # SLO metrics -> docs/results/aws.csv
make aws-demo                                   # chaos, injected drift, alarms
terraform -chdir=deploy/terraform destroy       # removes everything, output included
```

The instances have no inbound access; the scripts use SSM. Pass
`-var admin_cidr=<your ip>/32` to open the dashboard on port 8080.

## Layout

```
proto/        events, checkpoint, admin schemas (shared by C++ and Go; buf lint/breaking)
joiner/       C++: core/ (pure join state machine), io/ (adapters), app/, tests/, bench/
gen/go/scpb/  generated Go protobuf code (run `make proto` to regenerate)
generator/    Go: traffic generator and ad server
dashboard/    Go: live metrics, budgets, chaos controls
reconcile/    Go: invariant checks (CLI and Lambda)
tools/        Go: rebuild-spend, inspect-checkpoint, diff-runs
deploy/       docker-compose and init scripts; terraform/ (phase 6)
tests/        smoke/ (infra), e2e/ (scenarios)
scripts/      check_core_purity.sh
```

`joiner/core/` must stay pure: no I/O, clocks, threads or randomness.
`make purity` and CI enforce this.
