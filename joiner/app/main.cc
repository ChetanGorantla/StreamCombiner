// The StreamCombiner worker: Kafka -> pure core -> S3 (HANDOFF.md 5).
//   streamcombiner-worker --config worker.json
// Failpoints come from STREAMCOMBINER_FAILPOINTS (HANDOFF.md 5.6).
#include <atomic>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>

#include "aws/core/Aws.h"
#include "io/ckpt_store.h"
#include "io/config.h"
#include "io/failpoints.h"
#include "io/fencing.h"
#include "io/kafka_source.h"
#include "io/router.h"
#include "io/s3_store.h"
#include "io/writer.h"
#include "spdlog/spdlog.h"

namespace {

std::atomic<bool> g_stop{false};

void OnSignal(int) { g_stop.store(true); }

int RunWorker(const streamcombiner::io::WorkerConfig& cfg) {
  namespace io = streamcombiner::io;
  auto objects = io::MakeS3Store(cfg.bucket, cfg.aws_region, cfg.s3_endpoint);
  auto table = io::MakeDynamoPartitionTable(
      cfg.core.run_id, cfg.table, cfg.aws_region, cfg.dynamodb_endpoint);
  io::CheckpointStore checkpoints(objects.get(), table.get(), cfg.core.run_id,
                                  cfg.core.code_version);
  io::S3BatchSink sink(objects.get(), &checkpoints, cfg.core);

  // Construction order matters for the callbacks: the source is created
  // last and destroyed first.
  io::KafkaSource* source_ptr = nullptr;
  io::Router* router_ptr = nullptr;
  io::WriterPool writer(
      cfg.writer_threads, cfg.writer_queue_capacity, &sink,
      [&router_ptr](int32_t p) {
        if (router_ptr) router_ptr->Wake(p);
      },
      [&source_ptr](int32_t p) {
        if (source_ptr) source_ptr->RequestStop(p, "fenced");
      });
  io::Router router(cfg.shard_threads, &writer);
  router_ptr = &router;
  io::KafkaSource source(cfg, &router, &writer, table.get(), &checkpoints);
  source_ptr = &source;
  if (absl::Status s = source.Start(); !s.ok()) {
    spdlog::critical("{}", s.ToString());
    return 1;
  }
  spdlog::info("worker started run_id={} code_version={}", cfg.core.run_id,
               cfg.core.code_version);
  source.Run(g_stop);
  spdlog::info("worker stopped; nondeterminism_detected={}",
               sink.nondeterminism_detected());
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  std::string config_path;
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--config") == 0 && i + 1 < argc) {
      config_path = argv[++i];
    }
  }
  if (config_path.empty()) {
    std::fprintf(stderr, "usage: %s --config worker.json\n", argv[0]);
    return 2;
  }
  spdlog::set_pattern("%Y-%m-%dT%H:%M:%S.%e %^%l%$ %v");
  auto cfg = streamcombiner::io::LoadWorkerConfig(config_path);
  if (!cfg.ok()) {
    spdlog::critical("{}", cfg.status().ToString());
    return 2;
  }
  if (const char* fp = std::getenv("STREAMCOMBINER_FAILPOINTS")) {
    if (absl::Status s = streamcombiner::io::ConfigureFailpoints(fp); !s.ok()) {
      spdlog::critical("STREAMCOMBINER_FAILPOINTS: {}", s.ToString());
      return 2;
    }
    spdlog::info("failpoints: {}", fp);
  }
  std::signal(SIGTERM, OnSignal);
  std::signal(SIGINT, OnSignal);

  Aws::SDKOptions options;
  Aws::InitAPI(options);
  const int rc = RunWorker(*cfg);
  Aws::ShutdownAPI(options);
  return rc;
}
