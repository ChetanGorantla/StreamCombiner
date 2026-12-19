// The StreamCombiner worker: Kafka -> pure core -> S3 (HANDOFF.md 5).
//   streamcombiner-worker --config worker.json
// Failpoints come from STREAMCOMBINER_FAILPOINTS (HANDOFF.md 5.6).
#include <unistd.h>

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>

#include "absl/strings/str_cat.h"
#include "aws/core/Aws.h"
#include "io/admin_server.h"
#include "io/ckpt_store.h"
#include "io/config.h"
#include "io/failpoints.h"
#include "io/fencing.h"
#include "io/kafka_source.h"
#include "io/metrics.h"
#include "io/redis_spend.h"
#include "io/router.h"
#include "io/s3_store.h"
#include "io/writer.h"
#include "spdlog/spdlog.h"

namespace {

// Exit status of a worker that found another generation owning one of its
// partitions (HANDOFF.md 6.4).
constexpr int kExitFenced = 5;

std::atomic<bool> g_stop{false};

void OnSignal(int) { g_stop.store(true); }

int RunWorker(const streamcombiner::io::WorkerConfig& cfg) {
  namespace io = streamcombiner::io;
  auto objects = io::MakeS3Store(cfg.bucket, cfg.aws_region, cfg.s3_endpoint);
  auto table = io::MakeDynamoPartitionTable(
      cfg.core.run_id, cfg.table, cfg.aws_region, cfg.dynamodb_endpoint);
  io::CheckpointStore checkpoints(objects.get(), table.get(), cfg.core.run_id,
                                  cfg.core.code_version);
  auto redis = io::MakeRedisSpendStore(cfg.redis_addr, cfg.core.run_id);
  io::Metrics metrics(cfg.metrics_addr);
  std::string worker_id = cfg.worker_id;
  if (worker_id.empty()) {
    char host[256] = {};
    gethostname(host, sizeof(host) - 1);
    worker_id = absl::StrCat(host, ":", getpid());
  }

  // Construction order matters for the callbacks: the source is created
  // last and destroyed first.
  std::atomic<io::KafkaSource*> source_ptr{nullptr};
  io::Router* router_ptr = nullptr;
  io::SpendApplier spend(redis.get(), cfg.redis_pending_cap,
                         [&source_ptr](int32_t p) {
                           if (auto* s = source_ptr.load()) s->Fenced(p);
                         });
  io::S3BatchSink sink(objects.get(), &checkpoints, &spend, cfg.core, &metrics);
  io::WriterPool writer(
      cfg.writer_threads, cfg.writer_queue_capacity, &sink,
      [&router_ptr](int32_t p) {
        if (router_ptr) router_ptr->Wake(p);
      },
      [&source_ptr](int32_t p) {
        if (auto* s = source_ptr.load()) s->Fenced(p);
      });
  io::Router router(cfg.shard_threads, &writer, &metrics);
  router_ptr = &router;
  io::KafkaSource source(cfg, &router, &writer, table.get(), &checkpoints,
                         &spend, &metrics);
  source_ptr.store(&source);
  if (absl::Status s = source.Start(); !s.ok()) {
    spdlog::critical("{}", s.ToString());
    return 1;
  }
  io::AdminServer admin(worker_id, &router, &source, &metrics);
  if (!cfg.admin_addr.empty()) {
    if (absl::Status s = admin.Start(cfg.admin_addr); !s.ok()) {
      spdlog::critical("{}", s.ToString());
      return 1;
    }
  }
  spdlog::info("worker {} started run_id={} code_version={}", worker_id,
               cfg.core.run_id, cfg.core.code_version);
  source.Run(g_stop);
  // Run() revoked and drained every partition, so no fence can be reported
  // after this; clearing the pointer guards the destruction order anyway.
  source_ptr.store(nullptr);
  spdlog::info(
      "worker stopped; fenced={} drained={} nondeterminism_detected={} "
      "redis_spend_gap={}",
      source.fenced(), source.drained(), sink.nondeterminism_detected(),
      spend.gap_total());
  admin.Shutdown();
  return source.fenced() ? kExitFenced : 0;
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
