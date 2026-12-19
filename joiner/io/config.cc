#include "io/config.h"

#include <fstream>
#include <set>
#include <sstream>

#include "absl/strings/str_cat.h"
#include "core/partition.h"
#include "nlohmann/json.hpp"

namespace streamcombiner::io {
namespace {

using Json = nlohmann::json;

absl::Status CheckKeys(const Json& j, const std::set<std::string>& allowed,
                       std::string_view where) {
  for (const auto& [k, v] : j.items()) {
    if (!allowed.contains(k)) {
      return absl::InvalidArgumentError(
          absl::StrCat("unknown config key '", where, k, "'"));
    }
  }
  return absl::OkStatus();
}

template <typename T>
void Get(const Json& j, const char* key, T* out) {
  if (j.contains(key)) *out = j.at(key).get<T>();
}

}  // namespace

absl::StatusOr<WorkerConfig> ParseWorkerConfig(std::string_view text) {
  WorkerConfig c;
  try {
    const Json j = Json::parse(text);
    if (absl::Status s = CheckKeys(j,
                                   {"run_id",
                                    "output_version",
                                    "code_version",
                                    "brokers",
                                    "aws_region",
                                    "s3_endpoint",
                                    "dynamodb_endpoint",
                                    "bucket",
                                    "table",
                                    "shard_threads",
                                    "writer_threads",
                                    "input_queue_high_water",
                                    "input_queue_low_water",
                                    "writer_queue_capacity",
                                    "redis_addr",
                                    "redis_pending_cap",
                                    "admin_addr",
                                    "metrics_addr",
                                    "worker_id",
                                    "drain_timeout_ms",
                                    "core"},
                                   "");
        !s.ok()) {
      return s;
    }
    Get(j, "run_id", &c.core.run_id);
    Get(j, "output_version", &c.core.output_version);
    Get(j, "code_version", &c.core.code_version);
    Get(j, "brokers", &c.brokers);
    Get(j, "aws_region", &c.aws_region);
    Get(j, "s3_endpoint", &c.s3_endpoint);
    Get(j, "dynamodb_endpoint", &c.dynamodb_endpoint);
    Get(j, "bucket", &c.bucket);
    Get(j, "table", &c.table);
    Get(j, "shard_threads", &c.shard_threads);
    Get(j, "writer_threads", &c.writer_threads);
    Get(j, "input_queue_high_water", &c.input_queue_high_water);
    Get(j, "input_queue_low_water", &c.input_queue_low_water);
    Get(j, "writer_queue_capacity", &c.writer_queue_capacity);
    Get(j, "redis_addr", &c.redis_addr);
    Get(j, "redis_pending_cap", &c.redis_pending_cap);
    Get(j, "admin_addr", &c.admin_addr);
    Get(j, "metrics_addr", &c.metrics_addr);
    Get(j, "worker_id", &c.worker_id);
    Get(j, "drain_timeout_ms", &c.drain_timeout_ms);
    if (j.contains("core")) {
      const Json& k = j.at("core");
      if (absl::Status s = CheckKeys(
              k,
              {"num_partitions", "click_window_ms", "allowed_lateness_ms",
               "grace_ms", "skew_tolerance_ms", "future_clamp_ms",
               "past_clamp_ms", "bin_width_ms", "batch_max_records",
               "batch_max_event_span_ms", "checkpoint_every_batches",
               "full_snapshot_every_checkpoints"},
              "core.");
          !s.ok()) {
        return s;
      }
      Get(k, "num_partitions", &c.core.num_partitions);
      Get(k, "click_window_ms", &c.core.click_window_ms);
      Get(k, "allowed_lateness_ms", &c.core.allowed_lateness_ms);
      Get(k, "grace_ms", &c.core.grace_ms);
      Get(k, "skew_tolerance_ms", &c.core.skew_tolerance_ms);
      Get(k, "future_clamp_ms", &c.core.future_clamp_ms);
      Get(k, "past_clamp_ms", &c.core.past_clamp_ms);
      Get(k, "bin_width_ms", &c.core.bin_width_ms);
      Get(k, "batch_max_records", &c.core.batch_max_records);
      Get(k, "batch_max_event_span_ms", &c.core.batch_max_event_span_ms);
      Get(k, "checkpoint_every_batches", &c.core.checkpoint_every_batches);
      Get(k, "full_snapshot_every_checkpoints",
          &c.core.full_snapshot_every_checkpoints);
    }
  } catch (const Json::exception& e) {
    return absl::InvalidArgumentError(absl::StrCat("config: ", e.what()));
  }
  if (absl::Status s = ValidateConfig(c.core); !s.ok()) return s;
  if (c.core.run_id.empty() || c.shard_threads <= 0 || c.writer_threads <= 0 ||
      c.writer_queue_capacity == 0 || c.redis_pending_cap == 0 ||
      c.drain_timeout_ms <= 0 ||
      c.input_queue_low_water >= c.input_queue_high_water) {
    return absl::InvalidArgumentError("invalid worker config");
  }
  return c;
}

absl::StatusOr<WorkerConfig> LoadWorkerConfig(const std::string& path) {
  std::ifstream in(path);
  if (!in) return absl::NotFoundError(absl::StrCat("cannot read ", path));
  std::stringstream ss;
  ss << in.rdbuf();
  return ParseWorkerConfig(ss.str());
}

}  // namespace streamcombiner::io
