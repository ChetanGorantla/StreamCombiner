#ifndef STREAMCOMBINER_JOINER_IO_CONFIG_H_
#define STREAMCOMBINER_JOINER_IO_CONFIG_H_

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "absl/status/statusor.h"
#include "core/types.h"

namespace streamcombiner::io {

// Worker settings (HANDOFF.md 3.4 and 5). Loaded from a JSON file; every key
// is optional and unknown keys are rejected so typos fail loudly.
struct WorkerConfig {
  Config core;  // run_id, output_version and code_version live here
  std::string brokers = "localhost:9092";
  std::string aws_region = "us-east-1";
  std::string s3_endpoint;        // empty = real AWS
  std::string dynamodb_endpoint;  // empty = real AWS
  std::string bucket = "streamcombiner";
  std::string table = "streamcombiner-partitions";
  int shard_threads = 4;
  int writer_threads = 2;
  // Per partition, per topic: pause the topic-partition above high water and
  // resume it at or below low water (HANDOFF.md 5.1).
  size_t input_queue_high_water = 50'000;
  size_t input_queue_low_water = 25'000;
  size_t writer_queue_capacity = 8;  // completed batches per partition
};

absl::StatusOr<WorkerConfig> ParseWorkerConfig(std::string_view json);
absl::StatusOr<WorkerConfig> LoadWorkerConfig(const std::string& path);

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_CONFIG_H_
