#ifndef STREAMCOMBINER_JOINER_CORE_TYPES_H_
#define STREAMCOMBINER_JOINER_CORE_TYPES_H_

#include <cstdint>
#include <string>

#include "core/ids.h"

namespace streamcombiner {

// Join and batching configuration (HANDOFF.md 3.4). Worker-level settings
// (thread counts) live in the I/O layer.
struct Config {
  int32_t num_partitions = 16;
  int64_t click_window_ms = 3'600'000;      // W
  int64_t allowed_lateness_ms = 5'000;      // L: watermark = max_time - L
  int64_t grace_ms = 10'000;                // G
  int64_t skew_tolerance_ms = 5'000;        // S
  int64_t future_clamp_ms = 60'000;         // quarantine: event > broker + this
  int64_t past_clamp_ms = 604'800'000;      // quarantine: event < broker - this
  int64_t bin_width_ms = 1'000;             // TimeBins bin width
  int64_t batch_max_records = 5'000;        // N
  int64_t batch_max_event_span_ms = 2'000;  // T
  int64_t checkpoint_every_batches = 15;    // K
  int64_t full_snapshot_every_checkpoints = 10;
  std::string run_id = "dev";
  std::string output_version = "v2";
  std::string code_version = "dev";  // stamped into checkpoints
};

struct InRecord {
  enum class Topic : uint8_t { kImpressions = 0, kClicks = 1 };
  enum class Kind : uint8_t { kImpression, kClick, kHeartbeat };

  Topic topic = Topic::kImpressions;
  int64_t offset = 0;  // Kafka offset in its partition
  int64_t event_time_ms = 0;
  int64_t broker_time_ms = 0;  // LogAppendTime
  Kind kind = Kind::kHeartbeat;
  // Impression fields (impression_id is also the click's join key).
  Id128 impression_id;
  int64_t campaign_id = 0;
  int64_t ad_id = 0;
  int64_t cpc_micros = 0;
  // Click fields.
  Id128 click_id;
  int64_t impression_time_ms = 0;
};

using Topic = InRecord::Topic;
using Kind = InRecord::Kind;
inline constexpr int kNumTopics = 2;
inline constexpr int TopicIndex(Topic t) { return static_cast<int>(t); }

struct StoredImpression {  // 40 bytes; HANDOFF target <= 48
  int64_t event_time_ms = 0;
  int64_t campaign_id = 0;
  int64_t ad_id = 0;
  int64_t cpc_micros = 0;
  bool billed = false;
  friend bool operator==(const StoredImpression&,
                         const StoredImpression&) = default;
};

struct ParkedClick {
  Id128 click_id;
  int64_t event_time_ms = 0;
  int64_t offset = 0;
  friend bool operator==(const ParkedClick&, const ParkedClick&) = default;
};

enum class Status : uint8_t {
  kBillable,
  kNonBillableRepeat,
  kUnjoined,
  kInvalidOutsideWindow,
  kInvalidBeforeImpression,
  kQuarantinedTimestamp,  // event time outside either clamp
};

struct OutRecord {
  Status status = Status::kUnjoined;
  Id128 click_id;
  Id128 impression_id;
  int64_t campaign_id = 0;
  int64_t ad_id = 0;
  int64_t cost_micros = 0;  // non-zero only for kBillable
  int64_t click_time_ms = 0;
  int64_t impression_time_ms = 0;  // 0 if there is no impression
  int32_t partition = 0;
  int64_t click_offset = 0;
  friend bool operator==(const OutRecord&, const OutRecord&) = default;
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_TYPES_H_
