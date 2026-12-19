#ifndef STREAMCOMBINER_JOINER_TESTS_TEST_UTIL_H_
#define STREAMCOMBINER_JOINER_TESTS_TEST_UTIL_H_

#include <array>
#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include "core/batcher.h"
#include "core/ids.h"
#include "core/merger.h"
#include "core/output_codec.h"
#include "core/shard.h"
#include "core/types.h"

namespace streamcombiner::testing {

// Broker time defaults to the event time (not quarantined).
inline constexpr int64_t kSameAsEvent = std::numeric_limits<int64_t>::min();

inline Id128 Id(uint64_t n) { return Id128{0, n}; }

// HANDOFF.md 3.4 defaults with the test click window (W = 600 s) and batching
// effectively disabled; tests that exercise batching set N/T themselves.
inline Config TestConfig() {
  Config c;
  c.click_window_ms = 600'000;
  c.batch_max_records = 1'000'000'000;
  c.batch_max_event_span_ms = 1'000'000'000'000;
  return c;
}

inline InRecord Imp(int64_t offset, Id128 id, int64_t t, int64_t campaign = 1,
                    int64_t cpc = 100, int64_t broker = kSameAsEvent) {
  InRecord r;
  r.topic = Topic::kImpressions;
  r.kind = Kind::kImpression;
  r.offset = offset;
  r.event_time_ms = t;
  r.broker_time_ms = broker == kSameAsEvent ? t : broker;
  r.impression_id = id;
  r.campaign_id = campaign;
  r.ad_id = campaign * 10;
  r.cpc_micros = cpc;
  return r;
}

inline InRecord Clk(int64_t offset, Id128 click, Id128 imp, int64_t t,
                    int64_t broker = kSameAsEvent) {
  InRecord r;
  r.topic = Topic::kClicks;
  r.kind = Kind::kClick;
  r.offset = offset;
  r.event_time_ms = t;
  r.broker_time_ms = broker == kSameAsEvent ? t : broker;
  r.click_id = click;
  r.impression_id = imp;
  return r;
}

inline InRecord Hb(Topic topic, int64_t offset, int64_t t,
                   int64_t broker = kSameAsEvent) {
  InRecord r;
  r.topic = topic;
  r.kind = Kind::kHeartbeat;
  r.offset = offset;
  r.event_time_ms = t;
  r.broker_time_ms = broker == kSameAsEvent ? t : broker;
  return r;
}

// Drives a Shard directly (no merger), applying the quarantine rule.
class ShardDriver {
 public:
  explicit ShardDriver(const Config& cfg = TestConfig(), int32_t partition = 0)
      : cfg_(cfg), shard_(partition, cfg) {}

  std::vector<OutRecord> Feed(const InRecord& r) {
    std::vector<OutRecord> out;
    shard_.Process(MergedRecord{r, IsQuarantined(r, cfg_.future_clamp_ms,
                                                 cfg_.past_clamp_ms)},
                   &out);
    return out;
  }

  Shard& shard() { return shard_; }

 private:
  Config cfg_;
  Shard shard_;
};

// A canonical, human-diffable rendering of a batch sequence: every batch
// (empty ones too) with its offsets and spend, plus the exact file bytes for
// file-producing batches. Two runs are equivalent iff these strings match.
inline std::string RenderBatches(const std::vector<Batch>& batches,
                                 const Config& cfg) {
  std::string s;
  for (const Batch& b : batches) {
    s += "batch " + std::to_string(b.batch_seq) + " p" +
         std::to_string(b.partition) +
         " start=" + std::to_string(b.start_offsets[0]) + "," +
         std::to_string(b.start_offsets[1]) +
         " end=" + std::to_string(b.end_offsets[0]) + "," +
         std::to_string(b.end_offsets[1]) + "\n";
    for (const SpendEntry& e : b.spend) {
      s += "  spend " + UtcDateString(e.utc_day) + " c" +
           std::to_string(e.campaign_id) + " " + std::to_string(e.micros) +
           "\n";
    }
    if (b.has_file()) {
      s += OutputObjectKey(cfg.run_id, cfg.output_version, b) + "\n";
      s += EncodeBatchFile(b);
    }
  }
  return s;
}

}  // namespace streamcombiner::testing

#endif  // STREAMCOMBINER_JOINER_TESTS_TEST_UTIL_H_
