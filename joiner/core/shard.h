#ifndef STREAMCOMBINER_JOINER_CORE_SHARD_H_
#define STREAMCOMBINER_JOINER_CORE_SHARD_H_

#include <array>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"
#include "core/ids.h"
#include "core/merger.h"
#include "core/time_bins.h"
#include "core/types.h"
#include "core/watermark.h"

namespace streamcombiner {

// Metrics only. Never part of output or checkpoints.
struct ShardStats {
  int64_t dup_impressions = 0;
  int64_t quarantined_dropped = 0;     // quarantined impressions + heartbeats
  int64_t impressions_not_stored = 0;  // bin already expired on arrival
  int64_t mismatched_topic = 0;        // impression on clicks topic or reverse
  int64_t clicks_below_frontier = 0;   // older than the click ring: unjoined
};

// The per-partition join state machine (HANDOFF.md 4.1, 4.3-4.5).
// Process() is a pure function of (state, record) -> (state', out records):
// no I/O, no clocks, no RNG, and no iteration over hash maps on any
// path that produces output.
class Shard {
 public:
  Shard(int32_t partition, const Config& cfg);

  // Processes one merged record, appending its output records (in order).
  // Every consumed click yields exactly one output record, either now or
  // later (when its impression arrives or its bin expires).
  void Process(const MergedRecord& m, std::vector<OutRecord>* out);

  int32_t partition() const { return partition_; }
  int64_t next_offset(Topic t) const { return next_offset_[TopicIndex(t)]; }
  int64_t max_imp_time() const { return max_imp_time_; }
  int64_t max_click_time() const { return max_click_time_; }
  int64_t imp_wm() const {
    return Watermark(max_imp_time_, cfg_.allowed_lateness_ms);
  }
  int64_t click_wm() const {
    return Watermark(max_click_time_, cfg_.allowed_lateness_ms);
  }
  // Larger of the two max times; drives the T batch-cut rule (HANDOFF 4.6).
  int64_t max_event_time_seen() const {
    return max_imp_time_ > max_click_time_ ? max_imp_time_ : max_click_time_;
  }
  size_t impressions_stored() const { return impressions_.size(); }
  size_t parked_clicks() const { return parked_count_; }
  const ShardStats& stats() const { return stats_; }

  // Heap bytes held by the join state: hash tables (slots plus one control
  // byte each), bins, and the change log. For benchmarks and sizing.
  size_t StateBytes() const;

  // Forgets the changes recorded for the next delta. Called when a
  // checkpoint (snapshot or delta) is taken.
  void ClearCheckpointChanges();

 private:
  friend class CheckpointCodec;

  struct ClickInfo {
    Id128 click_id;
    Id128 impression_id;
    int64_t time_ms;
    int64_t offset;
  };
  struct Expiring {
    Id128 impression_id;
    ParkedClick click;
  };
  // What changed since the last checkpoint (HANDOFF.md 4.8), recorded as
  // keys: a delta reads each entry's current value when it is taken. Kept
  // in event order; evictions need no record (the frontiers say them).
  struct Unparked {
    int64_t offset;
    int64_t event_time_ms;
  };
  struct Changes {
    std::vector<Id128> inserted;  // impressions stored
    std::vector<Id128> billed;    // stored impressions billed by a click
    std::vector<std::pair<Id128, int64_t>> parked;  // (impression, offset)
    std::vector<Unparked> unparked;                 // parked clicks joined
  };

  void ProcessImpression(const InRecord& r, std::vector<OutRecord>* out);
  void ProcessClick(const InRecord& r, std::vector<OutRecord>* out);
  OutRecord Join(const ClickInfo& c, StoredImpression& imp) const;
  OutRecord NoImpression(Status s, const ClickInfo& c) const;
  void EraseImpressions(const std::vector<Id128>& ids);
  void Evict(std::vector<OutRecord>* out);
  void ExpireClickBin(int64_t bin, const std::vector<Id128>& imp_ids,
                      std::vector<OutRecord>* out);

  int32_t partition_;
  Config cfg_;

  absl::flat_hash_map<Id128, StoredImpression> impressions_;
  TimeBins<Id128> imp_bins_;  // impression ids, by impression event time
  absl::flat_hash_map<Id128, absl::InlinedVector<ParkedClick, 2>> parked_;
  TimeBins<Id128> click_bins_;  // impression ids, by parked click event time
  int64_t max_imp_time_ = kMinTime;
  int64_t max_click_time_ = kMinTime;
  std::array<int64_t, kNumTopics> next_offset_ = {0, 0};

  size_t parked_count_ = 0;
  Changes changes_;
  std::vector<Expiring> expiring_;  // scratch for ExpireClickBin
  ShardStats stats_;
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_SHARD_H_
