#ifndef STREAMCOMBINER_JOINER_CORE_BATCHER_H_
#define STREAMCOMBINER_JOINER_CORE_BATCHER_H_

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "absl/container/btree_map.h"
#include "checkpoint.pb.h"
#include "core/merger.h"
#include "core/types.h"

namespace streamcombiner {

// UTC day number (days since 1970-01-01) of an event time.
int32_t UtcDay(int64_t time_ms);
// "YYYY-MM-DD" for a UTC day number (proleptic Gregorian).
std::string UtcDateString(int32_t utc_day);

struct SpendEntry {
  int32_t utc_day = 0;  // UTC day of the click's event time, per DESIGN.md 2
  int64_t campaign_id = 0;
  int64_t micros = 0;
  friend bool operator==(const SpendEntry&, const SpendEntry&) = default;
};

// BATCH_SUMMARY counts. Input counts: every merged record counts under its
// kind (quarantined ones included), and quarantined records of any kind also
// count in in_quarantined. Status counts: quarantined = kQuarantinedTimestamp
// records, invalid = both kInvalid* statuses.
struct BatchCounts {
  int64_t in_impressions = 0;
  int64_t in_clicks = 0;
  int64_t in_heartbeats = 0;
  int64_t in_quarantined = 0;
  int64_t billable = 0;
  int64_t non_billable = 0;
  int64_t unjoined = 0;
  int64_t invalid = 0;
  int64_t quarantined = 0;
  friend bool operator==(const BatchCounts&, const BatchCounts&) = default;
};

// A checkpoint taken at a batch boundary (HANDOFF.md 4.8): a full snapshot,
// or a delta against the previous checkpoint taken by the same core.
struct Checkpoint {
  std::variant<Snapshot, Delta> data;

  bool is_snapshot() const { return std::holds_alternative<Snapshot>(data); }
  const Snapshot& snapshot() const { return std::get<Snapshot>(data); }
  const Delta& delta() const { return std::get<Delta>(data); }
  // The sequence number of the next batch.
  int64_t batch_seq() const {
    return is_snapshot() ? snapshot().batch_seq() : delta().batch_seq();
  }
};

// A cut batch (HANDOFF.md 4.6). Offsets are "next offset" values, so
// [start, end) is the input range of this batch and [cover_start, end) is the
// range its file's summary covers (it includes preceding empty batches).
struct Batch {
  int32_t partition = 0;
  int64_t batch_seq = 0;
  std::array<int64_t, kNumTopics> start_offsets = {0, 0};
  std::array<int64_t, kNumTopics> end_offsets = {0, 0};
  std::array<int64_t, kNumTopics> cover_start = {0, 0};
  std::vector<OutRecord> records;  // processing order
  std::vector<SpendEntry> spend;   // billable only; sorted by (day, campaign)
  BatchCounts summary;             // over [cover_start, end)
  // Clicks consumed but still parked at this cut: their output records come
  // in later files. Per partition, sum(in_clicks) over files through this one
  // = sum(output records) through this one + pending_clicks
  // (docs/DECISIONS.md D-036).
  int64_t pending_clicks = 0;
  // Present when this boundary is a checkpoint (batch_seq % K == K - 1).
  std::optional<Checkpoint> checkpoint;

  bool has_file() const { return !records.empty(); }
};

// Cuts merged input into batches by the N/T rule (HANDOFF.md 4.6, invariant
// 4). Cuts depend only on the merged record sequence, never on timers.
class Batcher {
 public:
  Batcher(int32_t partition, const Config& cfg);

  // Accounts for one processed record and its output records.
  // `max_event_time_seen` is the shard's value after processing it.
  void Add(const MergedRecord& m, const std::vector<OutRecord>& outs,
           int64_t max_event_time_seen);

  // True when the batch must be cut after the record just added.
  bool ShouldCut() const;

  // Closes the open batch. `next_offsets` are the shard's next offsets and
  // `parked_clicks` its parked click count.
  Batch Cut(const std::array<int64_t, kNumTopics>& next_offsets,
            int64_t parked_clicks);

  int64_t batch_seq() const { return batch_seq_; }
  int64_t records_in_batch() const { return records_in_batch_; }
  const std::array<int64_t, kNumTopics>& cover_start() const {
    return cover_start_;
  }
  // Counts accumulated since cover_start (carried across empty batches).
  const BatchCounts& pending() const { return pending_; }

 private:
  friend class CheckpointCodec;

  int32_t partition_;
  int64_t max_records_;
  int64_t max_span_ms_;

  int64_t batch_seq_ = 0;
  std::array<int64_t, kNumTopics> start_ = {0, 0};
  std::array<int64_t, kNumTopics> cover_start_ = {0, 0};
  BatchCounts pending_;

  // Open-batch accumulators. Never checkpointed: checkpoints are taken only
  // at boundaries, where these are empty.
  int64_t records_in_batch_ = 0;
  bool anchored_ = false;
  int64_t anchor_ = 0;  // see Add()
  int64_t last_max_seen_ = 0;
  std::vector<OutRecord> records_;
  absl::btree_map<std::pair<int32_t, int64_t>, int64_t> spend_;
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_BATCHER_H_
