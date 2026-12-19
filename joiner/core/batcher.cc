#include "core/batcher.h"

#include <cstdint>
#include <string>
#include <utility>

#include "core/watermark.h"

namespace streamcombiner {

namespace {
constexpr int64_t kMsPerDay = 86'400'000;
}  // namespace

int32_t UtcDay(int64_t time_ms) {
  return static_cast<int32_t>(FloorDiv(time_ms, kMsPerDay));
}

// Howard Hinnant's civil_from_days. Pure integer arithmetic.
std::string UtcDateString(int32_t utc_day) {
  int64_t z = static_cast<int64_t>(utc_day) + 719468;
  const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  const int64_t doe = z - era * 146097;
  const int64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  int64_t y = yoe + era * 400;
  const int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  const int64_t mp = (5 * doy + 2) / 153;
  const int64_t d = doy - (153 * mp + 2) / 5 + 1;
  const int64_t m = mp < 10 ? mp + 3 : mp - 9;
  if (m <= 2) ++y;

  std::string s;
  auto append_padded = [&s](int64_t v, int width) {
    std::string digits = std::to_string(v < 0 ? -v : v);
    if (v < 0) s.push_back('-');
    for (int i = static_cast<int>(digits.size()); i < width; ++i) {
      s.push_back('0');
    }
    s += digits;
  };
  append_padded(y, 4);
  s.push_back('-');
  append_padded(m, 2);
  s.push_back('-');
  append_padded(d, 2);
  return s;
}

Batcher::Batcher(int32_t partition, const Config& cfg)
    : partition_(partition),
      max_records_(cfg.batch_max_records),
      max_span_ms_(cfg.batch_max_event_span_ms) {}

void Batcher::Add(const MergedRecord& m, const std::vector<OutRecord>& outs,
                  int64_t max_event_time_seen) {
  ++records_in_batch_;
  const InRecord& r = m.rec;
  if (m.quarantined) ++pending_.in_quarantined;
  // Kind counts follow the shard: a kind on the wrong topic is dropped there
  // and is not counted here (it produces no output either).
  if (r.kind == Kind::kHeartbeat) {
    ++pending_.in_heartbeats;
  } else if (r.kind == Kind::kImpression && r.topic == Topic::kImpressions) {
    ++pending_.in_impressions;
  } else if (r.kind == Kind::kClick && r.topic == Topic::kClicks) {
    ++pending_.in_clicks;
  }

  for (const OutRecord& o : outs) {
    switch (o.status) {
      case Status::kBillable:
        ++pending_.billable;
        spend_[{UtcDay(o.click_time_ms), o.campaign_id}] += o.cost_micros;
        break;
      case Status::kNonBillableRepeat:
        ++pending_.non_billable;
        break;
      case Status::kUnjoined:
        ++pending_.unjoined;
        break;
      case Status::kInvalidOutsideWindow:
      case Status::kInvalidBeforeImpression:
        ++pending_.invalid;
        break;
      case Status::kQuarantinedTimestamp:
        ++pending_.quarantined;
        break;
    }
    records_.push_back(o);
  }

  // The T rule measures from the batch's first defined max_event_time_seen:
  // the value after its first record, or after the first record that made it
  // defined if the partition had no data yet (docs/DECISIONS.md D-012).
  last_max_seen_ = max_event_time_seen;
  if (!anchored_ && max_event_time_seen != kMinTime) {
    anchored_ = true;
    anchor_ = max_event_time_seen;
  }
}

bool Batcher::ShouldCut() const {
  if (records_in_batch_ >= max_records_) return true;
  return anchored_ && SatSub(last_max_seen_, anchor_) >= max_span_ms_;
}

Batch Batcher::Cut(const std::array<int64_t, kNumTopics>& next_offsets,
                   int64_t parked_clicks) {
  Batch b;
  b.partition = partition_;
  b.batch_seq = batch_seq_;
  b.start_offsets = start_;
  b.end_offsets = next_offsets;
  b.cover_start = cover_start_;
  b.summary = pending_;
  b.pending_clicks = parked_clicks;
  b.records = std::move(records_);
  b.spend.reserve(spend_.size());
  for (const auto& [key, micros] : spend_) {
    b.spend.push_back(SpendEntry{key.first, key.second, micros});
  }

  if (b.has_file()) {
    cover_start_ = next_offsets;
    pending_ = BatchCounts{};
  }
  ++batch_seq_;
  start_ = next_offsets;
  records_ = {};
  spend_.clear();
  records_in_batch_ = 0;
  anchored_ = false;
  anchor_ = 0;
  last_max_seen_ = 0;
  return b;
}

}  // namespace streamcombiner
