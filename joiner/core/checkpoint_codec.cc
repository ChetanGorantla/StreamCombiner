#include "core/checkpoint_codec.h"

#include <algorithm>
#include <cassert>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/strings/str_cat.h"
#include "core/watermark.h"

namespace streamcombiner {

namespace {

constexpr int kImp = TopicIndex(Topic::kImpressions);
constexpr int kClk = TopicIndex(Topic::kClicks);

int64_t FrontierToMs(int64_t frontier_bin, int64_t width_ms) {
  return frontier_bin == TimeBins<Id128>::kNoFrontier
             ? kMinTime
             : BinStartMs(frontier_bin, width_ms);
}

// Restore inserts only inside the window, so nothing is ever evicted.
void NoEviction(int64_t, const std::vector<Id128>&) { assert(false); }

int64_t FrontierFromMs(int64_t ms, int64_t width_ms) {
  return ms == kMinTime ? TimeBins<Id128>::kNoFrontier : BinIndex(ms, width_ms);
}

}  // namespace

Snapshot CheckpointCodec::EncodeSnapshot(const Shard& shard,
                                         const Batcher& batcher,
                                         std::string_view code_version) {
  assert(batcher.records_in_batch_ == 0);
  const int64_t bw = shard.cfg_.bin_width_ms;
  Snapshot s;
  s.set_partition(shard.partition_);
  s.set_batch_seq(batcher.batch_seq_);
  s.set_next_imp_offset(shard.next_offset_[kImp]);
  s.set_next_click_offset(shard.next_offset_[kClk]);
  s.set_max_imp_time(shard.max_imp_time_);
  s.set_max_click_time(shard.max_click_time_);
  s.set_imp_frontier(FrontierToMs(shard.imp_bins_.frontier_bin(), bw));
  s.set_click_frontier(FrontierToMs(shard.click_bins_.frontier_bin(), bw));

  std::vector<std::pair<Id128, StoredImpression>> imps(
      shard.impressions_.begin(), shard.impressions_.end());
  std::sort(imps.begin(), imps.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
  s.mutable_impressions()->Reserve(static_cast<int>(imps.size()));
  for (const auto& [id, imp] : imps) {
    ImpressionEntry* e = s.add_impressions();
    e->set_id(id.ToBytes());
    e->set_event_time_ms(imp.event_time_ms);
    e->set_campaign_id(imp.campaign_id);
    e->set_ad_id(imp.ad_id);
    e->set_cpc_micros(imp.cpc_micros);
    e->set_billed(imp.billed);
  }

  std::vector<std::pair<Id128, ParkedClick>> parked;
  parked.reserve(shard.parked_count_);
  for (const auto& [imp_id, clicks] : shard.parked_) {
    for (const ParkedClick& c : clicks) parked.emplace_back(imp_id, c);
  }
  std::sort(parked.begin(), parked.end(), [](const auto& a, const auto& b) {
    return a.second.offset < b.second.offset;
  });
  s.mutable_parked()->Reserve(static_cast<int>(parked.size()));
  for (const auto& [imp_id, c] : parked) {
    ParkedEntry* e = s.add_parked();
    e->set_impression_id(imp_id.ToBytes());
    e->set_click_id(c.click_id.ToBytes());
    e->set_event_time_ms(c.event_time_ms);
    e->set_offset(c.offset);
  }

  s.set_code_version(std::string(code_version));
  s.set_schema_version(std::string(kCheckpointSchemaVersion));
  s.set_cover_start_imp_offset(batcher.cover_start_[kImp]);
  s.set_cover_start_click_offset(batcher.cover_start_[kClk]);
  s.set_pending_in_impressions(batcher.pending_.in_impressions);
  s.set_pending_in_clicks(batcher.pending_.in_clicks);
  s.set_pending_in_heartbeats(batcher.pending_.in_heartbeats);
  s.set_pending_in_quarantined(batcher.pending_.in_quarantined);
  return s;
}

absl::Status CheckpointCodec::DecodeSnapshot(const Snapshot& s, Shard* shard,
                                             Batcher* batcher) {
  if (s.schema_version() != kCheckpointSchemaVersion) {
    return absl::FailedPreconditionError(absl::StrCat(
        "unsupported checkpoint schema_version '", s.schema_version(), "'"));
  }
  if (s.partition() != shard->partition_ ||
      s.partition() != batcher->partition_) {
    return absl::InvalidArgumentError(
        absl::StrCat("snapshot is for partition ", s.partition(),
                     ", restoring partition ", shard->partition_));
  }
  if (shard->next_offset_[kImp] != 0 || shard->next_offset_[kClk] != 0 ||
      !shard->impressions_.empty() || !shard->parked_.empty() ||
      batcher->batch_seq_ != 0) {
    return absl::FailedPreconditionError("restore target is not fresh");
  }
  if (s.next_imp_offset() < 0 || s.next_click_offset() < 0 ||
      s.batch_seq() < 0 || s.cover_start_imp_offset() < 0 ||
      s.cover_start_click_offset() < 0 ||
      s.cover_start_imp_offset() > s.next_imp_offset() ||
      s.cover_start_click_offset() > s.next_click_offset()) {
    return absl::InvalidArgumentError("snapshot offsets are inconsistent");
  }

  const int64_t bw = shard->cfg_.bin_width_ms;
  shard->next_offset_ = {s.next_imp_offset(), s.next_click_offset()};
  shard->max_imp_time_ = s.max_imp_time();
  shard->max_click_time_ = s.max_click_time();
  // Frontiers first, so an entry outside the restored window is caught. Both
  // rings are initialized together, by the first non-quarantined record.
  if ((s.imp_frontier() == kMinTime) != (s.click_frontier() == kMinTime)) {
    return absl::InvalidArgumentError("only one frontier is set");
  }
  shard->imp_bins_.set_frontier_bin(FrontierFromMs(s.imp_frontier(), bw));
  shard->click_bins_.set_frontier_bin(FrontierFromMs(s.click_frontier(), bw));
  const auto in_window = [bw](const TimeBins<Id128>& bins, int64_t t) {
    return bins.InWindow(BinIndex(t, bw));
  };

  shard->impressions_.reserve(static_cast<size_t>(s.impressions_size()));
  for (const ImpressionEntry& e : s.impressions()) {
    const std::optional<Id128> id = Id128::FromBytes(e.id());
    if (!id) return absl::InvalidArgumentError("impression id is not 16 bytes");
    const bool inserted =
        shard->impressions_
            .emplace(*id,
                     StoredImpression{e.event_time_ms(), e.campaign_id(),
                                      e.ad_id(), e.cpc_micros(), e.billed()})
            .second;
    if (!inserted) {
      return absl::InvalidArgumentError(
          absl::StrCat("duplicate impression ", id->Hex()));
    }
    if (!in_window(shard->imp_bins_, e.event_time_ms())) {
      return absl::InvalidArgumentError(absl::StrCat(
          "impression ", id->Hex(), " is outside the restored ring"));
    }
    shard->imp_bins_.Insert(e.event_time_ms(), *id, NoEviction);
  }

  // Re-park in click-offset order: the order clicks were originally parked.
  std::vector<const ParkedEntry*> parked;
  parked.reserve(static_cast<size_t>(s.parked_size()));
  for (const ParkedEntry& e : s.parked()) parked.push_back(&e);
  std::sort(parked.begin(), parked.end(),
            [](const ParkedEntry* a, const ParkedEntry* b) {
              return a->offset() < b->offset();
            });
  for (const ParkedEntry* e : parked) {
    const std::optional<Id128> imp_id = Id128::FromBytes(e->impression_id());
    const std::optional<Id128> click_id = Id128::FromBytes(e->click_id());
    if (!imp_id || !click_id) {
      return absl::InvalidArgumentError("parked id is not 16 bytes");
    }
    shard->parked_[*imp_id].push_back(
        ParkedClick{*click_id, e->event_time_ms(), e->offset()});
    ++shard->parked_count_;
    if (!in_window(shard->click_bins_, e->event_time_ms())) {
      return absl::InvalidArgumentError(absl::StrCat(
          "parked click ", click_id->Hex(), " is outside the restored ring"));
    }
    shard->click_bins_.Insert(e->event_time_ms(), *imp_id, NoEviction);
  }

  batcher->batch_seq_ = s.batch_seq();
  batcher->start_ = {s.next_imp_offset(), s.next_click_offset()};
  batcher->cover_start_ = {s.cover_start_imp_offset(),
                           s.cover_start_click_offset()};
  batcher->pending_ = BatchCounts{};
  batcher->pending_.in_impressions = s.pending_in_impressions();
  batcher->pending_.in_clicks = s.pending_in_clicks();
  batcher->pending_.in_heartbeats = s.pending_in_heartbeats();
  batcher->pending_.in_quarantined = s.pending_in_quarantined();
  return absl::OkStatus();
}

}  // namespace streamcombiner
