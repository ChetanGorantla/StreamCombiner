#include "core/checkpoint_codec.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/btree_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/status/statusor.h"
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

int64_t FrontierFromMs(int64_t ms, int64_t width_ms) {
  return ms == kMinTime ? TimeBins<Id128>::kNoFrontier : BinIndex(ms, width_ms);
}

// Restore inserts only inside the window, so nothing is ever evicted.
void NoEviction(int64_t, const std::vector<Id128>&) { assert(false); }

// The scalar fields Snapshot and Delta share.
struct Scalars {
  int32_t partition = 0;
  int64_t batch_seq = 0;
  std::array<int64_t, kNumTopics> next = {0, 0};
  int64_t max_imp_time = kMinTime;
  int64_t max_click_time = kMinTime;
  int64_t imp_frontier = kMinTime;  // ms, kMinTime = unset
  int64_t click_frontier = kMinTime;
  std::array<int64_t, kNumTopics> cover_start = {0, 0};
  BatchCounts pending;
};

template <typename M>
Scalars ScalarsOf(const M& m) {
  Scalars s;
  s.partition = m.partition();
  s.batch_seq = m.batch_seq();
  s.next = {m.next_imp_offset(), m.next_click_offset()};
  s.max_imp_time = m.max_imp_time();
  s.max_click_time = m.max_click_time();
  s.imp_frontier = m.imp_frontier();
  s.click_frontier = m.click_frontier();
  s.cover_start = {m.cover_start_imp_offset(), m.cover_start_click_offset()};
  s.pending.in_impressions = m.pending_in_impressions();
  s.pending.in_clicks = m.pending_in_clicks();
  s.pending.in_heartbeats = m.pending_in_heartbeats();
  s.pending.in_quarantined = m.pending_in_quarantined();
  return s;
}

template <typename M>
void SetScalars(const Shard& shard, int64_t bw,
                const std::array<int64_t, kNumTopics>& next,
                int64_t imp_frontier_bin, int64_t click_frontier_bin,
                int64_t batch_seq, const std::array<int64_t, kNumTopics>& cover,
                const BatchCounts& pending, M* m) {
  m->set_partition(shard.partition());
  m->set_batch_seq(batch_seq);
  m->set_next_imp_offset(next[kImp]);
  m->set_next_click_offset(next[kClk]);
  m->set_max_imp_time(shard.max_imp_time());
  m->set_max_click_time(shard.max_click_time());
  m->set_imp_frontier(FrontierToMs(imp_frontier_bin, bw));
  m->set_click_frontier(FrontierToMs(click_frontier_bin, bw));
  m->set_cover_start_imp_offset(cover[kImp]);
  m->set_cover_start_click_offset(cover[kClk]);
  m->set_pending_in_impressions(pending.in_impressions);
  m->set_pending_in_clicks(pending.in_clicks);
  m->set_pending_in_heartbeats(pending.in_heartbeats);
  m->set_pending_in_quarantined(pending.in_quarantined);
}

void SetImpression(const Id128& id, const StoredImpression& imp,
                   ImpressionEntry* e) {
  e->set_id(id.ToBytes());
  e->set_event_time_ms(imp.event_time_ms);
  e->set_campaign_id(imp.campaign_id);
  e->set_ad_id(imp.ad_id);
  e->set_cpc_micros(imp.cpc_micros);
  e->set_billed(imp.billed);
}

void SetParked(const Id128& imp_id, const ParkedClick& c, ParkedEntry* e) {
  e->set_impression_id(imp_id.ToBytes());
  e->set_click_id(c.click_id.ToBytes());
  e->set_event_time_ms(c.event_time_ms);
  e->set_offset(c.offset);
}

absl::Status CheckOffsets(const Scalars& s) {
  for (int t : {kImp, kClk}) {
    if (s.next[t] < 0 || s.cover_start[t] < 0 || s.cover_start[t] > s.next[t]) {
      return absl::InvalidArgumentError("checkpoint offsets are inconsistent");
    }
  }
  if (s.batch_seq < 0) {
    return absl::InvalidArgumentError("checkpoint batch_seq is negative");
  }
  // Both rings are initialized together, by the first non-quarantined record.
  if ((s.imp_frontier == kMinTime) != (s.click_frontier == kMinTime)) {
    return absl::InvalidArgumentError("only one frontier is set");
  }
  return absl::OkStatus();
}

// A delta continues the state it applies to: same partition, a later
// boundary, offsets and frontiers that never move back.
absl::Status CheckContinues(const Scalars& prev, const Scalars& d) {
  if (d.partition != prev.partition) {
    return absl::InvalidArgumentError(absl::StrCat("delta is for partition ",
                                                   d.partition, ", restoring ",
                                                   prev.partition));
  }
  if (d.batch_seq <= prev.batch_seq) {
    return absl::InvalidArgumentError(
        absl::StrCat("delta at batch_seq ", d.batch_seq,
                     " does not follow batch_seq ", prev.batch_seq));
  }
  if (d.next[kImp] < prev.next[kImp] || d.next[kClk] < prev.next[kClk] ||
      d.imp_frontier < prev.imp_frontier ||
      d.click_frontier < prev.click_frontier ||
      d.max_imp_time < prev.max_imp_time ||
      d.max_click_time < prev.max_click_time) {
    return absl::InvalidArgumentError(absl::StrCat(
        "delta at batch_seq ", d.batch_seq, " moves state backwards"));
  }
  return CheckOffsets(d);
}

struct Parked {
  Id128 impression_id;
  ParkedClick click;
};

absl::StatusOr<Parked> ParseParked(const ParkedEntry& e) {
  const std::optional<Id128> imp_id = Id128::FromBytes(e.impression_id());
  const std::optional<Id128> click_id = Id128::FromBytes(e.click_id());
  if (!imp_id || !click_id) {
    return absl::InvalidArgumentError("parked id is not 16 bytes");
  }
  return Parked{*imp_id, ParkedClick{*click_id, e.event_time_ms(), e.offset()}};
}

}  // namespace

Snapshot CheckpointCodec::EncodeSnapshot(const Shard& shard,
                                         const Batcher& batcher,
                                         std::string_view code_version) {
  assert(batcher.records_in_batch_ == 0);
  Snapshot s;
  SetScalars(shard, shard.cfg_.bin_width_ms, shard.next_offset_,
             shard.imp_bins_.frontier_bin(), shard.click_bins_.frontier_bin(),
             batcher.batch_seq_, batcher.cover_start_, batcher.pending_, &s);

  std::vector<std::pair<Id128, StoredImpression>> imps(
      shard.impressions_.begin(), shard.impressions_.end());
  std::sort(imps.begin(), imps.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
  s.mutable_impressions()->Reserve(static_cast<int>(imps.size()));
  for (const auto& [id, imp] : imps)
    SetImpression(id, imp, s.add_impressions());

  std::vector<std::pair<Id128, ParkedClick>> parked;
  parked.reserve(shard.parked_count_);
  for (const auto& [imp_id, clicks] : shard.parked_) {
    for (const ParkedClick& c : clicks) parked.emplace_back(imp_id, c);
  }
  std::sort(parked.begin(), parked.end(), [](const auto& a, const auto& b) {
    return a.second.offset < b.second.offset;
  });
  s.mutable_parked()->Reserve(static_cast<int>(parked.size()));
  for (const auto& [imp_id, c] : parked) SetParked(imp_id, c, s.add_parked());

  s.set_code_version(std::string(code_version));
  s.set_schema_version(std::string(kCheckpointSchemaVersion));
  return s;
}

Delta CheckpointCodec::EncodeDelta(const Shard& shard, const Batcher& batcher,
                                   std::string_view code_version) {
  assert(batcher.records_in_batch_ == 0);
  const int64_t bw = shard.cfg_.bin_width_ms;
  const Shard::Changes& ch = shard.changes_;
  Delta d;
  SetScalars(shard, bw, shard.next_offset_, shard.imp_bins_.frontier_bin(),
             shard.click_bins_.frontier_bin(), batcher.batch_seq_,
             batcher.cover_start_, batcher.pending_, &d);

  // Inserted and still live, with their current billed flag. An id can be
  // listed twice (stored, evicted, stored again); its entry is written once.
  std::vector<Id128> inserted = ch.inserted;
  std::sort(inserted.begin(), inserted.end());
  inserted.erase(std::unique(inserted.begin(), inserted.end()), inserted.end());
  for (const Id128& id : inserted) {
    if (auto it = shard.impressions_.find(id); it != shard.impressions_.end()) {
      SetImpression(id, it->second, d.add_inserted());
    }
  }

  // Billed since, among impressions the previous checkpoint already had.
  std::vector<Id128> billed = ch.billed;
  std::sort(billed.begin(), billed.end());
  billed.erase(std::unique(billed.begin(), billed.end()), billed.end());
  for (const Id128& id : billed) {
    if (std::binary_search(inserted.begin(), inserted.end(), id)) continue;
    auto it = shard.impressions_.find(id);
    if (it == shard.impressions_.end()) continue;  // evicted since
    assert(it->second.billed);
    d.add_newly_billed(id.ToBytes());
  }

  // Parked since and still parked, in offset order.
  std::vector<std::pair<Id128, int64_t>> parked = ch.parked;
  std::sort(parked.begin(), parked.end(),
            [](const auto& a, const auto& b) { return a.second < b.second; });
  absl::flat_hash_set<int64_t> parked_since;
  parked_since.reserve(parked.size());
  for (const auto& [imp_id, offset] : parked) {
    parked_since.insert(offset);
    auto it = shard.parked_.find(imp_id);
    if (it == shard.parked_.end()) continue;
    for (const ParkedClick& c : it->second) {
      if (c.offset == offset) {
        SetParked(imp_id, c, d.add_parked_added());
        break;
      }
    }
  }

  // Joined since, among clicks the previous checkpoint had parked, whose bin
  // the click frontier has not passed (those are removed by the frontier).
  const int64_t click_frontier = shard.click_bins_.frontier_bin();
  std::vector<int64_t> removed;
  for (const Shard::Unparked& u : ch.unparked) {
    if (parked_since.contains(u.offset)) continue;
    if (BinIndex(u.event_time_ms, bw) < click_frontier) continue;
    removed.push_back(u.offset);
  }
  std::sort(removed.begin(), removed.end());
  for (int64_t offset : removed) d.add_parked_removed_offsets(offset);

  d.set_code_version(std::string(code_version));
  return d;
}

absl::Status CheckpointCodec::Restore(const Snapshot& s,
                                      absl::Span<const Delta> deltas,
                                      Shard* shard, Batcher* batcher) {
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
  Scalars cur = ScalarsOf(s);
  if (absl::Status st = CheckOffsets(cur); !st.ok()) return st;

  const int64_t bw = shard->cfg_.bin_width_ms;
  auto& imps = shard->impressions_;
  // Parked clicks by offset (unique per partition), so a delta can name
  // them and they re-park in the order they were parked.
  absl::btree_map<int64_t, Parked> parked;

  auto add_impression = [&](const ImpressionEntry& e) -> absl::Status {
    const std::optional<Id128> id = Id128::FromBytes(e.id());
    if (!id) return absl::InvalidArgumentError("impression id is not 16 bytes");
    if (cur.imp_frontier != kMinTime &&
        BinIndex(e.event_time_ms(), bw) < BinIndex(cur.imp_frontier, bw)) {
      return absl::InvalidArgumentError(
          absl::StrCat("impression ", id->Hex(), " is below its frontier"));
    }
    const bool inserted =
        imps.emplace(*id,
                     StoredImpression{e.event_time_ms(), e.campaign_id(),
                                      e.ad_id(), e.cpc_micros(), e.billed()})
            .second;
    if (!inserted) {
      return absl::InvalidArgumentError(
          absl::StrCat("duplicate impression ", id->Hex()));
    }
    return absl::OkStatus();
  };
  auto add_parked = [&](const ParkedEntry& e) -> absl::Status {
    absl::StatusOr<Parked> p = ParseParked(e);
    if (!p.ok()) return p.status();
    if (cur.click_frontier != kMinTime &&
        BinIndex(e.event_time_ms(), bw) < BinIndex(cur.click_frontier, bw)) {
      return absl::InvalidArgumentError(absl::StrCat(
          "parked click at offset ", e.offset(), " is below its frontier"));
    }
    if (!parked.emplace(e.offset(), *p).second) {
      return absl::InvalidArgumentError(
          absl::StrCat("two parked clicks at offset ", e.offset()));
    }
    return absl::OkStatus();
  };

  imps.reserve(static_cast<size_t>(s.impressions_size()));
  for (const ImpressionEntry& e : s.impressions()) {
    if (absl::Status st = add_impression(e); !st.ok()) return st;
  }
  for (const ParkedEntry& e : s.parked()) {
    if (absl::Status st = add_parked(e); !st.ok()) return st;
  }

  for (const Delta& d : deltas) {
    const Scalars next = ScalarsOf(d);
    if (absl::Status st = CheckContinues(cur, next); !st.ok()) return st;
    cur = next;
    // Evict what the new frontiers have passed.
    if (cur.imp_frontier != kMinTime) {
      const int64_t f = BinIndex(cur.imp_frontier, bw);
      absl::erase_if(imps, [f, bw](const auto& kv) {
        return BinIndex(kv.second.event_time_ms, bw) < f;
      });
    }
    if (cur.click_frontier != kMinTime) {
      const int64_t f = BinIndex(cur.click_frontier, bw);
      absl::erase_if(parked, [f, bw](const auto& kv) {
        return BinIndex(kv.second.click.event_time_ms, bw) < f;
      });
    }
    for (const ImpressionEntry& e : d.inserted()) {
      if (absl::Status st = add_impression(e); !st.ok()) return st;
    }
    for (const std::string& b : d.newly_billed()) {
      const std::optional<Id128> id = Id128::FromBytes(b);
      if (!id) return absl::InvalidArgumentError("billed id is not 16 bytes");
      auto it = imps.find(*id);
      if (it == imps.end() || it->second.billed) {
        return absl::InvalidArgumentError(absl::StrCat(
            "billed impression ", id->Hex(), " is missing or already billed"));
      }
      it->second.billed = true;
    }
    for (const ParkedEntry& e : d.parked_added()) {
      if (absl::Status st = add_parked(e); !st.ok()) return st;
    }
    for (int64_t offset : d.parked_removed_offsets()) {
      if (parked.erase(offset) != 1) {
        return absl::InvalidArgumentError(
            absl::StrCat("no parked click at offset ", offset, " to remove"));
      }
    }
  }

  // Materialize: scalars, then the bins from entry times.
  shard->next_offset_ = cur.next;
  shard->max_imp_time_ = cur.max_imp_time;
  shard->max_click_time_ = cur.max_click_time;
  shard->imp_bins_.set_frontier_bin(FrontierFromMs(cur.imp_frontier, bw));
  shard->click_bins_.set_frontier_bin(FrontierFromMs(cur.click_frontier, bw));
  const auto in_window = [bw](const TimeBins<Id128>& bins, int64_t t) {
    return bins.InWindow(BinIndex(t, bw));
  };
  // Bin contents only decide what eviction erases, never output order
  // (D-010), so the map's iteration order is fine here.
  for (const auto& [id, imp] : imps) {
    if (!in_window(shard->imp_bins_, imp.event_time_ms)) {
      return absl::InvalidArgumentError(absl::StrCat(
          "impression ", id.Hex(), " is outside the restored ring"));
    }
    shard->imp_bins_.Insert(imp.event_time_ms, id, NoEviction);
  }
  for (const auto& [offset, p] : parked) {  // offset order
    if (!in_window(shard->click_bins_, p.click.event_time_ms)) {
      return absl::InvalidArgumentError(absl::StrCat(
          "parked click at offset ", offset, " is outside the restored ring"));
    }
    shard->parked_[p.impression_id].push_back(p.click);
    ++shard->parked_count_;
    shard->click_bins_.Insert(p.click.event_time_ms, p.impression_id,
                              NoEviction);
  }

  batcher->batch_seq_ = cur.batch_seq;
  batcher->start_ = cur.next;
  batcher->cover_start_ = cur.cover_start;
  batcher->pending_ = cur.pending;
  return absl::OkStatus();
}

}  // namespace streamcombiner
