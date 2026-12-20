#include "core/shard.h"

#include <algorithm>
#include <vector>

namespace streamcombiner {

Shard::Shard(int32_t partition, const Config& cfg)
    : partition_(partition),
      cfg_(cfg),
      imp_bins_(cfg.bin_width_ms, BinRingSlots(cfg)),
      click_bins_(cfg.bin_width_ms, BinRingSlots(cfg)) {}

void Shard::Process(const MergedRecord& m, std::vector<OutRecord>* out) {
  const InRecord& r = m.rec;
  if (!m.quarantined && !imp_bins_.initialized()) {
    // Both rings start with a window ending at the first trustworthy event
    // time, so no later record can make memory depend on time span (D-019).
    const int64_t bin = BinIndex(r.event_time_ms, cfg_.bin_width_ms);
    imp_bins_.InitFrontier(bin);
    click_bins_.InitFrontier(bin);
  }
  if (m.quarantined) {
    // Quarantined records never move max times (HANDOFF.md 4.3).
    if (r.kind == Kind::kClick && r.topic == Topic::kClicks) {
      out->push_back(NoImpression(
          Status::kQuarantinedTimestamp,
          ClickInfo{r.click_id, r.impression_id, r.event_time_ms, r.offset}));
    } else {
      ++stats_.quarantined_dropped;
    }
  } else {
    switch (r.kind) {
      case Kind::kHeartbeat: {
        int64_t& max_time =
            r.topic == Topic::kImpressions ? max_imp_time_ : max_click_time_;
        max_time = std::max(max_time, r.event_time_ms);
        break;
      }
      case Kind::kImpression:
        if (r.topic == Topic::kImpressions) {
          ProcessImpression(r, out);
        } else {
          ++stats_.mismatched_topic;
        }
        break;
      case Kind::kClick:
        if (r.topic == Topic::kClicks) {
          ProcessClick(r, out);
        } else {
          ++stats_.mismatched_topic;
        }
        break;
    }
  }
  next_offset_[TopicIndex(r.topic)] = r.offset + 1;
  Evict(out);
}

void Shard::ProcessImpression(const InRecord& r, std::vector<OutRecord>* out) {
  max_imp_time_ = std::max(max_imp_time_, r.event_time_ms);
  if (impressions_.contains(r.impression_id)) {
    ++stats_.dup_impressions;
    return;
  }
  StoredImpression imp{r.event_time_ms, r.campaign_id, r.ad_id, r.cpc_micros,
                       /*billed=*/false};

  // Resolve clicks that arrived first, in insertion (= click offset) order.
  // Their click_bins entries go stale; eviction tolerates that.
  if (auto it = parked_.find(r.impression_id); it != parked_.end()) {
    for (const ParkedClick& c : it->second) {
      out->push_back(Join(
          ClickInfo{c.click_id, r.impression_id, c.event_time_ms, c.offset},
          imp));
      changes_.unparked.push_back(Unparked{c.offset, c.event_time_ms});
    }
    parked_count_ -= it->second.size();
    parked_.erase(it);
  }

  // Store only if a future click could still be valid (step 4) and the bin
  // is not below the ring's frontier (D-019). Insert may first advance the
  // ring, evicting the oldest impressions.
  const int64_t bin = BinIndex(r.event_time_ms, cfg_.bin_width_ms);
  if (bin >=
          FirstLiveBin(click_wm(), cfg_.click_window_ms, cfg_.bin_width_ms) &&
      imp_bins_.Insert(r.event_time_ms, r.impression_id,
                       [this](int64_t, const std::vector<Id128>& ids) {
                         EraseImpressions(ids);
                       })) {
    impressions_.emplace(r.impression_id, imp);
    changes_.inserted.push_back(r.impression_id);
  } else {
    ++stats_.impressions_not_stored;
  }
}

void Shard::ProcessClick(const InRecord& r, std::vector<OutRecord>* out) {
  max_click_time_ = std::max(max_click_time_, r.event_time_ms);
  const ClickInfo c{r.click_id, r.impression_id, r.event_time_ms, r.offset};

  if (auto it = impressions_.find(r.impression_id); it != impressions_.end()) {
    out->push_back(Join(c, it->second));
    if (out->back().status == Status::kBillable) {
      changes_.billed.push_back(r.impression_id);
    }
    return;
  }
  if (SatAdd(r.event_time_ms, cfg_.grace_ms) <= imp_wm()) {
    // The impression would already have arrived.
    out->push_back(NoImpression(Status::kUnjoined, c));
    return;
  }
  // Park. Insert into the ring first: if that advances it, the clicks it
  // expires are emitted before this one is parked. A bin below the frontier
  // is older than the ring holds, so the click is unjoined now (D-019).
  if (!click_bins_.Insert(
          r.event_time_ms, r.impression_id,
          [this, out](int64_t bin, const std::vector<Id128>& imp_ids) {
            ExpireClickBin(bin, imp_ids, out);
          })) {
    ++stats_.clicks_below_frontier;
    out->push_back(NoImpression(Status::kUnjoined, c));
    return;
  }
  parked_[r.impression_id].push_back(
      ParkedClick{r.click_id, r.event_time_ms, r.offset});
  ++parked_count_;
  changes_.parked.emplace_back(r.impression_id, r.offset);
}

size_t Shard::StateBytes() const {
  size_t n = impressions_.capacity() *
             (sizeof(decltype(impressions_)::value_type) + 1);
  n += parked_.capacity() * (sizeof(decltype(parked_)::value_type) + 1);
  for (const auto& [imp_id, clicks] : parked_) {
    if (clicks.size() > 2) n += clicks.capacity() * sizeof(ParkedClick);
  }
  n += imp_bins_.allocated_bytes() + click_bins_.allocated_bytes();
  n += changes_.inserted.capacity() * sizeof(Id128) +
       changes_.billed.capacity() * sizeof(Id128) +
       changes_.parked.capacity() * sizeof(changes_.parked[0]) +
       changes_.unparked.capacity() * sizeof(Unparked);
  return n;
}

void Shard::ClearCheckpointChanges() {
  changes_.inserted.clear();
  changes_.billed.clear();
  changes_.parked.clear();
  changes_.unparked.clear();
}

OutRecord Shard::Join(const ClickInfo& c, StoredImpression& imp) const {
  const int64_t d = SatSub(c.time_ms, imp.event_time_ms);
  Status s;
  int64_t cost = 0;
  if (d > cfg_.click_window_ms) {
    s = Status::kInvalidOutsideWindow;
  } else if (d < -cfg_.skew_tolerance_ms) {
    s = Status::kInvalidBeforeImpression;
  } else if (imp.billed) {
    s = Status::kNonBillableRepeat;
  } else {
    imp.billed = true;
    s = Status::kBillable;
    cost = imp.cpc_micros;
  }
  return OutRecord{s,          c.click_id, c.impression_id, imp.campaign_id,
                   imp.ad_id,  cost,       c.time_ms,       imp.event_time_ms,
                   partition_, c.offset};
}

OutRecord Shard::NoImpression(Status s, const ClickInfo& c) const {
  OutRecord o;
  o.status = s;
  o.click_id = c.click_id;
  o.impression_id = c.impression_id;
  o.click_time_ms = c.time_ms;
  o.partition = partition_;
  o.click_offset = c.offset;
  return o;  // campaign, ad, cost and impression time stay 0
}

void Shard::EraseImpressions(const std::vector<Id128>& ids) {
  for (const Id128& id : ids) impressions_.erase(id);
}

void Shard::Evict(std::vector<OutRecord>* out) {
  const int64_t bw = cfg_.bin_width_ms;
  imp_bins_.Advance(FirstLiveBin(click_wm(), cfg_.click_window_ms, bw),
                    [this](int64_t, const std::vector<Id128>& ids) {
                      EraseImpressions(ids);
                    });
  click_bins_.Advance(
      FirstLiveBin(imp_wm(), cfg_.grace_ms, bw),
      [this, out](int64_t bin, const std::vector<Id128>& imp_ids) {
        ExpireClickBin(bin, imp_ids, out);
      });
}

// Emits every still-parked click whose event time falls in `bin` as
// kUnjoined, in click-offset order.
//
// Deviation (docs/DECISIONS.md D-010): HANDOFF.md 4.5 emits in bin order, then
// parked order. A live bin keeps stale ids (clicks that joined later), but a
// bin rebuilt from a checkpoint has none, and bin order then decides output
// order differently live and restored. Click offset order is the same in both,
// because parked clicks are a pure function of state.
void Shard::ExpireClickBin(int64_t bin, const std::vector<Id128>& imp_ids,
                           std::vector<OutRecord>* out) {
  const int64_t bw = cfg_.bin_width_ms;
  expiring_.clear();
  for (const Id128& imp_id : imp_ids) {
    auto it = parked_.find(imp_id);
    if (it == parked_.end()) continue;  // stale: already joined or expired
    auto& clicks = it->second;
    size_t keep = 0;
    for (size_t i = 0; i < clicks.size(); ++i) {
      if (BinIndex(clicks[i].event_time_ms, bw) == bin) {
        expiring_.push_back(Expiring{imp_id, clicks[i]});
      } else {
        clicks[keep++] = clicks[i];
      }
    }
    parked_count_ -= clicks.size() - keep;
    clicks.resize(keep);
    if (clicks.empty()) parked_.erase(it);
  }
  std::sort(expiring_.begin(), expiring_.end(),
            [](const Expiring& a, const Expiring& b) {
              return a.click.offset < b.click.offset;
            });
  for (const Expiring& e : expiring_) {
    out->push_back(NoImpression(
        Status::kUnjoined, ClickInfo{e.click.click_id, e.impression_id,
                                     e.click.event_time_ms, e.click.offset}));
  }
}

}  // namespace streamcombiner
