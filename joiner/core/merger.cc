#include "core/merger.h"

#include <optional>
#include <utility>

#include "core/watermark.h"

namespace streamcombiner {

bool IsQuarantined(const InRecord& r, int64_t future_clamp_ms,
                   int64_t past_clamp_ms) {
  return r.event_time_ms > SatAdd(r.broker_time_ms, future_clamp_ms) ||
         r.event_time_ms < SatSub(r.broker_time_ms, past_clamp_ms);
}

void Merger::Push(const InRecord& r) {
  buf_[TopicIndex(r.topic)].push_back(
      MergedRecord{r, IsQuarantined(r, future_clamp_, past_clamp_)});
}

std::optional<MergedRecord> Merger::Take(int topic) {
  MergedRecord m = std::move(buf_[topic].front());
  buf_[topic].pop_front();
  return m;
}

std::optional<MergedRecord> Merger::Next() {
  constexpr int kImp = TopicIndex(Topic::kImpressions);
  constexpr int kClk = TopicIndex(Topic::kClicks);
  const bool has_imp = !buf_[kImp].empty();
  const bool has_clk = !buf_[kClk].empty();
  if (has_imp && has_clk) {
    // Ties go to the impression.
    return Key(buf_[kImp].front()) <= Key(buf_[kClk].front()) ? Take(kImp)
                                                              : Take(kClk);
  }
  // One side is empty: wait, unless that side has ended (tests only).
  if (has_imp && eof_[kClk]) return Take(kImp);
  if (has_clk && eof_[kImp]) return Take(kClk);
  return std::nullopt;
}

}  // namespace streamcombiner
