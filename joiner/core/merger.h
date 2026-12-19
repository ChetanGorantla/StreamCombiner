#ifndef STREAMCOMBINER_JOINER_CORE_MERGER_H_
#define STREAMCOMBINER_JOINER_CORE_MERGER_H_

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>

#include "core/types.h"

namespace streamcombiner {

// quarantined = event_time > broker_time + future_clamp
//            || event_time < broker_time - past_clamp   (HANDOFF.md 4.2, D-020)
bool IsQuarantined(const InRecord& r, int64_t future_clamp_ms,
                   int64_t past_clamp_ms);

struct MergedRecord {
  InRecord rec;
  bool quarantined = false;
};

// Deterministic two-stream merge (HANDOFF.md 4.2, invariant 3). One FIFO per
// topic. Next() returns whichever head has the smaller key, impressions first
// on ties, where key = broker time if quarantined else event time. If either
// buffer is empty it returns nullopt (wait), unless that topic has been
// marked end-of-input (tests only). The merged order is therefore a pure
// function of the two per-topic record sequences, independent of how their
// delivery interleaves.
class Merger {
 public:
  Merger(int64_t future_clamp_ms, int64_t past_clamp_ms)
      : future_clamp_(future_clamp_ms), past_clamp_(past_clamp_ms) {}

  // Records of one topic must be pushed in offset order.
  void Push(const InRecord& r);
  void MarkEndOfInput(Topic t) { eof_[TopicIndex(t)] = true; }
  std::optional<MergedRecord> Next();

  size_t buffered(Topic t) const { return buf_[TopicIndex(t)].size(); }
  bool end_of_input(Topic t) const { return eof_[TopicIndex(t)]; }

 private:
  static int64_t Key(const MergedRecord& m) {
    return m.quarantined ? m.rec.broker_time_ms : m.rec.event_time_ms;
  }
  std::optional<MergedRecord> Take(int topic);

  int64_t future_clamp_;
  int64_t past_clamp_;
  std::array<std::deque<MergedRecord>, kNumTopics> buf_;
  std::array<bool, kNumTopics> eof_ = {false, false};
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_MERGER_H_
