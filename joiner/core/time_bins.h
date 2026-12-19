#ifndef STREAMCOMBINER_JOINER_CORE_TIME_BINS_H_
#define STREAMCOMBINER_JOINER_CORE_TIME_BINS_H_

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>
#include <vector>

#include "core/types.h"
#include "core/watermark.h"

namespace streamcombiner {

// Initial ring size: ceil((W + L + future_clamp + 2 * bin_width) / bin_width)
// (HANDOFF.md 4.5).
size_t InitialBinSlots(const Config& cfg);

// A ring of fixed-width event-time bins, each a std::vector<T> that is
// clear()ed and reused, so memory stays allocated (DESIGN.md D8). Expired data
// is dropped one whole bin at a time; there are no scans and no heaps.
//
// The live range [oldest_bin, newest_bin] occupies distinct ring slots
// (slot = bin mod capacity). Every slot outside the live range is empty.
//
// `frontier` is the oldest bin that may still accept inserts. It only moves
// forward. Insert() into a bin older than the frontier returns false.
//
// Deviation (docs/DECISIONS.md D-011): HANDOFF.md asserts when an insert would
// exceed capacity. Here the ring doubles instead, because an event-time gap
// longer than the ring span (e.g. a producer outage, then resumption) is a
// legitimate input, and an assert would crash on every replay of that input.
// Growth never changes which bins exist or their order, only their slots.
template <typename T>
class TimeBins {
 public:
  static constexpr int64_t kNoFrontier = std::numeric_limits<int64_t>::min();

  TimeBins(int64_t bin_width_ms, size_t initial_slots)
      : width_(bin_width_ms), slots_(std::max<size_t>(initial_slots, 1)) {
    assert(bin_width_ms > 0);
  }

  int64_t bin_width_ms() const { return width_; }
  size_t capacity() const { return slots_.size(); }
  bool empty() const { return !has_range_; }
  size_t size() const { return size_; }  // total entries across bins

  int64_t frontier_bin() const { return frontier_; }
  // Restore only: set before re-inserting entries.
  void set_frontier_bin(int64_t bin) { frontier_ = bin; }

  // Oldest/newest bin of the live range. Precondition: !empty().
  int64_t oldest_bin() const { return lo_; }
  int64_t newest_bin() const { return hi_; }

  // End time of the oldest live bin, or kMaxTime when empty (nothing to evict).
  int64_t OldestEndMs() const {
    return has_range_ ? BinEndMs(lo_, width_) : kMaxTime;
  }

  const std::vector<T>& Oldest() const { return slots_[Slot(lo_)]; }

  // Contents of `bin`, or an empty vector if it is outside the live range.
  const std::vector<T>& Bin(int64_t bin) const {
    static const std::vector<T> kEmpty;
    if (!has_range_ || bin < lo_ || bin > hi_) return kEmpty;
    return slots_[Slot(bin)];
  }

  bool Insert(int64_t time_ms, const T& value) {
    const int64_t bin = BinIndex(time_ms, width_);
    if (bin < frontier_) return false;
    if (!has_range_) {
      lo_ = hi_ = bin;
      has_range_ = true;
    } else if (bin < lo_) {
      EnsureSpan(Span(bin, hi_));
      lo_ = bin;
    } else if (bin > hi_) {
      EnsureSpan(Span(lo_, bin));
      hi_ = bin;
    }
    slots_[Slot(bin)].push_back(value);
    ++size_;
    return true;
  }

  // Clears the oldest bin and advances the frontier past it.
  // Precondition: !empty().
  void PopOldest() {
    std::vector<T>& slot = slots_[Slot(lo_)];
    size_ -= slot.size();
    slot.clear();  // keeps capacity
    frontier_ = std::max(frontier_, lo_ + 1);
    if (lo_ == hi_) {
      has_range_ = false;
    } else {
      ++lo_;
    }
  }

  // Calls on_bin(bin, contents) for every live bin older than first_live_bin,
  // oldest first, popping each. Then moves the frontier to at least
  // first_live_bin, even if no bins existed, so the frontier is a function of
  // the watermark alone and not of which bins happened to hold data.
  template <typename F>
  void EvictBefore(int64_t first_live_bin, F&& on_bin) {
    if (first_live_bin == kAllBinsLive) return;
    while (has_range_ && lo_ < first_live_bin) {
      const std::vector<T>& contents = slots_[Slot(lo_)];
      if (!contents.empty()) on_bin(lo_, contents);
      PopOldest();
    }
    frontier_ = std::max(frontier_, first_live_bin);
  }

 private:
  // Number of bins in [a, b], computed without signed overflow.
  static uint64_t Span(int64_t a, int64_t b) {
    return static_cast<uint64_t>(b) - static_cast<uint64_t>(a) + 1;
  }

  size_t Slot(int64_t bin) const {
    const int64_t cap = static_cast<int64_t>(slots_.size());
    int64_t m = bin % cap;
    if (m < 0) m += cap;
    return static_cast<size_t>(m);
  }

  void EnsureSpan(uint64_t span) {
    if (span <= slots_.size()) return;
    size_t new_cap = slots_.size();
    while (new_cap < span) {
      assert(new_cap <= std::numeric_limits<size_t>::max() / 2);
      new_cap *= 2;
    }
    std::vector<std::vector<T>> grown(new_cap);
    const int64_t cap = static_cast<int64_t>(new_cap);
    for (int64_t b = lo_;; ++b) {
      int64_t m = b % cap;
      if (m < 0) m += cap;
      grown[static_cast<size_t>(m)].swap(slots_[Slot(b)]);
      if (b == hi_) break;
    }
    slots_.swap(grown);
  }

  int64_t width_;
  std::vector<std::vector<T>> slots_;
  bool has_range_ = false;
  int64_t lo_ = 0;
  int64_t hi_ = 0;
  int64_t frontier_ = kNoFrontier;
  size_t size_ = 0;
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_TIME_BINS_H_
