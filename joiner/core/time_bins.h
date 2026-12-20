#ifndef STREAMCOMBINER_JOINER_CORE_TIME_BINS_H_
#define STREAMCOMBINER_JOINER_CORE_TIME_BINS_H_

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

#include "core/types.h"
#include "core/watermark.h"

namespace streamcombiner {

// Ring size: ceil((W + L + future_clamp + 2 * bin_width) / bin_width)
// (HANDOFF.md 4.5). Fixed for the life of the shard.
size_t BinRingSlots(const Config& cfg);

// A fixed-size ring of event-time bins, each a std::vector<T> that is
// clear()ed and reused (DESIGN.md D8). Memory never depends on the event-time
// span of the data; a large gap costs only time, at most O(capacity).
//
// The ring covers the window [frontier, frontier + capacity) of bin indices;
// slot = bin mod capacity. The frontier only moves forward:
//  - Advance(target): evicts every non-empty bin below `target`, oldest first,
//    then sets frontier = target. If the target is more than one ring-length
//    ahead it evicts every live bin and jumps, so the cost is O(capacity),
//    never O(target - frontier).
//  - Insert() into a bin below the frontier returns false.
//  - Insert() into a bin at or past frontier + capacity first advances the
//    frontier so the bin fits (evicting what falls off the back), then
//    inserts (docs/DECISIONS.md D-019).
// The frontier is unset until InitFrontier() (the shard calls it with the
// first non-quarantined record).
template <typename T>
class TimeBins {
 public:
  static constexpr int64_t kNoFrontier = std::numeric_limits<int64_t>::min();

  TimeBins(int64_t bin_width_ms, size_t slots)
      : width_(bin_width_ms), slots_(std::max<size_t>(slots, 1)) {
    assert(bin_width_ms > 0);
  }

  int64_t bin_width_ms() const { return width_; }
  size_t capacity() const { return slots_.size(); }
  size_t size() const { return size_; }  // total entries across bins
  bool initialized() const { return frontier_ != kNoFrontier; }
  int64_t frontier_bin() const { return frontier_; }

  // Heap bytes held: the slot array and every slot's capacity (kept after
  // eviction, so this is the high-water mark per slot).
  size_t allocated_bytes() const {
    size_t n = slots_.capacity() * sizeof(std::vector<T>);
    for (const std::vector<T>& s : slots_) n += s.capacity() * sizeof(T);
    return n;
  }

  // Sets the frontier so the window ends at `newest_bin`, admitting records
  // up to one ring-length older. Precondition: !initialized().
  // The frontier never goes below the lowest bin whose start time is
  // representable, so it round-trips through checkpoints (stored in ms).
  void InitFrontier(int64_t newest_bin) {
    assert(!initialized());
    frontier_ =
        std::max(SatAdd(newest_bin, 1 - Cap()), FloorDiv(kMinTime, width_) + 1);
  }

  // Restore only: precondition: empty.
  void set_frontier_bin(int64_t bin) {
    assert(size_ == 0);
    frontier_ = bin;
  }

  // True if `bin` is inside the current window (insertable without
  // advancing).
  bool InWindow(int64_t bin) const {
    return initialized() && bin >= frontier_ &&
           static_cast<uint64_t>(bin) - static_cast<uint64_t>(frontier_) <
               slots_.size();
  }

  // Contents of `bin`, or an empty vector if it is outside the window.
  const std::vector<T>& Bin(int64_t bin) const {
    static const std::vector<T> kEmpty;
    if (!InWindow(bin)) return kEmpty;
    return slots_[Slot(bin)];
  }

  // Inserts `value` at `time_ms`. Returns false (and stores nothing) if the
  // bin is below the frontier. May first advance the frontier, calling
  // on_evict(bin, contents) for every non-empty evicted bin.
  // Precondition: initialized().
  template <typename F>
  bool Insert(int64_t time_ms, const T& value, F&& on_evict) {
    assert(initialized());
    const int64_t bin = BinIndex(time_ms, width_);
    if (bin < frontier_) return false;
    if (!InWindow(bin)) Advance(SatAdd(bin, 1 - Cap()), on_evict);
    slots_[Slot(bin)].push_back(value);
    ++size_;
    if (size_ == 1 || bin > newest_) newest_ = bin;
    return true;
  }

  // Evicts every bin below `target` (oldest first, non-empty ones reported
  // to on_evict(bin, contents)) and moves the frontier to `target`. No-op if
  // target <= frontier (kAllBinsLive always is) or before initialization.
  template <typename F>
  void Advance(int64_t target, F&& on_evict) {
    if (!initialized() || target <= frontier_) return;
    if (size_ > 0) {
      // Live data lies in [frontier, newest]; walk at most one ring-length.
      const int64_t last = std::min(target - 1, newest_);
      for (int64_t b = frontier_; b <= last && size_ > 0; ++b) {
        std::vector<T>& slot = slots_[Slot(b)];
        if (slot.empty()) continue;
        on_evict(b, static_cast<const std::vector<T>&>(slot));
        size_ -= slot.size();
        slot.clear();  // keeps capacity
      }
    }
    frontier_ = target;  // jump: O(capacity) regardless of distance
  }

 private:
  int64_t Cap() const { return static_cast<int64_t>(slots_.size()); }

  size_t Slot(int64_t bin) const {
    int64_t m = bin % Cap();
    if (m < 0) m += Cap();
    return static_cast<size_t>(m);
  }

  int64_t width_;
  std::vector<std::vector<T>> slots_;
  int64_t frontier_ = kNoFrontier;
  int64_t newest_ = 0;  // newest non-empty bin; valid when size_ > 0
  size_t size_ = 0;
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_TIME_BINS_H_
