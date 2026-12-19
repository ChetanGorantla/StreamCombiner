#ifndef STREAMCOMBINER_JOINER_CORE_WATERMARK_H_
#define STREAMCOMBINER_JOINER_CORE_WATERMARK_H_

#include <cstdint>
#include <limits>

namespace streamcombiner {

// "No data yet" for max times and watermarks (HANDOFF.md 4.1).
inline constexpr int64_t kMinTime = std::numeric_limits<int64_t>::min();
inline constexpr int64_t kMaxTime = std::numeric_limits<int64_t>::max();

// Saturating arithmetic: event times come from producers and can be anything,
// so no time computation may overflow.
inline int64_t SatAdd(int64_t a, int64_t b) {
  int64_t r;
  if (__builtin_add_overflow(a, b, &r)) return b > 0 ? kMaxTime : kMinTime;
  return r;
}

inline int64_t SatSub(int64_t a, int64_t b) {
  int64_t r;
  if (__builtin_sub_overflow(a, b, &r)) return b < 0 ? kMaxTime : kMinTime;
  return r;
}

// Floor division for b > 0 (rounds toward negative infinity).
inline int64_t FloorDiv(int64_t a, int64_t b) {
  int64_t q = a / b;
  if ((a % b != 0) && (a < 0)) --q;
  return q;
}

// watermark = max_time - L, and stays kMinTime until data arrives.
inline int64_t Watermark(int64_t max_time, int64_t lateness_ms) {
  return SatSub(max_time, lateness_ms);
}

// ---- Time bins --------------------------------------------------------------
// Bin b covers event times [b * width, (b + 1) * width).

inline int64_t BinIndex(int64_t time_ms, int64_t width_ms) {
  return FloorDiv(time_ms, width_ms);
}

inline int64_t BinStartMs(int64_t bin, int64_t width_ms) {
  int64_t r;
  if (__builtin_mul_overflow(bin, width_ms, &r)) {
    return bin < 0 ? kMinTime : kMaxTime;
  }
  return r;
}

inline int64_t BinEndMs(int64_t bin, int64_t width_ms) {
  return SatAdd(BinStartMs(bin, width_ms), width_ms);
}

// Returned by FirstLiveBin when nothing has expired.
inline constexpr int64_t kAllBinsLive = std::numeric_limits<int64_t>::min();

// A bin is expired once bin_end + horizon <= watermark (HANDOFF.md 4.5, D8).
// Returns the oldest bin that is still live: every bin b >= the result
// satisfies bin_end(b) + horizon > watermark. Shard liveness checks and
// eviction both use this one function so they can never disagree.
inline int64_t FirstLiveBin(int64_t watermark, int64_t horizon_ms,
                            int64_t width_ms) {
  if (watermark == kMinTime) return kAllBinsLive;
  const int64_t x = SatSub(watermark, horizon_ms);
  // bin_end(b) <= x  <=>  b < floor(x / width). Near kMinTime nothing can be
  // expired; also keeps BinStartMs(result) free of overflow.
  if (x < kMinTime + width_ms) return kAllBinsLive;
  return FloorDiv(x, width_ms);
}

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_WATERMARK_H_
