#include "core/time_bins.h"

#include <cstddef>
#include <cstdint>

#include "core/watermark.h"

namespace streamcombiner {

size_t InitialBinSlots(const Config& cfg) {
  const int64_t w = cfg.bin_width_ms;
  const int64_t span =
      SatAdd(SatAdd(SatAdd(cfg.click_window_ms, cfg.allowed_lateness_ms),
                    cfg.future_clamp_ms),
             SatAdd(w, w));
  const int64_t slots = span / w + (span % w != 0 ? 1 : 0);  // ceil
  return static_cast<size_t>(slots < 1 ? 1 : slots);
}

}  // namespace streamcombiner
