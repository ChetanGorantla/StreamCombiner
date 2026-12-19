#ifndef STREAMCOMBINER_JOINER_IO_RETRY_H_
#define STREAMCOMBINER_JOINER_IO_RETRY_H_

#include <algorithm>
#include <chrono>
#include <string_view>
#include <thread>
#include <type_traits>

#include "absl/status/status.h"
#include "spdlog/spdlog.h"

namespace streamcombiner::io {

// Calls fn() until it returns something other than kUnavailable, sleeping
// with capped exponential backoff in between (HANDOFF.md 5.3: transient
// errors are retried forever, and backpressure builds upstream). The wall
// clock is used only for this delay, never for decisions (invariant 2).
template <typename Fn>
auto RetryTransient(std::string_view what, Fn fn) {
  auto delay = std::chrono::milliseconds(50);
  for (int attempt = 1;; ++attempt) {
    auto result = fn();
    const absl::Status& s = [&]() -> const absl::Status& {
      if constexpr (std::is_same_v<decltype(result), absl::Status>) {
        return result;
      } else {
        return result.status();
      }
    }();
    if (!absl::IsUnavailable(s)) return result;
    if (attempt == 1 || attempt % 20 == 0) {
      spdlog::warn("{}: transient error (attempt {}): {}", what, attempt,
                   s.ToString());
    }
    std::this_thread::sleep_for(delay);
    delay = std::min(delay * 2, std::chrono::milliseconds(5000));
  }
}

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_RETRY_H_
