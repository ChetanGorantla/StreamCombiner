#include "io/failpoints.h"

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <vector>

#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"
#include "spdlog/spdlog.h"

namespace streamcombiner::io {
namespace {

constexpr std::array<std::string_view, 5> kNames = {
    "mid_batch", "after_output_put", "after_redis", "after_ckpt_data",
    "after_ckpt_pointer"};

std::array<std::atomic<double>, kNames.size()>& Probabilities() {
  static std::array<std::atomic<double>, kNames.size()> p{};
  return p;
}

int IndexOf(std::string_view name) {
  for (size_t i = 0; i < kNames.size(); ++i) {
    if (kNames[i] == name) return static_cast<int>(i);
  }
  return -1;
}

double Uniform01() {
  thread_local std::mt19937_64 gen{std::random_device{}()};
  return std::uniform_real_distribution<double>(0.0, 1.0)(gen);
}

}  // namespace

absl::Status SetFailpoint(std::string_view name, double probability) {
  const int i = IndexOf(name);
  if (i < 0) {
    return absl::InvalidArgumentError(
        absl::StrCat("unknown failpoint '", name, "'"));
  }
  if (!(probability >= 0.0 && probability <= 1.0)) {
    return absl::InvalidArgumentError(
        absl::StrCat("failpoint probability out of range: ", probability));
  }
  Probabilities()[static_cast<size_t>(i)].store(probability,
                                                std::memory_order_relaxed);
  return absl::OkStatus();
}

absl::Status ConfigureFailpoints(std::string_view spec) {
  std::vector<std::pair<std::string, double>> parsed;
  for (std::string_view item : absl::StrSplit(spec, ',', absl::SkipEmpty())) {
    item = absl::StripAsciiWhitespace(item);
    const std::vector<std::string_view> kv = absl::StrSplit(item, ':');
    double p = 0;
    if (kv.size() != 2 || !absl::SimpleAtod(kv[1], &p)) {
      return absl::InvalidArgumentError(
          absl::StrCat("bad failpoint entry '", item, "'"));
    }
    if (IndexOf(kv[0]) < 0 || !(p >= 0.0 && p <= 1.0)) {
      return absl::InvalidArgumentError(
          absl::StrCat("bad failpoint entry '", item, "'"));
    }
    parsed.emplace_back(std::string(kv[0]), p);
  }
  for (const auto& [name, p] : parsed) {
    if (absl::Status s = SetFailpoint(name, p); !s.ok()) return s;
  }
  return absl::OkStatus();
}

void Failpoint(std::string_view name) {
  const int i = IndexOf(name);
  if (i < 0) return;
  const double p =
      Probabilities()[static_cast<size_t>(i)].load(std::memory_order_relaxed);
  if (p <= 0.0 || Uniform01() >= p) return;
  spdlog::default_logger()->flush();
  std::fprintf(stderr, "FAILPOINT fired: %.*s\n", static_cast<int>(name.size()),
               name.data());
  std::fflush(stderr);
  std::_Exit(137);
}

}  // namespace streamcombiner::io
