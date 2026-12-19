#include "core/time_bins.h"

#include <cstdint>
#include <utility>
#include <vector>

#include "gtest/gtest.h"

namespace streamcombiner {
namespace {

using Bins = TimeBins<int>;

std::vector<std::pair<int64_t, std::vector<int>>> EvictAll(Bins& b,
                                                           int64_t before) {
  std::vector<std::pair<int64_t, std::vector<int>>> seen;
  b.EvictBefore(before, [&](int64_t bin, const std::vector<int>& v) {
    seen.emplace_back(bin, v);
  });
  return seen;
}

TEST(TimeBinsTest, InitialSlotsFollowsSpec) {
  Config c;  // W=3,600,000 L=5,000 clamp=60,000 width=1,000
  EXPECT_EQ(InitialBinSlots(c), 3667u);
  c.bin_width_ms = 7;
  c.click_window_ms = 10;
  c.allowed_lateness_ms = 0;
  c.future_clamp_ms = 0;  // (10 + 14) / 7 = 3.43 -> 4
  EXPECT_EQ(InitialBinSlots(c), 4u);
}

TEST(TimeBinsTest, InsertGroupsByBinIncludingNegativeTimes) {
  Bins b(1000, 8);
  EXPECT_TRUE(b.empty());
  EXPECT_EQ(b.OldestEndMs(), kMaxTime);
  ASSERT_TRUE(b.Insert(1500, 1));
  ASSERT_TRUE(b.Insert(1999, 2));
  ASSERT_TRUE(b.Insert(2000, 3));
  ASSERT_TRUE(b.Insert(-1, 4));  // floor: bin -1
  EXPECT_EQ(b.size(), 4u);
  EXPECT_EQ(b.oldest_bin(), -1);
  EXPECT_EQ(b.newest_bin(), 2);
  EXPECT_EQ(b.Bin(1), (std::vector<int>{1, 2}));
  EXPECT_EQ(b.Bin(2), (std::vector<int>{3}));
  EXPECT_EQ(b.Bin(-1), (std::vector<int>{4}));
  EXPECT_TRUE(b.Bin(0).empty());
  EXPECT_EQ(b.OldestEndMs(), 0);
}

TEST(TimeBinsTest, EvictsOldestFirstAndSkipsEmptyBins) {
  Bins b(1000, 8);
  b.Insert(3100, 30);
  b.Insert(1100, 10);
  b.Insert(1200, 11);
  b.Insert(5000, 50);
  const auto seen = EvictAll(b, 4);  // bins 1 and 3; 2 is empty
  ASSERT_EQ(seen.size(), 2u);
  EXPECT_EQ(seen[0].first, 1);
  EXPECT_EQ(seen[0].second, (std::vector<int>{10, 11}));
  EXPECT_EQ(seen[1].first, 3);
  EXPECT_EQ(b.oldest_bin(), 4);  // first unexpired bin (empty slot)
  EXPECT_EQ(b.size(), 1u);
  EXPECT_EQ(b.frontier_bin(), 4);
}

TEST(TimeBinsTest, FrontierRejectsExpiredBinsAndAdvancesWithoutData) {
  Bins b(1000, 8);
  EXPECT_EQ(b.frontier_bin(), Bins::kNoFrontier);
  EXPECT_TRUE(EvictAll(b, 10).empty());  // empty: frontier still moves
  EXPECT_EQ(b.frontier_bin(), 10);
  EXPECT_FALSE(b.Insert(9999, 1));  // bin 9 < frontier
  EXPECT_TRUE(b.Insert(10000, 2));
  EvictAll(b, kAllBinsLive);  // "nothing expired" never moves it
  EXPECT_EQ(b.frontier_bin(), 10);
  EvictAll(b, 5);  // never moves backwards
  EXPECT_EQ(b.frontier_bin(), 10);
}

TEST(TimeBinsTest, LateInsertBelowOldestButAboveFrontier) {
  Bins b(1000, 8);
  EvictAll(b, 2);
  b.Insert(5000, 5);
  ASSERT_TRUE(b.Insert(2000, 2));  // extends the live range downward
  EXPECT_EQ(b.oldest_bin(), 2);
  const auto seen = EvictAll(b, 6);
  ASSERT_EQ(seen.size(), 2u);
  EXPECT_EQ(seen[0].first, 2);
  EXPECT_EQ(seen[1].first, 5);
}

TEST(TimeBinsTest, RingWrapsAroundAndReusesSlotMemory) {
  Bins b(1000, 4);
  for (int i = 0; i < 100; ++i) b.Insert(0, i);  // bin 0, slot 0
  const int* data_before = b.Bin(0).data();
  const size_t cap_before = b.Bin(0).capacity();
  EvictAll(b, 1);
  // Many trips around a 4-slot ring with a 3-bin live window.
  for (int64_t bin = 1; bin < 1000; ++bin) {
    ASSERT_TRUE(b.Insert(bin * 1000, static_cast<int>(bin)));
    if (bin >= 3) EvictAll(b, bin - 2);
  }
  EXPECT_EQ(b.capacity(), 4u);  // never grew
  EXPECT_EQ(b.Bin(997), (std::vector<int>{997}));
  EXPECT_EQ(b.Bin(999), (std::vector<int>{999}));
  // Bin 1000 maps to slot 0 again: same allocation, capacity retained.
  EvictAll(b, 1000);
  b.Insert(1'000'000, 1);
  EXPECT_EQ(b.Bin(1000).data(), data_before);
  EXPECT_GE(b.Bin(1000).capacity(), cap_before);
}

TEST(TimeBinsTest, GrowsInsteadOfAssertingOnLongGaps) {
  Bins b(1000, 4);
  b.Insert(0, 0);
  b.Insert(1000, 1);
  ASSERT_TRUE(b.Insert(10'000'000, 2));  // 10,001-bin span
  EXPECT_GE(b.capacity(), 10'001u);
  ASSERT_TRUE(b.Insert(-3000, 3));  // and downward
  EXPECT_EQ(b.Bin(0), (std::vector<int>{0}));
  EXPECT_EQ(b.Bin(1), (std::vector<int>{1}));
  EXPECT_EQ(b.Bin(10'000), (std::vector<int>{2}));
  const auto seen = EvictAll(b, 20'000);
  ASSERT_EQ(seen.size(), 4u);
  EXPECT_EQ(seen[0].first, -3);
  EXPECT_EQ(seen[3].first, 10'000);
  EXPECT_TRUE(b.empty());
}

TEST(TimeBinsTest, FirstLiveBinMatchesSpecCondition) {
  // A bin is expired iff bin_end + horizon <= watermark.
  const int64_t w = 1000;
  const int64_t horizon = 600'000;
  for (int64_t wm : {601'000LL, 601'001LL, 601'999LL, 602'000LL, -5LL}) {
    const int64_t first = FirstLiveBin(wm, horizon, w);
    for (int64_t bin = first - 3; bin < first + 3; ++bin) {
      const bool expired = BinEndMs(bin, w) + horizon <= wm;
      EXPECT_EQ(expired, bin < first) << "wm=" << wm << " bin=" << bin;
    }
  }
  EXPECT_EQ(FirstLiveBin(kMinTime, horizon, w), kAllBinsLive);
  EXPECT_EQ(FirstLiveBin(kMinTime + 10, horizon, w), kAllBinsLive);
}

TEST(WatermarkTest, SaturatingArithmetic) {
  EXPECT_EQ(SatAdd(kMaxTime, 1), kMaxTime);
  EXPECT_EQ(SatAdd(kMinTime, -1), kMinTime);
  EXPECT_EQ(SatSub(kMinTime, 5), kMinTime);
  EXPECT_EQ(SatSub(kMaxTime, -5), kMaxTime);
  EXPECT_EQ(Watermark(kMinTime, 5000), kMinTime);
  EXPECT_EQ(Watermark(10'000, 5000), 5000);
  EXPECT_EQ(FloorDiv(-1, 1000), -1);
  EXPECT_EQ(FloorDiv(-1000, 1000), -1);
  EXPECT_EQ(FloorDiv(-1001, 1000), -2);
  EXPECT_EQ(FloorDiv(999, 1000), 0);
  EXPECT_EQ(BinEndMs(kMaxTime / 1000, 1000), kMaxTime);
}

}  // namespace
}  // namespace streamcombiner
