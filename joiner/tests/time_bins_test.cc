#include "core/time_bins.h"

#include <cstdint>
#include <utility>
#include <vector>

#include "gtest/gtest.h"

namespace streamcombiner {
namespace {

using Bins = TimeBins<int>;
using Seen = std::vector<std::pair<int64_t, std::vector<int>>>;

// Records every evicted bin.
struct Recorder {
  Seen* seen;
  void operator()(int64_t bin, const std::vector<int>& v) const {
    seen->emplace_back(bin, v);
  }
};

Seen Advance(Bins& b, int64_t target) {
  Seen seen;
  b.Advance(target, Recorder{&seen});
  return seen;
}

bool Insert(Bins& b, int64_t t, int v, Seen* seen = nullptr) {
  Seen ignored;
  return b.Insert(t, v, Recorder{seen ? seen : &ignored});
}

// A ring whose window is [frontier, frontier + slots).
Bins Ring(int64_t frontier, size_t slots) {
  Bins b(1000, slots);
  b.InitFrontier(frontier + static_cast<int64_t>(slots) - 1);
  EXPECT_EQ(b.frontier_bin(), frontier);
  return b;
}

TEST(TimeBinsTest, RingSlotsFollowSpec) {
  Config c;  // W=3,600,000 L=5,000 clamp=60,000 width=1,000
  EXPECT_EQ(BinRingSlots(c), 3667u);
  c.bin_width_ms = 7;
  c.click_window_ms = 10;
  c.allowed_lateness_ms = 0;
  c.future_clamp_ms = 0;  // (10 + 14) / 7 = 3.43 -> 4
  EXPECT_EQ(BinRingSlots(c), 4u);
}

TEST(TimeBinsTest, InitFrontierEndsTheWindowAtTheFirstBin) {
  Bins b(1000, 8);
  EXPECT_FALSE(b.initialized());
  b.InitFrontier(100);
  EXPECT_EQ(b.frontier_bin(), 93);  // window [93, 100]
  EXPECT_TRUE(b.InWindow(93));
  EXPECT_TRUE(b.InWindow(100));
  EXPECT_FALSE(b.InWindow(92));
  EXPECT_FALSE(b.InWindow(101));
  EXPECT_FALSE(Insert(b, 92'999, 1));  // one ring-length too old
  EXPECT_TRUE(Insert(b, 93'000, 2));
  EXPECT_EQ(b.size(), 1u);
}

TEST(TimeBinsTest, InitFrontierStaysRepresentableInMs) {
  Bins b(1000, 8);
  b.InitFrontier(FloorDiv(kMinTime, 1000));
  EXPECT_GT(BinStartMs(b.frontier_bin(), 1000), kMinTime);
  EXPECT_EQ(BinIndex(BinStartMs(b.frontier_bin(), 1000), 1000),
            b.frontier_bin());
}

TEST(TimeBinsTest, InsertGroupsByBinIncludingNegativeTimes) {
  Bins b = Ring(-2, 8);
  ASSERT_TRUE(Insert(b, 1500, 1));
  ASSERT_TRUE(Insert(b, 1999, 2));
  ASSERT_TRUE(Insert(b, 2000, 3));
  ASSERT_TRUE(Insert(b, -1, 4));  // floor: bin -1
  EXPECT_EQ(b.size(), 4u);
  EXPECT_EQ(b.Bin(1), (std::vector<int>{1, 2}));
  EXPECT_EQ(b.Bin(2), (std::vector<int>{3}));
  EXPECT_EQ(b.Bin(-1), (std::vector<int>{4}));
  EXPECT_TRUE(b.Bin(0).empty());
}

TEST(TimeBinsTest, AdvanceEvictsOldestFirstAndSkipsEmptyBins) {
  Bins b = Ring(0, 8);
  Insert(b, 3100, 30);
  Insert(b, 1100, 10);
  Insert(b, 1200, 11);
  Insert(b, 5000, 50);
  const Seen seen = Advance(b, 4);  // bins 1 and 3; 0 and 2 are empty
  ASSERT_EQ(seen.size(), 2u);
  EXPECT_EQ(seen[0], (std::pair<int64_t, std::vector<int>>{1, {10, 11}}));
  EXPECT_EQ(seen[1], (std::pair<int64_t, std::vector<int>>{3, {30}}));
  EXPECT_EQ(b.size(), 1u);
  EXPECT_EQ(b.frontier_bin(), 4);
}

TEST(TimeBinsTest, FrontierRejectsExpiredBinsAndAdvancesWithoutData) {
  Bins b = Ring(0, 8);
  EXPECT_TRUE(Advance(b, 10).empty());  // empty: frontier still moves
  EXPECT_EQ(b.frontier_bin(), 10);
  EXPECT_FALSE(Insert(b, 9999, 1));  // bin 9 < frontier
  EXPECT_TRUE(Insert(b, 10000, 2));
  Advance(b, kAllBinsLive);  // "nothing expired" never moves it
  EXPECT_EQ(b.frontier_bin(), 10);
  Advance(b, 5);  // never moves backwards
  EXPECT_EQ(b.frontier_bin(), 10);
}

TEST(TimeBinsTest, UninitializedRingIgnoresAdvance) {
  Bins b(1000, 8);
  Advance(b, 10);
  EXPECT_FALSE(b.initialized());
}

TEST(TimeBinsTest, LateInsertAboveFrontier) {
  Bins b = Ring(2, 8);
  Insert(b, 5000, 5);
  ASSERT_TRUE(Insert(b, 2000, 2));  // late, but inside the window
  const Seen seen = Advance(b, 6);
  ASSERT_EQ(seen.size(), 2u);
  EXPECT_EQ(seen[0].first, 2);
  EXPECT_EQ(seen[1].first, 5);
}

TEST(TimeBinsTest, RingWrapsAroundAndReusesSlotMemory) {
  Bins b = Ring(0, 4);
  for (int i = 0; i < 100; ++i) Insert(b, 0, i);  // bin 0, slot 0
  const int* data_before = b.Bin(0).data();
  const size_t cap_before = b.Bin(0).capacity();
  Advance(b, 1);
  // Many trips around a 4-slot ring with a 3-bin live window.
  for (int64_t bin = 1; bin < 1000; ++bin) {
    ASSERT_TRUE(Insert(b, bin * 1000, static_cast<int>(bin)));
    if (bin >= 3) Advance(b, bin - 2);
  }
  EXPECT_EQ(b.capacity(), 4u);
  EXPECT_EQ(b.Bin(997), (std::vector<int>{997}));
  EXPECT_EQ(b.Bin(999), (std::vector<int>{999}));
  // Bin 1000 maps to slot 0 again: same allocation, capacity retained.
  Advance(b, 1000);
  Insert(b, 1'000'000, 1);
  EXPECT_EQ(b.Bin(1000).data(), data_before);
  EXPECT_GE(b.Bin(1000).capacity(), cap_before);
}

// D-019: an insert past the window slides the window forward, evicting what
// falls off the back, oldest first. The ring never grows.
TEST(TimeBinsTest, InsertPastTheWindowSlidesItAndNeverGrows) {
  Bins b = Ring(0, 4);  // window [0, 3]
  Insert(b, 0, 0);
  Insert(b, 1000, 1);
  Insert(b, 3000, 3);
  Seen seen;
  ASSERT_TRUE(Insert(b, 5000, 5, &seen));  // window becomes [2, 5]
  EXPECT_EQ(b.frontier_bin(), 2);
  ASSERT_EQ(seen.size(), 2u);
  EXPECT_EQ(seen[0].first, 0);
  EXPECT_EQ(seen[1].first, 1);
  EXPECT_EQ(b.Bin(3), (std::vector<int>{3}));
  EXPECT_EQ(b.Bin(5), (std::vector<int>{5}));
  EXPECT_EQ(b.size(), 2u);
  EXPECT_EQ(b.capacity(), 4u);
}

// A jump of any distance costs at most one pass over the ring: every live bin
// is evicted (in order) and the frontier is set directly.
TEST(TimeBinsTest, JumpsAcrossHugeGapsInOnePassWithoutGrowing) {
  Bins b = Ring(0, 4);
  Insert(b, 0, 0);
  Insert(b, 2000, 2);
  Seen seen;
  const int64_t far = 1'000'000'000'000;  // ~31 years of 1 s bins
  ASSERT_TRUE(Insert(b, far, 9, &seen));
  ASSERT_EQ(seen.size(), 2u);
  EXPECT_EQ(seen[0].first, 0);
  EXPECT_EQ(seen[1].first, 2);
  EXPECT_EQ(b.frontier_bin(), far / 1000 - 3);
  EXPECT_EQ(b.Bin(far / 1000), (std::vector<int>{9}));
  EXPECT_EQ(b.capacity(), 4u);

  EXPECT_EQ(Advance(b, kMaxTime / 1000).size(), 1u);  // watermark-driven jump
  EXPECT_EQ(b.size(), 0u);
  EXPECT_EQ(b.frontier_bin(), kMaxTime / 1000);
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
