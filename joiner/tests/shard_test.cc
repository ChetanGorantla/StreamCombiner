// Shard scenarios beyond the single-click join table: parking, expiry,
// eviction, duplicates, quarantine and offsets (HANDOFF.md 4.3-4.5).
#include "core/shard.h"

#include <vector>

#include "gtest/gtest.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

std::vector<Status> Statuses(const std::vector<OutRecord>& out) {
  std::vector<Status> s;
  for (const OutRecord& r : out) s.push_back(r.status);
  return s;
}

TEST(ShardTest, ClickBeforeImpressionIsParkedThenResolvedInOrder) {
  ShardDriver d;
  EXPECT_TRUE(d.Feed(Clk(0, Id(10), Id(1), 100'000)).empty());
  EXPECT_TRUE(d.Feed(Clk(1, Id(11), Id(1), 101'000)).empty());
  EXPECT_EQ(d.shard().parked_clicks(), 2u);
  const auto out = d.Feed(Imp(0, Id(1), 99'000, 1, 500));
  ASSERT_EQ(out.size(), 2u);
  EXPECT_EQ(out[0].click_id, Id(10));  // insertion order
  EXPECT_EQ(out[0].status, Status::kBillable);
  EXPECT_EQ(out[0].cost_micros, 500);
  EXPECT_EQ(out[1].click_id, Id(11));
  EXPECT_EQ(out[1].status, Status::kNonBillableRepeat);
  EXPECT_EQ(d.shard().parked_clicks(), 0u);
  EXPECT_EQ(d.shard().impressions_stored(), 1u);
  // The billed flag set while resolving is stored with the impression.
  EXPECT_EQ(Statuses(d.Feed(Clk(2, Id(12), Id(1), 102'000))),
            (std::vector<Status>{Status::kNonBillableRepeat}));
}

TEST(ShardTest, ParkedClickExpiresWhenItsBinPassesGrace) {
  ShardDriver d;  // L = 5 s, G = 10 s, bins 1 s
  EXPECT_TRUE(d.Feed(Clk(0, Id(10), Id(1), 10'500)).empty());
  // Bin [10 s, 11 s) expires once imp_wm >= 11 s + G = 21 s, i.e. max imp
  // time 26 s.
  EXPECT_TRUE(d.Feed(Hb(Topic::kImpressions, 0, 25'999)).empty());
  const auto out = d.Feed(Hb(Topic::kImpressions, 1, 26'000));
  ASSERT_EQ(out.size(), 1u);
  EXPECT_EQ(out[0].status, Status::kUnjoined);
  EXPECT_EQ(out[0].click_id, Id(10));
  EXPECT_EQ(out[0].impression_time_ms, 0);
  EXPECT_EQ(d.shard().parked_clicks(), 0u);
}

// D-010: expired clicks come out in click-offset order, not bin order, so a
// bin holding a stale id gives the same output as one rebuilt from a
// checkpoint (which has no stale ids).
TEST(ShardTest, ExpiryOrderIsClickOffsetOrderDespiteStaleBinEntries) {
  ShardDriver d;
  // c1 for X parks in bin 1000: bin = [X].
  EXPECT_TRUE(d.Feed(Clk(0, Id(1), Id(100), 1'000'500)).empty());
  // X arrives far too old to store; it resolves c1 (outside the window).
  // X's entry in bin 1000 is now stale.
  const auto x = d.Feed(Imp(0, Id(100), 1'000));
  EXPECT_EQ(Statuses(x), (std::vector<Status>{Status::kInvalidOutsideWindow}));
  EXPECT_EQ(d.shard().impressions_stored(), 0u);
  // c2 for Y and c3 for X park in the same bin: bin = [X, Y, X].
  EXPECT_TRUE(d.Feed(Clk(1, Id(2), Id(200), 1'000'600)).empty());
  EXPECT_TRUE(d.Feed(Clk(2, Id(3), Id(100), 1'000'700)).empty());
  // Expire the bin: imp_wm >= 1,001,000 + G.
  const auto out = d.Feed(Hb(Topic::kImpressions, 1, 1'016'000));
  ASSERT_EQ(out.size(), 2u);
  EXPECT_EQ(out[0].click_id, Id(2));  // offset 1 (bin order would give c3)
  EXPECT_EQ(out[1].click_id, Id(3));  // offset 2
}

TEST(ShardTest, ImpressionEvictedAfterClickWatermarkPassesWindow) {
  ShardDriver d;  // W = 600 s
  d.Feed(Imp(0, Id(1), 1'000));
  EXPECT_EQ(d.shard().impressions_stored(), 1u);
  // Bin [1 s, 2 s) expires when click_wm >= 2 s + W, i.e. max click 607 s.
  d.Feed(Hb(Topic::kClicks, 0, 606'999));
  EXPECT_EQ(d.shard().impressions_stored(), 1u);
  d.Feed(Hb(Topic::kClicks, 1, 607'000));
  EXPECT_EQ(d.shard().impressions_stored(), 0u);
  // An impression whose bin has already expired is not stored at all.
  d.Feed(Imp(1, Id(2), 1'500));
  EXPECT_EQ(d.shard().impressions_stored(), 0u);
  EXPECT_EQ(d.shard().stats().impressions_not_stored, 1);
}

TEST(ShardTest, DuplicateImpressionIsDroppedAndKeepsBilledFlag) {
  ShardDriver d;
  d.Feed(Imp(0, Id(1), 1'000, 1, 100));
  EXPECT_EQ(Statuses(d.Feed(Clk(0, Id(10), Id(1), 2'000))),
            (std::vector<Status>{Status::kBillable}));
  d.Feed(Imp(1, Id(1), 1'000, 1, 100));
  EXPECT_EQ(d.shard().stats().dup_impressions, 1);
  EXPECT_EQ(Statuses(d.Feed(Clk(1, Id(10), Id(1), 2'000))),  // dup send
            (std::vector<Status>{Status::kNonBillableRepeat}));
}

TEST(ShardTest, QuarantinedRecordsNeverMoveWatermarks) {
  ShardDriver d;
  const int64_t year = 31'536'000'000;
  d.Feed(Imp(0, Id(1), year, 1, 100, /*broker=*/0));
  d.Feed(Hb(Topic::kImpressions, 1, year, /*broker=*/0));
  EXPECT_EQ(d.shard().max_imp_time(), kMinTime);
  EXPECT_EQ(d.shard().impressions_stored(), 0u);
  EXPECT_EQ(d.shard().stats().quarantined_dropped, 2);
  const auto out = d.Feed(Clk(0, Id(10), Id(1), year, /*broker=*/0));
  EXPECT_EQ(Statuses(out),
            (std::vector<Status>{Status::kQuarantinedTimestamp}));
  EXPECT_EQ(d.shard().max_click_time(), kMinTime);
  EXPECT_EQ(d.shard().next_offset(Topic::kImpressions), 2);
  EXPECT_EQ(d.shard().next_offset(Topic::kClicks), 1);
}

// D-019: the rings start at the first non-quarantined record. A record six
// days older (inside the 7-day past clamp) is outside the ring: an impression
// is not stored and a click is unjoined at once. Neither grows memory.
TEST(ShardTest, RecordsOlderThanTheRingAreNotStored) {
  const int64_t t = 1'000'000'000'000;
  const int64_t six_days = 6 * 86'400'000LL;
  // Click watermark undefined, so only the ring can reject the impression.
  ShardDriver d;
  d.Feed(Hb(Topic::kImpressions, 0, t));  // first record: rings end at t
  EXPECT_TRUE(
      d.Feed(Imp(1, Id(1), t - six_days, 1, 100, /*broker=*/t)).empty());
  EXPECT_EQ(d.shard().impressions_stored(), 0u);
  EXPECT_EQ(d.shard().stats().impressions_not_stored, 1);

  // Impression watermark undefined, so only the ring can reject the click.
  ShardDriver c;
  c.Feed(Hb(Topic::kClicks, 0, t));
  const auto out = c.Feed(Clk(1, Id(10), Id(2), t - six_days, /*broker=*/t));
  EXPECT_EQ(Statuses(out), (std::vector<Status>{Status::kUnjoined}));
  EXPECT_EQ(out[0].click_offset, 1);
  EXPECT_EQ(c.shard().parked_clicks(), 0u);
  EXPECT_EQ(c.shard().stats().clicks_below_frontier, 1);
}

// D-019: a quarantined record never starts the rings. A year-ahead first
// record would otherwise put every real record below the frontier.
TEST(ShardTest, QuarantinedRecordsDoNotStartTheRings) {
  const int64_t t = 1'000'000'000'000;
  const int64_t year = 31'536'000'000;
  ShardDriver d;
  d.Feed(Imp(0, Id(9), t + year, 1, 100, /*broker=*/t));  // quarantined
  d.Feed(Hb(Topic::kClicks, 0, t));
  d.Feed(Imp(1, Id(1), t));
  EXPECT_EQ(d.shard().impressions_stored(), 1u);
}

// D-019: a forward gap longer than the ring slides it: what falls off the back
// is evicted (impressions dropped, parked clicks unjoined) before the new
// record is stored.
TEST(ShardTest, GapLongerThanTheRingEvictsWhatFallsOffTheBack) {
  const int64_t t = 1'000'000'000'000;
  const int64_t two_hours = 7'200'000;
  ShardDriver d;
  d.Feed(Hb(Topic::kClicks, 0, t));
  d.Feed(Imp(0, Id(1), t));
  ASSERT_EQ(d.shard().impressions_stored(), 1u);
  EXPECT_TRUE(d.Feed(Imp(1, Id(2), t + two_hours)).empty());
  EXPECT_EQ(d.shard().impressions_stored(), 1u);  // Id(1) evicted
  // A click for the evicted impression: imp_wm is now past it.
  EXPECT_EQ(Statuses(d.Feed(Clk(1, Id(10), Id(1), t + 1000))),
            (std::vector<Status>{Status::kUnjoined}));

  ShardDriver c;
  c.Feed(Hb(Topic::kImpressions, 0, t));
  EXPECT_TRUE(c.Feed(Clk(0, Id(10), Id(5), t + 30'000)).empty());  // parked
  EXPECT_TRUE(c.Feed(Clk(1, Id(11), Id(6), t + 31'000)).empty());  // parked
  // 2 h later: both earlier clicks fall off the ring, in offset order, and
  // the new click is parked.
  const auto out = c.Feed(Clk(2, Id(12), Id(7), t + two_hours));
  ASSERT_EQ(Statuses(out),
            (std::vector<Status>{Status::kUnjoined, Status::kUnjoined}));
  EXPECT_EQ(out[0].click_offset, 0);
  EXPECT_EQ(out[1].click_offset, 1);
  EXPECT_EQ(c.shard().parked_clicks(), 1u);
}

TEST(ShardTest, HeartbeatsAdvanceTheirOwnTopicOnly) {
  ShardDriver d;
  d.Feed(Hb(Topic::kClicks, 7, 50'000));
  EXPECT_EQ(d.shard().max_click_time(), 50'000);
  EXPECT_EQ(d.shard().click_wm(), 45'000);
  EXPECT_EQ(d.shard().max_imp_time(), kMinTime);
  EXPECT_EQ(d.shard().imp_wm(), kMinTime);
  EXPECT_EQ(d.shard().next_offset(Topic::kClicks), 8);
  d.Feed(Hb(Topic::kClicks, 8, 40'000));  // never moves backwards
  EXPECT_EQ(d.shard().max_click_time(), 50'000);
}

TEST(ShardTest, MismatchedKindAndTopicIsDropped) {
  ShardDriver d;
  InRecord r = Imp(0, Id(1), 1'000);
  r.topic = Topic::kClicks;
  EXPECT_TRUE(d.Feed(r).empty());
  EXPECT_EQ(d.shard().stats().mismatched_topic, 1);
  EXPECT_EQ(d.shard().impressions_stored(), 0u);
  EXPECT_EQ(d.shard().next_offset(Topic::kClicks), 1);
}

}  // namespace
}  // namespace streamcombiner::testing
