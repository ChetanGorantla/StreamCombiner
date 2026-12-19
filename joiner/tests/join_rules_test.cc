// HANDOFF.md 10.1: join rules, table-driven, one case per status plus the
// boundary values d == W, d == -S, and c.time + G == imp_wm.
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

constexpr int64_t kT0 = 1'000'000;  // impression time
constexpr int64_t kW = 600'000;
constexpr int64_t kS = 5'000;
constexpr int64_t kG = 10'000;
constexpr int64_t kL = 5'000;
constexpr int64_t kCpc = 250'000;
constexpr int64_t kPast = 604'800'000;  // past clamp, 7 days

struct Case {
  std::string name;
  bool send_impression;
  int64_t click_offset_from_t0;          // click time = kT0 + this
  std::optional<int64_t> imp_heartbeat;  // impressions-topic heartbeat time
  int64_t click_broker_lag;  // click broker time = click time - this
  bool repeat;               // send a first click before the probe
  Status want;
};

class JoinRulesTest : public ::testing::TestWithParam<Case> {};

TEST_P(JoinRulesTest, Status) {
  const Case& c = GetParam();
  ShardDriver d;
  int64_t imp_off = 0;
  int64_t clk_off = 0;
  if (c.send_impression) {
    d.Feed(Imp(imp_off++, Id(1), kT0, /*campaign=*/3, kCpc));
  }
  if (c.imp_heartbeat) {
    d.Feed(Hb(Topic::kImpressions, imp_off++, *c.imp_heartbeat));
  }
  if (c.repeat) {
    auto first = d.Feed(Clk(clk_off++, Id(50), Id(1), kT0 + 1000));
    ASSERT_EQ(first.size(), 1u);
    ASSERT_EQ(first[0].status, Status::kBillable);
  }
  const int64_t click_time = kT0 + c.click_offset_from_t0;
  const auto out = d.Feed(Clk(clk_off, Id(100), Id(1), click_time,
                              click_time - c.click_broker_lag));

  if (c.want == Status::kUnjoined && out.empty()) {
    FAIL() << "click was parked, expected immediate kUnjoined";
  }
  ASSERT_EQ(out.size(), 1u);
  const OutRecord& r = out[0];
  EXPECT_EQ(r.status, c.want);
  EXPECT_EQ(r.click_id, Id(100));
  EXPECT_EQ(r.impression_id, Id(1));
  EXPECT_EQ(r.click_time_ms, click_time);
  EXPECT_EQ(r.click_offset, clk_off);
  EXPECT_EQ(r.cost_micros, c.want == Status::kBillable ? kCpc : 0);
  const bool joined = c.want == Status::kBillable ||
                      c.want == Status::kNonBillableRepeat ||
                      c.want == Status::kInvalidOutsideWindow ||
                      c.want == Status::kInvalidBeforeImpression;
  EXPECT_EQ(r.impression_time_ms, joined ? kT0 : 0);
  EXPECT_EQ(r.campaign_id, joined ? 3 : 0);
}

INSTANTIATE_TEST_SUITE_P(
    AllStatuses, JoinRulesTest,
    ::testing::Values(
        Case{"billable", true, 30'000, std::nullopt, 0, false,
             Status::kBillable},
        Case{"billable_at_d_eq_W", true, kW, std::nullopt, 0, false,
             Status::kBillable},
        Case{"outside_window_at_d_eq_W_plus_1", true, kW + 1, std::nullopt, 0,
             false, Status::kInvalidOutsideWindow},
        Case{"billable_at_d_eq_minus_S", true, -kS, std::nullopt, 0, false,
             Status::kBillable},
        Case{"before_impression_at_d_eq_minus_S_minus_1", true, -kS - 1,
             std::nullopt, 0, false, Status::kInvalidBeforeImpression},
        Case{"non_billable_repeat", true, 2'000, std::nullopt, 0, true,
             Status::kNonBillableRepeat},
        // No impression; imp_wm = hb - L. Unjoined iff c.time + G <= imp_wm.
        Case{"unjoined_at_c_plus_G_eq_imp_wm", false, 0, kT0 + kG + kL, 0,
             false, Status::kUnjoined},
        Case{"quarantined_future_ts", false, 0, std::nullopt, 60'001, false,
             Status::kQuarantinedTimestamp},
        Case{"quarantined_past_ts", false, 0, std::nullopt, -kPast - 1, false,
             Status::kQuarantinedTimestamp}),
    [](const auto& info) { return info.param.name; });

TEST(JoinRulesBoundaryTest, ParkedWhenImpWatermarkOneShort) {
  ShardDriver d;
  d.Feed(Hb(Topic::kImpressions, 0, kT0 + kG + kL - 1));
  EXPECT_TRUE(d.Feed(Clk(0, Id(100), Id(1), kT0)).empty());
  EXPECT_EQ(d.shard().parked_clicks(), 1u);
}

TEST(JoinRulesBoundaryTest, NotQuarantinedAtExactlyPastClamp) {
  ShardDriver d;
  const auto out = d.Feed(Clk(0, Id(100), Id(1), kT0, kT0 + kPast));
  EXPECT_TRUE(out.empty());  // parked, not quarantined
  EXPECT_EQ(d.shard().max_click_time(), kT0);
}

TEST(JoinRulesBoundaryTest, NotQuarantinedAtExactlyClamp) {
  ShardDriver d;
  const auto out = d.Feed(Clk(0, Id(100), Id(1), kT0, kT0 - 60'000));
  EXPECT_TRUE(out.empty());  // parked, not quarantined
  EXPECT_EQ(d.shard().max_click_time(), kT0);
}

}  // namespace
}  // namespace streamcombiner::testing
