#include "core/merger.h"

#include <optional>
#include <vector>

#include "gtest/gtest.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

constexpr int64_t kPastClamp = 604'800'000;  // 7 days

std::vector<int64_t> DrainOffsets(Merger& m, std::vector<Topic>* topics) {
  std::vector<int64_t> offsets;
  while (auto r = m.Next()) {
    offsets.push_back(r->rec.offset);
    if (topics) topics->push_back(r->rec.topic);
  }
  return offsets;
}

TEST(MergerTest, SmallerEventTimeFirstAndTiesGoToImpressions) {
  Merger m(60'000, kPastClamp);
  m.Push(Imp(0, Id(1), 100));
  m.Push(Imp(1, Id(2), 300));
  m.Push(Clk(0, Id(9), Id(1), 100));  // tie with imp 0
  m.Push(Clk(1, Id(8), Id(1), 200));
  m.MarkEndOfInput(Topic::kImpressions);
  m.MarkEndOfInput(Topic::kClicks);
  std::vector<Topic> topics;
  const auto offsets = DrainOffsets(m, &topics);
  EXPECT_EQ(offsets, (std::vector<int64_t>{0, 0, 1, 1}));
  EXPECT_EQ(topics, (std::vector<Topic>{Topic::kImpressions, Topic::kClicks,
                                        Topic::kClicks, Topic::kImpressions}));
}

TEST(MergerTest, WaitsWhenEitherStreamIsEmpty) {
  Merger m(60'000, kPastClamp);
  m.Push(Imp(0, Id(1), 100));
  m.Push(Imp(1, Id(2), 200));
  // Clicks have nothing buffered: never run impressions ahead.
  EXPECT_FALSE(m.Next().has_value());
  m.Push(Clk(0, Id(9), Id(1), 150));
  auto a = m.Next();
  ASSERT_TRUE(a.has_value());
  EXPECT_EQ(a->rec.topic, Topic::kImpressions);
  auto b = m.Next();
  ASSERT_TRUE(b.has_value());
  EXPECT_EQ(b->rec.topic, Topic::kClicks);
  // Clicks empty again: wait, even though impression 1 is buffered.
  EXPECT_FALSE(m.Next().has_value());
  EXPECT_EQ(m.buffered(Topic::kImpressions), 1u);
}

TEST(MergerTest, EndOfInputLetsTheOtherStreamDrain) {
  Merger m(60'000, kPastClamp);
  m.Push(Clk(0, Id(9), Id(1), 150));
  EXPECT_FALSE(m.Next().has_value());
  m.MarkEndOfInput(Topic::kImpressions);
  EXPECT_TRUE(m.Next().has_value());
}

TEST(MergerTest, QuarantinedRecordsMergeByBrokerTime) {
  Merger m(60'000, kPastClamp);
  // Event time a year ahead, broker time 50: key is 50.
  m.Push(Clk(0, Id(9), Id(1), /*t=*/31'536'000'000, /*broker=*/50));
  m.Push(Imp(0, Id(1), 100));
  auto first = m.Next();
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(first->rec.topic, Topic::kClicks);
  EXPECT_TRUE(first->quarantined);
}

TEST(MergerTest, QuarantineRuleIsStrictlyGreater) {
  EXPECT_FALSE(IsQuarantined(Clk(0, Id(1), Id(2), 160'000, 100'000), 60'000,
                             kPastClamp));
  EXPECT_TRUE(IsQuarantined(Clk(0, Id(1), Id(2), 160'001, 100'000), 60'000,
                            kPastClamp));
  // No overflow near the top of the range.
  EXPECT_FALSE(IsQuarantined(Hb(Topic::kClicks, 0, kMaxTime, kMaxTime), 60'000,
                             kPastClamp));
}

TEST(MergerTest, PastClampIsStrictlyLess) {
  const int64_t broker = 1'000'000'000'000;
  EXPECT_FALSE(IsQuarantined(Clk(0, Id(1), Id(2), broker - kPastClamp, broker),
                             60'000, kPastClamp));
  EXPECT_TRUE(
      IsQuarantined(Clk(0, Id(1), Id(2), broker - kPastClamp - 1, broker),
                    60'000, kPastClamp));
  // No overflow near the bottom of the range.
  EXPECT_FALSE(IsQuarantined(Hb(Topic::kClicks, 0, kMinTime, kMinTime), 60'000,
                             kPastClamp));
}

TEST(MergerTest, PastQuarantinedRecordsAlsoMergeByBrokerTime) {
  Merger m(60'000, kPastClamp);
  // Stamped 8 days before its broker time 500,000,000,000: key is the
  // broker time, so the impression at 100 goes first.
  const int64_t broker = 500'000'000'000;
  m.Push(Clk(0, Id(9), Id(1), broker - 8 * 86'400'000, broker));
  m.Push(Imp(0, Id(1), 100));
  auto first = m.Next();
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(first->rec.topic, Topic::kImpressions);
  EXPECT_FALSE(first->quarantined);
  m.MarkEndOfInput(Topic::kImpressions);
  auto second = m.Next();
  ASSERT_TRUE(second.has_value());
  EXPECT_TRUE(second->quarantined);
}

}  // namespace
}  // namespace streamcombiner::testing
