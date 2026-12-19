// N/T batch cutting, empty batches and cover_start, spend aggregation
// (HANDOFF.md 4.6), via PartitionCore so offsets come from real processing.
#include "core/batcher.h"

#include <vector>

#include "core/partition.h"
#include "gtest/gtest.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

constexpr int kImp = TopicIndex(Topic::kImpressions);
constexpr int kClk = TopicIndex(Topic::kClicks);

Config BatchConfig(int64_t n, int64_t t) {
  Config c = TestConfig();
  c.batch_max_records = n;
  c.batch_max_event_span_ms = t;
  return c;
}

TEST(BatcherTest, CutsAfterNRecords) {
  PartitionCore core(0, BatchConfig(3, 1'000'000));
  for (int i = 0; i < 7; ++i) core.Push(Hb(Topic::kImpressions, i, 1000 + i));
  core.MarkEndOfInput(Topic::kClicks);
  std::vector<Batch> out;
  EXPECT_EQ(core.Run(&out), 2);
  ASSERT_EQ(out.size(), 2u);
  EXPECT_EQ(out[0].batch_seq, 0);
  EXPECT_EQ(out[0].start_offsets[kImp], 0);
  EXPECT_EQ(out[0].end_offsets[kImp], 3);
  EXPECT_EQ(out[1].start_offsets[kImp], 3);
  EXPECT_EQ(out[1].end_offsets[kImp], 6);
  EXPECT_FALSE(core.AtBatchBoundary());  // record 7 is in the open batch
  EXPECT_EQ(core.batcher().records_in_batch(), 1);
}

TEST(BatcherTest, CutsWhenEventTimeAdvancesT) {
  PartitionCore core(0, BatchConfig(1'000, 2'000));
  core.MarkEndOfInput(Topic::kClicks);
  // Anchor = max time after the batch's first record (1,000).
  core.Push(Hb(Topic::kImpressions, 0, 1'000));
  core.Push(Hb(Topic::kImpressions, 1, 2'999));  // +1,999: no cut
  core.Push(Hb(Topic::kImpressions, 2, 3'000));  // +2,000: cut after this
  core.Push(Hb(Topic::kImpressions, 3, 3'500));  // new anchor 3,500
  core.Push(Hb(Topic::kImpressions, 4, 1'000));  // late: max unchanged
  core.Push(Hb(Topic::kImpressions, 5, 5'499));
  std::vector<Batch> out;
  core.Run(&out);
  ASSERT_EQ(out.size(), 1u);
  EXPECT_EQ(out[0].end_offsets[kImp], 3);
  EXPECT_EQ(core.batcher().records_in_batch(), 3);
  core.Push(Hb(Topic::kImpressions, 6, 5'500));
  core.Run(&out);
  ASSERT_EQ(out.size(), 2u);
  EXPECT_EQ(out[1].end_offsets[kImp], 7);
}

TEST(BatcherTest, EmptyBatchesWriteNoFileButCarryCountsAndCoverStart) {
  // T = 1 s: each batch is cut on the record 1 s after its first.
  PartitionCore core(0, BatchConfig(1'000, 1'000));
  core.MarkEndOfInput(Topic::kImpressions);
  core.Push(Hb(Topic::kClicks, 0, 1'000));
  core.Push(Hb(Topic::kClicks, 1, 2'000));  // cut 0 [0,2): empty
  core.Push(Hb(Topic::kClicks, 2, 3'000));
  core.Push(Hb(Topic::kClicks, 3, 4'000));  // cut 1 [2,4): empty
  core.Push(Clk(4, Id(9), Id(1), 4'100,     // quarantined: output now
                /*broker=*/4'100 - 70'000));
  core.Push(Hb(Topic::kClicks, 5, 5'000));  // cut 2 [4,6): has a file
  std::vector<Batch> out;
  core.Run(&out);
  ASSERT_EQ(out.size(), 3u);
  EXPECT_FALSE(out[0].has_file());
  EXPECT_FALSE(out[1].has_file());
  ASSERT_TRUE(out[2].has_file());
  const Batch& f = out[2];
  EXPECT_EQ(f.batch_seq, 2);
  EXPECT_EQ(f.start_offsets[kClk], 4);  // this batch's own input
  EXPECT_EQ(f.cover_start[kClk], 0);    // but the summary covers from 0
  EXPECT_EQ(f.end_offsets[kClk], 6);
  EXPECT_EQ(f.summary.in_heartbeats, 5);
  EXPECT_EQ(f.summary.in_clicks, 1);
  EXPECT_EQ(f.summary.in_quarantined, 1);
  EXPECT_EQ(f.summary.quarantined, 1);
  EXPECT_EQ(core.batcher().cover_start()[kClk], 6);
  EXPECT_EQ(core.batcher().pending(), BatchCounts{});
}

TEST(BatcherTest, SpendIsPerUtcDayOfClickAndCampaignSorted) {
  // N = 7: the batch is cut after the 7th record.
  const int64_t midnight = 1'767'225'600'000;  // 2026-01-01T00:00:00Z
  std::vector<Batch> out;
  PartitionCore core(0, BatchConfig(7, 1'000'000));
  core.Push(Imp(0, Id(1), midnight - 10'000, 7, 300));
  core.Push(Imp(1, Id(2), midnight - 9'000, 2, 50));
  core.Push(Imp(2, Id(3), midnight - 8'000, 7, 20));
  core.Push(Clk(0, Id(11), Id(1), midnight - 1));
  core.Push(Clk(1, Id(12), Id(2), midnight));
  core.Push(Clk(2, Id(13), Id(3), midnight + 5));
  core.Push(Clk(3, Id(14), Id(3), midnight + 6));
  core.MarkEndOfInput(Topic::kImpressions);
  core.MarkEndOfInput(Topic::kClicks);
  core.Run(&out);
  ASSERT_EQ(out.size(), 1u);
  const auto& spend = out[0].spend;
  ASSERT_EQ(spend.size(), 3u);
  const int32_t dec31 = UtcDay(midnight - 1);
  EXPECT_EQ(UtcDateString(dec31), "2025-12-31");
  EXPECT_EQ(spend[0], (SpendEntry{dec31, 7, 300}));
  EXPECT_EQ(spend[1], (SpendEntry{dec31 + 1, 2, 50}));
  EXPECT_EQ(spend[2], (SpendEntry{dec31 + 1, 7, 20}));
  EXPECT_EQ(out[0].summary.billable, 3);
  EXPECT_EQ(out[0].summary.non_billable, 1);
}

TEST(BatcherTest, UtcDates) {
  EXPECT_EQ(UtcDateString(0), "1970-01-01");
  EXPECT_EQ(UtcDateString(-1), "1969-12-31");
  EXPECT_EQ(UtcDateString(UtcDay(1'767'225'600'000)), "2026-01-01");
  EXPECT_EQ(UtcDateString(UtcDay(951'782'400'000)), "2000-02-29");
  EXPECT_EQ(UtcDay(-1), -1);
  EXPECT_EQ(UtcDay(86'399'999), 0);
  EXPECT_EQ(UtcDay(86'400'000), 1);
}

}  // namespace
}  // namespace streamcombiner::testing
