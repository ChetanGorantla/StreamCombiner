// HANDOFF.md 10.1: output codec golden-file test for exact bytes. The golden
// file was written by hand from the HANDOFF.md 4.7 format, not by this encoder.
#include "core/output_codec.h"

#include <algorithm>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>

#include "gtest/gtest.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

std::string ReadGolden(const std::string& name) {
  std::ifstream in(std::string(SC_GOLDEN_DIR) + "/" + name, std::ios::binary);
  EXPECT_TRUE(in.good()) << "missing golden file " << name;
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

OutRecord Rec(Status s, Id128 click, Id128 imp, int64_t campaign, int64_t ad,
              int64_t cost, int64_t ct, int64_t it, int64_t offset) {
  return OutRecord{s, click, imp, campaign, ad, cost, ct, it, 7, offset};
}

Batch GoldenBatch() {
  Batch b;
  b.partition = 7;
  b.batch_seq = 1234;
  b.start_offsets = {81204, 40118};
  b.end_offsets = {81300, 40150};
  b.cover_start = {81100, 40100};
  b.records = {
      Rec(Status::kBillable, Id128{0x0123456789abcdef, 0xfedcba9876543210},
          Id(1), 1, 2, 250'000, 1'767'225'600'123, 1'767'225'590'000, 40118),
      Rec(Status::kNonBillableRepeat, Id(2), Id(1), 1, 2, 0, 1'767'225'600'200,
          1'767'225'590'000, 40119),
      Rec(Status::kUnjoined, Id(3), Id128{~0ULL, ~0ULL}, 0, 0, 0,
          1'767'225'601'000, 0, 40120),
      Rec(Status::kInvalidOutsideWindow, Id(4), Id(5), 9, 90, 0,
          1'767'226'300'000, 1'767'225'600'000, 40121),
      Rec(Status::kInvalidBeforeImpression, Id(6), Id(7), 9, 91, 0,
          1'767'225'590'000, 1'767'225'600'000, 40122),
      Rec(Status::kQuarantinedTimestamp, Id(8), Id(9), 0, 0, 0,
          1'798'761'600'000, 0, 40123),
  };
  b.summary = BatchCounts{150, 6, 47, 1, 1, 1, 1, 2, 1};
  b.pending_clicks = 3;
  return b;
}

TEST(OutputCodecTest, MatchesGoldenFileByteForByte) {
  EXPECT_EQ(EncodeBatchFile(GoldenBatch()),
            ReadGolden("batch_p007_b0000001234.jsonl"));
}

TEST(OutputCodecTest, ObjectKey) {
  EXPECT_EQ(OutputObjectKey("dev", "v1", GoldenBatch()),
            "dev/output/v1/p007/b0000001234_i81204_c40118.jsonl");
  Batch b;
  b.partition = 255;
  b.batch_seq = 0;
  EXPECT_EQ(OutputObjectKey("run-B", "v2", b),
            "run-B/output/v2/p255/b0000000000_i0_c0.jsonl");
}

TEST(OutputCodecTest, NegativeAndExtremeIntegers) {
  std::string line;
  AppendRecordLine(OutRecord{Status::kUnjoined, Id(1), Id(2), 0, 0, 0, -5,
                             std::numeric_limits<int64_t>::min(), 0, 0},
                   &line);
  EXPECT_NE(line.find("\"click_time_ms\":-5,"), std::string::npos);
  EXPECT_NE(line.find("\"impression_time_ms\":-9223372036854775808,"),
            std::string::npos);
  EXPECT_EQ(line.back(), '\n');
  EXPECT_EQ(line.find(' '), std::string::npos);
}

TEST(OutputCodecTest, EmptyBatchEncodesSummaryOnly) {
  Batch b;
  const std::string s = EncodeBatchFile(b);
  EXPECT_EQ(s.rfind("{\"status\":\"BATCH_SUMMARY\"", 0), 0u);
  EXPECT_EQ(std::count(s.begin(), s.end(), '\n'), 1);
}

TEST(OutputCodecTest, IdHexAndBytesAgree) {
  const Id128 id{0x0123456789abcdef, 0xfedcba9876543210};
  EXPECT_EQ(id.Hex(), "0123456789abcdeffedcba9876543210");
  const std::string bytes = id.ToBytes();
  ASSERT_EQ(bytes.size(), 16u);
  EXPECT_EQ(static_cast<unsigned char>(bytes[0]), 0x01);
  EXPECT_EQ(static_cast<unsigned char>(bytes[15]), 0x10);
  EXPECT_EQ(Id128::FromBytes(bytes), id);
  EXPECT_FALSE(Id128::FromBytes("short").has_value());
}

}  // namespace
}  // namespace streamcombiner::testing
