// I/O layer pieces with no infrastructure: envelope decoding, failpoints,
// config parsing, and the writer sequence of HANDOFF.md 5.3 against fakes.
#include <string>

#include "core/output_codec.h"
#include "core/partition.h"
#include "events.pb.h"
#include "gtest/gtest.h"
#include "io/ckpt_store.h"
#include "io/config.h"
#include "io/envelope.h"
#include "io/failpoints.h"
#include "io/writer.h"
#include "io_fakes.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

TEST(EnvelopeTest, DecodesEachPayload) {
  Envelope e;
  e.set_event_time_ms(1234);
  Impression* i = e.mutable_impression();
  i->set_impression_id(Id(7).ToBytes());
  i->set_campaign_id(3);
  i->set_ad_id(30);
  i->set_cpc_micros(250'000);
  auto r =
      io::DecodeEnvelope(e.SerializeAsString(), Topic::kImpressions, 42, 9999);
  ASSERT_TRUE(r.ok()) << r.status();
  EXPECT_EQ(r->kind, Kind::kImpression);
  EXPECT_EQ(r->impression_id, Id(7));
  EXPECT_EQ(r->offset, 42);
  EXPECT_EQ(r->event_time_ms, 1234);
  EXPECT_EQ(r->broker_time_ms, 9999);
  EXPECT_EQ(r->cpc_micros, 250'000);

  Envelope c;
  c.set_event_time_ms(5);
  c.mutable_click()->set_click_id(Id(1).ToBytes());
  c.mutable_click()->set_impression_id(Id(7).ToBytes());
  r = io::DecodeEnvelope(c.SerializeAsString(), Topic::kClicks, 0, 0);
  ASSERT_TRUE(r.ok());
  EXPECT_EQ(r->kind, Kind::kClick);
  EXPECT_EQ(r->click_id, Id(1));

  Envelope h;
  h.mutable_heartbeat();
  r = io::DecodeEnvelope(h.SerializeAsString(), Topic::kClicks, 0, 0);
  ASSERT_TRUE(r.ok());
  EXPECT_EQ(r->kind, Kind::kHeartbeat);
}

TEST(EnvelopeTest, RejectsMalformedRecords) {
  EXPECT_FALSE(io::DecodeEnvelope("\xff\xff\xff", Topic::kClicks, 0, 0).ok());
  Envelope none;
  none.set_event_time_ms(1);
  EXPECT_FALSE(
      io::DecodeEnvelope(none.SerializeAsString(), Topic::kClicks, 0, 0).ok());
  Envelope shortid;
  shortid.mutable_impression()->set_impression_id("short");
  EXPECT_FALSE(
      io::DecodeEnvelope(shortid.SerializeAsString(), Topic::kImpressions, 0, 0)
          .ok());
}

TEST(FailpointsTest, ParsesSpecAndRejectsUnknownNames) {
  EXPECT_TRUE(io::ConfigureFailpoints("").ok());
  EXPECT_TRUE(io::ConfigureFailpoints(
                  "after_output_put:0.01, after_ckpt_data:0.02,mid_batch:0")
                  .ok());
  EXPECT_FALSE(io::ConfigureFailpoints("after_everything:0.5").ok());
  EXPECT_FALSE(io::ConfigureFailpoints("mid_batch:1.5").ok());
  EXPECT_FALSE(io::ConfigureFailpoints("mid_batch").ok());
  ASSERT_TRUE(
      io::ConfigureFailpoints("mid_batch:0,after_output_put:0,after_redis:0,"
                              "after_ckpt_data:0,after_ckpt_pointer:0")
          .ok());
  FAILPOINT("after_output_put");  // probability 0: never fires
}

TEST(FailpointsDeathTest, FiringExitsWith137) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(
      {
        (void)io::SetFailpoint("after_ckpt_pointer", 1.0);
        FAILPOINT("after_ckpt_pointer");
      },
      ::testing::ExitedWithCode(137), "FAILPOINT fired: after_ckpt_pointer");
}

TEST(ConfigTest, ParsesOverridesAndRejectsTypos) {
  auto c = io::ParseWorkerConfig(
      R"({"run_id":"A","core":{"batch_max_records":100},"shard_threads":2})");
  ASSERT_TRUE(c.ok()) << c.status();
  EXPECT_EQ(c->core.run_id, "A");
  EXPECT_EQ(c->core.batch_max_records, 100);
  EXPECT_EQ(c->shard_threads, 2);
  EXPECT_EQ(c->core.click_window_ms, 3'600'000);  // default kept
  EXPECT_FALSE(io::ParseWorkerConfig(R"({"run_idd":"A"})").ok());
  EXPECT_FALSE(io::ParseWorkerConfig(R"({"core":{"W":1}})").ok());
  EXPECT_FALSE(io::ParseWorkerConfig(R"({"core":{"bin_width_ms":0}})").ok());
  EXPECT_FALSE(io::ParseWorkerConfig("{").ok());
}

// A batch with one billable record and a checkpoint attached.
Batch CheckpointedBatch(const Config& cfg) {
  PartitionCore core(3, cfg);
  core.Push(Imp(0, Id(1), 1'000));
  core.Push(Clk(0, Id(9), Id(1), 2'000));
  core.Push(Hb(Topic::kImpressions, 1, 900'000));
  core.Push(Hb(Topic::kClicks, 1, 900'000));
  std::vector<Batch> out;
  core.Run(&out);
  EXPECT_FALSE(out.empty());
  for (Batch& b : out) {
    if (b.has_file()) {
      b.checkpoint = core.TakeCheckpoint();  // a core's first: a snapshot
      return b;
    }
  }
  return {};
}

Config WriterTestConfig() {
  Config cfg = TestConfig();
  cfg.run_id = "R";
  cfg.batch_max_records = 3;
  cfg.checkpoint_every_batches = 1000;
  return cfg;
}

TEST(WriterTest, WritesFileThenCheckpointObjectsThenPointer) {
  const Config cfg = WriterTestConfig();
  FakeObjectStore s3;
  FakePartitionTable table;
  ASSERT_TRUE(table.Claim(3).ok());
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  io::S3BatchSink sink(&s3, &ckpt, nullptr, cfg);
  const Batch b = CheckpointedBatch(cfg);
  ASSERT_TRUE(b.has_file());
  s3.fail_next = 2;  // transient errors are retried
  EXPECT_EQ(sink.Write(1, b), io::WriteResult::kOk);

  const std::string key = OutputObjectKey("R", cfg.output_version, b);
  EXPECT_EQ(s3.objects.at(key), EncodeBatchFile(b));
  EXPECT_EQ(s3.meta.at(key).at("code-version"), cfg.code_version);
  const std::string prefix =
      io::CheckpointPrefix("R", 3, 1, b.checkpoint->batch_seq());
  ASSERT_EQ(s3.log.size(), 3u);  // output, snapshot, manifest: in that order
  EXPECT_EQ(s3.log[0], "put_if_absent " + key);
  EXPECT_EQ(s3.log[1], "put " + prefix + "snapshot.pb");
  EXPECT_EQ(s3.log[2], "put " + prefix + "manifest.pb");
  ASSERT_EQ(table.commits.size(), 1u);
  EXPECT_EQ(table.commits[0], prefix + "manifest.pb");

  // The pointer leads back to exactly this snapshot.
  auto loaded = ckpt.Load(*table.Claim(3));
  ASSERT_TRUE(loaded.ok()) << loaded.status();
  ASSERT_TRUE(loaded->has_value());
  EXPECT_EQ((*loaded)->snapshot.SerializeAsString(),
            b.checkpoint->snapshot().SerializeAsString());
  EXPECT_TRUE((*loaded)->deltas.empty());
}

// A snapshot starts a chain; each delta's manifest lists the snapshot and
// every delta so far, and Load returns them in order. A delta is never
// appended to a chain another generation started (HANDOFF.md 12).
TEST(CheckpointStoreTest, ManifestsListTheChainOfOneGeneration) {
  Config cfg = TestConfig();
  cfg.batch_max_records = 1;  // every record cuts: always at a boundary
  cfg.checkpoint_every_batches = 1'000'000;
  cfg.full_snapshot_every_checkpoints = 1000;
  PartitionCore core(3, cfg);
  std::vector<Checkpoint> chain;
  int64_t t = 1'000;
  for (int64_t i = 0; i < 3; ++i, t += 1'000) {
    core.Push(Imp(i, Id(100 + static_cast<uint64_t>(i)), t));
    core.Push(Clk(i, Id(900 + static_cast<uint64_t>(i)), Id(100), t + 10));
    std::vector<Batch> out;
    core.Run(&out);
    ASSERT_TRUE(core.AtBatchBoundary());
    chain.push_back(core.TakeCheckpoint());
  }
  ASSERT_TRUE(chain[0].is_snapshot());
  ASSERT_FALSE(chain[1].is_snapshot());

  FakeObjectStore s3;
  FakePartitionTable table;
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  // A delta with no snapshot before it, or of another generation, is refused.
  EXPECT_TRUE(absl::IsInternal(ckpt.WriteObjects(2, chain[1]).status()));
  ASSERT_TRUE(ckpt.WriteObjects(2, chain[0]).ok());
  EXPECT_TRUE(absl::IsInternal(ckpt.WriteObjects(3, chain[1]).status()));
  ASSERT_TRUE(ckpt.WriteObjects(2, chain[1]).ok());
  const absl::StatusOr<std::string> last = ckpt.WriteObjects(2, chain[2]);
  ASSERT_TRUE(last.ok()) << last.status();

  Manifest m;
  ASSERT_TRUE(m.ParseFromString(s3.objects.at(*last)));
  EXPECT_EQ(
      m.snapshot_key(),
      io::CheckpointPrefix("R", 3, 2, chain[0].batch_seq()) + "snapshot.pb");
  ASSERT_EQ(m.delta_keys_size(), 2);
  EXPECT_EQ(m.delta_keys(1),
            io::CheckpointPrefix("R", 3, 2, chain[2].batch_seq()) + "delta.pb");

  io::PartitionClaim claim;
  claim.generation = 2;
  claim.manifest_key = *last;
  auto loaded = ckpt.Load(claim);
  ASSERT_TRUE(loaded.ok()) << loaded.status();
  ASSERT_TRUE(loaded->has_value());
  ASSERT_EQ((*loaded)->deltas.size(), 2u);
  auto restored = PartitionCore::FromSnapshot(3, cfg, (*loaded)->snapshot,
                                              (*loaded)->deltas);
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ(restored->MakeSnapshot().SerializeAsString(),
            core.MakeSnapshot().SerializeAsString());

  // A new snapshot (a new owner's first checkpoint) starts a new chain.
  PartitionCore next(3, cfg);
  ASSERT_TRUE(ckpt.WriteObjects(4, next.TakeCheckpoint()).ok());
  EXPECT_TRUE(absl::IsInternal(ckpt.WriteObjects(2, chain[2]).status()));
}

TEST(WriterTest, ReplayOfIdenticalBytesIsFineDifferentBytesAreDetected) {
  const Config cfg = WriterTestConfig();
  FakeObjectStore s3;
  FakePartitionTable table;
  ASSERT_TRUE(table.Claim(3).ok());
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  io::S3BatchSink sink(&s3, &ckpt, nullptr, cfg);
  Batch b = CheckpointedBatch(cfg);
  EXPECT_EQ(sink.Write(1, b), io::WriteResult::kOk);
  EXPECT_EQ(sink.Write(1, b), io::WriteResult::kOk);  // replay after a crash
  EXPECT_EQ(sink.nondeterminism_detected(), 0);
  const std::string key = OutputObjectKey("R", cfg.output_version, b);
  const std::string original = s3.objects.at(key);

  b.records[0].cost_micros += 1;  // same key, different bytes
  EXPECT_EQ(sink.Write(1, b), io::WriteResult::kOk);
  EXPECT_EQ(sink.nondeterminism_detected(), 1);
  EXPECT_EQ(s3.objects.at(key), original);  // never overwritten
}

TEST(WriterTest, PointerConditionFailureIsFenced) {
  const Config cfg = WriterTestConfig();
  FakeObjectStore s3;
  FakePartitionTable table;
  ASSERT_TRUE(table.Claim(3).ok());
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  io::S3BatchSink sink(&s3, &ckpt, nullptr, cfg);
  EXPECT_EQ(sink.Write(/*gen=*/2, CheckpointedBatch(cfg)),
            io::WriteResult::kFenced);
  EXPECT_TRUE(table.commits.empty());
}

TEST(WriterTest, SpendIsAppliedBeforeTheCheckpointCommits) {
  const Config cfg = WriterTestConfig();
  FakeObjectStore s3;
  FakePartitionTable table;
  ASSERT_TRUE(table.Claim(3).ok());
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  FakeSpendStore redis;
  io::SpendApplier spend(&redis, 100, [](int32_t) {});
  io::S3BatchSink sink(&s3, &ckpt, &spend, cfg);
  const Batch b = CheckpointedBatch(cfg);
  ASSERT_FALSE(b.spend.empty());
  EXPECT_EQ(sink.Write(1, b), io::WriteResult::kOk);
  // Applied inline (Redis up), so it is in before the pointer moved.
  EXPECT_EQ(redis.applied.at(3), b.batch_seq);
  EXPECT_EQ(redis.spend.at({b.spend[0].utc_day, b.spend[0].campaign_id}),
            b.spend[0].micros);
  EXPECT_EQ(table.commits.size(), 1u);
  EXPECT_EQ(sink.Write(1, b), io::WriteResult::kOk);  // replay: DUPLICATE
  EXPECT_EQ(redis.spend.at({b.spend[0].utc_day, b.spend[0].campaign_id}),
            b.spend[0].micros);
}

TEST(WriterTest, RedisDownDoesNotBlockOutputOrCheckpoints) {
  const Config cfg = WriterTestConfig();
  FakeObjectStore s3;
  FakePartitionTable table;
  ASSERT_TRUE(table.Claim(3).ok());
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  FakeSpendStore redis;
  redis.SetDown(true);
  io::SpendApplier spend(&redis, 100, [](int32_t) {});
  io::S3BatchSink sink(&s3, &ckpt, &spend, cfg);
  EXPECT_EQ(sink.Write(1, CheckpointedBatch(cfg)), io::WriteResult::kOk);
  EXPECT_EQ(table.commits.size(), 1u);  // invariant 9
  EXPECT_EQ(spend.Pending(3), 1u);
}

TEST(WriterTest, RedisFencedStopsBeforeTheCheckpoint) {
  const Config cfg = WriterTestConfig();
  FakeObjectStore s3;
  FakePartitionTable table;
  ASSERT_TRUE(table.Claim(3).ok());
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  FakeSpendStore redis;
  redis.gen[3] = 2;  // a newer owner already wrote spend
  io::SpendApplier spend(&redis, 100, [](int32_t) {});
  io::S3BatchSink sink(&s3, &ckpt, &spend, cfg);
  EXPECT_EQ(sink.Write(1, CheckpointedBatch(cfg)), io::WriteResult::kFenced);
  EXPECT_TRUE(table.commits.empty());
}

TEST(FakePartitionTableTest, EveryClaimIsANewGeneration) {
  FakePartitionTable table;
  EXPECT_EQ(table.Claim(4)->generation, 1);
  EXPECT_EQ(table.Claim(4)->generation, 2);
  EXPECT_EQ(*table.CurrentGeneration(4), 2);
}

TEST(CheckpointStoreTest, NoPointerMeansFreshStart) {
  FakeObjectStore s3;
  FakePartitionTable table;
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  auto loaded = ckpt.Load(*table.Claim(0));
  ASSERT_TRUE(loaded.ok());
  EXPECT_FALSE(loaded->has_value());
}

}  // namespace
}  // namespace streamcombiner::testing
