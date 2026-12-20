// HANDOFF.md 10.1: checkpoint codec round trip, restore == live state
// (from a snapshot and from snapshot + deltas), and rejection of malformed
// snapshots and chains.
#include "core/checkpoint_codec.h"

#include <array>
#include <string>
#include <utility>
#include <vector>

#include "core/partition.h"
#include "gtest/gtest.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

// Per-topic record lists with offsets assigned in order. Feeding is
// idempotent (PartitionCore::Push ignores offsets it already has), so a live
// core and a restored core can both be fed the whole script and each sees
// exactly the records from its own resume point on.
struct Script {
  std::vector<InRecord> imps;
  std::vector<InRecord> clks;

  int64_t NextImp() const { return static_cast<int64_t>(imps.size()); }
  int64_t NextClk() const { return static_cast<int64_t>(clks.size()); }
  void Add(const InRecord& r) {
    (r.topic == Topic::kImpressions ? imps : clks).push_back(r);
  }
  void FeedAll(PartitionCore& core) const {
    for (const InRecord& r : imps) core.Push(r);
    for (const InRecord& r : clks) core.Push(r);
  }
};

// Stored impressions (one billed), parked clicks, counts pending from empty
// batches, and moved frontiers. With N = 2 the last impression heartbeat stays
// buffered (the merger waits for a click head), so the core ends exactly at a
// batch boundary.
Script BusyScript() {
  Script s;
  s.Add(Hb(Topic::kImpressions, s.NextImp(), 1'000));
  s.Add(Hb(Topic::kClicks, s.NextClk(), 1'000));
  s.Add(Imp(s.NextImp(), Id(1), 700'000, 1, 100));
  s.Add(Imp(s.NextImp(), Id(2), 700'100, 2, 200));
  s.Add(Clk(s.NextClk(), Id(11), Id(1), 700'200));   // billable: Id(1) billed
  s.Add(Clk(s.NextClk(), Id(12), Id(99), 700'300));  // parked
  s.Add(Clk(s.NextClk(), Id(13), Id(99), 700'400));  // parked, same imp
  s.Add(Clk(s.NextClk(), Id(14), Id(98), 700'500));  // parked
  s.Add(Hb(Topic::kImpressions, s.NextImp(), 700'600));
  s.Add(Hb(Topic::kClicks, s.NextClk(), 700'600));
  s.Add(Hb(Topic::kImpressions, s.NextImp(), 700'700));  // stays buffered
  return s;
}

Config CheckpointTestConfig() {
  Config cfg = TestConfig();
  cfg.batch_max_records = 2;  // cuts after every 2 records
  return cfg;
}

PartitionCore RunToBoundary(const Script& s, const Config& cfg,
                            std::vector<Batch>* out) {
  PartitionCore core(0, cfg);
  s.FeedAll(core);
  core.Run(out);
  return core;
}

TEST(CheckpointCodecTest, RoundTripReencodesIdentically) {
  const Config cfg = CheckpointTestConfig();
  std::vector<Batch> out;
  PartitionCore core = RunToBoundary(BusyScript(), cfg, &out);
  ASSERT_TRUE(core.AtBatchBoundary());
  ASSERT_EQ(core.shard().parked_clicks(), 3u);
  ASSERT_EQ(core.shard().impressions_stored(), 2u);
  ASSERT_GT(core.batcher().pending().in_clicks, 0);  // empty batches pending

  const Snapshot snap = core.MakeSnapshot();
  EXPECT_EQ(snap.schema_version(), kCheckpointSchemaVersion);
  EXPECT_EQ(snap.code_version(), cfg.code_version);
  EXPECT_EQ(snap.batch_seq(), static_cast<int64_t>(out.size()));
  EXPECT_EQ(snap.next_imp_offset(), 4);  // the 700'700 heartbeat is not in
  EXPECT_EQ(snap.impressions_size(), 2);
  EXPECT_EQ(snap.parked_size(), 3);
  // Canonical order: impressions by id, parked by click offset.
  EXPECT_EQ(snap.impressions(0).id(), Id(1).ToBytes());
  EXPECT_TRUE(snap.impressions(0).billed());
  EXPECT_FALSE(snap.impressions(1).billed());
  EXPECT_LT(snap.parked(0).offset(), snap.parked(1).offset());

  Snapshot parsed;
  ASSERT_TRUE(parsed.ParseFromString(snap.SerializeAsString()));
  auto restored = PartitionCore::FromSnapshot(0, cfg, parsed);
  ASSERT_TRUE(restored.ok()) << restored.status();
  EXPECT_EQ(restored->MakeSnapshot().SerializeAsString(),
            snap.SerializeAsString());
  EXPECT_EQ(restored->shard().parked_clicks(), 3u);
  EXPECT_EQ(restored->shard().imp_wm(), core.shard().imp_wm());
}

TEST(CheckpointCodecTest, RestoredCoreContinuesExactlyLikeTheLiveOne) {
  const Config cfg = CheckpointTestConfig();
  Script s = BusyScript();
  std::vector<Batch> live_out;
  PartitionCore live = RunToBoundary(s, cfg, &live_out);
  auto restored = PartitionCore::FromSnapshot(0, cfg, live.MakeSnapshot());
  ASSERT_TRUE(restored.ok());

  // Resolve one parked impression, bill a repeat, expire the other parked
  // click, evict every impression.
  s.Add(Imp(s.NextImp(), Id(99), 700'250, 3, 300));
  s.Add(Clk(s.NextClk(), Id(15), Id(1), 700'700));
  s.Add(Hb(Topic::kImpressions, s.NextImp(), 2'000'000));
  s.Add(Hb(Topic::kClicks, s.NextClk(), 2'000'000));
  std::vector<Batch> a;
  std::vector<Batch> b;
  for (auto [core, out] : {std::pair{&live, &a}, std::pair{&*restored, &b}}) {
    s.FeedAll(*core);
    core->MarkEndOfInput(Topic::kImpressions);
    core->MarkEndOfInput(Topic::kClicks);
    core->Run(out);
  }
  ASSERT_GE(a.size(), 2u);
  EXPECT_EQ(RenderBatches(a, cfg), RenderBatches(b, cfg));
  EXPECT_EQ(live.shard().impressions_stored(), 0u);
  EXPECT_EQ(live.shard().parked_clicks(), 0u);
  EXPECT_EQ(restored->shard().parked_clicks(), 0u);
}

TEST(CheckpointCodecTest, PendingCountsSurviveRestore) {
  // An empty batch (heartbeats only) leaves counts pending since cover_start;
  // the next file's summary must include them even across a restore (D-009).
  const Config cfg = CheckpointTestConfig();
  Script s;
  s.Add(Hb(Topic::kImpressions, s.NextImp(), 1'000));
  s.Add(Hb(Topic::kClicks, s.NextClk(), 1'000));
  s.Add(Imp(s.NextImp(), Id(1), 2'000));  // buffered: no click head yet
  std::vector<Batch> out;
  PartitionCore core = RunToBoundary(s, cfg, &out);
  ASSERT_EQ(out.size(), 1u);
  ASSERT_FALSE(out[0].has_file());
  const Snapshot snap = core.MakeSnapshot();
  EXPECT_EQ(snap.pending_in_heartbeats(), 2);
  EXPECT_EQ(snap.cover_start_imp_offset(), 0);

  auto restored = PartitionCore::FromSnapshot(0, cfg, snap);
  ASSERT_TRUE(restored.ok());
  s.Add(Clk(s.NextClk(), Id(2), Id(1), 2'100));
  s.Add(Hb(Topic::kImpressions, s.NextImp(), 3'000));  // unblocks the click
  s.FeedAll(*restored);
  restored->Run(&out);
  ASSERT_EQ(out.size(), 2u);
  ASSERT_TRUE(out[1].has_file());
  EXPECT_EQ(out[1].summary.in_heartbeats, 2);
  EXPECT_EQ(out[1].summary.in_impressions, 1);
  EXPECT_EQ(out[1].summary.in_clicks, 1);
  EXPECT_EQ(out[1].summary.billable, 1);
  EXPECT_EQ(out[1].cover_start, (std::array<int64_t, 2>{0, 0}));
}

TEST(CheckpointCodecTest, RejectsMalformedSnapshots) {
  const Config cfg = CheckpointTestConfig();
  std::vector<Batch> out;
  PartitionCore core = RunToBoundary(BusyScript(), cfg, &out);
  const Snapshot good = core.MakeSnapshot();

  EXPECT_FALSE(PartitionCore::FromSnapshot(1, cfg, good).ok());  // partition

  Snapshot s = good;
  s.set_schema_version("2");
  EXPECT_FALSE(PartitionCore::FromSnapshot(0, cfg, s).ok());

  s = good;
  s.mutable_impressions(0)->set_id("short");
  EXPECT_FALSE(PartitionCore::FromSnapshot(0, cfg, s).ok());

  s = good;
  *s.add_impressions() = s.impressions(0);  // duplicate id
  EXPECT_FALSE(PartitionCore::FromSnapshot(0, cfg, s).ok());

  s = good;
  s.set_imp_frontier(s.impressions(0).event_time_ms() + 10'000);  // expired
  EXPECT_FALSE(PartitionCore::FromSnapshot(0, cfg, s).ok());

  s = good;  // newer than the restored ring holds
  s.mutable_impressions(0)->set_event_time_ms(s.imp_frontier() + 1'000'000'000);
  EXPECT_FALSE(PartitionCore::FromSnapshot(0, cfg, s).ok());

  s = good;  // rings are initialized together
  s.set_click_frontier(kMinTime);
  EXPECT_FALSE(PartitionCore::FromSnapshot(0, cfg, s).ok());

  s = good;
  s.set_cover_start_click_offset(s.next_click_offset() + 1);
  EXPECT_FALSE(PartitionCore::FromSnapshot(0, cfg, s).ok());
}

TEST(CheckpointCodecTest, PushIgnoresAlreadyProcessedOffsets) {
  const Config cfg = CheckpointTestConfig();
  std::vector<Batch> out;
  PartitionCore core = RunToBoundary(BusyScript(), cfg, &out);
  auto restored = PartitionCore::FromSnapshot(0, cfg, core.MakeSnapshot());
  ASSERT_TRUE(restored.ok());
  // Redelivery of offsets below the checkpoint is ignored.
  EXPECT_FALSE(restored->Push(Hb(Topic::kClicks, 0, 1'000)));
  EXPECT_TRUE(restored->Push(
      Hb(Topic::kClicks, core.shard().next_offset(Topic::kClicks), 800'000)));
  EXPECT_FALSE(restored->Push(
      Hb(Topic::kClicks, core.shard().next_offset(Topic::kClicks), 800'000)));
}

// ---- Deltas ---------------------------------------------------------------

// Cuts after every record and never checkpoints on its own, so a test takes
// each checkpoint exactly where it wants one.
Config DeltaTestConfig() {
  Config cfg = TestConfig();
  cfg.batch_max_records = 1;
  cfg.checkpoint_every_batches = 1'000'000;
  cfg.full_snapshot_every_checkpoints = 1'000;
  return cfg;
}

// A live core plus its chain; Check() takes the next checkpoint and
// verifies the chain restores to exactly the live state.
class ChainHarness {
 public:
  ChainHarness() : cfg_(DeltaTestConfig()), core_(0, cfg_) {}

  void Add(const InRecord& r) {
    script_.Add(r);
    core_.Push(r);
    std::vector<Batch> out;
    core_.Run(&out);
  }
  Script& script() { return script_; }

  const Checkpoint& Check() {
    EXPECT_TRUE(core_.AtBatchBoundary());
    chain_.push_back(core_.TakeCheckpoint());
    Snapshot snap;
    std::vector<Delta> deltas;
    for (const Checkpoint& c : chain_) {
      if (c.is_snapshot()) {
        snap = c.snapshot();
        deltas.clear();
      } else {
        deltas.push_back(c.delta());
      }
    }
    auto restored = PartitionCore::FromSnapshot(0, cfg_, snap, deltas);
    EXPECT_TRUE(restored.ok()) << restored.status();
    if (restored.ok()) {
      EXPECT_EQ(restored->MakeSnapshot().SerializeAsString(),
                core_.MakeSnapshot().SerializeAsString());
    }
    return chain_.back();
  }
  const std::vector<Checkpoint>& chain() const { return chain_; }
  const Config& cfg() const { return cfg_; }

 private:
  Config cfg_;
  PartitionCore core_;
  Script script_;
  std::vector<Checkpoint> chain_;
};

TEST(CheckpointDeltaTest, ChainRestoresJoinsBillingEvictionAndReinsertion) {
  ChainHarness h;
  Script& s = h.script();
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 1'000));
  h.Add(Hb(Topic::kClicks, s.NextClk(), 1'000));
  h.Add(Imp(s.NextImp(), Id(1), 1'000));
  // The same click sent twice: two parked clicks with one click id.
  const int64_t dup1 = s.NextClk();
  h.Add(Clk(dup1, Id(21), Id(50), 2'000));
  h.Add(Clk(s.NextClk(), Id(21), Id(50), 2'000));
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 2'100));
  ASSERT_TRUE(h.Check().is_snapshot());

  // Id(50) arrives and joins both copies; a click bills Id(1), which the
  // snapshot already had.
  h.Add(Imp(s.NextImp(), Id(50), 2'500));
  h.Add(Clk(s.NextClk(), Id(22), Id(1), 3'000));
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 3'100));
  const Delta d2 = h.Check().delta();
  ASSERT_EQ(d2.inserted_size(), 1);
  EXPECT_EQ(d2.inserted(0).id(), Id(50).ToBytes());
  EXPECT_TRUE(d2.inserted(0).billed());
  ASSERT_EQ(d2.newly_billed_size(), 1);
  EXPECT_EQ(d2.newly_billed(0), Id(1).ToBytes());
  ASSERT_EQ(d2.parked_removed_offsets_size(), 2);  // by offset, not click id
  EXPECT_EQ(d2.parked_removed_offsets(0), dup1);

  // Past the click window: both impressions are evicted, then Id(1) is
  // stored again with a new time. A click parks for Id(60).
  h.Add(Hb(Topic::kClicks, s.NextClk(), 700'000));
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 700'000));
  h.Add(Imp(s.NextImp(), Id(1), 700'100, 3, 300));
  h.Add(Clk(s.NextClk(), Id(23), Id(60), 700'200));
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 700'300));
  const Delta d3 = h.Check().delta();
  ASSERT_EQ(d3.inserted_size(), 1);
  EXPECT_EQ(d3.inserted(0).cpc_micros(), 300);
  ASSERT_EQ(d3.parked_added_size(), 1);

  // Id(60) joins that click, then the click frontier passes its bin before
  // the next checkpoint: the frontier, not a removal, accounts for it.
  h.Add(Imp(s.NextImp(), Id(60), 700'300));
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 720'000));
  h.Add(Hb(Topic::kClicks, s.NextClk(), 720'000));
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 720'100));
  const Delta d4 = h.Check().delta();
  EXPECT_EQ(d4.parked_removed_offsets_size(), 0);
  EXPECT_GT(d4.click_frontier(), 700'200);
}

TEST(CheckpointDeltaTest, RejectsChainsThatDoNotFit) {
  ChainHarness h;
  Script& s = h.script();
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 1'000));
  h.Add(Hb(Topic::kClicks, s.NextClk(), 1'000));
  h.Add(Clk(s.NextClk(), Id(21), Id(50), 2'000));  // parked
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 2'100));
  h.Check();
  h.Add(Imp(s.NextImp(), Id(1), 2'500));
  h.Add(Hb(Topic::kClicks, s.NextClk(), 2'600));
  h.Check();
  h.Add(Imp(s.NextImp(), Id(50), 3'000));  // joins the parked click
  h.Add(Hb(Topic::kClicks, s.NextClk(), 3'100));
  h.Add(Clk(s.NextClk(), Id(22), Id(1), 3'200));  // bills Id(1)
  h.Add(Hb(Topic::kImpressions, s.NextImp(), 3'300));
  h.Check();
  const Snapshot& snap = h.chain()[0].snapshot();
  const Delta& d1 = h.chain()[1].delta();
  Delta d2 = h.chain()[2].delta();
  ASSERT_EQ(d2.parked_removed_offsets_size(), 1);
  ASSERT_EQ(d2.newly_billed_size(), 1);
  const Config& cfg = h.cfg();
  auto restore = [&](std::vector<Delta> ds, int32_t p = 0) {
    return PartitionCore::FromSnapshot(p, cfg, snap, ds).status();
  };
  ASSERT_TRUE(restore({d1, d2}).ok());
  EXPECT_FALSE(restore({d2, d1}).ok());  // out of order
  EXPECT_FALSE(restore({d1, d1}).ok());  // applied twice
  Delta other = d1;
  other.set_partition(1);
  EXPECT_FALSE(restore({other}).ok());
  Delta missing = d2;
  missing.set_parked_removed_offsets(0, 999);
  EXPECT_FALSE(restore({d1, missing}).ok());
  missing = d2;
  missing.set_newly_billed(0, Id(777).ToBytes());
  EXPECT_FALSE(restore({d1, missing}).ok());
  // Without d1, Id(1) was never inserted, so billing it does not fit.
  EXPECT_FALSE(restore({d2}).ok());
}

}  // namespace
}  // namespace streamcombiner::testing
