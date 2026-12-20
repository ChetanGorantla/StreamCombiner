// HANDOFF.md 10.2: property and simulation tests over seeded messy streams.
//   1. Chunking invariance   2. Crash invariance   3. Conservation   4. Billing
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "core/partition.h"
#include "gtest/gtest.h"
#include "sim_streams.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

constexpr int kNumDatasets = 20;
constexpr int kImp = TopicIndex(Topic::kImpressions);
constexpr int kClk = TopicIndex(Topic::kClicks);

// Trials per property (HANDOFF.md 11: phase 1 is done at 200). Override with
// SC_SIM_TRIALS for longer soak runs.
int NumTrials() {
  if (const char* v = std::getenv("SC_SIM_TRIALS")) return std::atoi(v);
  return 200;
}

// Three batching regimes so both cut rules fire often and rarely.
// Delta chains of length 3, unbounded, and 1 (snapshots only).
Config SimConfig(int variant) {
  Config c = TestConfig();
  c.checkpoint_every_batches = 3;
  switch (variant % 3) {
    case 0:
      c.batch_max_records = 64;
      c.batch_max_event_span_ms = 2'000;
      c.full_snapshot_every_checkpoints = 4;
      break;
    case 1:
      c.batch_max_records = 500;
      c.batch_max_event_span_ms = 500;
      c.full_snapshot_every_checkpoints = 1'000'000;
      break;
    default:
      c.batch_max_records = 7;
      c.batch_max_event_span_ms = 10'000;
      c.full_snapshot_every_checkpoints = 1;
      break;
  }
  return c;
}

// A core's checkpoint chain as a restore would load it, through bytes.
class Chain {
 public:
  void Add(const Checkpoint& c) {
    if (c.is_snapshot()) {
      snapshot_ = c.snapshot().SerializeAsString();
      deltas_.clear();
    } else {
      deltas_.push_back(c.delta().SerializeAsString());
    }
  }
  bool empty() const { return snapshot_.empty(); }
  size_t deltas() const { return deltas_.size(); }

  absl::StatusOr<PartitionCore> Restore(const Config& cfg) const {
    Snapshot s;
    if (!s.ParseFromString(snapshot_)) return absl::DataLossError("snapshot");
    std::vector<Delta> ds(deltas_.size());
    for (size_t i = 0; i < ds.size(); ++i) {
      if (!ds[i].ParseFromString(deltas_[i])) {
        return absl::DataLossError("delta");
      }
    }
    return PartitionCore::FromSnapshot(0, cfg, s, ds);
  }

 private:
  std::string snapshot_;
  std::vector<std::string> deltas_;
};

struct Dataset {
  Config cfg;
  SimStreams streams;
  std::vector<Batch> reference;  // one record at a time, arrival order
  std::string rendered;
};

// Reference: deliver one record at a time in broker-time (arrival) order
// across both topics, running the core after every record.
std::vector<Batch> RunOneAtATime(const SimStreams& s, const Config& cfg,
                                 std::unique_ptr<PartitionCore>* final_core) {
  auto core = std::make_unique<PartitionCore>(0, cfg);
  std::vector<Batch> out;
  size_t i = 0;
  size_t j = 0;
  while (i < s.impressions.size() || j < s.clicks.size()) {
    const bool take_imp =
        j == s.clicks.size() ||
        (i < s.impressions.size() &&
         s.impressions[i].broker_time_ms <= s.clicks[j].broker_time_ms);
    core->Push(take_imp ? s.impressions[i++] : s.clicks[j++]);
    core->Run(&out);
  }
  core->MarkEndOfInput(Topic::kImpressions);
  core->MarkEndOfInput(Topic::kClicks);
  core->Run(&out);
  if (final_core) *final_core = std::move(core);
  return out;
}

const std::vector<Dataset>& Datasets() {
  static const std::vector<Dataset>* datasets = [] {
    auto* v = new std::vector<Dataset>();
    for (int d = 0; d < kNumDatasets; ++d) {
      Dataset ds;
      ds.cfg = SimConfig(d);
      SimParams p;
      p.seed = 1000 + static_cast<uint64_t>(d);
      p.click_window_ms = ds.cfg.click_window_ms;
      p.skew_tolerance_ms = ds.cfg.skew_tolerance_ms;
      p.batch_max_event_span_ms = ds.cfg.batch_max_event_span_ms;
      p.stale_first = d % 2 == 1;
      if (d % 4 == 2) p.outage_ms = 7'200'000;  // 2 h, far beyond the ring
      ds.streams = GenerateStreams(p);
      ds.reference = RunOneAtATime(ds.streams, ds.cfg, nullptr);
      ds.rendered = RenderBatches(ds.reference, ds.cfg);
      v->push_back(std::move(ds));
    }
    return v;
  }();
  return *datasets;
}

// Feeds the streams in random-sized chunks with random topic interleaving,
// sometimes running the core between chunks and sometimes not.
class ChunkFeeder {
 public:
  ChunkFeeder(const SimStreams& s, uint64_t seed) : s_(s), rng_(seed) {}

  bool Done() const {
    return pos_[kImp] == s_.impressions.size() &&
           pos_[kClk] == s_.clicks.size();
  }

  void FeedChunk(PartitionCore* core) {
    const int topic = (pos_[kImp] == s_.impressions.size()) ? kClk
                      : (pos_[kClk] == s_.clicks.size())
                          ? kImp
                          : static_cast<int>(rng_() % 2);
    const auto& v = topic == kImp ? s_.impressions : s_.clicks;
    const size_t n = 1 + rng_() % 200;
    for (size_t k = 0; k < n && pos_[topic] < v.size(); ++k) {
      core->Push(v[pos_[topic]++]);
    }
  }

  bool ShouldRun() { return rng_() % 4 != 0; }

  // After a restore, input resumes at the checkpoint's offsets (offset ==
  // index in these streams).
  void Rewind(int64_t imp_offset, int64_t click_offset) {
    pos_[kImp] = static_cast<size_t>(imp_offset);
    pos_[kClk] = static_cast<size_t>(click_offset);
  }

  std::mt19937_64& rng() { return rng_; }

 private:
  const SimStreams& s_;
  std::mt19937_64 rng_;
  std::array<size_t, 2> pos_ = {0, 0};
};

// Shows where two renderings first differ.
std::string FirstDiff(const std::string& a, const std::string& b) {
  size_t i = 0;
  while (i < a.size() && i < b.size() && a[i] == b[i]) ++i;
  const size_t from = i < 200 ? 0 : i - 200;
  return "first difference at byte " + std::to_string(i) + "\n--- want:\n" +
         a.substr(from, 400) + "\n--- got:\n" + b.substr(from, 400);
}

// ---- 1. Chunking invariance
// ---------------------------------------------------

TEST(SimTest, ChunkingInvariance) {
  const auto& datasets = Datasets();
  const int trials = NumTrials();
  for (int trial = 0; trial < trials; ++trial) {
    const Dataset& ds = datasets[trial % kNumDatasets];
    PartitionCore core(0, ds.cfg);
    ChunkFeeder feeder(ds.streams, 7'000 + static_cast<uint64_t>(trial));
    std::vector<Batch> out;
    while (!feeder.Done()) {
      feeder.FeedChunk(&core);
      if (feeder.ShouldRun()) core.Run(&out);
    }
    core.MarkEndOfInput(Topic::kImpressions);
    core.MarkEndOfInput(Topic::kClicks);
    core.Run(&out);

    const std::string got = RenderBatches(out, ds.cfg);
    ASSERT_EQ(got.size(), ds.rendered.size()) << "trial " << trial;
    ASSERT_TRUE(got == ds.rendered)
        << "trial " << trial << " " << FirstDiff(ds.rendered, got);
  }
}

// ---- 2. Crash invariance
// ------------------------------------------------------

TEST(SimTest, CrashInvariance) {
  const auto& datasets = Datasets();
  const int trials = NumTrials();
  int total_crashes = 0;
  for (int trial = 0; trial < trials; ++trial) {
    const Dataset& ds = datasets[trial % kNumDatasets];
    const int total = static_cast<int>(ds.reference.size());
    ASSERT_GT(total, 10);
    ChunkFeeder feeder(ds.streams, 9'000 + static_cast<uint64_t>(trial));

    // 1-3 crash points: crash right after batch index c has been cut.
    std::vector<int> crashes;
    const int n_crashes = 1 + static_cast<int>(feeder.rng()() % 3);
    for (int k = 0; k < n_crashes; ++k) {
      crashes.push_back(static_cast<int>(feeder.rng()() % (total - 1)));
    }
    std::sort(crashes.begin(), crashes.end());
    crashes.erase(std::unique(crashes.begin(), crashes.end()), crashes.end());

    auto core = std::make_unique<PartitionCore>(0, ds.cfg);
    Chain chain;  // the current core's checkpoints
    std::vector<Batch> out;
    size_t next_crash = 0;
    bool eof = false;
    while (true) {
      const int limit =
          next_crash < crashes.size()
              ? crashes[next_crash] + 1 - static_cast<int>(out.size())
              : PartitionCore::kUnlimited;
      ASSERT_GE(limit, 1);
      const size_t before = out.size();
      core->Run(&out, limit);
      for (size_t i = before; i < out.size(); ++i) {
        if (out[i].checkpoint) chain.Add(*out[i].checkpoint);
      }

      if (next_crash < crashes.size() &&
          static_cast<int>(out.size()) == crashes[next_crash] + 1) {
        // Checkpoint at this boundary (a snapshot or the next delta), then
        // discard the core along with everything it had buffered and
        // restore from the chain, through bytes.
        ASSERT_TRUE(core->AtBatchBoundary());
        const std::string live = core->MakeSnapshot().SerializeAsString();
        // As the router does for drain, a boundary that already carries
        // a checkpoint gets no second one.
        if (!out.back().checkpoint) chain.Add(core->TakeCheckpoint());
        core.reset();
        auto restored = chain.Restore(ds.cfg);
        ASSERT_TRUE(restored.ok()) << restored.status();
        core = std::make_unique<PartitionCore>(std::move(*restored));
        chain = Chain();  // the new core starts its own chain
        // Restored state re-encodes to the same canonical bytes.
        ASSERT_EQ(core->MakeSnapshot().SerializeAsString(), live);
        feeder.Rewind(core->shard().next_offset(Topic::kImpressions),
                      core->shard().next_offset(Topic::kClicks));
        eof = false;
        ++next_crash;
        ++total_crashes;
        continue;
      }
      if (feeder.Done()) {
        if (eof) break;
        core->MarkEndOfInput(Topic::kImpressions);
        core->MarkEndOfInput(Topic::kClicks);
        eof = true;
        continue;
      }
      feeder.FeedChunk(core.get());
    }

    const std::string got = RenderBatches(out, ds.cfg);
    ASSERT_TRUE(got == ds.rendered)
        << "trial " << trial << " crashes after batches {"
        << ::testing::PrintToString(crashes) << "} "
        << FirstDiff(ds.rendered, got);
  }
  EXPECT_GE(total_crashes, trials);
}

// ---- 3. Conservation and 4. Billing
// -------------------------------------------

TEST(SimTest, ConservationAndBilling) {
  int64_t statuses_seen[6] = {0, 0, 0, 0, 0, 0};
  for (int d = 0; d < kNumDatasets; ++d) {
    const Dataset& ds = Datasets()[d];
    std::unique_ptr<PartitionCore> core;
    const std::vector<Batch> batches = RunOneAtATime(ds.streams, ds.cfg, &core);
    SCOPED_TRACE("dataset " + std::to_string(d));

    // 3. Every consumed click produced exactly one output record. The
    //    terminal heartbeat flushed every parked click.
    int64_t records = 0;
    for (const Batch& b : batches)
      records += static_cast<int64_t>(b.records.size());
    EXPECT_EQ(records, ds.streams.num_clicks);
    EXPECT_EQ(core->shard().parked_clicks(), 0u);

    // Summaries: offsets contiguous across files (starting at 0), batches
    // contiguous, and sum(in_clicks) over files plus the still-pending count
    // equals the clicks consumed. Status counts match the records.
    std::array<int64_t, 2> prev_end = {0, 0};
    std::array<int64_t, 2> prev_batch_end = {0, 0};
    int64_t in_clicks = 0;
    int64_t out_records = 0;
    int64_t seq = 0;
    for (const Batch& b : batches) {
      EXPECT_EQ(b.batch_seq, seq++);
      EXPECT_EQ(b.start_offsets, prev_batch_end);
      prev_batch_end = b.end_offsets;
      if (!b.has_file()) continue;
      EXPECT_EQ(b.cover_start, prev_end);
      prev_end = b.end_offsets;
      const BatchCounts& c = b.summary;
      in_clicks += c.in_clicks;
      out_records += static_cast<int64_t>(b.records.size());
      // Conservation at every file: the clicks not yet output are parked.
      EXPECT_EQ(in_clicks, out_records + b.pending_clicks);
      EXPECT_EQ(
          c.billable + c.non_billable + c.unjoined + c.invalid + c.quarantined,
          static_cast<int64_t>(b.records.size()));
      int64_t spend = 0;
      for (const SpendEntry& e : b.spend) spend += e.micros;
      int64_t billed = 0;
      for (const OutRecord& r : b.records) billed += r.cost_micros;
      EXPECT_EQ(spend, billed);
    }
    EXPECT_EQ(in_clicks + core->batcher().pending().in_clicks,
              ds.streams.num_clicks);

    // 4. Billing: at most one billable per impression and per click id, every
    //    billable click is valid against the true impression, and is charged
    //    that impression's price.
    absl::flat_hash_map<Id128, int> billable_per_imp;
    absl::flat_hash_map<Id128, int> billable_per_click;
    for (const Batch& b : batches) {
      for (const OutRecord& r : b.records) {
        ++statuses_seen[static_cast<int>(r.status)];
        if (r.status != Status::kBillable) {
          EXPECT_EQ(r.cost_micros, 0);
          continue;
        }
        EXPECT_EQ(++billable_per_imp[r.impression_id], 1)
            << r.impression_id.Hex();
        EXPECT_EQ(++billable_per_click[r.click_id], 1) << r.click_id.Hex();
        auto it = ds.streams.impression_truth.find(r.impression_id);
        ASSERT_NE(it, ds.streams.impression_truth.end());
        const InRecord& imp = it->second;
        const int64_t delta = r.click_time_ms - imp.event_time_ms;
        EXPECT_LE(delta, ds.cfg.click_window_ms);
        EXPECT_GE(delta, -ds.cfg.skew_tolerance_ms);
        EXPECT_EQ(r.impression_time_ms, imp.event_time_ms);
        EXPECT_EQ(r.cost_micros, imp.cpc_micros);
        EXPECT_EQ(r.campaign_id, imp.campaign_id);
      }
    }
  }
  // The generator must actually exercise every status.
  for (int s = 0; s < 6; ++s) {
    EXPECT_GT(statuses_seen[s], 0) << "status " << s << " never produced";
  }
}

// restore(snapshot + deltas) == live state (HANDOFF.md 4.8, 10.1), for
// every dataset: at each checkpoint the core attaches (every K batches),
// the chain so far restores to exactly the live state at that boundary.
TEST(SimTest, CheckpointChainsRestoreTheLiveState) {
  size_t longest = 0;
  for (const Dataset& ds : Datasets()) {
    const SimStreams& s = ds.streams;
    PartitionCore core(0, ds.cfg);
    Chain chain;
    int checked = 0;
    int deltas = 0;
    std::vector<Batch> out;
    // One record at a time, cutting one batch per Run(): the core is at
    // each attached checkpoint's boundary when Run returns.
    auto run = [&]() {
      while (core.Run(&out, 1) == 1) {
        const Batch& b = out.back();
        if (!b.checkpoint) continue;
        ASSERT_EQ(b.batch_seq % ds.cfg.checkpoint_every_batches,
                  ds.cfg.checkpoint_every_batches - 1);
        ASSERT_EQ(b.checkpoint->batch_seq(), b.batch_seq + 1);
        chain.Add(*b.checkpoint);
        deltas += b.checkpoint->is_snapshot() ? 0 : 1;
        longest = std::max(longest, chain.deltas());
        auto restored = chain.Restore(ds.cfg);
        ASSERT_TRUE(restored.ok()) << restored.status();
        ASSERT_EQ(restored->MakeSnapshot().SerializeAsString(),
                  core.MakeSnapshot().SerializeAsString())
            << "batch " << b.batch_seq;
        EXPECT_EQ(restored->shard().next_offset(Topic::kImpressions),
                  b.end_offsets[kImp]);
        EXPECT_EQ(restored->shard().next_offset(Topic::kClicks),
                  b.end_offsets[kClk]);
        ++checked;
      }
    };
    size_t i = 0;
    size_t j = 0;
    while (i < s.impressions.size() || j < s.clicks.size()) {
      const bool take_imp =
          j == s.clicks.size() ||
          (i < s.impressions.size() &&
           s.impressions[i].broker_time_ms <= s.clicks[j].broker_time_ms);
      core.Push(take_imp ? s.impressions[i++] : s.clicks[j++]);
      run();
    }
    core.MarkEndOfInput(Topic::kImpressions);
    core.MarkEndOfInput(Topic::kClicks);
    run();
    EXPECT_GT(checked, 3);
    if (ds.cfg.full_snapshot_every_checkpoints > 1) EXPECT_GT(deltas, 0);
    EXPECT_EQ(RenderBatches(out, ds.cfg), ds.rendered);
  }
  EXPECT_GT(longest, 10u);  // the unbounded variant builds long chains
}

}  // namespace
}  // namespace streamcombiner::testing
