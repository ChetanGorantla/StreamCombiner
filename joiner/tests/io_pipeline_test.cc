// The threaded pipeline (router shard threads + writer threads) must produce
// exactly what the single-threaded core produces: same batches, same bytes,
// whatever the arrival interleaving, backpressure, or restarts.
#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "absl/synchronization/mutex.h"
#include "core/partition.h"
#include "gtest/gtest.h"
#include "io/metrics.h"
#include "io/router.h"
#include "io/writer.h"
#include "sim_streams.h"
#include "test_util.h"

namespace streamcombiner::testing {
namespace {

Config PipelineConfig() {
  Config c = TestConfig();
  c.batch_max_records = 64;
  c.batch_max_event_span_ms = 2'000;
  c.checkpoint_every_batches = 3;
  return c;
}

SimStreams Streams(uint64_t seed, const Config& cfg) {
  SimParams p;
  p.seed = seed;
  p.num_impressions = 800;
  p.click_window_ms = cfg.click_window_ms;
  p.skew_tolerance_ms = cfg.skew_tolerance_ms;
  p.batch_max_event_span_ms = cfg.batch_max_event_span_ms;
  return GenerateStreams(p);
}

std::vector<Batch> Reference(int32_t partition, const SimStreams& s,
                             const Config& cfg) {
  PartitionCore core(partition, cfg);
  for (const InRecord& r : s.impressions) core.Push(r);
  for (const InRecord& r : s.clicks) core.Push(r);
  // Without end-of-input the final click sentinel waits, as in a worker; it
  // would only open a batch that is never cut, so the batches are the same.
  std::vector<Batch> out;
  core.Run(&out);
  return out;
}

std::string Render(const Batch& b, const Config& cfg) {
  return RenderBatches({b}, cfg);
}

// Records every batch it is asked to write, by (partition, batch_seq).
// A batch written twice (a replay) must render identically.
class RecordingSink : public io::BatchSink {
 public:
  explicit RecordingSink(Config cfg) : cfg_(std::move(cfg)) {}

  io::WriteResult Write(int64_t, const Batch& b) override {
    const std::string r = Render(b, cfg_);
    absl::MutexLock l(mu_);
    auto [it, inserted] = batches_[b.partition].emplace(b.batch_seq, r);
    if (!inserted && it->second != r) ++mismatches_;
    if (b.checkpoint) {
      // The chain a restore would load, as CheckpointStore builds it.
      io::StoredCheckpoint& c = chains_[b.partition];
      if (b.checkpoint->is_snapshot()) {
        c = io::StoredCheckpoint{b.checkpoint->snapshot(), {}};
      } else {
        c.deltas.push_back(b.checkpoint->delta());
      }
    }
    return io::WriteResult::kOk;
  }

  size_t Count(int32_t p) {
    absl::MutexLock l(mu_);
    return batches_[p].size();
  }
  std::string All(int32_t p) {
    absl::MutexLock l(mu_);
    std::string s;
    for (const auto& [seq, r] : batches_[p]) s += r;
    return s;
  }
  std::optional<io::StoredCheckpoint> LastCheckpoint(int32_t p) {
    absl::MutexLock l(mu_);
    auto it = chains_.find(p);
    if (it == chains_.end()) return std::nullopt;
    return it->second;
  }
  int mismatches() {
    absl::MutexLock l(mu_);
    return mismatches_;
  }

 private:
  Config cfg_;
  absl::Mutex mu_;
  std::map<int32_t, std::map<int64_t, std::string>> batches_;
  std::map<int32_t, io::StoredCheckpoint> chains_;
  int mismatches_ = 0;
};

// Shard threads + writer threads wired like the worker (2 + 2 threads, a
// writer queue of 2 so backpressure engages constantly).
struct Pipeline {
  explicit Pipeline(const Config& cfg)
      : sink(cfg),
        writer(
            2, 2, &sink, [this](int32_t p) { router->Wake(p); },
            [](int32_t) {}),
        router_storage(2, &writer) {
    router = &router_storage;
  }
  RecordingSink sink;
  io::Router* router = nullptr;
  io::WriterPool writer;
  io::Router router_storage;
};

bool WaitFor(const std::function<bool()>& done) {
  for (int i = 0; i < 6000; ++i) {
    if (done()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return false;
}

// Feeds records [from_imp, ...) and [from_clk, ...) of each partition in a
// random interleaving of random-sized runs, like a poll thread would.
void Feed(io::Router* router, const std::map<int32_t, SimStreams>& streams,
          std::map<int32_t, std::array<size_t, 2>> pos, double fraction,
          uint64_t seed) {
  std::mt19937_64 rng(seed);
  std::vector<std::pair<int32_t, int>> live;
  for (const auto& [p, s] : streams) {
    live.emplace_back(p, 0);
    live.emplace_back(p, 1);
  }
  while (!live.empty()) {
    const size_t pick = rng() % live.size();
    const auto [p, t] = live[pick];
    const SimStreams& s = streams.at(p);
    const auto& v = t == 0 ? s.impressions : s.clicks;
    const size_t end =
        static_cast<size_t>(static_cast<double>(v.size()) * fraction);
    size_t& i = pos[p][static_cast<size_t>(t)];
    for (size_t n = 1 + rng() % 300; n > 0 && i < end; --n) {
      router->Enqueue(p, v[i++]);
    }
    if (i >= end) live.erase(live.begin() + static_cast<long>(pick));
  }
}

TEST(IoPipelineTest, ThreadedPipelineMatchesSingleThreadedCore) {
  const Config cfg = PipelineConfig();
  std::map<int32_t, SimStreams> streams;
  std::map<int32_t, std::string> want;
  std::map<int32_t, size_t> want_count;
  std::map<int32_t, std::array<size_t, 2>> start;
  for (int32_t p = 0; p < 4; ++p) {
    streams[p] = Streams(50 + static_cast<uint64_t>(p), cfg);
    const std::vector<Batch> ref = Reference(p, streams[p], cfg);
    want[p] = RenderBatches(ref, cfg);
    want_count[p] = ref.size();
    start[p] = {0, 0};
  }
  Pipeline pipe(cfg);
  for (int32_t p = 0; p < 4; ++p) {
    pipe.writer.AddPartition(p, 1);
    pipe.router->AddPartition(p, 1, PartitionCore(p, cfg));
  }
  Feed(pipe.router, streams, start, 1.0, 7);
  for (int32_t p = 0; p < 4; ++p) {
    ASSERT_TRUE(WaitFor([&] { return pipe.sink.Count(p) >= want_count[p]; }))
        << "partition " << p;
    EXPECT_EQ(pipe.sink.All(p), want[p]) << "partition " << p;
  }
  EXPECT_EQ(pipe.sink.mismatches(), 0);
}

// A restart mid-stream: drop the partition (and its open batch), restore it
// from the last checkpoint the writer saw, and redeliver from that
// checkpoint's offsets. Replayed batches must be identical, and the final
// output must equal the uninterrupted reference.
TEST(IoPipelineTest, RestartFromCheckpointReplaysIdentically) {
  const Config cfg = PipelineConfig();
  std::map<int32_t, SimStreams> streams = {{0, Streams(61, cfg)},
                                           {1, Streams(62, cfg)}};
  Pipeline pipe(cfg);
  for (auto& [p, s] : streams) {
    pipe.writer.AddPartition(p, 1);
    pipe.router->AddPartition(p, 1, PartitionCore(p, cfg));
  }
  std::map<int32_t, std::array<size_t, 2>> pos = {{0, {0, 0}}, {1, {0, 0}}};
  Feed(pipe.router, streams, pos, 0.6, 11);
  ASSERT_TRUE(WaitFor([&] { return pipe.sink.LastCheckpoint(0).has_value(); }));

  // "Crash" partition 0 and restore it from its last checkpoint.
  pipe.router->RemovePartition(0);
  pipe.writer.DrainAndRemove(0);
  const io::StoredCheckpoint snap = *pipe.sink.LastCheckpoint(0);
  auto restored =
      PartitionCore::FromSnapshot(0, cfg, snap.snapshot, snap.deltas);
  ASSERT_TRUE(restored.ok()) << restored.status();
  const int64_t next_imp = restored->shard().next_offset(Topic::kImpressions);
  const int64_t next_clk = restored->shard().next_offset(Topic::kClicks);
  pipe.writer.AddPartition(0, 1);
  pipe.router->AddPartition(0, 1, std::move(*restored));
  // Redeliver from a little before the checkpoint: already-processed offsets
  // are ignored by the core.
  pos[0] = {static_cast<size_t>(std::max<int64_t>(0, next_imp - 5)),
            static_cast<size_t>(next_clk)};
  pos[1] = {
      static_cast<size_t>(static_cast<double>(streams[1].impressions.size()) *
                          0.6),
      static_cast<size_t>(static_cast<double>(streams[1].clicks.size()) * 0.6)};
  Feed(pipe.router, streams, pos, 1.0, 12);

  for (auto& [p, s] : streams) {
    const std::vector<Batch> ref = Reference(p, s, cfg);
    ASSERT_TRUE(WaitFor([&] { return pipe.sink.Count(p) >= ref.size(); }));
    EXPECT_EQ(pipe.sink.All(p), RenderBatches(ref, cfg)) << "partition " << p;
  }
  EXPECT_EQ(pipe.sink.mismatches(), 0);
}

// Graceful drain: each partition runs to its next natural cut, which
// carries a checkpoint, and stops. Restoring from that checkpoint and
// continuing gives exactly the uninterrupted output: no batch was cut early
// and none spans the drain.
TEST(IoPipelineTest, DrainStopsAtTheNextBoundaryAndResumesIdentically) {
  const Config cfg = PipelineConfig();
  std::map<int32_t, SimStreams> streams = {{0, Streams(71, cfg)},
                                           {1, Streams(72, cfg)}};
  io::Metrics metrics("");
  RecordingSink sink(cfg);
  io::Router* router = nullptr;
  io::WriterPool writer(
      2, 2, &sink, [&](int32_t p) { router->Wake(p); }, [](int32_t) {});
  io::Router router_storage(2, &writer, &metrics);
  router = &router_storage;
  for (auto& [p, s] : streams) {
    writer.AddPartition(p, 1);
    router->AddPartition(p, 1, PartitionCore(p, cfg));
  }
  std::map<int32_t, std::array<size_t, 2>> pos = {{0, {0, 0}}, {1, {0, 0}}};
  Feed(router, streams, pos, 0.5, 21);
  ASSERT_TRUE(WaitFor([&] { return sink.Count(0) > 2 && sink.Count(1) > 2; }));
  router->StartDrain();
  for (const io::PartitionInfo& i : router->Statuses()) {
    EXPECT_NE(i.state, "RUNNING");
  }
  // The poll thread keeps feeding until every partition reaches a cut.
  pos[0] = {static_cast<size_t>(streams[0].impressions.size() * 0.5),
            static_cast<size_t>(streams[0].clicks.size() * 0.5)};
  pos[1] = {static_cast<size_t>(streams[1].impressions.size() * 0.5),
            static_cast<size_t>(streams[1].clicks.size() * 0.5)};
  Feed(router, streams, pos, 1.0, 22);
  ASSERT_TRUE(WaitFor([&] { return router->AllDrained(); }));
  for (auto& [p, s] : streams) {
    router->RemovePartition(p);
    writer.DrainAndRemove(p);
    const std::optional<io::StoredCheckpoint> snap = sink.LastCheckpoint(p);
    ASSERT_TRUE(snap.has_value());
    // The drain checkpoint is at the end of the last written batch.
    const int64_t drained_at = snap->deltas.empty()
                                   ? snap->snapshot.batch_seq()
                                   : snap->deltas.back().batch_seq();
    EXPECT_EQ(static_cast<size_t>(drained_at), sink.Count(p));

    auto core =
        PartitionCore::FromSnapshot(p, cfg, snap->snapshot, snap->deltas);
    ASSERT_TRUE(core.ok()) << core.status();
    for (const InRecord& r : s.impressions) core->Push(r);
    for (const InRecord& r : s.clicks) core->Push(r);
    std::vector<Batch> rest;
    core->Run(&rest);
    EXPECT_EQ(sink.All(p) + RenderBatches(rest, cfg),
              RenderBatches(Reference(p, s, cfg), cfg))
        << "partition " << p;
  }
  EXPECT_EQ(sink.mismatches(), 0);
  const auto counters = metrics.Counters();
  EXPECT_GT(counters.at("input_impression"), 0);
  EXPECT_GT(counters.at("output_BILLABLE"), 0);
}

}  // namespace
}  // namespace streamcombiner::testing
