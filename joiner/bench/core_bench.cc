// Core benchmarks (HANDOFF.md 10.4): partition throughput at 1M and 10M
// stored impressions, Id128 vs std::string map keys, eviction cost, output
// encoder and checkpoint codec throughput. Results: docs/RESULTS.md.
#include <benchmark/benchmark.h>

#include <cmath>
#include <cstdint>
#include <memory>
#include <queue>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "core/ids.h"
#include "core/output_codec.h"
#include "core/partition.h"
#include "core/types.h"

namespace streamcombiner {
namespace {

uint64_t SplitMix(uint64_t* s) {
  uint64_t z = (*s += 0x9e3779b97f4a7c15ULL);
  z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
  z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
  return z ^ (z >> 31);
}

constexpr int64_t kStartMs = 1'767'225'600'000;  // 2026-01-01T00:00:00Z

// One partition's steady-state input: impressions evenly spaced so that a
// click window W holds `stored` of them, 2% of them clicked after an
// exponential delay (mean 30 s, the generator's default), and heartbeats on
// both topics every 200 ms. Both topics come out in event-time order.
class Stream {
 public:
  Stream(const Config& cfg, int64_t stored)
      : step_us_(cfg.click_window_ms * 1000 / stored) {}

  // Appends the next `imps` impressions (with the clicks and heartbeats
  // that fall between them) to the two topics.
  void Next(int64_t imps, std::vector<InRecord>* imp_topic,
            std::vector<InRecord>* click_topic) {
    for (int64_t i = 0; i < imps; ++i) {
      t_us_ += step_us_;
      const int64_t t = kStartMs + t_us_ / 1000;
      while (!clicks_.empty() && clicks_.top().event_time_ms <= t) {
        InRecord c = clicks_.top();
        clicks_.pop();
        c.offset = click_off_++;
        click_topic->push_back(c);
      }
      while (next_hb_ <= t) {
        imp_topic->push_back(Hb(Topic::kImpressions, imp_off_++, next_hb_));
        click_topic->push_back(Hb(Topic::kClicks, click_off_++, next_hb_));
        next_hb_ += 200;
      }
      InRecord r;
      r.topic = Topic::kImpressions;
      r.kind = Kind::kImpression;
      r.offset = imp_off_++;
      r.event_time_ms = r.broker_time_ms = t;
      r.impression_id = Id128{SplitMix(&rng_), SplitMix(&rng_)};
      r.campaign_id = static_cast<int64_t>(SplitMix(&rng_) % 50);
      r.ad_id = r.campaign_id * 10;
      r.cpc_micros = 250'000;
      imp_topic->push_back(r);
      if (SplitMix(&rng_) % 100 < 2) {
        const double u =
            static_cast<double>(SplitMix(&rng_) >> 11) * 0x1.0p-53 + 1e-12;
        InRecord c;
        c.topic = Topic::kClicks;
        c.kind = Kind::kClick;
        c.event_time_ms = c.broker_time_ms =
            t + static_cast<int64_t>(-30'000.0 * std::log(u)) % 3'600'000;
        c.impression_id = r.impression_id;
        c.click_id = Id128{SplitMix(&rng_), SplitMix(&rng_)};
        c.impression_time_ms = t;
        clicks_.push(c);
      }
    }
  }

  int64_t next_offset(Topic t) const {
    return t == Topic::kImpressions ? imp_off_ : click_off_;
  }

 private:
  static InRecord Hb(Topic topic, int64_t offset, int64_t t) {
    InRecord r;
    r.topic = topic;
    r.kind = Kind::kHeartbeat;
    r.offset = offset;
    r.event_time_ms = r.broker_time_ms = t;
    return r;
  }
  struct Later {
    bool operator()(const InRecord& a, const InRecord& b) const {
      return a.event_time_ms > b.event_time_ms;
    }
  };

  int64_t step_us_;
  int64_t t_us_ = 0;
  int64_t next_hb_ = kStartMs;
  int64_t imp_off_ = 0;
  int64_t click_off_ = 0;
  uint64_t rng_ = 42;
  std::priority_queue<InRecord, std::vector<InRecord>, Later> clicks_;
};

// HANDOFF.md 3.4 defaults (W = 1 h, N = 5000, T = 2 s, K = 15), with a
// delta at every checkpoint after the first: what a shard thread does
// between full snapshots. Full snapshots are measured on their own.
Config BenchConfig() {
  Config c;
  c.full_snapshot_every_checkpoints = 1'000'000'000;
  return c;
}

// Checkpoints only where a benchmark takes them.
Config ManualCheckpointConfig() {
  Config c = BenchConfig();
  c.checkpoint_every_batches = 1'000'000'000;
  return c;
}

// Feeds `imps` impressions' worth of input through the core in chunks.
int64_t Feed(PartitionCore* core, Stream* stream, int64_t imps,
             std::vector<Batch>* batches) {
  int64_t records = 0;
  std::vector<InRecord> a, b;
  for (int64_t done = 0; done < imps;) {
    const int64_t n = std::min<int64_t>(100'000, imps - done);
    a.clear();
    b.clear();
    stream->Next(n, &a, &b);
    for (const InRecord& r : a) core->Push(r);
    for (const InRecord& r : b) core->Push(r);
    core->Run(batches);
    batches->clear();
    records += static_cast<int64_t>(a.size() + b.size());
    done += n;
  }
  return records;
}

// Fills a core to its steady state: one click window of impressions, so
// eviction keeps pace with insertion from here on.
std::unique_ptr<PartitionCore> Prefilled(const Config& cfg, int64_t stored,
                                         Stream* stream) {
  auto core = std::make_unique<PartitionCore>(0, cfg);
  std::vector<Batch> batches;
  Feed(core.get(), stream, stored + stored / 20, &batches);
  return core;
}

// Records/s through one partition's core (merge, join, evict, batch, delta
// checkpoints) on one thread, at a steady-state store of state.range(0)
// impressions.
void BM_PartitionThroughput(benchmark::State& state) {
  const Config cfg = BenchConfig();
  const int64_t stored = state.range(0);
  Stream stream(cfg, stored);
  auto core = Prefilled(cfg, stored, &stream);
  std::vector<InRecord> a, b;
  stream.Next(2'000'000, &a, &b);
  std::vector<Batch> batches;
  for (auto _ : state) {
    for (const InRecord& r : a) core->Push(r);
    for (const InRecord& r : b) core->Push(r);
    core->Run(&batches);
  }
  state.SetItemsProcessed(static_cast<int64_t>(a.size() + b.size()));
  state.counters["stored"] =
      static_cast<double>(core->shard().impressions_stored());
  state.counters["state_bytes_per_stored"] =
      static_cast<double>(core->shard().StateBytes()) /
      static_cast<double>(core->shard().impressions_stored());
  state.counters["batches"] = static_cast<double>(batches.size());
}
BENCHMARK(BM_PartitionThroughput)
    ->Arg(1'000'000)
    ->Arg(10'000'000)
    ->Iterations(1)
    ->Unit(benchmark::kMillisecond);

// flat_hash_map keyed by Id128 vs by the same 16 bytes as std::string
// (HANDOFF.md 12: no std::string ids in hot state). Insert all, then look
// each up once.
template <typename K>
K Key(const Id128& id);
template <>
Id128 Key<Id128>(const Id128& id) {
  return id;
}
template <>
std::string Key<std::string>(const Id128& id) {
  return id.ToBytes();
}

template <typename K>
void BM_MapKey(benchmark::State& state) {
  const int64_t n = state.range(0);
  std::vector<K> keys;
  keys.reserve(static_cast<size_t>(n));
  uint64_t rng = 7;
  for (int64_t i = 0; i < n; ++i) {
    keys.push_back(Key<K>(Id128{SplitMix(&rng), SplitMix(&rng)}));
  }
  size_t bytes = 0;
  for (auto _ : state) {
    absl::flat_hash_map<K, StoredImpression> m;
    for (const K& k : keys) m.emplace(k, StoredImpression{});
    int64_t hits = 0;
    for (const K& k : keys) hits += m.contains(k) ? 1 : 0;
    benchmark::DoNotOptimize(hits);
    bytes = m.capacity() * (sizeof(typename decltype(m)::value_type) + 1);
  }
  state.SetItemsProcessed(state.iterations() * n * 2);  // inserts + finds
  state.counters["table_bytes_per_entry"] =
      static_cast<double>(bytes) / static_cast<double>(n);
}
BENCHMARK(BM_MapKey<Id128>)->Arg(1'000'000)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_MapKey<std::string>)
    ->Arg(1'000'000)
    ->Unit(benchmark::kMillisecond);

// Evicting a full window: a clicks-topic heartbeat far ahead moves the
// click watermark past every stored impression, so all of them are erased
// bin by bin. Reports time per evicted impression.
void BM_Eviction(benchmark::State& state) {
  const Config cfg = ManualCheckpointConfig();
  const int64_t stored = state.range(0);
  int64_t evicted = 0;
  for (auto _ : state) {
    state.PauseTiming();
    Stream stream(cfg, stored);
    auto core = Prefilled(cfg, stored, &stream);
    const int64_t before =
        static_cast<int64_t>(core->shard().impressions_stored());
    const int64_t far =
        core->shard().max_event_time_seen() + 2 * cfg.click_window_ms;
    InRecord hb;
    hb.topic = Topic::kClicks;
    hb.kind = Kind::kHeartbeat;
    hb.offset = stream.next_offset(Topic::kClicks);
    hb.event_time_ms = hb.broker_time_ms = far;
    InRecord hb_imp = hb;
    hb_imp.topic = Topic::kImpressions;
    hb_imp.offset = stream.next_offset(Topic::kImpressions);
    core->Push(hb_imp);
    // The merge never runs one stream ahead: a later impression-topic
    // record lets the clicks heartbeat through.
    hb_imp.offset++;
    hb_imp.event_time_ms = hb_imp.broker_time_ms = far + 1;
    core->Push(hb_imp);
    std::vector<Batch> batches;
    state.ResumeTiming();
    core->Push(hb);
    core->Run(&batches);
    state.PauseTiming();
    evicted +=
        before - static_cast<int64_t>(core->shard().impressions_stored());
    core.reset();
    state.ResumeTiming();
  }
  state.SetItemsProcessed(evicted);
}
BENCHMARK(BM_Eviction)
    ->Arg(1'000'000)
    ->Iterations(3)
    ->Unit(benchmark::kMillisecond);

// Output encoder (HANDOFF.md 4.7): a 5000-record batch of billable clicks.
void BM_EncodeBatchFile(benchmark::State& state) {
  Batch b;
  b.partition = 7;
  b.batch_seq = 123;
  uint64_t rng = 3;
  for (int i = 0; i < 5000; ++i) {
    OutRecord r;
    r.status = Status::kBillable;
    r.click_id = Id128{SplitMix(&rng), SplitMix(&rng)};
    r.impression_id = Id128{SplitMix(&rng), SplitMix(&rng)};
    r.campaign_id = 17;
    r.ad_id = 170;
    r.cost_micros = 250'000;
    r.click_time_ms = kStartMs + i;
    r.impression_time_ms = kStartMs + i - 30'000;
    r.partition = 7;
    r.click_offset = 1'000'000 + i;
    b.records.push_back(r);
  }
  int64_t bytes = 0;
  for (auto _ : state) {
    const std::string s = EncodeBatchFile(b);
    bytes += static_cast<int64_t>(s.size());
    benchmark::DoNotOptimize(s.data());
  }
  state.SetItemsProcessed(state.iterations() * 5000);
  state.SetBytesProcessed(bytes);
}
BENCHMARK(BM_EncodeBatchFile);

// Full snapshot of a 1M-impression state: capture + serialize, and
// parse + restore (the two halves of a checkpoint round trip).
void BM_SnapshotCapture(benchmark::State& state) {
  const Config cfg = ManualCheckpointConfig();
  Stream stream(cfg, state.range(0));
  auto core = Prefilled(cfg, state.range(0), &stream);
  for (auto _ : state) {
    Snapshot s = core->MakeSnapshot();
    benchmark::DoNotOptimize(s.impressions_size());
  }
  state.SetItemsProcessed(
      state.iterations() *
      static_cast<int64_t>(core->shard().impressions_stored()));
}
BENCHMARK(BM_SnapshotCapture)->Arg(1'000'000)->Unit(benchmark::kMillisecond);

void BM_SnapshotWrite(benchmark::State& state) {
  const Config cfg = ManualCheckpointConfig();
  Stream stream(cfg, state.range(0));
  auto core = Prefilled(cfg, state.range(0), &stream);
  std::string bytes;
  for (auto _ : state) {
    bytes = core->MakeSnapshot().SerializeAsString();
    benchmark::DoNotOptimize(bytes.data());
  }
  state.SetItemsProcessed(
      state.iterations() *
      static_cast<int64_t>(core->shard().impressions_stored()));
  state.counters["snapshot_bytes"] = static_cast<double>(bytes.size());
}
BENCHMARK(BM_SnapshotWrite)->Arg(1'000'000)->Unit(benchmark::kMillisecond);

void BM_SnapshotRestore(benchmark::State& state) {
  const Config cfg = ManualCheckpointConfig();
  Stream stream(cfg, state.range(0));
  auto core = Prefilled(cfg, state.range(0), &stream);
  const std::string bytes = core->MakeSnapshot().SerializeAsString();
  for (auto _ : state) {
    Snapshot s;
    benchmark::DoNotOptimize(s.ParseFromString(bytes));
    auto restored = PartitionCore::FromSnapshot(0, cfg, s);
    benchmark::DoNotOptimize(restored.ok());
  }
  state.SetItemsProcessed(
      state.iterations() *
      static_cast<int64_t>(core->shard().impressions_stored()));
}
BENCHMARK(BM_SnapshotRestore)->Arg(1'000'000)->Unit(benchmark::kMillisecond);

// A delta covering state.range(1) impressions of input on a state of
// state.range(0): capture + serialize (the shard thread's cost per
// checkpoint), against a full snapshot of the same state.
void BM_DeltaWrite(benchmark::State& state) {
  Config cfg = ManualCheckpointConfig();
  cfg.full_snapshot_every_checkpoints = 1'000'000;
  Stream stream(cfg, state.range(0));
  auto core = Prefilled(cfg, state.range(0), &stream);
  std::vector<Batch> batches;
  core->TakeCheckpoint();  // the chain's snapshot
  std::string bytes;
  for (auto _ : state) {
    state.PauseTiming();
    Feed(core.get(), &stream, state.range(1), &batches);
    // Feed stops where the merge must wait, which may be mid-batch; a
    // checkpoint needs a boundary, so finish the open batch first.
    while (!core->AtBatchBoundary()) {
      std::vector<InRecord> a, b;
      stream.Next(1, &a, &b);
      for (const InRecord& r : a) core->Push(r);
      for (const InRecord& r : b) core->Push(r);
      core->Run(&batches, 1);
    }
    batches.clear();
    state.ResumeTiming();
    bytes = core->TakeCheckpoint().delta().SerializeAsString();
    benchmark::DoNotOptimize(bytes.data());
  }
  state.counters["delta_bytes"] = static_cast<double>(bytes.size());
}
BENCHMARK(BM_DeltaWrite)
    ->Args({1'000'000, 100'000})
    ->Iterations(5)
    ->Unit(benchmark::kMillisecond);

// Restore from a snapshot of state.range(0) plus 9 deltas of
// state.range(1) impressions each: the longest chain at the default
// full_snapshot_every_checkpoints = 10.
void BM_ChainRestore(benchmark::State& state) {
  Config cfg = ManualCheckpointConfig();
  cfg.full_snapshot_every_checkpoints = 10;
  Stream stream(cfg, state.range(0));
  auto core = Prefilled(cfg, state.range(0), &stream);
  std::vector<Batch> batches;
  std::string snapshot;
  std::vector<std::string> deltas;
  for (int i = 0; i < 10; ++i) {
    if (i > 0) Feed(core.get(), &stream, state.range(1), &batches);
    while (!core->AtBatchBoundary()) {
      std::vector<InRecord> a, b;
      stream.Next(1, &a, &b);
      for (const InRecord& r : a) core->Push(r);
      for (const InRecord& r : b) core->Push(r);
      core->Run(&batches, 1);
    }
    batches.clear();
    const Checkpoint c = core->TakeCheckpoint();
    if (c.is_snapshot()) {
      snapshot = c.snapshot().SerializeAsString();
    } else {
      deltas.push_back(c.delta().SerializeAsString());
    }
  }
  for (auto _ : state) {
    Snapshot s;
    benchmark::DoNotOptimize(s.ParseFromString(snapshot));
    std::vector<Delta> ds(deltas.size());
    for (size_t i = 0; i < ds.size(); ++i) {
      benchmark::DoNotOptimize(ds[i].ParseFromString(deltas[i]));
    }
    auto restored = PartitionCore::FromSnapshot(0, cfg, s, ds);
    if (!restored.ok()) state.SkipWithError(restored.status().ToString());
  }
  state.counters["deltas"] = static_cast<double>(deltas.size());
}
BENCHMARK(BM_ChainRestore)
    ->Args({1'000'000, 100'000})
    ->Unit(benchmark::kMillisecond);

}  // namespace
}  // namespace streamcombiner

BENCHMARK_MAIN();
