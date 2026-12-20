#include "io/router.h"

#include <utility>

#include "io/failpoints.h"
#include "spdlog/spdlog.h"

namespace streamcombiner::io {
namespace {
constexpr size_t kChunk = 4096;  // records per topic per pass
// recovery_ms ends when both topics' latest event times (watermark + L) are
// within 2 s of the wall clock: "caught up to within 2 s of the head".
constexpr int64_t kCaughtUpMs = 2000;
}  // namespace

Router::Router(int threads, WriterPool* writer, Metrics* metrics)
    : writer_(writer), metrics_(metrics) {
  for (int i = 0; i < threads; ++i) {
    threads_.push_back(std::make_unique<Thread>());
  }
  for (auto& t : threads_) {
    t->thread = std::thread([this, raw = t.get()] { Loop(raw); });
  }
}

Router::~Router() {
  for (auto& t : threads_) {
    absl::MutexLock l(t->mu);
    t->stop = true;
    t->cv.SignalAll();
  }
  for (auto& t : threads_) t->thread.join();
}

void Router::AddPartition(int32_t p, int64_t generation, PartitionCore core) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto slot = std::make_unique<Slot>(generation, std::move(core));
  slot->draining = draining_.load();
  slot->info = Info(p, *slot);
  slot->info.state = State(*slot);
  t.slots[p] = std::move(slot);
  t.cv.SignalAll();
}

void Router::RemovePartition(int32_t p) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto it = t.slots.find(p);
  if (it == t.slots.end()) return;
  Slot* s = it->second.get();
  s->removing = true;
  t.cv.SignalAll();
  while (s->busy) t.cv.Wait(&t.mu);
  t.slots.erase(p);
  if (metrics_ != nullptr) metrics_->RemovePartition(p);
}

size_t Router::Enqueue(int32_t p, const InRecord& r) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto it = t.slots.find(p);
  if (it == t.slots.end() || it->second->removing) return 0;
  auto& q = it->second->queue[TopicIndex(r.topic)];
  q.push_back(r);
  t.cv.Signal();
  return q.size();
}

size_t Router::QueueSize(int32_t p, Topic topic) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto it = t.slots.find(p);
  if (it == t.slots.end()) return 0;
  return it->second->queue[TopicIndex(topic)].size();
}

void Router::Wake(int32_t p) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  t.cv.Signal();
}

void Router::StartDrain() {
  draining_.store(true);
  for (auto& t : threads_) {
    absl::MutexLock l(t->mu);
    for (auto& [p, slot] : t->slots) {
      slot->draining = true;
      slot->hit_limit = true;  // run it even if no new input arrives
      slot->info.state = State(*slot);
    }
    t->cv.SignalAll();
  }
}

bool Router::Drained(int32_t p) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto it = t.slots.find(p);
  return it != t.slots.end() && it->second->drained;
}

bool Router::AllDrained() {
  for (auto& t : threads_) {
    absl::MutexLock l(t->mu);
    for (const auto& [p, slot] : t->slots) {
      if (!slot->drained) return false;
    }
  }
  return true;
}

std::vector<PartitionInfo> Router::Statuses() {
  std::vector<PartitionInfo> out;
  for (auto& t : threads_) {
    absl::MutexLock l(t->mu);
    for (const auto& [p, slot] : t->slots) out.push_back(slot->info);
  }
  return out;
}

const char* Router::State(const Slot& s) {
  return s.drained ? "DRAINED" : s.draining ? "DRAINING" : "RUNNING";
}

PartitionInfo Router::Info(int32_t p, const Slot& s) {
  const Shard& sh = s.core.shard();
  PartitionInfo i;
  i.partition = p;
  i.generation = s.info.generation;
  i.next_imp_offset = sh.next_offset(Topic::kImpressions);
  i.next_click_offset = sh.next_offset(Topic::kClicks);
  i.imp_wm = sh.imp_wm();
  i.click_wm = sh.click_wm();
  i.impressions_stored = static_cast<int64_t>(sh.impressions_stored());
  i.parked_clicks = static_cast<int64_t>(sh.parked_clicks());
  i.batch_seq = s.core.batcher().batch_seq();
  return i;
}

Router::PassResult Router::RunSlot(
    int32_t p, Slot* s, size_t free_slots, bool draining,
    std::array<std::vector<InRecord>, kNumTopics>* chunk) {
  PassResult result;
  for (auto& c : *chunk) {
    for (const InRecord& r : c) {
      // Push ignores redelivery; count only records it takes.
      if (s->core.Push(r) && metrics_ != nullptr) metrics_->AddInput(r);
    }
  }
  std::vector<Batch> batches;
  // Draining: stop at the very next natural cut.
  const int limit = draining ? 1 : static_cast<int>(free_slots);
  const int cut = s->core.Run(&batches, limit);
  result.hit_limit = !draining && cut == limit;
  if (draining && cut == 1) {
    Batch& last = batches.back();
    if (!last.checkpoint) last.checkpoint = s->core.TakeCheckpoint();
    result.drained = true;
    spdlog::info("drained p{} at batch_seq={} offsets imp={} click={}", p,
                 last.batch_seq + 1, last.end_offsets[0], last.end_offsets[1]);
  }
  if (metrics_ != nullptr) {
    for (const Batch& b : batches) metrics_->AddOutput(b);
    const int64_t dups = s->core.shard().stats().dup_impressions;
    metrics_->AddDupImpressions(dups - s->dup_impressions_seen);
    s->dup_impressions_seen = dups;
  }
  for (Batch& b : batches) writer_->Enqueue(p, std::move(b));
  // A crash with a batch open (HANDOFF.md 5.6), evaluated once per batch.
  if (!result.drained && !s->core.AtBatchBoundary() &&
      s->core.batcher().batch_seq() != s->mid_batch_checked_seq) {
    s->mid_batch_checked_seq = s->core.batcher().batch_seq();
    FAILPOINT("mid_batch");
  }

  result.info = Info(p, *s);
  const PartitionInfo& info = result.info;
  // Wall clock for metrics only (invariant 2).
  const double now_ms = static_cast<double>(absl::ToUnixMillis(absl::Now()));
  const double imp_lag = now_ms - static_cast<double>(info.imp_wm);
  const double click_lag = now_ms - static_cast<double>(info.click_wm);
  if (metrics_ != nullptr) {
    metrics_->SetPartition(
        p, {info.impressions_stored, info.parked_clicks, imp_lag, click_lag});
  }
  const double head_ms =
      static_cast<double>(kCaughtUpMs + s->core.config().allowed_lateness_ms);
  if (s->recovering && imp_lag <= head_ms && click_lag <= head_ms) {
    s->recovering = false;
    if (metrics_ != nullptr) {
      metrics_->ObserveRecoveryMs(
          absl::ToDoubleMilliseconds(absl::Now() - s->assigned_at));
    }
  }
  return result;
}

void Router::Loop(Thread* t) {
  std::array<std::vector<InRecord>, kNumTopics> chunk;
  int64_t cursor = 0;  // round robin by key: the map changes while unlocked
  t->mu.lock();
  while (!t->stop) {
    Slot* s = nullptr;
    int32_t p = 0;
    size_t free_slots = 0;
    auto it = t->slots.lower_bound(static_cast<int32_t>(cursor));
    for (size_t i = 0; i < t->slots.size() && s == nullptr; ++i, ++it) {
      if (it == t->slots.end()) it = t->slots.begin();
      Slot* c = it->second.get();
      if (c->removing || c->drained) continue;
      if (c->queue[0].empty() && c->queue[1].empty() && !c->hit_limit) {
        continue;
      }
      // Lock order: router thread mu, then writer mu (never the reverse).
      free_slots = writer_->FreeSlots(it->first);
      if (free_slots == 0) continue;
      s = c;
      p = it->first;
    }
    if (s == nullptr) {
      t->cv.Wait(&t->mu);
      continue;
    }
    cursor = static_cast<int64_t>(p) + 1;
    for (size_t i = 0; i < chunk.size(); ++i) {
      auto& q = s->queue[i];
      chunk[i].clear();
      const size_t n = std::min(q.size(), kChunk);
      for (size_t k = 0; k < n; ++k) {
        chunk[i].push_back(std::move(q.front()));
        q.pop_front();
      }
    }
    s->busy = true;  // RemovePartition waits for this to clear
    const bool draining = s->draining;
    t->mu.unlock();
    PassResult r = RunSlot(p, s, free_slots, draining, &chunk);
    t->mu.lock();
    s->drained = s->drained || r.drained;
    // A drain that started during the pass must still get a pass.
    s->hit_limit = r.hit_limit || (s->draining && !draining);
    s->info = std::move(r.info);
    s->info.state = State(*s);
    s->busy = false;
    t->cv.SignalAll();
  }
  t->mu.unlock();
}

}  // namespace streamcombiner::io
