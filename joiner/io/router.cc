#include "io/router.h"

#include <utility>

#include "io/failpoints.h"

namespace streamcombiner::io {
namespace {
constexpr size_t kChunk = 4096;  // records per topic per pass
}  // namespace

Router::Router(int threads, WriterPool* writer) : writer_(writer) {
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

void Router::AddPartition(int32_t p, PartitionCore core) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  t.slots[p] = std::make_unique<Slot>(std::move(core));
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

void Router::RunSlot(int32_t p, Slot* s, size_t free_slots,
                     std::array<std::vector<InRecord>, kNumTopics>* chunk) {
  for (auto& c : *chunk) {
    for (const InRecord& r : c) s->core.Push(r);  // ignores redelivery
  }
  std::vector<Batch> batches;
  const int cut = s->core.Run(&batches, static_cast<int>(free_slots));
  s->hit_limit = cut == static_cast<int>(free_slots);
  for (Batch& b : batches) writer_->Enqueue(p, std::move(b));
  // A crash with a batch open (HANDOFF.md 5.6), evaluated once per batch.
  if (!s->core.AtBatchBoundary() &&
      s->core.batcher().batch_seq() != s->mid_batch_checked_seq) {
    s->mid_batch_checked_seq = s->core.batcher().batch_seq();
    FAILPOINT("mid_batch");
  }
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
      if (c->removing) continue;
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
    t->mu.unlock();
    RunSlot(p, s, free_slots, &chunk);
    t->mu.lock();
    s->busy = false;
    t->cv.SignalAll();
  }
  t->mu.unlock();
}

}  // namespace streamcombiner::io
