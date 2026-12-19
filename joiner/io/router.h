#ifndef STREAMCOMBINER_JOINER_IO_ROUTER_H_
#define STREAMCOMBINER_JOINER_IO_ROUTER_H_

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <thread>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/synchronization/mutex.h"
#include "core/partition.h"
#include "core/types.h"
#include "io/writer.h"

namespace streamcombiner::io {

// Shard threads (HANDOFF.md 5.1). Partition p is owned by thread
// p % threads, which alone touches its PartitionCore. The poll thread
// enqueues records into per-partition, per-topic FIFOs; the shard thread
// pushes them into the core, runs it, and hands cut batches to the writer.
//
// A partition runs only while the writer has room for its batches, and
// Run() is capped at that room, so it always stops at a natural boundary
// (invariant 4). Neither the arrival interleaving nor these pauses can
// change output: the core is chunking-invariant (HANDOFF.md 10.2).
class Router {
 public:
  Router(int threads, WriterPool* writer);
  ~Router();

  void AddPartition(int32_t p, PartitionCore core);
  // Returns once the owning thread has dropped p and its open batch
  // (HANDOFF.md 5.2: never cut early). Completed batches stay with the writer.
  void RemovePartition(int32_t p);

  // Appends a record (its partition and topic in offset order) and returns
  // the topic-partition's queue length. Records for unknown partitions are
  // dropped (returns 0).
  size_t Enqueue(int32_t p, const InRecord& r);
  size_t QueueSize(int32_t p, Topic t);

  // The writer freed a slot for p.
  void Wake(int32_t p);

 private:
  struct Slot {
    explicit Slot(PartitionCore c) : core(std::move(c)) {}
    PartitionCore core;
    std::array<std::deque<InRecord>, kNumTopics> queue;
    bool removing = false;
    bool busy = false;       // the shard thread is running it unlocked
    bool hit_limit = false;  // Run() stopped at the writer's capacity
    int64_t mid_batch_checked_seq = -1;
  };
  struct Thread {
    absl::Mutex mu;
    absl::CondVar cv;
    std::map<int32_t, std::unique_ptr<Slot>> slots ABSL_GUARDED_BY(mu);
    bool stop ABSL_GUARDED_BY(mu) = false;
    std::thread thread;
  };

  Thread& For(int32_t p) {
    return *threads_[static_cast<size_t>(p) % threads_.size()];
  }
  void Loop(Thread* t);
  void RunSlot(int32_t p, Slot* s, size_t free_slots,
               std::array<std::vector<InRecord>, kNumTopics>* chunk);

  WriterPool* writer_;
  std::vector<std::unique_ptr<Thread>> threads_;
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_ROUTER_H_
