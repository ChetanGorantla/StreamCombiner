#ifndef STREAMCOMBINER_JOINER_IO_ROUTER_H_
#define STREAMCOMBINER_JOINER_IO_ROUTER_H_

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/time.h"
#include "core/partition.h"
#include "core/types.h"
#include "io/metrics.h"
#include "io/writer.h"

namespace streamcombiner::io {

// One partition as Admin.GetStatus reports it (HANDOFF.md 5.7).
struct PartitionInfo {
  int32_t partition = 0;
  int64_t generation = 0;
  std::string state;  // RUNNING, DRAINING, DRAINED (FAILED comes from source)
  int64_t next_imp_offset = 0;
  int64_t next_click_offset = 0;
  int64_t imp_wm = 0;
  int64_t click_wm = 0;
  int64_t impressions_stored = 0;
  int64_t parked_clicks = 0;
  int64_t batch_seq = 0;
};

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
  // metrics may be null.
  Router(int threads, WriterPool* writer, Metrics* metrics = nullptr);
  ~Router();

  void AddPartition(int32_t p, int64_t generation, PartitionCore core);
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

  // Graceful drain (HANDOFF.md 6.5): from now on every partition, including
  // ones added later, runs only until its next natural cut (never an early
  // one, invariant 4). That batch carries a checkpoint, and the partition
  // then stops: Drained(p).
  void StartDrain();
  bool Drained(int32_t p);
  bool AllDrained();

  std::vector<PartitionInfo> Statuses();

 private:
  struct Slot {
    Slot(int64_t gen, PartitionCore c) : core(std::move(c)) {
      info.generation = gen;
    }
    PartitionCore core;
    // Guarded by the thread mu (the core is not: only the owning thread
    // touches it, while busy).
    PartitionInfo info;  // published after every pass
    bool draining = false;
    bool drained = false;
    bool recovering = true;  // until both watermarks are within 2 s of now
    absl::Time assigned_at = absl::Now();
    int64_t dup_impressions_seen = 0;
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
  struct PassResult {
    PartitionInfo info;
    bool drained = false;
    bool hit_limit = false;
  };
  // Runs unlocked; `draining` is read under the lock by the caller, which
  // also applies the result under the lock.
  PassResult RunSlot(int32_t p, Slot* s, size_t free_slots, bool draining,
                     std::array<std::vector<InRecord>, kNumTopics>* chunk);
  static PartitionInfo Info(int32_t p, const Slot& s);
  static const char* State(const Slot& s);

  WriterPool* writer_;
  Metrics* metrics_;
  std::atomic<bool> draining_{false};
  std::vector<std::unique_ptr<Thread>> threads_;
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_ROUTER_H_
