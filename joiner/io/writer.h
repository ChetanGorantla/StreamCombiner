#ifndef STREAMCOMBINER_JOINER_IO_WRITER_H_
#define STREAMCOMBINER_JOINER_IO_WRITER_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/synchronization/mutex.h"
#include "core/batcher.h"
#include "core/types.h"
#include "io/ckpt_store.h"
#include "io/metrics.h"
#include "io/object_store.h"
#include "io/redis_spend.h"

namespace streamcombiner::io {

enum class WriteResult { kOk, kFenced };

// Makes one completed batch durable. Called for a partition's batches in
// batch_seq order, one at a time.
class BatchSink {
 public:
  virtual ~BatchSink() = default;
  virtual WriteResult Write(int64_t gen, const Batch& b) = 0;
};

// The writer sequence of HANDOFF.md 5.3:
//  1. If the batch has records: PUT the encoded file with If-None-Match: *.
//     On 412, HEAD it: same MD5 means a replay (ok); a different MD5 is
//     nondeterminism (logged CRITICAL and counted; the write continues).
//     Transient errors retry forever.               FAILPOINT after_output_put
//  2. If the batch has spend: hand it to the SpendApplier, which applies it
//     inline or queues it if Redis is unavailable (never blocking steps
//     after it). An inline FENCED reply means fenced. FAILPOINT after_redis
//  3. If a checkpoint is attached: write its objects, FAILPOINT
//     after_ckpt_data, then commit the pointer,     FAILPOINT
//     after_ckpt_pointer A failed pointer condition means fenced.
class S3BatchSink : public BatchSink {
 public:
  // spend and metrics may be null.
  S3BatchSink(ObjectStore* objects, CheckpointStore* checkpoints,
              SpendApplier* spend, const Config& core,
              Metrics* metrics = nullptr);

  WriteResult Write(int64_t gen, const Batch& b) override;

  int64_t nondeterminism_detected() const { return nondeterminism_.load(); }

 private:
  ObjectStore* objects_;
  CheckpointStore* checkpoints_;
  SpendApplier* spend_;
  Metrics* metrics_;
  std::string run_id_;
  std::string output_version_;
  std::string code_version_;
  std::atomic<int64_t> nondeterminism_{0};
};

// Lowercase hex MD5 (the ETag of a single-part PUT). Requires Aws::InitAPI.
std::string Md5Hex(std::string_view bytes);

// Writer threads (HANDOFF.md 5.1). Partition p is served by thread
// p % threads; its batches are written strictly in order, and different
// partitions proceed in parallel. Each partition's queue holds at most
// `capacity` batches, counting the one being written.
class WriterPool {
 public:
  // on_space(p): a slot freed for p. on_stopped(p): p was fenced; its queue
  // was dropped. Both are called on a writer thread with no lock held.
  WriterPool(int threads, size_t capacity, BatchSink* sink,
             std::function<void(int32_t)> on_space,
             std::function<void(int32_t)> on_stopped);
  ~WriterPool();

  void AddPartition(int32_t p, int64_t gen);
  size_t FreeSlots(int32_t p);  // 0 for unknown or fenced partitions
  // Precondition: FreeSlots(p) > 0.
  void Enqueue(int32_t p, Batch b);
  // Waits until every queued batch of p is written, then forgets p.
  void DrainAndRemove(int32_t p);

 private:
  struct Part {
    int64_t gen = 0;
    std::deque<Batch> queue;  // front is in flight while busy
    bool busy = false;
    bool fenced = false;
  };
  struct Thread {
    absl::Mutex mu;
    absl::CondVar cv;
    std::map<int32_t, std::unique_ptr<Part>> parts ABSL_GUARDED_BY(mu);
    bool stop ABSL_GUARDED_BY(mu) = false;
    std::thread thread;
  };

  Thread& For(int32_t p) {
    return *threads_[static_cast<size_t>(p) % threads_.size()];
  }
  void Loop(Thread* t);

  size_t capacity_;
  BatchSink* sink_;
  std::function<void(int32_t)> on_space_;
  std::function<void(int32_t)> on_stopped_;
  std::vector<std::unique_ptr<Thread>> threads_;
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_WRITER_H_
