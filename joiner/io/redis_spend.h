#ifndef STREAMCOMBINER_JOINER_IO_REDIS_SPEND_H_
#define STREAMCOMBINER_JOINER_IO_REDIS_SPEND_H_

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
#include "absl/status/statusor.h"
#include "absl/synchronization/mutex.h"
#include "core/batcher.h"

namespace streamcombiner::io {

// One batch's spend, tagged with the writer's generation and the batch_seq
// (HANDOFF.md 5.5).
struct SpendUpdate {
  int32_t partition = 0;
  int64_t gen = 0;
  int64_t batch_seq = 0;
  std::vector<SpendEntry> spend;  // non-empty, sorted by (day, campaign)
};

enum class SpendReply { kOk, kDuplicate, kFenced };

// Applies spend with the HANDOFF.md 5.5 Lua script. kUnavailable on any
// Redis error (connection, timeout, reply error).
class SpendStore {
 public:
  virtual ~SpendStore() = default;
  virtual absl::StatusOr<SpendReply> Apply(const SpendUpdate& u) = 0;
};

// addr is "host:port". Connections are lazy; short timeouts keep a dead
// Redis from stalling the writer (invariant 9).
std::unique_ptr<SpendStore> MakeRedisSpendStore(const std::string& addr,
                                                const std::string& run_id);

// "{run_id}:spend:YYYY-MM-DD" for a UTC day number (days since 1970-01-01).
std::string SpendDayKey(const std::string& run_id, int32_t utc_day);

// Keeps Redis off the correctness path (invariant 9, HANDOFF.md 5.3 step 2).
// Each partition has a FIFO of updates that could not be applied yet. The
// writer applies inline while that FIFO is empty, so with Redis up a batch's
// spend is applied before its checkpoint commits. Once an attempt fails,
// later updates queue behind it and a background thread applies them in
// order, so batch_seq order is kept and DUPLICATE never hides a skipped
// update. Above `cap` queued updates per partition the oldest are dropped
// and counted as redis_spend_gap; tools/rebuild-spend repairs that.
class SpendApplier {
 public:
  enum class Result { kAccepted, kFenced };

  // on_fenced(p): a queued update for p got FENCED. Called on the background
  // thread with no lock held.
  SpendApplier(SpendStore* store, size_t cap,
               std::function<void(int32_t)> on_fenced);
  ~SpendApplier();

  // Writer thread, in batch_seq order per partition. kFenced only when an
  // inline attempt was FENCED.
  Result Submit(SpendUpdate u);
  // The partition was revoked or failed: its queued updates are dropped
  // (counted as a gap). The next owner replays from its checkpoint.
  void DropPartition(int32_t p);

  size_t Pending(int32_t p);
  int64_t gap_total() const { return gap_.load(); }

 private:
  struct Queue {
    std::deque<SpendUpdate> updates;  // front is in flight while busy
    bool busy = false;
    uint64_t epoch = 0;  // bumped by DropPartition
  };

  void Loop();
  void DropOldest(int32_t p, Queue& q, size_t n)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mu_);

  SpendStore* store_;
  size_t cap_;
  std::function<void(int32_t)> on_fenced_;
  std::atomic<int64_t> gap_{0};

  absl::Mutex mu_;
  absl::CondVar cv_;
  std::map<int32_t, Queue> queues_ ABSL_GUARDED_BY(mu_);
  bool stop_ ABSL_GUARDED_BY(mu_) = false;
  std::thread thread_;
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_REDIS_SPEND_H_
