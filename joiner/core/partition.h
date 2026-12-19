#ifndef STREAMCOMBINER_JOINER_CORE_PARTITION_H_
#define STREAMCOMBINER_JOINER_CORE_PARTITION_H_

#include <array>
#include <cstdint>
#include <limits>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "checkpoint.pb.h"
#include "core/batcher.h"
#include "core/merger.h"
#include "core/shard.h"
#include "core/types.h"

namespace streamcombiner {

// Rejects configurations the core cannot run with (non-positive widths,
// sizes, or spans).
absl::Status ValidateConfig(const Config& cfg);

// One partition's pure pipeline: merger -> shard -> batcher, plus checkpoint
// capture. This is the whole interface the I/O layer drives:
//
//   Push() records as they arrive (per topic, offset order) ->
//   Run() -> completed Batches (with a Snapshot attached every K batches).
//
// Output is a pure function of the two per-topic record sequences: the
// arrival interleaving and the chunking of Run() calls never matter.
class PartitionCore {
 public:
  static constexpr int kUnlimited = std::numeric_limits<int>::max();

  // Precondition: ValidateConfig(cfg).ok().
  PartitionCore(int32_t partition, const Config& cfg);

  // Restores a partition from a checkpoint taken by MakeSnapshot() or
  // attached to a Batch. Input must resume at the snapshot's next offsets.
  static absl::StatusOr<PartitionCore> FromSnapshot(int32_t partition,
                                                    const Config& cfg,
                                                    const Snapshot& snapshot);

  // Buffers one record. Returns false (and ignores it) if its offset was
  // already pushed or processed for its topic, so redelivery is harmless.
  bool Push(const InRecord& r);

  // Tests only: lets the other stream drain once this one is exhausted.
  void MarkEndOfInput(Topic t) { merger_.MarkEndOfInput(t); }

  // Processes records in merge order until the merge must wait or
  // `max_batches` batches have been cut. Appends cut batches to `out` and
  // returns how many. With max_batches = 1 the core stops exactly at the next
  // natural boundary (used for graceful drain and crash tests).
  int Run(std::vector<Batch>* out, int max_batches = kUnlimited);

  // True if no record has been processed since the last cut.
  bool AtBatchBoundary() const { return batcher_.records_in_batch() == 0; }

  // Full snapshot at the current boundary. Precondition: AtBatchBoundary().
  Snapshot MakeSnapshot() const;

  int32_t partition() const { return shard_.partition(); }
  const Shard& shard() const { return shard_; }
  const Batcher& batcher() const { return batcher_; }
  const Merger& merger() const { return merger_; }
  const Config& config() const { return cfg_; }

 private:
  Config cfg_;
  Shard shard_;
  Batcher batcher_;
  Merger merger_;
  std::array<int64_t, kNumTopics> pushed_next_ = {0, 0};
  std::vector<OutRecord> scratch_;
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_PARTITION_H_
