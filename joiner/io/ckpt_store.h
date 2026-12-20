#ifndef STREAMCOMBINER_JOINER_IO_CKPT_STORE_H_
#define STREAMCOMBINER_JOINER_IO_CKPT_STORE_H_

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/status/statusor.h"
#include "absl/synchronization/mutex.h"
#include "checkpoint.pb.h"
#include "core/batcher.h"
#include "io/fencing.h"
#include "io/object_store.h"

namespace streamcombiner::io {

// {run_id}/checkpoints/p{ppp}/g{gen:06d}/b{batch_seq:010d}/ (HANDOFF.md 5.4).
// batch_seq is the snapshot's: the sequence number of the next batch.
std::string CheckpointPrefix(std::string_view run_id, int32_t partition,
                             int64_t gen, int64_t batch_seq);

// What restore reads: a snapshot and the deltas taken after it, in order.
struct StoredCheckpoint {
  Snapshot snapshot;
  std::vector<Delta> deltas;
};

// Checkpoint objects in S3 plus the pointer in the partition table
// (HANDOFF.md 5.4). Keeps each partition's current delta chain: the
// snapshot key and delta keys written so far by one generation.
class CheckpointStore {
 public:
  CheckpointStore(ObjectStore* objects, PartitionTable* table,
                  std::string run_id, std::string code_version);

  // Writes snapshot.pb or delta.pb, then manifest.pb (the chain's snapshot
  // key and every delta key so far, in order). Returns the manifest key. Not
  // yet visible to restore: CommitPointer is the commit point.
  //
  // A snapshot starts a new chain for (partition, gen). A delta extends the
  // chain only if that chain was started by the same generation; otherwise
  // it is refused (HANDOFF.md 12) with an internal error.
  absl::StatusOr<std::string> WriteObjects(int64_t gen, const Checkpoint& c);

  absl::Status CommitPointer(int32_t partition, int64_t gen,
                             const std::string& manifest_key,
                             int64_t batch_seq);

  // The checkpoint the claim points at, or nullopt if it points at nothing.
  absl::StatusOr<std::optional<StoredCheckpoint>> Load(
      const PartitionClaim& claim);

 private:
  struct Chain {
    int64_t gen = 0;
    std::string snapshot_key;
    std::vector<std::string> delta_keys;
  };

  ObjectStore* objects_;
  PartitionTable* table_;
  std::string run_id_;
  std::string code_version_;
  absl::Mutex mu_;  // writer threads handle different partitions
  std::map<int32_t, Chain> chains_ ABSL_GUARDED_BY(mu_);
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_CKPT_STORE_H_
