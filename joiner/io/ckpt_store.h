#ifndef STREAMCOMBINER_JOINER_IO_CKPT_STORE_H_
#define STREAMCOMBINER_JOINER_IO_CKPT_STORE_H_

#include <cstdint>
#include <optional>
#include <string>

#include "absl/status/statusor.h"
#include "checkpoint.pb.h"
#include "io/fencing.h"
#include "io/object_store.h"

namespace streamcombiner::io {

// {run_id}/checkpoints/p{ppp}/g{gen:06d}/b{batch_seq:010d}/ (HANDOFF.md 5.4).
// batch_seq is the snapshot's: the sequence number of the next batch.
std::string CheckpointPrefix(std::string_view run_id, int32_t partition,
                             int64_t gen, int64_t batch_seq);

// Checkpoint objects in S3 plus the pointer in the partition table. Phase 2
// writes full snapshots only (HANDOFF.md 4.8).
class CheckpointStore {
 public:
  CheckpointStore(ObjectStore* objects, PartitionTable* table,
                  std::string run_id, std::string code_version);

  // Writes snapshot.pb, then manifest.pb. Returns the manifest key. Not yet
  // visible to restore: CommitPointer is the commit point.
  absl::StatusOr<std::string> WriteObjects(int64_t gen, const Snapshot& s);

  absl::Status CommitPointer(int32_t partition, int64_t gen,
                             const std::string& manifest_key,
                             int64_t batch_seq);

  // The snapshot the claim points at, or nullopt if it points at nothing.
  absl::StatusOr<std::optional<Snapshot>> Load(const PartitionClaim& claim);

 private:
  ObjectStore* objects_;
  PartitionTable* table_;
  std::string run_id_;
  std::string code_version_;
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_CKPT_STORE_H_
