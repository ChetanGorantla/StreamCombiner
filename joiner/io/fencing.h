#ifndef STREAMCOMBINER_JOINER_IO_FENCING_H_
#define STREAMCOMBINER_JOINER_IO_FENCING_H_

#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace streamcombiner::io {

// One row of the partition table (HANDOFF.md 5.4).
struct PartitionClaim {
  int64_t generation = 0;
  std::optional<std::string> manifest_key;  // absent before any checkpoint
  int64_t batch_seq = 0;
};

// The checkpoint pointer and ownership table. Errors: kFailedPrecondition
// means fenced (another generation owns the partition); kUnavailable is
// transient and retried.
class PartitionTable {
 public:
  virtual ~PartitionTable() = default;

  // Phase 2: the generation is fixed at 1 (no fencing yet; HANDOFF.md 11,
  // docs/DECISIONS.md D-022). Phase 3 makes this the incrementing claim.
  virtual absl::StatusOr<PartitionClaim> Claim(int32_t partition) = 0;

  // The commit point of a checkpoint: conditional on generation == gen.
  virtual absl::Status CommitPointer(int32_t partition, int64_t gen,
                                     const std::string& manifest_key,
                                     int64_t batch_seq,
                                     const std::string& code_version) = 0;
};

// DynamoDB table `table` with partition key pk = "{run_id}#p{ppp}".
std::unique_ptr<PartitionTable> MakeDynamoPartitionTable(
    const std::string& run_id, const std::string& table,
    const std::string& region, const std::string& endpoint);

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_FENCING_H_
