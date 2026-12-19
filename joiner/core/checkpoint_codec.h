#ifndef STREAMCOMBINER_JOINER_CORE_CHECKPOINT_CODEC_H_
#define STREAMCOMBINER_JOINER_CORE_CHECKPOINT_CODEC_H_

#include <string_view>

#include "absl/status/status.h"
#include "checkpoint.pb.h"
#include "core/batcher.h"
#include "core/shard.h"

namespace streamcombiner {

inline constexpr std::string_view kCheckpointSchemaVersion = "1";

// State <-> checkpoint proto (HANDOFF.md 4.8). Phase 1: full snapshots only.
class CheckpointCodec {
 public:
  // Encodes shard + batcher state. Precondition: the batcher is at a batch
  // boundary (no open records). The output is canonical: impressions sorted by
  // id, parked clicks by click offset, so equal states give equal bytes.
  static Snapshot EncodeSnapshot(const Shard& shard, const Batcher& batcher,
                                 std::string_view code_version);

  // Restores into freshly constructed `shard` and `batcher` (same partition
  // and config). Bins are rebuilt from entry times. Fails on malformed or
  // inconsistent snapshots instead of guessing.
  static absl::Status DecodeSnapshot(const Snapshot& s, Shard* shard,
                                     Batcher* batcher);
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_CHECKPOINT_CODEC_H_
