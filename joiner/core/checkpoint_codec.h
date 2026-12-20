#ifndef STREAMCOMBINER_JOINER_CORE_CHECKPOINT_CODEC_H_
#define STREAMCOMBINER_JOINER_CORE_CHECKPOINT_CODEC_H_

#include <string_view>

#include "absl/status/status.h"
#include "absl/types/span.h"
#include "checkpoint.pb.h"
#include "core/batcher.h"
#include "core/shard.h"

namespace streamcombiner {

inline constexpr std::string_view kCheckpointSchemaVersion = "1";

// State <-> checkpoint protos (HANDOFF.md 4.8). Both encoders require the
// batcher to be at a batch boundary (no open records), and are canonical:
// entries sorted by id or offset, so equal states give equal bytes.
class CheckpointCodec {
 public:
  // The whole state.
  static Snapshot EncodeSnapshot(const Shard& shard, const Batcher& batcher,
                                 std::string_view code_version);

  // The changes since the shard's last ClearCheckpointChanges(), which must
  // have been when the previous checkpoint was taken. Lists only what the
  // frontiers do not already say: entries inserted and still live,
  // impressions billed since (not inserted since), clicks parked and still
  // parked, and clicks of the previous checkpoint joined since whose bin is
  // still live. Eviction and expiry are implied by imp_frontier and
  // click_frontier.
  static Delta EncodeDelta(const Shard& shard, const Batcher& batcher,
                           std::string_view code_version);

  // Restores into freshly constructed `shard` and `batcher` (same partition
  // and config): load the snapshot, apply each delta in order (evict by its
  // frontiers, insert, set billed, add and remove parked clicks, take its
  // scalars), then rebuild the bins from entry times. Fails on malformed or
  // inconsistent input instead of guessing.
  static absl::Status Restore(const Snapshot& s, absl::Span<const Delta> deltas,
                              Shard* shard, Batcher* batcher);
};

}  // namespace streamcombiner

#endif  // STREAMCOMBINER_JOINER_CORE_CHECKPOINT_CODEC_H_
