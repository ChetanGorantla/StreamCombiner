#include "core/partition.h"

#include <cassert>
#include <optional>
#include <utility>
#include <vector>

#include "core/checkpoint_codec.h"

namespace streamcombiner {

absl::Status ValidateConfig(const Config& cfg) {
  if (cfg.bin_width_ms <= 0 || cfg.click_window_ms < 0 ||
      cfg.allowed_lateness_ms < 0 || cfg.grace_ms < 0 ||
      cfg.skew_tolerance_ms < 0 || cfg.future_clamp_ms < 0 ||
      cfg.past_clamp_ms < 0 || cfg.batch_max_records <= 0 ||
      cfg.batch_max_event_span_ms <= 0 || cfg.checkpoint_every_batches <= 0 ||
      cfg.full_snapshot_every_checkpoints <= 0 || cfg.num_partitions <= 0) {
    return absl::InvalidArgumentError("invalid core config");
  }
  return absl::OkStatus();
}

PartitionCore::PartitionCore(int32_t partition, const Config& cfg)
    : cfg_(cfg),
      shard_(partition, cfg),
      batcher_(partition, cfg),
      merger_(cfg.future_clamp_ms, cfg.past_clamp_ms) {
  assert(ValidateConfig(cfg).ok());
}

absl::StatusOr<PartitionCore> PartitionCore::FromSnapshot(
    int32_t partition, const Config& cfg, const Snapshot& snapshot) {
  if (absl::Status s = ValidateConfig(cfg); !s.ok()) return s;
  PartitionCore core(partition, cfg);
  if (absl::Status s = CheckpointCodec::DecodeSnapshot(snapshot, &core.shard_,
                                                       &core.batcher_);
      !s.ok()) {
    return s;
  }
  core.pushed_next_ = {snapshot.next_imp_offset(),
                       snapshot.next_click_offset()};
  return core;
}

bool PartitionCore::Push(const InRecord& r) {
  int64_t& next = pushed_next_[TopicIndex(r.topic)];
  if (r.offset < next) return false;
  next = r.offset + 1;
  merger_.Push(r);
  return true;
}

int PartitionCore::Run(std::vector<Batch>* out, int max_batches) {
  int cut = 0;
  while (cut < max_batches) {
    std::optional<MergedRecord> m = merger_.Next();
    if (!m) break;
    scratch_.clear();
    shard_.Process(*m, &scratch_);
    batcher_.Add(*m, scratch_, shard_.max_event_time_seen());
    if (!batcher_.ShouldCut()) continue;

    const std::array<int64_t, kNumTopics> next = {
        shard_.next_offset(Topic::kImpressions),
        shard_.next_offset(Topic::kClicks)};
    Batch b = batcher_.Cut(next, static_cast<int64_t>(shard_.parked_clicks()));
    if (b.batch_seq % cfg_.checkpoint_every_batches ==
        cfg_.checkpoint_every_batches - 1) {
      b.checkpoint = MakeSnapshot();
    }
    out->push_back(std::move(b));
    ++cut;
  }
  return cut;
}

Snapshot PartitionCore::MakeSnapshot() const {
  assert(AtBatchBoundary());
  return CheckpointCodec::EncodeSnapshot(shard_, batcher_, cfg_.code_version);
}

}  // namespace streamcombiner
