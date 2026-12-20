#include "io/ckpt_store.h"

#include <cstdio>
#include <utility>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"

namespace streamcombiner::io {

std::string CheckpointPrefix(std::string_view run_id, int32_t partition,
                             int64_t gen, int64_t batch_seq) {
  return absl::StrFormat("%s/checkpoints/p%03d/g%06d/b%010d/", run_id,
                         partition, gen, batch_seq);
}

CheckpointStore::CheckpointStore(ObjectStore* objects, PartitionTable* table,
                                 std::string run_id, std::string code_version)
    : objects_(objects),
      table_(table),
      run_id_(std::move(run_id)),
      code_version_(std::move(code_version)) {}

absl::StatusOr<std::string> CheckpointStore::WriteObjects(int64_t gen,
                                                          const Checkpoint& c) {
  const int32_t p =
      c.is_snapshot() ? c.snapshot().partition() : c.delta().partition();
  const std::string prefix = CheckpointPrefix(run_id_, p, gen, c.batch_seq());
  Chain chain;
  std::string object_key;
  if (c.is_snapshot()) {
    chain = Chain{gen, prefix + "snapshot.pb", {}};
    object_key = chain.snapshot_key;
  } else {
    {
      absl::MutexLock l(mu_);
      auto it = chains_.find(p);
      if (it == chains_.end() || it->second.gen != gen) {
        return absl::InternalError(absl::StrCat(
            "delta for p", p, " gen ", gen, " at batch_seq ", c.batch_seq(),
            it == chains_.end() ? std::string(" has no snapshot to extend")
                                : absl::StrCat(" would extend gen ",
                                               it->second.gen, "'s chain")));
      }
      chain = it->second;
    }
    object_key = prefix + "delta.pb";
    chain.delta_keys.push_back(object_key);
  }
  const std::string bytes = c.is_snapshot() ? c.snapshot().SerializeAsString()
                                            : c.delta().SerializeAsString();
  if (absl::Status st = objects_->Put(object_key, bytes); !st.ok()) return st;

  Manifest m;
  m.set_snapshot_key(chain.snapshot_key);
  for (const std::string& k : chain.delta_keys) m.add_delta_keys(k);
  m.set_batch_seq(c.batch_seq());
  const std::string manifest_key = prefix + "manifest.pb";
  if (absl::Status st = objects_->Put(manifest_key, m.SerializeAsString());
      !st.ok()) {
    return st;
  }
  absl::MutexLock l(mu_);
  chains_[p] = std::move(chain);
  return manifest_key;
}

absl::Status CheckpointStore::CommitPointer(int32_t partition, int64_t gen,
                                            const std::string& manifest_key,
                                            int64_t batch_seq) {
  return table_->CommitPointer(partition, gen, manifest_key, batch_seq,
                               code_version_);
}

absl::StatusOr<std::optional<StoredCheckpoint>> CheckpointStore::Load(
    const PartitionClaim& claim) {
  if (!claim.manifest_key) return std::optional<StoredCheckpoint>();
  absl::StatusOr<std::string> mbytes = objects_->Get(*claim.manifest_key);
  if (!mbytes.ok()) return mbytes.status();
  Manifest m;
  if (!m.ParseFromString(*mbytes)) {
    return absl::DataLossError(
        absl::StrCat("unparsable manifest ", *claim.manifest_key));
  }
  StoredCheckpoint c;
  absl::StatusOr<std::string> sbytes = objects_->Get(m.snapshot_key());
  if (!sbytes.ok()) return sbytes.status();
  if (!c.snapshot.ParseFromString(*sbytes)) {
    return absl::DataLossError(
        absl::StrCat("unparsable snapshot ", m.snapshot_key()));
  }
  c.deltas.reserve(static_cast<size_t>(m.delta_keys_size()));
  for (const std::string& key : m.delta_keys()) {
    absl::StatusOr<std::string> dbytes = objects_->Get(key);
    if (!dbytes.ok()) return dbytes.status();
    if (!c.deltas.emplace_back().ParseFromString(*dbytes)) {
      return absl::DataLossError(absl::StrCat("unparsable delta ", key));
    }
  }
  return std::optional<StoredCheckpoint>(std::move(c));
}

}  // namespace streamcombiner::io
