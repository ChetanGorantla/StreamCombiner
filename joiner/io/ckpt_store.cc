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
                                                          const Snapshot& s) {
  const std::string prefix =
      CheckpointPrefix(run_id_, s.partition(), gen, s.batch_seq());
  Manifest m;
  m.set_snapshot_key(prefix + "snapshot.pb");
  m.set_batch_seq(s.batch_seq());
  const std::string manifest_key = prefix + "manifest.pb";
  if (absl::Status st = objects_->Put(m.snapshot_key(), s.SerializeAsString());
      !st.ok()) {
    return st;
  }
  if (absl::Status st = objects_->Put(manifest_key, m.SerializeAsString());
      !st.ok()) {
    return st;
  }
  return manifest_key;
}

absl::Status CheckpointStore::CommitPointer(int32_t partition, int64_t gen,
                                            const std::string& manifest_key,
                                            int64_t batch_seq) {
  return table_->CommitPointer(partition, gen, manifest_key, batch_seq,
                               code_version_);
}

absl::StatusOr<std::optional<Snapshot>> CheckpointStore::Load(
    const PartitionClaim& claim) {
  if (!claim.manifest_key) return std::optional<Snapshot>();
  absl::StatusOr<std::string> mbytes = objects_->Get(*claim.manifest_key);
  if (!mbytes.ok()) return mbytes.status();
  Manifest m;
  if (!m.ParseFromString(*mbytes)) {
    return absl::DataLossError(
        absl::StrCat("unparsable manifest ", *claim.manifest_key));
  }
  if (!m.delta_keys().empty()) {
    return absl::UnimplementedError("delta checkpoints arrive in phase 5");
  }
  absl::StatusOr<std::string> sbytes = objects_->Get(m.snapshot_key());
  if (!sbytes.ok()) return sbytes.status();
  Snapshot s;
  if (!s.ParseFromString(*sbytes)) {
    return absl::DataLossError(
        absl::StrCat("unparsable snapshot ", m.snapshot_key()));
  }
  return std::optional<Snapshot>(std::move(s));
}

}  // namespace streamcombiner::io
