#ifndef STREAMCOMBINER_JOINER_TESTS_IO_FAKES_H_
#define STREAMCOMBINER_JOINER_TESTS_IO_FAKES_H_

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/synchronization/mutex.h"
#include "io/fencing.h"
#include "io/object_store.h"
#include "io/writer.h"

namespace streamcombiner::testing {

// In-memory S3 with conditional PUT semantics and injectable transient
// failures (the first `fail_next` calls return kUnavailable).
class FakeObjectStore : public io::ObjectStore {
 public:
  absl::StatusOr<io::PutOutcome> PutIfAbsent(
      const std::string& key, std::string_view bytes,
      const std::map<std::string, std::string>& metadata) override {
    absl::MutexLock l(mu_);
    if (fail_next > 0) {
      --fail_next;
      return absl::UnavailableError("injected");
    }
    log.push_back("put_if_absent " + key);
    if (objects.contains(key)) return io::PutOutcome::kAlreadyExists;
    objects[key] = std::string(bytes);
    meta[key] = metadata;
    return io::PutOutcome::kCreated;
  }
  absl::StatusOr<std::string> HeadETag(const std::string& key) override {
    absl::MutexLock l(mu_);
    auto it = objects.find(key);
    if (it == objects.end()) return absl::NotFoundError(key);
    return io::Md5Hex(it->second);
  }
  absl::Status Put(const std::string& key, std::string_view bytes) override {
    absl::MutexLock l(mu_);
    if (fail_next > 0) {
      --fail_next;
      return absl::UnavailableError("injected");
    }
    log.push_back("put " + key);
    objects[key] = std::string(bytes);
    return absl::OkStatus();
  }
  absl::StatusOr<std::string> Get(const std::string& key) override {
    absl::MutexLock l(mu_);
    auto it = objects.find(key);
    if (it == objects.end()) return absl::NotFoundError(key);
    return it->second;
  }

  absl::Mutex mu_;
  int fail_next = 0;
  std::map<std::string, std::string> objects;
  std::map<std::string, std::map<std::string, std::string>> meta;
  std::vector<std::string> log;
};

class FakePartitionTable : public io::PartitionTable {
 public:
  absl::StatusOr<io::PartitionClaim> Claim(int32_t p) override {
    absl::MutexLock l(mu_);
    io::PartitionClaim& c = rows[p];
    if (c.generation == 0) c.generation = 1;
    return c;
  }
  absl::Status CommitPointer(int32_t p, int64_t gen, const std::string& key,
                             int64_t batch_seq, const std::string&) override {
    absl::MutexLock l(mu_);
    io::PartitionClaim& c = rows[p];
    if (c.generation != gen) return absl::FailedPreconditionError("fenced");
    c.manifest_key = key;
    c.batch_seq = batch_seq;
    commits.push_back(key);
    return absl::OkStatus();
  }

  absl::Mutex mu_;
  std::map<int32_t, io::PartitionClaim> rows;
  std::vector<std::string> commits;
};

}  // namespace streamcombiner::testing

#endif  // STREAMCOMBINER_JOINER_TESTS_IO_FAKES_H_
