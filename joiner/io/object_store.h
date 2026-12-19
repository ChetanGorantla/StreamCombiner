#ifndef STREAMCOMBINER_JOINER_IO_OBJECT_STORE_H_
#define STREAMCOMBINER_JOINER_IO_OBJECT_STORE_H_

#include <map>
#include <string>
#include <string_view>

#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace streamcombiner::io {

enum class PutOutcome { kCreated, kAlreadyExists };

// The slice of S3 the worker uses. Errors: kNotFound for a missing key;
// kUnavailable for anything transient (5xx, timeouts, connection errors),
// which callers retry.
class ObjectStore {
 public:
  virtual ~ObjectStore() = default;

  // PUT with If-None-Match: * (invariant 5). kAlreadyExists on 412.
  virtual absl::StatusOr<PutOutcome> PutIfAbsent(
      const std::string& key, std::string_view bytes,
      const std::map<std::string, std::string>& metadata) = 0;

  // The object's ETag without quotes (MD5 hex for single-part PUTs).
  virtual absl::StatusOr<std::string> HeadETag(const std::string& key) = 0;

  // Unconditional PUT. Used for checkpoint objects only, never for output.
  virtual absl::Status Put(const std::string& key, std::string_view bytes) = 0;

  virtual absl::StatusOr<std::string> Get(const std::string& key) = 0;
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_OBJECT_STORE_H_
