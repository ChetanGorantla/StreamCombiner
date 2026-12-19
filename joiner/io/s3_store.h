#ifndef STREAMCOMBINER_JOINER_IO_S3_STORE_H_
#define STREAMCOMBINER_JOINER_IO_S3_STORE_H_

#include <memory>
#include <string>

#include "io/object_store.h"

namespace streamcombiner::io {

// ObjectStore over one S3 bucket. A non-empty endpoint (LocalStack) switches
// to path-style addressing. Requires Aws::InitAPI.
std::unique_ptr<ObjectStore> MakeS3Store(const std::string& bucket,
                                         const std::string& region,
                                         const std::string& endpoint);

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_S3_STORE_H_
