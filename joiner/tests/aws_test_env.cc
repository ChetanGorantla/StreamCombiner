// Initializes the AWS SDK once for tests that use it (MD5 via HashingUtils).
#include "aws/core/Aws.h"
#include "gtest/gtest.h"

namespace {

class AwsEnvironment : public ::testing::Environment {
 public:
  void SetUp() override { Aws::InitAPI(options_); }
  void TearDown() override { Aws::ShutdownAPI(options_); }

 private:
  Aws::SDKOptions options_;
};

[[maybe_unused]] ::testing::Environment* const kAwsEnv =
    ::testing::AddGlobalTestEnvironment(new AwsEnvironment);

}  // namespace
