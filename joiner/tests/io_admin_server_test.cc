// Admin gRPC (HANDOFF.md 5.7) over a real channel, and metrics bookkeeping.
#include <memory>
#include <string>

#include "absl/strings/str_cat.h"
#include "admin.grpc.pb.h"
#include "core/partition.h"
#include "grpcpp/grpcpp.h"
#include "gtest/gtest.h"
#include "io/admin_server.h"
#include "io/failpoints.h"
#include "io/metrics.h"
#include "io/router.h"
#include "test_util.h"
#include "tests/io_fakes.h"

namespace streamcombiner::testing {
namespace {

class NullSink : public io::BatchSink {
 public:
  io::WriteResult Write(int64_t, const Batch&) override {
    return io::WriteResult::kOk;
  }
};

TEST(AdminTest, StatusFailpointsAndDrainOverGrpc) {
  const Config cfg = TestConfig();
  io::Metrics metrics("");
  NullSink sink;
  io::WriterPool writer(1, 2, &sink, [](int32_t) {}, [](int32_t) {});
  io::Router router(1, &writer, &metrics);
  writer.AddPartition(5, 7);
  router.AddPartition(5, 7, PartitionCore(5, cfg));
  io::WorkerConfig wc;
  FakePartitionTable table;
  FakeObjectStore s3;
  io::CheckpointStore ckpt(&s3, &table, "R", "test");
  io::KafkaSource source(wc, &router, &writer, &table, &ckpt, nullptr,
                         &metrics);
  metrics.AddFenced();

  io::AdminServer admin("w1", &router, &source, &metrics);
  ASSERT_TRUE(admin.Start("127.0.0.1:0").ok());
  auto stub = Admin::NewStub(
      grpc::CreateChannel(absl::StrCat("127.0.0.1:", admin.port()),
                          grpc::InsecureChannelCredentials()));

  {
    grpc::ClientContext ctx;
    WorkerStatus st;
    ASSERT_TRUE(stub->GetStatus(&ctx, StatusRequest(), &st).ok());
    EXPECT_EQ(st.worker_id(), "w1");
    ASSERT_EQ(st.partitions_size(), 1);
    EXPECT_EQ(st.partitions(0).partition(), 5);
    EXPECT_EQ(st.partitions(0).generation(), 7);
    EXPECT_EQ(st.partitions(0).state(), "RUNNING");
    EXPECT_EQ(st.counters().at("fenced"), 1);
  }
  {
    grpc::ClientContext ctx;
    FailpointRequest req;
    req.set_name("no_such_failpoint");
    req.set_probability(0.5);
    Empty out;
    EXPECT_EQ(stub->SetFailpoint(&ctx, req, &out).error_code(),
              grpc::StatusCode::INVALID_ARGUMENT);
  }
  {
    grpc::ClientContext ctx;
    FailpointRequest req;
    req.set_name("after_redis");
    req.set_probability(0);
    Empty out;
    EXPECT_TRUE(stub->SetFailpoint(&ctx, req, &out).ok());
  }
  {
    grpc::ClientContext ctx;
    Empty in, out;
    EXPECT_TRUE(stub->Drain(&ctx, in, &out).ok());
  }
  admin.Shutdown();
  router.RemovePartition(5);
  writer.DrainAndRemove(5);
}

TEST(MetricsTest, PartitionGaugesComeAndGo) {
  io::Metrics metrics("");
  metrics.SetPartition(3, {10, 2, 50.0, 60.0});
  metrics.RemovePartition(3);
  metrics.RemovePartition(3);  // harmless
  metrics.SetSpendGapTotal(4);
  metrics.SetSpendGapTotal(2);  // never goes back
  for (int i = 1; i <= 100; ++i) metrics.ObserveE2eLatencyMs(i);
  const auto c = metrics.Counters();
  EXPECT_EQ(c.at("redis_spend_gap"), 4);
  EXPECT_EQ(c.at("e2e_latency_p99_ms"), 100);
}

}  // namespace
}  // namespace streamcombiner::testing
