// SpendApplier ordering and fallback, and the HANDOFF.md 5.5 Lua script
// against a real Redis (when SC_REDIS_ADDR is set, e.g. by `make test`).
#include <chrono>
#include <cstdlib>
#include <string>
#include <thread>

#include "absl/strings/str_cat.h"
#include "gtest/gtest.h"
#include "io/redis_spend.h"
#include "sw/redis++/redis++.h"
#include "tests/io_fakes.h"

namespace streamcombiner::testing {
namespace {

io::SpendUpdate Update(int64_t gen, int64_t seq, int64_t micros,
                       int32_t p = 1) {
  return {p, gen, seq, {SpendEntry{20'000, 7, micros}}};
}

std::string Str(const sw::redis::OptionalString& v) { return v ? *v : ""; }

template <typename F>
bool Eventually(F f) {
  for (int i = 0; i < 500; ++i) {
    if (f()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return false;
}

TEST(SpendApplierTest, AppliesInlineWhileRedisIsUp) {
  FakeSpendStore redis;
  io::SpendApplier a(&redis, 100, [](int32_t) {});
  EXPECT_EQ(a.Submit(Update(1, 0, 5)), io::SpendApplier::Result::kAccepted);
  EXPECT_EQ(a.Submit(Update(1, 1, 6)), io::SpendApplier::Result::kAccepted);
  EXPECT_EQ(a.Pending(1), 0u);
  EXPECT_EQ((redis.spend[{20'000, 7}]), 11);
}

TEST(SpendApplierTest, QueuedUpdatesApplyInOrderAfterRecovery) {
  FakeSpendStore redis;
  redis.SetDown(true);
  io::SpendApplier a(&redis, 100, [](int32_t) {});
  for (int64_t seq = 0; seq < 5; ++seq) a.Submit(Update(1, seq, 10));
  EXPECT_GE(a.Pending(1), 5u);
  redis.SetDown(false);
  ASSERT_TRUE(Eventually([&] { return a.Pending(1) == 0; }));
  // Nothing skipped: had seq 4 gone first, 0-3 would be DUPLICATE and lost.
  EXPECT_EQ((redis.spend[{20'000, 7}]), 50);
  EXPECT_EQ(redis.applied[1], 4);
  // After the queue drains, the next submit is inline again.
  a.Submit(Update(1, 5, 1));
  EXPECT_EQ((redis.spend[{20'000, 7}]), 51);
}

TEST(SpendApplierTest, InlineFencedIsReported) {
  FakeSpendStore redis;
  redis.gen[1] = 3;
  io::SpendApplier a(&redis, 100, [](int32_t) {});
  EXPECT_EQ(a.Submit(Update(2, 0, 5)), io::SpendApplier::Result::kFenced);
  EXPECT_EQ(a.Submit(Update(3, 0, 5)), io::SpendApplier::Result::kAccepted);
}

TEST(SpendApplierTest, QueuedFencedCallsOnFenced) {
  FakeSpendStore redis;
  redis.SetDown(true);
  std::atomic<int32_t> fenced{-1};
  io::SpendApplier a(&redis, 100, [&](int32_t p) { fenced = p; });
  a.Submit(Update(2, 0, 5));
  {
    absl::MutexLock l(redis.mu_);
    redis.gen[1] = 3;
    redis.down = false;
  }
  ASSERT_TRUE(Eventually([&] { return fenced.load() == 1; }));
  EXPECT_EQ(a.Pending(1), 0u);
}

TEST(SpendApplierTest, CapDropsOldestAndCountsTheGap) {
  FakeSpendStore redis;
  redis.SetDown(true);
  io::SpendApplier a(&redis, /*cap=*/2, [](int32_t) {});
  for (int64_t seq = 0; seq < 5; ++seq) a.Submit(Update(1, seq, 10));
  EXPECT_EQ(a.gap_total(), 3);
  EXPECT_EQ(a.Pending(1), 2u);
  redis.SetDown(false);
  ASSERT_TRUE(Eventually([&] { return a.Pending(1) == 0; }));
  EXPECT_EQ((redis.spend[{20'000, 7}]), 20);
}

TEST(SpendApplierTest, DroppingARevokedPartitionCountsTheGap) {
  FakeSpendStore redis;
  redis.SetDown(true);
  io::SpendApplier a(&redis, 100, [](int32_t) {});
  for (int64_t seq = 0; seq < 3; ++seq) a.Submit(Update(1, seq, 10));
  a.DropPartition(1);
  EXPECT_GE(a.gap_total(), 2);  // one may be in flight
  redis.SetDown(false);
  ASSERT_TRUE(Eventually([&] { return a.Pending(1) == 0; }));
  EXPECT_LE((redis.spend[{20'000, 7}]), 10);
}

TEST(SpendDayKeyTest, FormatsTheUtcDay) {
  EXPECT_EQ(io::SpendDayKey("R", 0), "R:spend:1970-01-01");
  EXPECT_EQ(io::SpendDayKey("R", 20'454), "R:spend:2026-01-01");
}

// The real script, end to end.
TEST(RedisSpendStoreTest, ScriptSemantics) {
  const char* addr = std::getenv("SC_REDIS_ADDR");
  if (addr == nullptr) GTEST_SKIP() << "SC_REDIS_ADDR not set";
  const std::string run =
      absl::StrCat("spendtest-",
                   std::chrono::steady_clock::now().time_since_epoch().count());
  auto store = io::MakeRedisSpendStore(addr, run);
  sw::redis::Redis r(absl::StrCat("tcp://", addr));

  io::SpendUpdate u{2,
                    /*gen=*/1,
                    /*batch_seq=*/0,
                    {{20'454, 7, 100}, {20'454, 8, 5}, {20'455, 7, 1}}};
  EXPECT_EQ(*store->Apply(u), io::SpendReply::kOk);
  EXPECT_EQ(*store->Apply(u), io::SpendReply::kDuplicate);
  u.batch_seq = 1;
  u.gen = 2;
  EXPECT_EQ(*store->Apply(u), io::SpendReply::kOk);
  u.batch_seq = 2;
  u.gen = 1;  // a zombie of generation 1
  EXPECT_EQ(*store->Apply(u), io::SpendReply::kFenced);

  const std::string d1 = io::SpendDayKey(run, 20'454);
  EXPECT_EQ(Str(r.hget(d1, "7")), "200");
  EXPECT_EQ(Str(r.hget(d1, "8")), "10");
  EXPECT_EQ(Str(r.hget(io::SpendDayKey(run, 20'455), "7")), "2");
  EXPECT_GT(r.ttl(d1), 172'000);
  EXPECT_EQ(Str(r.get(run + ":applied:p002")), "1");
  EXPECT_EQ(Str(r.get(run + ":gen:p002")), "2");

  r.script_flush();  // NOSCRIPT is handled by reloading
  u.gen = 2;
  u.batch_seq = 3;
  EXPECT_EQ(*store->Apply(u), io::SpendReply::kOk);

  std::vector<std::string> keys;
  r.keys(run + ":*", std::back_inserter(keys));
  r.del(keys.begin(), keys.end());
}

TEST(RedisSpendStoreTest, UnreachableRedisIsUnavailable) {
  auto store = io::MakeRedisSpendStore("127.0.0.1:1", "x");
  const auto r = store->Apply(Update(1, 0, 1));
  EXPECT_TRUE(absl::IsUnavailable(r.status())) << r.status();
}

}  // namespace
}  // namespace streamcombiner::testing
