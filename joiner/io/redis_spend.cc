#include "io/redis_spend.h"

#include <algorithm>
#include <chrono>
#include <utility>

#include "absl/strings/match.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/time/civil_time.h"
#include "absl/time/time.h"
#include "spdlog/spdlog.h"
#include "sw/redis++/redis++.h"

namespace streamcombiner::io {
namespace {

// HANDOFF.md 5.5, verbatim.
constexpr char kSpendScript[] = R"lua(
-- KEYS[1]=gen key, KEYS[2]=applied key, KEYS[3..]=spend day keys
-- ARGV[1]=gen, ARGV[2]=batch_seq, then repeating (day_key_index, campaign_id, micros)
local g = tonumber(redis.call('GET', KEYS[1]) or '0')
local mygen = tonumber(ARGV[1])
if mygen < g then return 'FENCED' end
if mygen > g then redis.call('SET', KEYS[1], mygen) end
local a = tonumber(redis.call('GET', KEYS[2]) or '-1')
if tonumber(ARGV[2]) <= a then return 'DUPLICATE' end
for i = 3, #ARGV, 3 do
  local k = KEYS[2 + tonumber(ARGV[i])]
  redis.call('HINCRBY', k, ARGV[i+1], ARGV[i+2])
  redis.call('EXPIRE', k, 172800)
end
redis.call('SET', KEYS[2], ARGV[2])
return 'OK'
)lua";

class RedisSpendStore : public SpendStore {
 public:
  RedisSpendStore(const std::string& addr, std::string run_id)
      : run_id_(std::move(run_id)) {
    sw::redis::ConnectionOptions opts;
    const size_t colon = addr.rfind(':');
    opts.host = addr.substr(0, colon);
    int port = 6379;
    if (colon != std::string::npos &&
        !absl::SimpleAtoi(addr.substr(colon + 1), &port)) {
      port = 6379;
    }
    opts.port = port;
    opts.connect_timeout = std::chrono::milliseconds(200);
    opts.socket_timeout = std::chrono::milliseconds(500);
    sw::redis::ConnectionPoolOptions pool;
    pool.size = 2;
    pool.wait_timeout = std::chrono::milliseconds(500);
    redis_ = std::make_unique<sw::redis::Redis>(opts, pool);
  }

  absl::StatusOr<SpendReply> Apply(const SpendUpdate& u) override {
    std::vector<std::string> keys = {
        absl::StrFormat("%s:gen:p%03d", run_id_, u.partition),
        absl::StrFormat("%s:applied:p%03d", run_id_, u.partition)};
    std::vector<std::string> args = {absl::StrCat(u.gen),
                                     absl::StrCat(u.batch_seq)};
    int32_t last_day = 0;
    for (const SpendEntry& e : u.spend) {  // sorted by day: one key per day
      if (keys.size() == 2 || e.utc_day != last_day) {
        keys.push_back(SpendDayKey(run_id_, e.utc_day));
        last_day = e.utc_day;
      }
      args.push_back(absl::StrCat(keys.size() - 2));  // KEYS[2 + index]
      args.push_back(absl::StrCat(e.campaign_id));
      args.push_back(absl::StrCat(e.micros));
    }
    try {
      std::string reply;
      try {
        reply = EvalSha(keys, args);
      } catch (const sw::redis::ReplyError& e) {
        if (!absl::StartsWith(e.what(), "NOSCRIPT")) throw;
        sha_.clear();  // Redis restarted or flushed its script cache
        reply = EvalSha(keys, args);
      }
      if (reply == "OK") return SpendReply::kOk;
      if (reply == "DUPLICATE") return SpendReply::kDuplicate;
      if (reply == "FENCED") return SpendReply::kFenced;
      return absl::UnavailableError("spend script replied " + reply);
    } catch (const sw::redis::Error& e) {
      return absl::UnavailableError(absl::StrCat("redis: ", e.what()));
    }
  }

 private:
  std::string EvalSha(const std::vector<std::string>& keys,
                      const std::vector<std::string>& args) {
    if (sha_.empty()) sha_ = redis_->script_load(kSpendScript);
    return redis_->evalsha<std::string>(sha_, keys.begin(), keys.end(),
                                        args.begin(), args.end());
  }

  std::string run_id_;
  std::unique_ptr<sw::redis::Redis> redis_;
  std::string sha_;  // only touched by one caller at a time (see below)
};

// Writer threads and the applier thread share one store; serialize calls so
// the cached script sha needs no further care. Redis is a single node, so
// this costs little.
class LockedSpendStore : public SpendStore {
 public:
  explicit LockedSpendStore(std::unique_ptr<SpendStore> inner)
      : inner_(std::move(inner)) {}
  absl::StatusOr<SpendReply> Apply(const SpendUpdate& u) override {
    absl::MutexLock l(mu_);
    return inner_->Apply(u);
  }

 private:
  absl::Mutex mu_;
  std::unique_ptr<SpendStore> inner_;
};

}  // namespace

std::string SpendDayKey(const std::string& run_id, int32_t utc_day) {
  const absl::CivilDay day = absl::CivilDay(1970, 1, 1) + utc_day;
  return absl::StrCat(run_id, ":spend:", absl::FormatCivilTime(day));
}

std::unique_ptr<SpendStore> MakeRedisSpendStore(const std::string& addr,
                                                const std::string& run_id) {
  return std::make_unique<LockedSpendStore>(
      std::make_unique<RedisSpendStore>(addr, run_id));
}

SpendApplier::SpendApplier(SpendStore* store, size_t cap,
                           std::function<void(int32_t)> on_fenced)
    : store_(store), cap_(cap), on_fenced_(std::move(on_fenced)) {
  thread_ = std::thread([this] { Loop(); });
}

SpendApplier::~SpendApplier() {
  {
    absl::MutexLock l(mu_);
    stop_ = true;
    cv_.SignalAll();
  }
  thread_.join();
}

SpendApplier::Result SpendApplier::Submit(SpendUpdate u) {
  const int32_t p = u.partition;
  {
    absl::MutexLock l(mu_);
    Queue& q = queues_[p];
    if (!q.updates.empty()) {
      q.updates.push_back(std::move(u));
      if (q.updates.size() > cap_) DropOldest(p, q, q.updates.size() - cap_);
      cv_.SignalAll();
      return Result::kAccepted;
    }
  }
  // Nothing queued for p, and only this writer thread submits for p, so an
  // inline attempt keeps batch_seq order.
  const absl::StatusOr<SpendReply> r = store_->Apply(u);
  if (r.ok()) {
    return *r == SpendReply::kFenced ? Result::kFenced : Result::kAccepted;
  }
  spdlog::warn("redis spend p{} batch_seq={}: {}; queued for retry", p,
               u.batch_seq, r.status().ToString());
  absl::MutexLock l(mu_);
  queues_[p].updates.push_back(std::move(u));
  cv_.SignalAll();
  return Result::kAccepted;
}

void SpendApplier::DropOldest(int32_t p, Queue& q, size_t n) {
  // The front is in flight while busy; drop the oldest of the rest.
  auto first = q.updates.begin() + (q.busy ? 1 : 0);
  n = std::min<size_t>(n, static_cast<size_t>(q.updates.end() - first));
  if (n == 0) return;
  q.updates.erase(first, first + static_cast<std::ptrdiff_t>(n));
  gap_.fetch_add(static_cast<int64_t>(n));
  spdlog::error("redis_spend_gap p={} dropped={} total={}", p, n, gap_.load());
}

void SpendApplier::DropPartition(int32_t p) {
  absl::MutexLock l(mu_);
  auto it = queues_.find(p);
  if (it == queues_.end()) return;
  Queue& q = it->second;
  const size_t queued = q.updates.size() - (q.busy ? 1 : 0);
  if (queued > 0) {
    gap_.fetch_add(static_cast<int64_t>(queued));
    spdlog::error("redis_spend_gap p={} dropped={} total={} (revoked)", p,
                  queued, gap_.load());
  }
  if (q.busy) {
    // The in-flight update finishes on its own; its result is ignored.
    q.updates.erase(q.updates.begin() + 1, q.updates.end());
    ++q.epoch;
  } else {
    queues_.erase(it);
  }
}

size_t SpendApplier::Pending(int32_t p) {
  absl::MutexLock l(mu_);
  auto it = queues_.find(p);
  return it == queues_.end() ? 0 : it->second.updates.size();
}

void SpendApplier::Loop() {
  absl::Duration backoff = absl::Milliseconds(50);
  int32_t cursor = 0;
  mu_.lock();
  while (!stop_) {
    // Round robin over partitions with queued updates.
    auto it = queues_.lower_bound(cursor);
    Queue* q = nullptr;
    int32_t p = 0;
    for (size_t i = 0; i < queues_.size() && q == nullptr; ++i, ++it) {
      if (it == queues_.end()) it = queues_.begin();
      if (!it->second.updates.empty() && !it->second.busy) {
        q = &it->second;
        p = it->first;
      }
    }
    if (q == nullptr) {
      cv_.Wait(&mu_);
      continue;
    }
    cursor = p + 1;
    q->busy = true;
    const uint64_t epoch = q->epoch;
    const SpendUpdate* u = &q->updates.front();  // stable while busy
    mu_.unlock();
    const absl::StatusOr<SpendReply> r = store_->Apply(*u);
    mu_.lock();
    // DropPartition may have run meanwhile; std::map nodes stay put, and an
    // erased queue is only erased when not busy.
    Queue& cur = queues_[p];
    cur.busy = false;
    const bool stale = cur.epoch != epoch;
    if (!r.ok()) {
      if (stale) {
        cur.updates.pop_front();
        if (cur.updates.empty()) queues_.erase(p);
        continue;
      }
      if (backoff >= absl::Seconds(1)) {
        spdlog::warn("redis spend retry p{}: {} ({} queued)", p,
                     r.status().ToString(), cur.updates.size());
      }
      cv_.WaitWithTimeout(&mu_, backoff);
      backoff = std::min(backoff * 2, absl::Seconds(5));
      continue;
    }
    backoff = absl::Milliseconds(50);
    if (*r == SpendReply::kFenced && !stale) {
      cur.updates.clear();
      queues_.erase(p);
      mu_.unlock();
      on_fenced_(p);
      mu_.lock();
      continue;
    }
    cur.updates.pop_front();
    if (cur.updates.empty()) queues_.erase(p);
  }
  mu_.unlock();
}

}  // namespace streamcombiner::io
