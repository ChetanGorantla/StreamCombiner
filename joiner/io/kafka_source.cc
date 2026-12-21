#include "io/kafka_source.h"

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <optional>
#include <string_view>
#include <thread>

#ifdef __GLIBC__
#include <malloc.h>
#endif

#include "absl/strings/str_cat.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "core/partition.h"
#include "io/envelope.h"
#include "io/retry.h"
#include "spdlog/spdlog.h"

namespace streamcombiner::io {
namespace {

std::optional<Topic> TopicOf(std::string_view name) {
  if (name == kImpressionsTopic) return Topic::kImpressions;
  if (name == kClicksTopic) return Topic::kClicks;
  return std::nullopt;
}

const char* TopicName(Topic t) {
  return t == Topic::kImpressions ? kImpressionsTopic : kClicksTopic;
}

void SetOrDie(RdKafka::Conf* conf, const std::string& k, const std::string& v) {
  std::string err;
  if (conf->set(k, v, err) != RdKafka::Conf::CONF_OK) {
    spdlog::critical("kafka config {}={}: {}", k, v, err);
    std::exit(2);
  }
}

// Partitions restored at a time on assignment (D-052). Each holds its
// decoded checkpoint until its restore finishes, which bounds the extra
// memory; 4 overlaps S3 fetches with parsing on a 2-vCPU host.
constexpr size_t kParallelRestores = 4;

// One partition's claim, checkpoint load and restore, in that order.
struct Restored {
  std::optional<PartitionClaim> claim;
  std::optional<PartitionCore> core;
  std::string failure;  // set: the partition fails with this reason
  int64_t claim_ms = 0, load_ms = 0, restore_ms = 0;
};

Restored Restore(int32_t p, const Config& cfg, PartitionTable* table,
                 CheckpointStore* checkpoints) {
  Restored r;
  absl::Time t = absl::Now();
  const auto lap = [&t] {
    const absl::Time now = absl::Now();
    const int64_t ms = absl::ToInt64Milliseconds(now - t);
    t = now;
    return ms;
  };
  absl::StatusOr<PartitionClaim> claim = RetryTransient(
      absl::StrCat("claim p", p), [&] { return table->Claim(p); });
  if (!claim.ok()) {
    r.failure = "claim: " + claim.status().ToString();
    return r;
  }
  r.claim = std::move(*claim);
  r.claim_ms = lap();
  const absl::StatusOr<std::optional<StoredCheckpoint>> snap =
      RetryTransient(absl::StrCat("load checkpoint p", p),
                     [&] { return checkpoints->Load(*r.claim); });
  r.load_ms = lap();
  if (!snap.ok()) {
    r.failure = "checkpoint: " + snap.status().ToString();
    return r;
  }
  if (!*snap) {
    r.core.emplace(p, cfg);
    return r;
  }
  absl::StatusOr<PartitionCore> restored =
      PartitionCore::FromSnapshot(p, cfg, (*snap)->snapshot, (*snap)->deltas);
  r.restore_ms = lap();
  if (!restored.ok()) {
    r.failure = "restore: " + restored.status().ToString();
    return r;
  }
  r.core.emplace(std::move(*restored));
  return r;
}

}  // namespace

KafkaSource::KafkaSource(const WorkerConfig& cfg, Router* router,
                         WriterPool* writer, PartitionTable* table,
                         CheckpointStore* checkpoints, SpendApplier* spend,
                         Metrics* metrics)
    : cfg_(cfg),
      router_(router),
      writer_(writer),
      table_(table),
      checkpoints_(checkpoints),
      spend_(spend),
      metrics_(metrics) {}

KafkaSource::~KafkaSource() = default;

absl::Status KafkaSource::Start() {
  std::unique_ptr<RdKafka::Conf> conf(
      RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  SetOrDie(conf.get(), "bootstrap.servers", cfg_.brokers);
  SetOrDie(conf.get(), "group.id", "streamcombiner-" + cfg_.core.run_id);
  // HANDOFF.md 5.2 and invariants 6 and 10.
  SetOrDie(conf.get(), "group.protocol", "classic");
  SetOrDie(conf.get(), "partition.assignment.strategy", "range");
  SetOrDie(conf.get(), "enable.auto.commit", "false");
  SetOrDie(conf.get(), "enable.auto.offset.store", "false");
  SetOrDie(conf.get(), "auto.offset.reset", "error");
  SetOrDie(conf.get(), "session.timeout.ms", "10000");
  SetOrDie(conf.get(), "isolation.level", "read_committed");
  SetOrDie(conf.get(), "enable.partition.eof", "false");
  std::string err;
  if (conf->set("rebalance_cb", static_cast<RdKafka::RebalanceCb*>(this),
                err) != RdKafka::Conf::CONF_OK) {
    return absl::InternalError(err);
  }
  consumer_.reset(RdKafka::KafkaConsumer::create(conf.get(), err));
  if (!consumer_) return absl::InternalError("kafka consumer: " + err);
  const RdKafka::ErrorCode e =
      consumer_->subscribe({kImpressionsTopic, kClicksTopic});
  if (e != RdKafka::ERR_NO_ERROR) {
    return absl::InternalError("subscribe: " + RdKafka::err2str(e));
  }
  return absl::OkStatus();
}

void KafkaSource::rebalance_cb(RdKafka::KafkaConsumer* c,
                               RdKafka::ErrorCode err,
                               std::vector<RdKafka::TopicPartition*>& parts) {
  if (err == RdKafka::ERR__ASSIGN_PARTITIONS) {
    Assign(c, parts);
  } else if (err == RdKafka::ERR__REVOKE_PARTITIONS) {
    if (c->assignment_lost()) CheckLostAssignment();
    RevokeAll(c);
  } else {
    spdlog::error("rebalance error: {}", RdKafka::err2str(err));
    RevokeAll(c);
  }
}

void KafkaSource::Assign(RdKafka::KafkaConsumer* c,
                         const std::vector<RdKafka::TopicPartition*>& parts) {
  // Range assignment must give both topics the same partition numbers
  // (invariant 10); anything else means the topics are not co-partitioned.
  std::set<int32_t> imp, clk;
  for (const RdKafka::TopicPartition* tp : parts) {
    (tp->topic() == kImpressionsTopic ? imp : clk).insert(tp->partition());
  }
  if (imp != clk) {
    spdlog::critical(
        "assignment is not co-partitioned ({} impressions vs {} clicks "
        "partitions); refusing to run",
        imp.size(), clk.size());
    std::exit(3);
  }

  // Partitions are independent: claim, load and restore them in parallel
  // (each in its own order), then register and assign them here, on the poll
  // thread. Nothing is fetched until assign() below, as before.
  const std::vector<int32_t> ps(imp.begin(), imp.end());
  const absl::Time start = absl::Now();
  std::vector<Restored> restored(ps.size());
  {
    std::atomic<size_t> next{0};
    std::vector<std::thread> threads;
    for (size_t t = 0; t < std::min(ps.size(), kParallelRestores); ++t) {
      threads.emplace_back([&] {
        for (size_t i; (i = next.fetch_add(1)) < ps.size();) {
          restored[i] = Restore(ps[i], cfg_.core, table_, checkpoints_);
        }
      });
    }
    for (std::thread& t : threads) t.join();
  }

  std::vector<RdKafka::TopicPartition*> assign;
  for (size_t i = 0; i < ps.size(); ++i) {
    const int32_t p = ps[i];
    if (!restored[i].failure.empty()) {
      FailPartition(p, restored[i].failure);
      continue;
    }
    const PartitionClaim& claim = *restored[i].claim;
    std::optional<PartitionCore>& core = restored[i].core;
    const int64_t next_imp = core->shard().next_offset(Topic::kImpressions);
    const int64_t next_clk = core->shard().next_offset(Topic::kClicks);
    writer_->AddPartition(p, claim.generation);
    router_->AddPartition(p, claim.generation, std::move(*core));
    owned_[p] = claim.generation;
    {
      absl::MutexLock l(failed_mu_);
      failed_.erase(p);
    }
    assign.push_back(
        RdKafka::TopicPartition::create(kImpressionsTopic, p, next_imp));
    assign.push_back(
        RdKafka::TopicPartition::create(kClicksTopic, p, next_clk));
    spdlog::info(
        "assigned p{} gen={} batch_seq={} offsets imp={} click={} "
        "(claim {} ms, load {} ms, restore {} ms)",
        p, claim.generation, claim.batch_seq, next_imp, next_clk,
        restored[i].claim_ms, restored[i].load_ms, restored[i].restore_ms);
  }
  spdlog::info("restored {} partitions in {} ms", ps.size(),
               absl::ToInt64Milliseconds(absl::Now() - start));
#ifdef __GLIBC__
  // The revoked state and the decoded checkpoints are freed by now, but
  // glibc keeps freed pages in its arenas; hand them back (D-053).
  const absl::Time trim = absl::Now();
  malloc_trim(0);
  spdlog::info("malloc_trim in {} ms",
               absl::ToInt64Milliseconds(absl::Now() - trim));
#endif
  const RdKafka::ErrorCode e = c->assign(assign);
  RdKafka::TopicPartition::destroy(assign);
  if (e != RdKafka::ERR_NO_ERROR) {
    spdlog::critical("assign: {}", RdKafka::err2str(e));
    std::exit(4);
  }
}

void KafkaSource::RevokeAll(RdKafka::KafkaConsumer* c) {
  // Drop open batches (never cut early), let completed ones finish writing,
  // then discard state (HANDOFF.md 5.2).
  for (const auto& [p, gen] : owned_) {
    router_->RemovePartition(p);
    writer_->DrainAndRemove(p);
    if (spend_ != nullptr) spend_->DropPartition(p);
    spdlog::info("revoked p{}", p);
  }
  owned_.clear();
  paused_.clear();
  {
    // A failed partition assigned here again is claimed again (and fails
    // again); one assigned elsewhere is no longer ours to report.
    absl::MutexLock l(failed_mu_);
    failed_.clear();
  }
  c->unassign();
}

void KafkaSource::FailPartition(int32_t p, const std::string& reason) {
  // An alert condition, not a crash: the rest of the worker keeps going.
  spdlog::critical("partition_failed p={} reason={}", p, reason);
  if (owned_.erase(p) > 0) {
    router_->RemovePartition(p);
    writer_->DrainAndRemove(p);
    if (spend_ != nullptr) spend_->DropPartition(p);
  }
  {
    absl::MutexLock l(failed_mu_);
    failed_.insert(p);
  }
  for (Topic t : {Topic::kImpressions, Topic::kClicks}) SetPaused(p, t, true);
}

void KafkaSource::SetPaused(int32_t p, Topic t, bool paused) {
  const auto key = std::make_pair(p, TopicIndex(t));
  if (paused == paused_.contains(key)) return;
  std::vector<RdKafka::TopicPartition*> tps = {
      RdKafka::TopicPartition::create(TopicName(t), p)};
  const RdKafka::ErrorCode e =
      paused ? consumer_->pause(tps) : consumer_->resume(tps);
  RdKafka::TopicPartition::destroy(tps);
  if (e != RdKafka::ERR_NO_ERROR) {
    spdlog::warn("{} {} p{}: {}", paused ? "pause" : "resume", TopicName(t), p,
                 RdKafka::err2str(e));
    return;
  }
  if (paused) {
    paused_.insert(key);
  } else {
    paused_.erase(key);
  }
}

void KafkaSource::ResumeDrained() {
  std::vector<std::pair<int32_t, int>> ready;
  absl::MutexLock l(failed_mu_);
  for (const auto& [p, ti] : paused_) {
    if (failed_.contains(p) || router_->Drained(p)) continue;
    const Topic t = static_cast<Topic>(ti);
    if (router_->QueueSize(p, t) <= cfg_.input_queue_low_water) {
      ready.emplace_back(p, ti);
    }
  }
  for (const auto& [p, ti] : ready) SetPaused(p, static_cast<Topic>(ti), false);
}

std::vector<int32_t> KafkaSource::FailedPartitions() {
  absl::MutexLock l(failed_mu_);
  return {failed_.begin(), failed_.end()};
}

void KafkaSource::Fenced(int32_t p) {
  if (metrics_ != nullptr) metrics_->AddFenced();
  spdlog::error("FENCED p{}: another generation owns it; stopping the worker",
                p);
  fenced_.store(true);
}

void KafkaSource::CheckLostAssignment() {
  // The group dropped this member (e.g. the process was frozen past the
  // session timeout), so other workers may have claimed its partitions. A
  // higher generation in the table means it was fenced (HANDOFF.md 6.4).
  spdlog::warn("assignment lost: checking generations of {} partitions",
               owned_.size());
  for (const auto& [p, gen] : owned_) {
    const absl::StatusOr<int64_t> now =
        RetryTransient(absl::StrCat("read generation p", p),
                       [&] { return table_->CurrentGeneration(p); });
    if (now.ok() && *now > gen) {
      spdlog::error("FENCED p{} gen={} now owned by gen={}", p, gen, *now);
      Fenced(p);
    }
  }
}

void KafkaSource::HandleMessage(RdKafka::Message* m) {
  switch (m->err()) {
    case RdKafka::ERR_NO_ERROR:
      break;
    case RdKafka::ERR__TIMED_OUT:
      return;
    case RdKafka::ERR__AUTO_OFFSET_RESET:
    case RdKafka::ERR_OFFSET_OUT_OF_RANGE:
      // The checkpoint's offset is below the log start (retention).
      FailPartition(m->partition(), absl::StrCat("retention: ", m->errstr()));
      return;
    default:
      spdlog::warn("consume: {}", m->errstr());
      return;
  }
  const std::optional<Topic> topic = TopicOf(m->topic_name());
  const int32_t p = m->partition();
  if (!topic || !owned_.contains(p)) return;
  const RdKafka::MessageTimestamp ts = m->timestamp();
  if (ts.type != RdKafka::MessageTimestamp::MSG_TIMESTAMP_LOG_APPEND_TIME &&
      !warned_timestamp_type_) {
    warned_timestamp_type_ = true;
    spdlog::error("{} is not using LogAppendTime (HANDOFF.md 3.2)",
                  m->topic_name());
  }
  absl::StatusOr<InRecord> r = DecodeEnvelope(
      std::string_view(static_cast<const char*>(m->payload()), m->len()),
      *topic, m->offset(), ts.timestamp);
  if (!r.ok()) {
    // Skipped deterministically: the same bytes fail the same way on every
    // replay (docs/DECISIONS.md D-025).
    if (decode_errors_++ % 1000 == 0) {
      spdlog::error("undecodable record {} p{} offset {}: {} ({} so far)",
                    m->topic_name(), p, m->offset(), r.status().ToString(),
                    decode_errors_);
    }
    return;
  }
  if (router_->Enqueue(p, *r) >= cfg_.input_queue_high_water) {
    SetPaused(p, *topic, true);
  }
}

void KafkaSource::Run(const std::atomic<bool>& stop) {
  bool draining = false;
  absl::Time drain_deadline;
  while (!stop.load() && !fenced_.load()) {
    if (drain_requested_.load() && !draining) {
      draining = true;
      drain_deadline = absl::Now() + absl::Milliseconds(cfg_.drain_timeout_ms);
      spdlog::info("drain: running {} partitions to their next boundary",
                   owned_.size());
      router_->StartDrain();
    }
    if (draining) {
      bool all = true;
      for (const auto& [p, gen] : owned_) {
        if (router_->Drained(p)) {
          SetPaused(p, Topic::kImpressions, true);
          SetPaused(p, Topic::kClicks, true);
        } else {
          all = false;
        }
      }
      if (all) {
        spdlog::info("drain: every partition is at a checkpointed boundary");
        drained_.store(true);
        break;
      }
      if (absl::Now() >= drain_deadline) {
        for (const auto& [p, gen] : owned_) {
          if (!router_->Drained(p)) {
            spdlog::warn(
                "drain: p{} reached no boundary in time; it resumes from "
                "its previous checkpoint",
                p);
          }
        }
        drained_.store(true);
        break;
      }
    }
    std::unique_ptr<RdKafka::Message> m(consumer_->consume(100));
    HandleMessage(m.get());
    ResumeDrained();
    if (spend_ != nullptr && metrics_ != nullptr) {
      metrics_->SetSpendGapTotal(spend_->gap_total());
    }
  }
  spdlog::info("shutting down{}: closing the consumer",
               fenced_.load()    ? " (fenced)"
               : drained_.load() ? " (drained)"
                                 : "");
  consumer_->close();  // revokes through rebalance_cb
}

}  // namespace streamcombiner::io
