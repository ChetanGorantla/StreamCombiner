#include "io/metrics.h"

#include <algorithm>
#include <utility>

#include "absl/strings/str_cat.h"
#include "core/output_codec.h"
#include "prometheus/counter.h"
#include "prometheus/exposer.h"
#include "prometheus/gauge.h"
#include "prometheus/histogram.h"
#include "prometheus/registry.h"

namespace streamcombiner::io {
namespace {

constexpr size_t kLatencyWindow = 4096;  // billable records for the p99
constexpr std::array<Status, 6> kStatuses = {Status::kBillable,
                                             Status::kNonBillableRepeat,
                                             Status::kUnjoined,
                                             Status::kInvalidOutsideWindow,
                                             Status::kInvalidBeforeImpression,
                                             Status::kQuarantinedTimestamp};

const char* KindName(InRecord::Kind k) {
  switch (k) {
    case InRecord::Kind::kImpression:
      return "impression";
    case InRecord::Kind::kClick:
      return "click";
    case InRecord::Kind::kHeartbeat:
      return "heartbeat";
  }
  return "unknown";
}

const char* TopicLabel(Topic t) {
  return t == Topic::kImpressions ? "impressions" : "clicks";
}

// Fine between 250 ms and 10 s, where the latency and recovery SLOs are
// decided (DESIGN.md 3): a p99 interpolated within a bucket is off by at
// most half its width.
prometheus::Histogram::BucketBoundaries MsBuckets() {
  return {25,    50,    100,   250,   500,    750,    1000,   1250,
          1500,  1750,  2000,  2500,  3000,   3500,   4000,   4500,
          5000,  6000,  7000,  8000,  9000,   10000,  12500,  15000,
          20000, 25000, 30000, 60000, 120000, 300000, 600000};
}

}  // namespace

Metrics::Metrics(const std::string& addr)
    : registry_(std::make_shared<prometheus::Registry>()) {
  using prometheus::BuildCounter;
  using prometheus::BuildGauge;
  using prometheus::BuildHistogram;
  output_ = &BuildCounter()
                 .Name("output_records_total")
                 .Help("Output records by status")
                 .Register(*registry_);
  input_ = &BuildCounter()
                .Name("input_records_total")
                .Help("Input records pushed to the core")
                .Register(*registry_);
  for (size_t i = 0; i < kStatuses.size(); ++i) {
    by_status_[i] =
        &output_->Add({{"status", std::string(StatusName(kStatuses[i]))}});
  }
  for (Topic t : {Topic::kImpressions, Topic::kClicks}) {
    for (auto k : {InRecord::Kind::kImpression, InRecord::Kind::kClick,
                   InRecord::Kind::kHeartbeat}) {
      by_input_[TopicIndex(t)][static_cast<size_t>(k)] =
          &input_->Add({{"topic", TopicLabel(t)}, {"kind", KindName(k)}});
    }
  }
  auto counter = [&](const char* name, const char* help) {
    return &BuildCounter().Name(name).Help(help).Register(*registry_).Add({});
  };
  dup_impressions_ =
      counter("dup_impressions_total", "Duplicate impressions ignored");
  fenced_ = counter("fenced_total", "Fences detected");
  nondeterminism_ = counter("nondeterminism_detected_total",
                            "Replayed output differing from the stored file");
  spend_gap_ = counter("redis_spend_gap_total",
                       "Spend updates dropped while Redis was unavailable");
  auto histogram = [&](const char* name, const char* help) {
    return &BuildHistogram()
                .Name(name)
                .Help(help)
                .Register(*registry_)
                .Add({}, MsBuckets());
  };
  e2e_latency_ =
      histogram("e2e_latency_ms",
                "Confirmed output PUT minus click event time (billable)");
  batch_write_ = histogram("batch_write_ms", "Writer time per batch");
  recovery_ =
      histogram("recovery_ms", "Partition assignment to caught up within 2 s");
  stored_ = &BuildGauge()
                 .Name("impressions_stored")
                 .Help("Impressions in join state")
                 .Register(*registry_);
  parked_ = &BuildGauge()
                 .Name("parked_clicks")
                 .Help("Clicks waiting for their impression")
                 .Register(*registry_);
  wm_lag_ = &BuildGauge()
                 .Name("watermark_lag_ms")
                 .Help("Wall clock minus watermark (meaningful in live mode)")
                 .Register(*registry_);
  if (!addr.empty()) {
    exposer_ = std::make_unique<prometheus::Exposer>(addr);
    exposer_->RegisterCollectable(registry_);
  }
}

Metrics::~Metrics() = default;

void Metrics::Bump(const std::string& name, int64_t n) {
  absl::MutexLock l(mu_);
  counts_[name] += n;
}

void Metrics::AddInput(const InRecord& r) {
  by_input_[TopicIndex(r.topic)][static_cast<size_t>(r.kind)]->Increment();
  Bump(absl::StrCat("input_", KindName(r.kind)), 1);
}

void Metrics::AddOutput(const Batch& b) {
  std::array<int64_t, kStatuses.size()> n = {};
  for (const OutRecord& r : b.records) ++n[static_cast<size_t>(r.status)];
  absl::MutexLock l(mu_);
  for (size_t i = 0; i < n.size(); ++i) {
    if (n[i] == 0) continue;
    by_status_[i]->Increment(static_cast<double>(n[i]));
    counts_[absl::StrCat("output_", StatusName(kStatuses[i]))] += n[i];
  }
  ++counts_["batches_cut"];
}

void Metrics::AddDupImpressions(int64_t n) {
  if (n <= 0) return;
  dup_impressions_->Increment(static_cast<double>(n));
  Bump("dup_impressions", n);
}

void Metrics::AddFenced() {
  fenced_->Increment();
  Bump("fenced", 1);
}

void Metrics::AddNondeterminism() {
  nondeterminism_->Increment();
  Bump("nondeterminism_detected", 1);
}

void Metrics::SetSpendGapTotal(int64_t total) {
  absl::MutexLock l(mu_);
  if (total <= spend_gap_total_) return;
  spend_gap_->Increment(static_cast<double>(total - spend_gap_total_));
  spend_gap_total_ = total;
  counts_["redis_spend_gap"] = total;
}

void Metrics::ObserveE2eLatencyMs(double ms) {
  e2e_latency_->Observe(ms);
  absl::MutexLock l(mu_);
  if (latencies_.size() < kLatencyWindow) {
    latencies_.push_back(ms);
  } else {
    latencies_[latency_next_] = ms;
  }
  latency_next_ = (latency_next_ + 1) % kLatencyWindow;
}

void Metrics::ObserveBatchWriteMs(double ms) {
  batch_write_->Observe(ms);
  Bump("batches_written", 1);
}

void Metrics::ObserveRecoveryMs(double ms) {
  recovery_->Observe(ms);
  absl::MutexLock l(mu_);
  counts_["last_recovery_ms"] = static_cast<int64_t>(ms);
}

void Metrics::SetPartition(int32_t p, const PartitionGauges& g) {
  absl::MutexLock l(mu_);
  auto it = partitions_.find(p);
  if (it == partitions_.end()) {
    const std::string ps = absl::StrCat(p);
    PartitionSeries s{
        &stored_->Add({{"partition", ps}}), &parked_->Add({{"partition", ps}}),
        &wm_lag_->Add({{"partition", ps}, {"topic", "impressions"}}),
        &wm_lag_->Add({{"partition", ps}, {"topic", "clicks"}})};
    it = partitions_.emplace(p, s).first;
  }
  it->second.stored->Set(static_cast<double>(g.impressions_stored));
  it->second.parked->Set(static_cast<double>(g.parked_clicks));
  it->second.imp_lag->Set(g.imp_wm_lag_ms);
  it->second.click_lag->Set(g.click_wm_lag_ms);
}

void Metrics::RemovePartition(int32_t p) {
  absl::MutexLock l(mu_);
  auto it = partitions_.find(p);
  if (it == partitions_.end()) return;
  stored_->Remove(it->second.stored);
  parked_->Remove(it->second.parked);
  wm_lag_->Remove(it->second.imp_lag);
  wm_lag_->Remove(it->second.click_lag);
  partitions_.erase(it);
}

std::map<std::string, double> Metrics::Counters() {
  absl::MutexLock l(mu_);
  std::map<std::string, double> out;
  for (const auto& [k, v] : counts_) out[k] = static_cast<double>(v);
  if (!latencies_.empty()) {
    std::vector<double> sorted = latencies_;
    const size_t i = (sorted.size() * 99) / 100;
    std::nth_element(sorted.begin(), sorted.begin() + i, sorted.end());
    out["e2e_latency_p99_ms"] = sorted[i];
  }
  return out;
}

}  // namespace streamcombiner::io
