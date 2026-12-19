#ifndef STREAMCOMBINER_JOINER_IO_METRICS_H_
#define STREAMCOMBINER_JOINER_IO_METRICS_H_

#include <array>
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/synchronization/mutex.h"
#include "core/batcher.h"
#include "core/types.h"

namespace prometheus {
class Counter;
class Exposer;
class Gauge;
class Histogram;
class Registry;
template <typename T>
class Family;
}  // namespace prometheus

namespace streamcombiner::io {

// The worker's metrics (HANDOFF.md 5.7). Everything is exported for
// Prometheus at /metrics; the counters are also mirrored as plain numbers for
// Admin.GetStatus (Counters()). Thread-safe. Metrics only: nothing here ever
// feeds back into processing (invariant 2).
class Metrics {
 public:
  // Serves /metrics on `addr` ("host:port"); empty means no HTTP (tests).
  explicit Metrics(const std::string& addr);
  ~Metrics();

  void AddInput(const InRecord& r);  // per record pushed to a core
  void AddOutput(const Batch& b);    // per cut batch: records by status
  void AddDupImpressions(int64_t n);
  void AddFenced();
  void AddNondeterminism();
  void SetSpendGapTotal(int64_t total);  // monotonic; exported as a counter

  // Wall time at a confirmed new output PUT minus click event time,
  // billable records only.
  void ObserveE2eLatencyMs(double ms);
  void ObserveBatchWriteMs(double ms);
  // Assignment to caught up (both watermarks within 2 s of wall time).
  void ObserveRecoveryMs(double ms);

  struct PartitionGauges {
    int64_t impressions_stored = 0;
    int64_t parked_clicks = 0;
    double imp_wm_lag_ms = 0;  // wall clock minus watermark
    double click_wm_lag_ms = 0;
  };
  void SetPartition(int32_t p, const PartitionGauges& g);
  void RemovePartition(int32_t p);

  // Counter values by name, plus e2e_latency_p99_ms over the most recent
  // billable records.
  std::map<std::string, double> Counters();

 private:
  struct PartitionSeries {
    prometheus::Gauge* stored;
    prometheus::Gauge* parked;
    prometheus::Gauge* imp_lag;
    prometheus::Gauge* click_lag;
  };

  void Bump(const std::string& name, int64_t n);

  std::shared_ptr<prometheus::Registry> registry_;
  std::unique_ptr<prometheus::Exposer> exposer_;
  prometheus::Family<prometheus::Counter>* output_;
  prometheus::Family<prometheus::Counter>* input_;
  prometheus::Counter* dup_impressions_;
  prometheus::Counter* fenced_;
  prometheus::Counter* nondeterminism_;
  prometheus::Counter* spend_gap_;
  prometheus::Histogram* e2e_latency_;
  prometheus::Histogram* batch_write_;
  prometheus::Histogram* recovery_;
  prometheus::Family<prometheus::Gauge>* stored_;
  prometheus::Family<prometheus::Gauge>* parked_;
  prometheus::Family<prometheus::Gauge>* wm_lag_;
  std::array<prometheus::Counter*, 6> by_status_;                // Status
  std::array<std::array<prometheus::Counter*, 3>, 2> by_input_;  // topic, kind

  absl::Mutex mu_;
  std::map<std::string, int64_t> counts_ ABSL_GUARDED_BY(mu_);
  int64_t spend_gap_total_ ABSL_GUARDED_BY(mu_) = 0;
  std::vector<double> latencies_ ABSL_GUARDED_BY(mu_);  // ring
  size_t latency_next_ ABSL_GUARDED_BY(mu_) = 0;
  std::map<int32_t, PartitionSeries> partitions_ ABSL_GUARDED_BY(mu_);
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_METRICS_H_
