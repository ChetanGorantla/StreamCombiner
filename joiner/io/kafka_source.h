#ifndef STREAMCOMBINER_JOINER_IO_KAFKA_SOURCE_H_
#define STREAMCOMBINER_JOINER_IO_KAFKA_SOURCE_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/status/status.h"
#include "absl/synchronization/mutex.h"
#include "io/ckpt_store.h"
#include "io/config.h"
#include "io/fencing.h"
#include "io/router.h"
#include "io/writer.h"
#include "librdkafka/rdkafkacpp.h"

namespace streamcombiner::io {

inline constexpr char kImpressionsTopic[] = "impressions";
inline constexpr char kClicksTopic[] = "clicks";

// The poll thread (HANDOFF.md 5.2). Subscribes to both topics with the range
// assignor and never commits offsets (invariant 6): on assignment it claims
// each partition, restores its checkpoint and assigns explicit offsets.
// Every consumer call happens on the thread that runs Run().
class KafkaSource : public RdKafka::RebalanceCb {
 public:
  KafkaSource(const WorkerConfig& cfg, Router* router, WriterPool* writer,
              PartitionTable* table, CheckpointStore* checkpoints);
  ~KafkaSource() override;

  absl::Status Start();
  // Polls until `stop` is set, then closes the consumer (which revokes and
  // drops every partition; open batches are discarded, never cut).
  void Run(const std::atomic<bool>& stop);

  // Thread-safe: stop consuming p (e.g. fenced). Handled on the poll thread.
  void RequestStop(int32_t p, std::string reason);

  void rebalance_cb(RdKafka::KafkaConsumer* consumer, RdKafka::ErrorCode err,
                    std::vector<RdKafka::TopicPartition*>& parts) override;

 private:
  struct Owned {
    int64_t gen = 0;
  };

  void Assign(RdKafka::KafkaConsumer* c,
              const std::vector<RdKafka::TopicPartition*>& parts);
  void RevokeAll(RdKafka::KafkaConsumer* c);
  void HandleMessage(RdKafka::Message* m);
  void FailPartition(int32_t p, const std::string& reason);
  void SetPaused(int32_t p, Topic t, bool paused);
  void ResumeDrained();
  void HandleStopRequests();

  WorkerConfig cfg_;
  Router* router_;
  WriterPool* writer_;
  PartitionTable* table_;
  CheckpointStore* checkpoints_;
  std::unique_ptr<RdKafka::KafkaConsumer> consumer_;

  std::set<int32_t> owned_;                   // poll thread only
  std::set<std::pair<int32_t, int>> paused_;  // (partition, topic index)
  std::set<int32_t> failed_;
  bool warned_timestamp_type_ = false;
  int64_t decode_errors_ = 0;

  absl::Mutex stop_mu_;
  std::vector<std::pair<int32_t, std::string>> stop_requests_
      ABSL_GUARDED_BY(stop_mu_);
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_KAFKA_SOURCE_H_
