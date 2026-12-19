#ifndef STREAMCOMBINER_JOINER_IO_KAFKA_SOURCE_H_
#define STREAMCOMBINER_JOINER_IO_KAFKA_SOURCE_H_

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "io/ckpt_store.h"
#include "io/config.h"
#include "io/fencing.h"
#include "io/redis_spend.h"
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
  // spend may be null (no Redis).
  KafkaSource(const WorkerConfig& cfg, Router* router, WriterPool* writer,
              PartitionTable* table, CheckpointStore* checkpoints,
              SpendApplier* spend);
  ~KafkaSource() override;

  absl::Status Start();
  // Polls until `stop` is set or the worker is fenced, then closes the
  // consumer (which revokes and drops every partition; open batches are
  // discarded, never cut).
  void Run(const std::atomic<bool>& stop);

  // Thread-safe. Another generation owns p: the worker stops every partition
  // it believes it owns and exits (HANDOFF.md 6.4).
  void Fenced(int32_t p);
  bool fenced() const { return fenced_.load(); }

  void rebalance_cb(RdKafka::KafkaConsumer* consumer, RdKafka::ErrorCode err,
                    std::vector<RdKafka::TopicPartition*>& parts) override;

 private:
  void Assign(RdKafka::KafkaConsumer* c,
              const std::vector<RdKafka::TopicPartition*>& parts);
  void RevokeAll(RdKafka::KafkaConsumer* c);
  void HandleMessage(RdKafka::Message* m);
  void FailPartition(int32_t p, const std::string& reason);
  void SetPaused(int32_t p, Topic t, bool paused);
  void ResumeDrained();
  void CheckLostAssignment();

  WorkerConfig cfg_;
  Router* router_;
  WriterPool* writer_;
  PartitionTable* table_;
  CheckpointStore* checkpoints_;
  SpendApplier* spend_;
  std::unique_ptr<RdKafka::KafkaConsumer> consumer_;

  std::map<int32_t, int64_t> owned_;          // p -> generation; poll thread
  std::set<std::pair<int32_t, int>> paused_;  // (partition, topic index)
  std::set<int32_t> failed_;
  bool warned_timestamp_type_ = false;
  int64_t decode_errors_ = 0;

  std::atomic<bool> fenced_{false};
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_KAFKA_SOURCE_H_
