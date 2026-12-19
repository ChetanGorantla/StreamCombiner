#include "io/writer.h"

#include <utility>

#include "absl/strings/ascii.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "aws/core/utils/HashingUtils.h"
#include "core/output_codec.h"
#include "io/failpoints.h"
#include "io/retry.h"
#include "spdlog/spdlog.h"

namespace streamcombiner::io {

std::string Md5Hex(std::string_view bytes) {
  const Aws::Utils::ByteBuffer md5 = Aws::Utils::HashingUtils::CalculateMD5(
      Aws::String(bytes.data(), bytes.size()));
  return absl::AsciiStrToLower(Aws::Utils::HashingUtils::HexEncode(md5));
}

S3BatchSink::S3BatchSink(ObjectStore* objects, CheckpointStore* checkpoints,
                         SpendApplier* spend, const Config& core,
                         Metrics* metrics)
    : objects_(objects),
      checkpoints_(checkpoints),
      spend_(spend),
      metrics_(metrics),
      run_id_(core.run_id),
      output_version_(core.output_version),
      code_version_(core.code_version) {}

WriteResult S3BatchSink::Write(int64_t gen, const Batch& b) {
  const absl::Time start = absl::Now();  // metrics only
  if (b.has_file()) {
    const std::string key = OutputObjectKey(run_id_, output_version_, b);
    const std::string bytes = EncodeBatchFile(b);
    const absl::StatusOr<PutOutcome> put =
        RetryTransient("output PUT " + key, [&] {
          return objects_->PutIfAbsent(key, bytes,
                                       {{"code-version", code_version_}});
        });
    if (!put.ok()) {
      // Not transient and not 412: retrying is still the only safe option
      // (never skip a file); RetryTransient only returns on success or a
      // non-transient error, which ObjectStore does not produce for PUT.
      spdlog::critical("output PUT {} failed: {}", key,
                       put.status().ToString());
      std::_Exit(1);
    }
    if (*put == PutOutcome::kAlreadyExists) {
      const absl::StatusOr<std::string> etag = RetryTransient(
          "output HEAD " + key, [&] { return objects_->HeadETag(key); });
      const std::string want = Md5Hex(bytes);
      if (!etag.ok() || *etag != want) {
        nondeterminism_.fetch_add(1);
        if (metrics_ != nullptr) metrics_->AddNondeterminism();
        spdlog::critical(
            "nondeterminism_detected key={} existing_etag={} replay_md5={}",
            key, etag.ok() ? *etag : etag.status().ToString(), want);
      }
    }
    if (*put == PutOutcome::kCreated && metrics_ != nullptr) {
      const double now_ms =
          static_cast<double>(absl::ToUnixMillis(absl::Now()));
      for (const OutRecord& r : b.records) {
        if (r.status == Status::kBillable) {
          metrics_->ObserveE2eLatencyMs(now_ms -
                                        static_cast<double>(r.click_time_ms));
        }
      }
    }
    FAILPOINT("after_output_put");
  }
  if (!b.spend.empty()) {
    if (spend_ != nullptr &&
        spend_->Submit({b.partition, gen, b.batch_seq, b.spend}) ==
            SpendApplier::Result::kFenced) {
      spdlog::error("FENCED p{} gen={} by redis at batch_seq={}", b.partition,
                    gen, b.batch_seq);
      return WriteResult::kFenced;
    }
    FAILPOINT("after_redis");
  }
  if (b.checkpoint) {
    const absl::StatusOr<std::string> manifest = RetryTransient(
        "checkpoint objects",
        [&] { return checkpoints_->WriteObjects(gen, *b.checkpoint); });
    if (!manifest.ok()) {
      spdlog::critical("checkpoint write p{} failed: {}", b.partition,
                       manifest.status().ToString());
      std::_Exit(1);
    }
    FAILPOINT("after_ckpt_data");
    const absl::Status commit = RetryTransient("checkpoint pointer", [&] {
      return checkpoints_->CommitPointer(b.partition, gen, *manifest,
                                         b.checkpoint->batch_seq());
    });
    if (absl::IsFailedPrecondition(commit)) {
      spdlog::error("FENCED p{} gen={} at batch_seq={}", b.partition, gen,
                    b.checkpoint->batch_seq());
      return WriteResult::kFenced;
    }
    if (!commit.ok()) {
      spdlog::critical("checkpoint pointer p{} failed: {}", b.partition,
                       commit.ToString());
      std::_Exit(1);
    }
    FAILPOINT("after_ckpt_pointer");
  }
  if (metrics_ != nullptr) {
    metrics_->ObserveBatchWriteMs(
        absl::ToDoubleMilliseconds(absl::Now() - start));
  }
  spdlog::info("batch_done p={} seq={} end_imp={} end_click={} file={} ckpt={}",
               b.partition, b.batch_seq, b.end_offsets[0], b.end_offsets[1],
               b.has_file() ? 1 : 0, b.checkpoint ? 1 : 0);
  return WriteResult::kOk;
}

WriterPool::WriterPool(int threads, size_t capacity, BatchSink* sink,
                       std::function<void(int32_t)> on_space,
                       std::function<void(int32_t)> on_stopped)
    : capacity_(capacity),
      sink_(sink),
      on_space_(std::move(on_space)),
      on_stopped_(std::move(on_stopped)) {
  for (int i = 0; i < threads; ++i) {
    threads_.push_back(std::make_unique<Thread>());
  }
  for (auto& t : threads_) {
    t->thread = std::thread([this, raw = t.get()] { Loop(raw); });
  }
}

WriterPool::~WriterPool() {
  for (auto& t : threads_) {
    absl::MutexLock l(t->mu);
    t->stop = true;
    t->cv.SignalAll();
  }
  for (auto& t : threads_) t->thread.join();
}

void WriterPool::AddPartition(int32_t p, int64_t gen) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto part = std::make_unique<Part>();
  part->gen = gen;
  t.parts[p] = std::move(part);
}

size_t WriterPool::FreeSlots(int32_t p) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto it = t.parts.find(p);
  if (it == t.parts.end() || it->second->fenced) return 0;
  return capacity_ - it->second->queue.size();
}

void WriterPool::Enqueue(int32_t p, Batch b) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto it = t.parts.find(p);
  if (it == t.parts.end() || it->second->fenced) return;
  it->second->queue.push_back(std::move(b));
  t.cv.SignalAll();
}

void WriterPool::DrainAndRemove(int32_t p) {
  Thread& t = For(p);
  absl::MutexLock l(t.mu);
  auto it = t.parts.find(p);
  if (it == t.parts.end()) return;
  Part* part = it->second.get();
  while (!part->queue.empty() || part->busy) t.cv.Wait(&t.mu);
  t.parts.erase(p);
}

void WriterPool::Loop(Thread* t) {
  // Round robin across partitions. The cursor is a key, not an iterator,
  // because the map can change while the lock is released.
  int64_t cursor = 0;
  t->mu.lock();
  while (!t->stop) {
    Part* part = nullptr;
    int32_t p = 0;
    auto it = t->parts.lower_bound(static_cast<int32_t>(cursor));
    for (size_t i = 0; i < t->parts.size() && part == nullptr; ++i, ++it) {
      if (it == t->parts.end()) it = t->parts.begin();
      if (!it->second->queue.empty() && !it->second->fenced) {
        part = it->second.get();
        p = it->first;
      }
    }
    if (part == nullptr) {
      t->cv.Wait(&t->mu);
      continue;
    }
    cursor = static_cast<int64_t>(p) + 1;
    part->busy = true;
    // Stable while busy: only this thread pops, and DrainAndRemove waits.
    const Batch* b = &part->queue.front();
    const int64_t gen = part->gen;
    t->mu.unlock();
    const WriteResult r = sink_->Write(gen, *b);
    t->mu.lock();
    part->busy = false;
    if (r == WriteResult::kFenced) {
      part->fenced = true;
      part->queue.clear();
    } else {
      part->queue.pop_front();
    }
    t->cv.SignalAll();
    t->mu.unlock();
    if (r == WriteResult::kFenced) {
      on_stopped_(p);
    } else {
      on_space_(p);
    }
    t->mu.lock();
  }
  t->mu.unlock();
}

}  // namespace streamcombiner::io
