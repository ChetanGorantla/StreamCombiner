#ifndef STREAMCOMBINER_JOINER_TESTS_SIM_STREAMS_H_
#define STREAMCOMBINER_JOINER_TESTS_SIM_STREAMS_H_

#include <cstdint>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "core/ids.h"
#include "core/types.h"

namespace streamcombiner::testing {

// Knobs for a seeded, messy pair of input streams for one partition
// (HANDOFF.md 10.2, modelled on the generator knobs in 7.2).
struct SimParams {
  uint64_t seed = 1;
  int num_impressions = 1500;
  // Starts 20 s before 2026-01-01T00:00:00Z so spend crosses a UTC day.
  int64_t start_time_ms = 1'767'225'600'000 - 20'000;
  int64_t mean_impression_gap_ms = 20;
  int num_campaigns = 4;
  double ctr = 0.3;
  double repeat_click_prob = 0.10;    // extra real click, same impression
  double dup_send_prob = 0.05;        // same click record sent twice
  double dup_impression_prob = 0.03;  // same impression record sent twice
  double late_impression_prob = 0.05;
  int64_t late_impression_delay_ms = 15'000;
  double very_late_impression_prob = 0.02;  // later than grace: unjoined
  double orphan_click_prob = 0.03;          // impression never sent
  double invalid_click_prob = 0.03;         // outside window / before imp
  double future_ts_prob = 0.005;            // stamped a year ahead
  // Extra standalone records (fresh ids) stamped in the past, per impression:
  double stale_ts_prob = 0.003;    // 1-6.9 days old: inside the past clamp
  double ancient_ts_prob = 0.003;  // 8-400 days old: quarantined
  // The first record of each topic is stale (sets the rings' first window).
  bool stale_first = false;
  // Producer outage halfway through: no new impressions or heartbeats for
  // this long (clicks on earlier impressions still arrive).
  int64_t outage_ms = 0;
  int64_t mean_click_delay_ms = 5'000;
  int64_t click_skew_jitter_ms = 2'000;
  int64_t max_delivery_delay_ms = 300;
  int64_t heartbeat_interval_ms = 200;
  // Must match the Config used to run the streams.
  int64_t click_window_ms = 600'000;
  int64_t skew_tolerance_ms = 5'000;
  int64_t batch_max_event_span_ms = 2'000;  // T
};

struct SimStreams {
  std::vector<InRecord> impressions;  // offset order (= broker time order)
  std::vector<InRecord> clicks;
  // Ground truth for property checks.
  absl::flat_hash_map<Id128, InRecord> impression_truth;
  int64_t num_clicks = 0;  // click records on the clicks topic
};

// Deterministic given params.seed. Ends each topic with a terminal heartbeat
// at last_event_time + W + 60 s, which flushes all parked clicks, then a
// sentinel heartbeat at terminal + T + 1 s so the batch holding that flush
// gets cut (HANDOFF.md 7.1, D-021).
SimStreams GenerateStreams(const SimParams& p);

}  // namespace streamcombiner::testing

#endif  // STREAMCOMBINER_JOINER_TESTS_SIM_STREAMS_H_
