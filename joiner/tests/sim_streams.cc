#include "sim_streams.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <random>
#include <vector>

namespace streamcombiner::testing {

namespace {

constexpr int64_t kDayMs = 86'400'000;
constexpr int64_t kYearMs = 365 * kDayMs;

// Tiny portable helpers over mt19937_64 (std distributions differ between
// standard libraries; these do not).
class Rng {
 public:
  explicit Rng(uint64_t seed) : gen_(seed) {}
  double Uniform01() {
    return static_cast<double>(gen_() >> 11) * (1.0 / 9007199254740992.0);
  }
  bool Bernoulli(double p) { return Uniform01() < p; }
  int64_t UniformInt(int64_t lo, int64_t hi) {  // inclusive
    return lo +
           static_cast<int64_t>(gen_() % static_cast<uint64_t>(hi - lo + 1));
  }
  double Exp(double mean) { return -mean * std::log(1.0 - Uniform01()); }
  Id128 RandomId() { return Id128{gen_(), gen_()}; }

 private:
  std::mt19937_64 gen_;
};

struct Pending {
  InRecord rec;
  int64_t delivery_ms;
  int64_t seq;  // stable tie-break
};

}  // namespace

SimStreams GenerateStreams(const SimParams& p) {
  Rng rng(p.seed);
  std::vector<Pending> imps;
  std::vector<Pending> clks;
  int64_t seq = 0;
  SimStreams out;

  int64_t max_event = p.start_time_ms;  // over non-quarantined records
  auto push = [&](std::vector<Pending>& v, InRecord r, int64_t delivery,
                  bool future) {
    if (future) {
      r.event_time_ms = delivery + kYearMs;  // > broker + clamp: quarantined
    } else {
      max_event = std::max(max_event, r.event_time_ms);
    }
    v.push_back(Pending{r, delivery, seq++});
  };

  // Standalone records stamped `age` before their delivery time: an
  // impression nobody clicks, or a click on an impression never sent.
  auto push_old = [&](Topic topic, int64_t delivery, int64_t age) {
    InRecord r;
    r.topic = topic;
    r.event_time_ms = delivery - age;
    if (topic == Topic::kImpressions) {
      r.kind = Kind::kImpression;
      r.impression_id = rng.RandomId();
      r.campaign_id = 1;
      r.ad_id = 100;
      r.cpc_micros = 10'000;
    } else {
      r.kind = Kind::kClick;
      r.click_id = rng.RandomId();
      r.impression_id = rng.RandomId();
      r.impression_time_ms = r.event_time_ms;
    }
    (topic == Topic::kImpressions ? imps : clks)
        .push_back(Pending{r, delivery, seq++});
  };
  if (p.stale_first) {
    for (Topic topic : {Topic::kImpressions, Topic::kClicks}) {
      push_old(topic, p.start_time_ms - 1, rng.UniformInt(kDayMs, 6 * kDayMs));
    }
  }

  int64_t outage_start = 0;
  int64_t outage_end = 0;  // heartbeats are not sent in [start, end)
  int64_t t = p.start_time_ms;
  for (int i = 0; i < p.num_impressions; ++i) {
    t += 1 + rng.UniformInt(0, 2 * p.mean_impression_gap_ms);
    if (p.outage_ms > 0 && i == p.num_impressions / 2) {
      outage_start = t;
      t += p.outage_ms;
      outage_end = t;
    }
    for (Topic topic : {Topic::kImpressions, Topic::kClicks}) {
      if (rng.Bernoulli(p.stale_ts_prob)) {
        push_old(topic, t,
                 rng.UniformInt(kDayMs, 6 * kDayMs + kDayMs * 9 / 10));
      }
      if (rng.Bernoulli(p.ancient_ts_prob)) {
        push_old(topic, t, rng.UniformInt(8 * kDayMs, 400 * kDayMs));
      }
    }
    InRecord imp;
    imp.topic = Topic::kImpressions;
    imp.kind = Kind::kImpression;
    imp.event_time_ms = t;
    imp.impression_id = rng.RandomId();
    imp.campaign_id = 1 + rng.UniformInt(0, p.num_campaigns - 1);
    imp.ad_id = imp.campaign_id * 100 + rng.UniformInt(0, 9);
    imp.cpc_micros = 10'000 * imp.campaign_id + rng.UniformInt(0, 999);

    if (!rng.Bernoulli(p.orphan_click_prob)) {
      int64_t delivery = t + rng.UniformInt(0, p.max_delivery_delay_ms);
      if (rng.Bernoulli(p.late_impression_prob)) {
        delivery += p.late_impression_delay_ms;
      } else if (rng.Bernoulli(p.very_late_impression_prob)) {
        delivery += 40'000;
      }
      const bool future = rng.Bernoulli(p.future_ts_prob);
      if (!future) out.impression_truth[imp.impression_id] = imp;
      push(imps, imp, delivery, future);
      if (rng.Bernoulli(p.dup_impression_prob)) {
        push(imps, imp, delivery + rng.UniformInt(0, 50), future);
      }
    }

    if (!rng.Bernoulli(p.ctr)) continue;
    const int n_clicks = rng.Bernoulli(p.repeat_click_prob) ? 2 : 1;
    for (int k = 0; k < n_clicks; ++k) {
      int64_t c;
      if (rng.Bernoulli(p.invalid_click_prob)) {
        c = rng.Bernoulli(0.5)
                ? t + p.click_window_ms + 1 + rng.UniformInt(0, 20'000)
                : t - p.skew_tolerance_ms - 1 - rng.UniformInt(0, 20'000);
      } else {
        const double delay =
            std::min(rng.Exp(static_cast<double>(p.mean_click_delay_ms)),
                     static_cast<double>(p.click_window_ms));
        c = t + static_cast<int64_t>(delay) +
            rng.UniformInt(-p.click_skew_jitter_ms, p.click_skew_jitter_ms);
      }
      InRecord click;
      click.topic = Topic::kClicks;
      click.kind = Kind::kClick;
      click.event_time_ms = c;
      click.click_id = rng.RandomId();
      click.impression_id = imp.impression_id;
      click.impression_time_ms = t;
      const int64_t delivery = c + rng.UniformInt(0, p.max_delivery_delay_ms);
      const bool future = rng.Bernoulli(p.future_ts_prob);
      push(clks, click, delivery, future);
      if (rng.Bernoulli(p.dup_send_prob)) {
        push(clks, click, delivery + rng.UniformInt(0, 50), future);
      }
    }
  }

  // Heartbeats per topic, at the generator's event clock.
  for (Topic topic : {Topic::kImpressions, Topic::kClicks}) {
    auto& v = topic == Topic::kImpressions ? imps : clks;
    for (int64_t h = p.start_time_ms; h <= max_event;
         h += p.heartbeat_interval_ms) {
      if (h >= outage_start && h < outage_end) continue;
      InRecord hb;
      hb.topic = topic;
      hb.kind = Kind::kHeartbeat;
      hb.event_time_ms = h;
      push(v, hb, h, rng.Bernoulli(p.future_ts_prob));
    }
  }

  // Terminal heartbeats (HANDOFF.md 7.1) flush every parked click. Then
  // sentinels at terminal + T + 1 s: the batch holding that flush is cut only
  // once event time moves T past its first record, and batches are never cut
  // at end of input (invariant 4). D-021.
  int64_t last_delivery = 0;
  for (const auto& v : {imps, clks}) {
    for (const Pending& x : v) {
      last_delivery = std::max(last_delivery, x.delivery_ms);
    }
  }
  const int64_t terminal = max_event + p.click_window_ms + 60'000;
  for (int64_t at : {terminal, terminal + p.batch_max_event_span_ms + 1'000}) {
    const int64_t delivery = std::max(last_delivery + 1, at);
    for (Topic topic : {Topic::kImpressions, Topic::kClicks}) {
      InRecord hb;
      hb.topic = topic;
      hb.kind = Kind::kHeartbeat;
      hb.event_time_ms = at;
      auto& v = topic == Topic::kImpressions ? imps : clks;
      v.push_back(Pending{hb, delivery, seq++});
    }
    last_delivery = delivery;
  }

  // Broker order = delivery order; LogAppendTime = delivery time.
  auto finish = [](std::vector<Pending>& v, std::vector<InRecord>* dst) {
    std::sort(v.begin(), v.end(), [](const Pending& a, const Pending& b) {
      return a.delivery_ms != b.delivery_ms ? a.delivery_ms < b.delivery_ms
                                            : a.seq < b.seq;
    });
    dst->reserve(v.size());
    for (size_t i = 0; i < v.size(); ++i) {
      InRecord r = v[i].rec;
      r.offset = static_cast<int64_t>(i);
      r.broker_time_ms = v[i].delivery_ms;
      dst->push_back(r);
    }
  };
  finish(imps, &out.impressions);
  finish(clks, &out.clicks);
  for (const InRecord& r : out.clicks) {
    if (r.kind == Kind::kClick) ++out.num_clicks;
  }
  return out;
}

}  // namespace streamcombiner::testing
