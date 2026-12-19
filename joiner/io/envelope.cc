#include "io/envelope.h"

#include <optional>

#include "events.pb.h"

namespace streamcombiner::io {

absl::StatusOr<InRecord> DecodeEnvelope(std::string_view bytes, Topic topic,
                                        int64_t offset,
                                        int64_t broker_time_ms) {
  Envelope env;
  if (!env.ParseFromArray(bytes.data(), static_cast<int>(bytes.size()))) {
    return absl::InvalidArgumentError("not an Envelope");
  }
  InRecord r;
  r.topic = topic;
  r.offset = offset;
  r.event_time_ms = env.event_time_ms();
  r.broker_time_ms = broker_time_ms;
  switch (env.payload_case()) {
    case Envelope::kImpression: {
      const Impression& i = env.impression();
      const std::optional<Id128> id = Id128::FromBytes(i.impression_id());
      if (!id) return absl::InvalidArgumentError("impression_id not 16 bytes");
      r.kind = Kind::kImpression;
      r.impression_id = *id;
      r.campaign_id = i.campaign_id();
      r.ad_id = i.ad_id();
      r.cpc_micros = i.cpc_micros();
      return r;
    }
    case Envelope::kClick: {
      const Click& c = env.click();
      const std::optional<Id128> cid = Id128::FromBytes(c.click_id());
      const std::optional<Id128> iid = Id128::FromBytes(c.impression_id());
      if (!cid || !iid) return absl::InvalidArgumentError("id not 16 bytes");
      r.kind = Kind::kClick;
      r.click_id = *cid;
      r.impression_id = *iid;
      r.impression_time_ms = c.impression_time_ms();
      return r;
    }
    case Envelope::kHeartbeat:
      r.kind = Kind::kHeartbeat;
      return r;
    case Envelope::PAYLOAD_NOT_SET:
      break;
  }
  return absl::InvalidArgumentError("Envelope has no payload");
}

}  // namespace streamcombiner::io
