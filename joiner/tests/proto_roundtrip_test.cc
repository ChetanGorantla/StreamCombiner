// Phase 0 smoke test: the protos compile for C++, link, and round-trip.
#include <string>

#include "checkpoint.pb.h"
#include "events.pb.h"
#include "gtest/gtest.h"

namespace streamcombiner {
namespace {

TEST(ProtoRoundTrip, EnvelopeImpression) {
  Envelope in;
  in.set_event_time_ms(1'700'000'000'123);
  Impression* imp = in.mutable_impression();
  imp->set_impression_id(std::string(16, '\x07'));
  imp->set_campaign_id(42);
  imp->set_ad_id(9);
  imp->set_cpc_micros(250'000);

  std::string bytes;
  ASSERT_TRUE(in.SerializeToString(&bytes));
  Envelope out;
  ASSERT_TRUE(out.ParseFromString(bytes));

  EXPECT_EQ(out.payload_case(), Envelope::kImpression);
  EXPECT_EQ(out.event_time_ms(), 1'700'000'000'123);
  EXPECT_EQ(out.impression().impression_id(), std::string(16, '\x07'));
  EXPECT_EQ(out.impression().campaign_id(), 42);
  EXPECT_EQ(out.impression().cpc_micros(), 250'000);
}

TEST(ProtoRoundTrip, EnvelopeHeartbeatAndClick) {
  Envelope hb;
  hb.set_event_time_ms(5);
  hb.mutable_heartbeat();
  Envelope hb_out;
  ASSERT_TRUE(hb_out.ParseFromString(hb.SerializeAsString()));
  EXPECT_EQ(hb_out.payload_case(), Envelope::kHeartbeat);

  Envelope c;
  c.mutable_click()->set_click_id(std::string(16, '\x01'));
  c.mutable_click()->set_impression_id(std::string(16, '\x02'));
  Envelope c_out;
  ASSERT_TRUE(c_out.ParseFromString(c.SerializeAsString()));
  EXPECT_EQ(c_out.payload_case(), Envelope::kClick);
  EXPECT_EQ(c_out.click().impression_id(), std::string(16, '\x02'));
}

TEST(ProtoRoundTrip, Snapshot) {
  Snapshot s;
  s.set_partition(7);
  s.set_batch_seq(105);
  s.set_max_imp_time(-1);  // negative values must survive (INT64_MIN init)
  ImpressionEntry* e = s.add_impressions();
  e->set_id(std::string(16, '\xff'));
  e->set_billed(true);
  ParkedEntry* p = s.add_parked();
  p->set_offset(12);

  Snapshot out;
  ASSERT_TRUE(out.ParseFromString(s.SerializeAsString()));
  EXPECT_EQ(out.partition(), 7);
  EXPECT_EQ(out.batch_seq(), 105);
  EXPECT_EQ(out.max_imp_time(), -1);
  ASSERT_EQ(out.impressions_size(), 1);
  EXPECT_TRUE(out.impressions(0).billed());
  ASSERT_EQ(out.parked_size(), 1);
  EXPECT_EQ(out.parked(0).offset(), 12);
}

}  // namespace
}  // namespace streamcombiner
