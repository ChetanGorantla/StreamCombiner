#include "core/output_codec.h"

#include <charconv>
#include <cstdint>
#include <string>
#include <string_view>

namespace streamcombiner {

namespace {

void AppendInt(int64_t v, std::string* out) {
  char buf[24];
  const auto res = std::to_chars(buf, buf + sizeof(buf), v);
  out->append(buf, res.ptr);
}

void AppendPadded(int64_t v, int width, std::string* out) {
  char buf[24];
  const auto res = std::to_chars(buf, buf + sizeof(buf), v);
  const int len = static_cast<int>(res.ptr - buf);
  if (v >= 0) {
    for (int i = len; i < width; ++i) out->push_back('0');
  }
  out->append(buf, res.ptr);
}

// Appends `,"name":` (or `"name":` for the first field).
void Key(std::string_view name, bool first, std::string* out) {
  if (!first) out->push_back(',');
  out->push_back('"');
  out->append(name);
  out->append("\":");
}

void IntField(std::string_view name, int64_t v, std::string* out) {
  Key(name, /*first=*/false, out);
  AppendInt(v, out);
}

void IdField(std::string_view name, const Id128& id, std::string* out) {
  Key(name, /*first=*/false, out);
  out->push_back('"');
  id.AppendHex(out);
  out->push_back('"');
}

void StatusField(std::string_view status, std::string* out) {
  out->push_back('{');
  Key("status", /*first=*/true, out);
  out->push_back('"');
  out->append(status);
  out->push_back('"');
}

}  // namespace

std::string_view StatusName(Status s) {
  switch (s) {
    case Status::kBillable:
      return "BILLABLE";
    case Status::kNonBillableRepeat:
      return "NON_BILLABLE_REPEAT";
    case Status::kUnjoined:
      return "UNJOINED";
    case Status::kInvalidOutsideWindow:
      return "INVALID_OUTSIDE_WINDOW";
    case Status::kInvalidBeforeImpression:
      return "INVALID_BEFORE_IMPRESSION";
    case Status::kQuarantinedTimestamp:
      return "QUARANTINED_TIMESTAMP";
  }
  return "UNKNOWN";
}

void AppendRecordLine(const OutRecord& r, std::string* out) {
  StatusField(StatusName(r.status), out);
  IdField("click_id", r.click_id, out);
  IdField("impression_id", r.impression_id, out);
  IntField("campaign_id", r.campaign_id, out);
  IntField("ad_id", r.ad_id, out);
  IntField("cost_micros", r.cost_micros, out);
  IntField("click_time_ms", r.click_time_ms, out);
  IntField("impression_time_ms", r.impression_time_ms, out);
  IntField("partition", r.partition, out);
  IntField("click_offset", r.click_offset, out);
  out->append("}\n");
}

void AppendSummaryLine(const Batch& b, std::string* out) {
  constexpr int kImp = TopicIndex(Topic::kImpressions);
  constexpr int kClk = TopicIndex(Topic::kClicks);
  const BatchCounts& c = b.summary;
  StatusField("BATCH_SUMMARY", out);
  IntField("partition", b.partition, out);
  IntField("batch_seq", b.batch_seq, out);
  IntField("cover_start_imp_offset", b.cover_start[kImp], out);
  IntField("cover_start_click_offset", b.cover_start[kClk], out);
  IntField("end_imp_offset", b.end_offsets[kImp], out);
  IntField("end_click_offset", b.end_offsets[kClk], out);
  IntField("in_impressions", c.in_impressions, out);
  IntField("in_clicks", c.in_clicks, out);
  IntField("in_heartbeats", c.in_heartbeats, out);
  IntField("in_quarantined", c.in_quarantined, out);
  IntField("billable", c.billable, out);
  IntField("non_billable", c.non_billable, out);
  IntField("unjoined", c.unjoined, out);
  IntField("invalid", c.invalid, out);
  IntField("quarantined", c.quarantined, out);
  IntField("pending_clicks", b.pending_clicks, out);
  out->append("}\n");
}

std::string EncodeBatchFile(const Batch& b) {
  std::string out;
  out.reserve(256 * (b.records.size() + 1));
  for (const OutRecord& r : b.records) AppendRecordLine(r, &out);
  AppendSummaryLine(b, &out);
  return out;
}

std::string OutputObjectKey(std::string_view run_id,
                            std::string_view output_version, const Batch& b) {
  std::string key;
  key.append(run_id);
  key.append("/output/");
  key.append(output_version);
  key.append("/p");
  AppendPadded(b.partition, 3, &key);
  key.append("/b");
  AppendPadded(b.batch_seq, 10, &key);
  key.append("_i");
  AppendInt(b.start_offsets[TopicIndex(Topic::kImpressions)], &key);
  key.append("_c");
  AppendInt(b.start_offsets[TopicIndex(Topic::kClicks)], &key);
  key.append(".jsonl");
  return key;
}

}  // namespace streamcombiner
