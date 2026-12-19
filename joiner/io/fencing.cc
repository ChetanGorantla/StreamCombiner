#include "io/fencing.h"

#include <utility>

#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "aws/dynamodb/DynamoDBClient.h"
#include "aws/dynamodb/model/GetItemRequest.h"
#include "aws/dynamodb/model/UpdateItemRequest.h"

namespace streamcombiner::io {
namespace {

using Aws::DynamoDB::Model::AttributeValue;

absl::Status ToStatus(const Aws::DynamoDB::DynamoDBError& e,
                      std::string_view op) {
  const std::string msg =
      absl::StrCat(op, ": ", e.GetExceptionName(), " ", e.GetMessage());
  if (e.GetErrorType() ==
      Aws::DynamoDB::DynamoDBErrors::CONDITIONAL_CHECK_FAILED) {
    return absl::FailedPreconditionError(msg);  // fenced
  }
  return absl::UnavailableError(msg);  // retried (see S3Store)
}

int64_t NumberOr(const Aws::Map<Aws::String, AttributeValue>& item,
                 const char* name, int64_t fallback) {
  auto it = item.find(name);
  int64_t v = fallback;
  if (it != item.end() && absl::SimpleAtoi(it->second.GetN(), &v)) return v;
  return fallback;
}

class DynamoPartitionTable : public PartitionTable {
 public:
  DynamoPartitionTable(std::string run_id, std::string table,
                       const std::string& region, const std::string& endpoint)
      : run_id_(std::move(run_id)), table_(std::move(table)) {
    Aws::Client::ClientConfiguration cc;
    cc.region = region;
    if (!endpoint.empty()) {
      cc.endpointOverride = endpoint;
      if (endpoint.starts_with("http://")) cc.scheme = Aws::Http::Scheme::HTTP;
    }
    client_ = std::make_unique<Aws::DynamoDB::DynamoDBClient>(cc);
  }

  absl::StatusOr<PartitionClaim> Claim(int32_t partition) override {
    Aws::DynamoDB::Model::UpdateItemRequest req;
    req.SetTableName(table_);
    req.AddKey("pk", AttributeValue(Pk(partition)));
    req.SetUpdateExpression(
        "SET generation = if_not_exists(generation, :zero) + :one");
    req.AddExpressionAttributeValues(":zero", AttributeValue().SetN("0"));
    req.AddExpressionAttributeValues(":one", AttributeValue().SetN("1"));
    req.SetReturnValues(Aws::DynamoDB::Model::ReturnValue::ALL_NEW);
    auto out = client_->UpdateItem(req);
    if (!out.IsSuccess()) return ToStatus(out.GetError(), "claim");
    const auto& item = out.GetResult().GetAttributes();
    PartitionClaim c;
    c.generation = NumberOr(item, "generation", 0);
    c.batch_seq = NumberOr(item, "batch_seq", 0);
    if (auto it = item.find("manifest_key"); it != item.end()) {
      c.manifest_key = std::string(it->second.GetS());
    }
    return c;
  }

  absl::StatusOr<int64_t> CurrentGeneration(int32_t partition) override {
    Aws::DynamoDB::Model::GetItemRequest req;
    req.SetTableName(table_);
    req.AddKey("pk", AttributeValue(Pk(partition)));
    req.SetConsistentRead(true);
    req.SetProjectionExpression("generation");
    auto out = client_->GetItem(req);
    if (!out.IsSuccess()) return ToStatus(out.GetError(), "read generation");
    return NumberOr(out.GetResult().GetItem(), "generation", 0);
  }

  absl::Status CommitPointer(int32_t partition, int64_t gen,
                             const std::string& manifest_key, int64_t batch_seq,
                             const std::string& code_version) override {
    Aws::DynamoDB::Model::UpdateItemRequest req;
    req.SetTableName(table_);
    req.AddKey("pk", AttributeValue(Pk(partition)));
    req.SetUpdateExpression(
        "SET manifest_key = :m, batch_seq = :s, code_version = :v");
    req.SetConditionExpression("generation = :g");
    req.AddExpressionAttributeValues(":m", AttributeValue(manifest_key));
    req.AddExpressionAttributeValues(
        ":s", AttributeValue().SetN(absl::StrCat(batch_seq)));
    req.AddExpressionAttributeValues(":v", AttributeValue(code_version));
    req.AddExpressionAttributeValues(":g",
                                     AttributeValue().SetN(absl::StrCat(gen)));
    auto out = client_->UpdateItem(req);
    if (!out.IsSuccess()) return ToStatus(out.GetError(), "commit pointer");
    return absl::OkStatus();
  }

 private:
  std::string Pk(int32_t partition) const {
    return absl::StrFormat("%s#p%03d", run_id_, partition);
  }

  std::string run_id_;
  std::string table_;
  std::unique_ptr<Aws::DynamoDB::DynamoDBClient> client_;
};

}  // namespace

std::unique_ptr<PartitionTable> MakeDynamoPartitionTable(
    const std::string& run_id, const std::string& table,
    const std::string& region, const std::string& endpoint) {
  return std::make_unique<DynamoPartitionTable>(run_id, table, region,
                                                endpoint);
}

}  // namespace streamcombiner::io
