#include "io/s3_store.h"

#include <iterator>
#include <sstream>
#include <utility>

#include "absl/strings/str_cat.h"
#include "absl/strings/strip.h"
#include "aws/core/http/HttpResponse.h"
#include "aws/s3/S3Client.h"
#include "aws/s3/model/GetObjectRequest.h"
#include "aws/s3/model/HeadObjectRequest.h"
#include "aws/s3/model/PutObjectRequest.h"

namespace streamcombiner::io {
namespace {

using Aws::Http::HttpResponseCode;

template <typename E>
absl::Status ToStatus(const E& e, std::string_view op, const std::string& key) {
  const std::string msg =
      absl::StrCat(op, " ", key, ": HTTP ",
                   static_cast<int>(e.GetResponseCode()), " ", e.GetMessage());
  if (e.GetResponseCode() == HttpResponseCode::NOT_FOUND) {
    return absl::NotFoundError(msg);
  }
  // Everything else is retried: 5xx and network errors are transient, and
  // for any other error retrying (backpressure) is the only option that
  // never skips a write (HANDOFF.md 5.3).
  return absl::UnavailableError(msg);
}

class S3Store : public ObjectStore {
 public:
  S3Store(std::string bucket, const std::string& region,
          const std::string& endpoint)
      : bucket_(std::move(bucket)), client_(MakeClient(region, endpoint)) {}

  absl::StatusOr<PutOutcome> PutIfAbsent(
      const std::string& key, std::string_view bytes,
      const std::map<std::string, std::string>& metadata) override {
    Aws::S3::Model::PutObjectRequest req;
    req.SetBucket(bucket_);
    req.SetKey(key);
    req.SetIfNoneMatch("*");  // invariant 5
    for (const auto& [k, v] : metadata) req.AddMetadata(k, v);
    SetBody(&req, bytes);
    auto out = client_->PutObject(req);
    if (out.IsSuccess()) return PutOutcome::kCreated;
    if (out.GetError().GetResponseCode() ==
        HttpResponseCode::PRECONDITION_FAILED) {
      return PutOutcome::kAlreadyExists;
    }
    return ToStatus(out.GetError(), "PUT", key);
  }

  absl::StatusOr<std::string> HeadETag(const std::string& key) override {
    Aws::S3::Model::HeadObjectRequest req;
    req.SetBucket(bucket_);
    req.SetKey(key);
    auto out = client_->HeadObject(req);
    if (!out.IsSuccess()) return ToStatus(out.GetError(), "HEAD", key);
    const std::string raw(out.GetResult().GetETag());
    absl::string_view etag = raw;
    absl::ConsumePrefix(&etag, "\"");
    absl::ConsumeSuffix(&etag, "\"");
    return std::string(etag);
  }

  absl::Status Put(const std::string& key, std::string_view bytes) override {
    Aws::S3::Model::PutObjectRequest req;
    req.SetBucket(bucket_);
    req.SetKey(key);
    SetBody(&req, bytes);
    auto out = client_->PutObject(req);
    if (out.IsSuccess()) return absl::OkStatus();
    return ToStatus(out.GetError(), "PUT", key);
  }

  absl::StatusOr<std::string> Get(const std::string& key) override {
    Aws::S3::Model::GetObjectRequest req;
    req.SetBucket(bucket_);
    req.SetKey(key);
    auto out = client_->GetObject(req);
    if (!out.IsSuccess()) {
      if (out.GetError().GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY) {
        return absl::NotFoundError(absl::StrCat("GET ", key));
      }
      return ToStatus(out.GetError(), "GET", key);
    }
    auto& body = out.GetResult().GetBody();
    return std::string(std::istreambuf_iterator<char>(body), {});
  }

 private:
  static std::unique_ptr<Aws::S3::S3Client> MakeClient(
      const std::string& region, const std::string& endpoint) {
    Aws::S3::S3ClientConfiguration cc;
    cc.region = region;
    if (!endpoint.empty()) {
      cc.endpointOverride = endpoint;
      if (endpoint.starts_with("http://")) cc.scheme = Aws::Http::Scheme::HTTP;
      cc.useVirtualAddressing = false;  // LocalStack: path-style
    }
    return std::make_unique<Aws::S3::S3Client>(cc);
  }

  static void SetBody(Aws::S3::Model::PutObjectRequest* req,
                      std::string_view bytes) {
    auto body = Aws::MakeShared<Aws::StringStream>("sc");
    body->write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    req->SetBody(body);
    req->SetContentLength(static_cast<long long>(bytes.size()));
  }

  std::string bucket_;
  std::unique_ptr<Aws::S3::S3Client> client_;
};

}  // namespace

std::unique_ptr<ObjectStore> MakeS3Store(const std::string& bucket,
                                         const std::string& region,
                                         const std::string& endpoint) {
  return std::make_unique<S3Store>(bucket, region, endpoint);
}

}  // namespace streamcombiner::io
