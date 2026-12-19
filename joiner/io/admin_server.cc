#include "io/admin_server.h"

#include <utility>

#include "admin.grpc.pb.h"
#include "grpcpp/grpcpp.h"
#include "io/failpoints.h"
#include "spdlog/spdlog.h"

namespace streamcombiner::io {
namespace {

class AdminService final : public ::streamcombiner::Admin::Service {
 public:
  AdminService(std::string worker_id, Router* router, KafkaSource* source,
               Metrics* metrics)
      : worker_id_(std::move(worker_id)),
        router_(router),
        source_(source),
        metrics_(metrics) {}

  grpc::Status GetStatus(grpc::ServerContext*, const StatusRequest*,
                         WorkerStatus* out) override {
    out->set_worker_id(worker_id_);
    for (const PartitionInfo& i : router_->Statuses()) {
      PartitionStatus* p = out->add_partitions();
      p->set_partition(i.partition);
      p->set_generation(i.generation);
      p->set_state(i.state);
      p->set_next_imp_offset(i.next_imp_offset);
      p->set_next_click_offset(i.next_click_offset);
      p->set_imp_wm(i.imp_wm);
      p->set_click_wm(i.click_wm);
      p->set_impressions_stored(i.impressions_stored);
      p->set_parked_clicks(i.parked_clicks);
      p->set_batch_seq(i.batch_seq);
    }
    for (int32_t f : source_->FailedPartitions()) {
      PartitionStatus* p = out->add_partitions();
      p->set_partition(f);
      p->set_state("FAILED");
    }
    for (const auto& [k, v] : metrics_->Counters()) {
      (*out->mutable_counters())[k] = v;
    }
    return grpc::Status::OK;
  }

  grpc::Status SetFailpoint(grpc::ServerContext*, const FailpointRequest* req,
                            Empty*) override {
    const absl::Status s =
        ::streamcombiner::io::SetFailpoint(req->name(), req->probability());
    if (!s.ok()) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                          std::string(s.message()));
    }
    spdlog::warn("failpoint {} armed at {} (admin)", req->name(),
                 req->probability());
    return grpc::Status::OK;
  }

  grpc::Status Drain(grpc::ServerContext*, const Empty*, Empty*) override {
    spdlog::info("drain requested (admin)");
    source_->RequestDrain();
    return grpc::Status::OK;
  }

 private:
  std::string worker_id_;
  Router* router_;
  KafkaSource* source_;
  Metrics* metrics_;
};

}  // namespace

AdminServer::AdminServer(std::string worker_id, Router* router,
                         KafkaSource* source, Metrics* metrics)
    : service_(std::make_unique<AdminService>(std::move(worker_id), router,
                                              source, metrics)) {}

AdminServer::~AdminServer() { Shutdown(); }

absl::Status AdminServer::Start(const std::string& addr) {
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort(addr, grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(service_.get());
  server_ = builder.BuildAndStart();
  if (!server_ || port == 0) {
    return absl::UnavailableError("admin: cannot listen on " + addr);
  }
  port_ = port;
  spdlog::info("admin gRPC on {}", addr);
  return absl::OkStatus();
}

void AdminServer::Shutdown() {
  if (server_) {
    server_->Shutdown();
    server_.reset();
  }
}

}  // namespace streamcombiner::io
