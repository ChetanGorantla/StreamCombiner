#ifndef STREAMCOMBINER_JOINER_IO_ADMIN_SERVER_H_
#define STREAMCOMBINER_JOINER_IO_ADMIN_SERVER_H_

#include <memory>
#include <string>

#include "absl/status/status.h"
#include "io/kafka_source.h"
#include "io/metrics.h"
#include "io/router.h"

namespace grpc {
class Server;
class Service;
}  // namespace grpc

namespace streamcombiner::io {

// The worker's Admin gRPC service (HANDOFF.md 5.7): GetStatus,
// SetFailpoint, Drain. Polled by the dashboard.
class AdminServer {
 public:
  AdminServer(std::string worker_id, Router* router, KafkaSource* source,
              Metrics* metrics);
  ~AdminServer();

  // Listens on addr ("host:port", insecure: in-network only). Port 0 picks
  // a free port; port() reports it.
  absl::Status Start(const std::string& addr);
  void Shutdown();
  int port() const { return port_; }

 private:
  std::unique_ptr<grpc::Service> service_;
  std::unique_ptr<grpc::Server> server_;
  int port_ = 0;
};

}  // namespace streamcombiner::io

#endif  // STREAMCOMBINER_JOINER_IO_ADMIN_SERVER_H_
