#pragma once

#include "Config.h"
#include "DatabaseClient.h"

#if __has_include("scheduler.grpc.pb.h")
#include "scheduler.grpc.pb.h"
#elif __has_include("../build/generated/scheduler.grpc.pb.h")
#include "../build/generated/scheduler.grpc.pb.h"
#elif __has_include("generated/scheduler.grpc.pb.h")
#include "generated/scheduler.grpc.pb.h"
#endif

#include <boost/asio.hpp>
#include <grpcpp/grpcpp.h>
#include <memory>
#include <string>
#include <thread>
#include <atomic>

namespace chronos {

class CoordinatorServiceImpl final : public Scheduler::Service {
public:
    explicit CoordinatorServiceImpl(std::shared_ptr<DatabaseClient> db_client);

    grpc::Status AssignTask(grpc::ServerContext* context, 
                            const AssignTaskRequest* request, 
                            AssignTaskResponse* response) override;

    grpc::Status ReportStatus(grpc::ServerContext* context, 
                              const ReportStatusRequest* request, 
                              ReportStatusResponse* response) override;

private:
    std::shared_ptr<DatabaseClient> db_client_;
};

class Coordinator {
public:
    explicit Coordinator(const Config& config);
    ~Coordinator();

    Coordinator(const Coordinator&) = delete;
    Coordinator& operator=(const Coordinator&) = delete;

    // Starts the Coordinator event loop & gRPC server (blocking until shutdown)
    void Run();

    // Triggers graceful shutdown
    void Stop();

private:
    void StartGrpcServer();
    void SchedulePollTimer();
    void OnPollTimer(const boost::system::error_code& ec);
    void DispatchTaskAsync(const Task& task);
    void AsyncGrpcCompletionLoop();

    Config config_;
    std::shared_ptr<DatabaseClient> db_client_;

    // Boost.Asio Event Loop & Timers
    boost::asio::io_context io_ctx_;
    boost::asio::steady_timer poll_timer_;
    boost::asio::signal_set signals_;

    // gRPC Server (Receives ReportStatus from Workers)
    std::unique_ptr<CoordinatorServiceImpl> service_impl_;
    std::unique_ptr<grpc::Server> server_;

    // gRPC Client Stub (Dispatches AssignTask to Workers)
    std::shared_ptr<grpc::Channel> channel_;
    std::unique_ptr<Scheduler::Stub> stub_;
    grpc::CompletionQueue cq_;
    std::thread cq_thread_;

    std::atomic<bool> running_{false};
};

} // namespace chronos
