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
#include <unordered_map>
#include <vector>
#include <mutex>

namespace chronos {

// Represents an active worker registered with the Coordinator
struct WorkerInfo {
    int32_t worker_id{0};
    int heartbeat_misses{0};
    std::string address;
    std::shared_ptr<grpc::Channel> channel;
    std::unique_ptr<WorkerService::Stub> stub;
};

class Coordinator;

class CoordinatorServiceImpl final : public CoordinatorService::Service {
public:
    explicit CoordinatorServiceImpl(Coordinator& coordinator, std::shared_ptr<DatabaseClient> db_client);

    grpc::Status SendHeartbeat(grpc::ServerContext* context, 
                              const HeartbeatRequest* request, 
                              HeartbeatResponse* response) override;

    grpc::Status UpdateTaskStatus(grpc::ServerContext* context, 
                                 const UpdateTaskStatusRequest* request, 
                                 UpdateTaskStatusResponse* response) override;

private:
    Coordinator& coordinator_;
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

    // Registers a new worker or refreshes heartbeat misses for existing worker
    bool RegisterOrRefreshWorker(int32_t worker_id, const std::string& address);

    // Selects next active worker using round-robin scheduling
    std::shared_ptr<WorkerInfo> GetNextWorker();

    // Scans database and dispatches scheduled tasks
    void ExecuteAllScheduledTasks();

private:
    void StartGrpcServer();
    void SchedulePollTimer();
    void OnPollTimer(const boost::system::error_code& ec);

    // Worker pool management loop
    void ScheduleWorkerPoolTimer();
    void ManageWorkerPool(const boost::system::error_code& ec);

    // Task dispatching
    void DispatchTaskAsync(const Task& task, std::shared_ptr<WorkerInfo> worker);
    void AsyncGrpcCompletionLoop();

    Config config_;
    std::shared_ptr<DatabaseClient> db_client_;

    // Boost.Asio Event Loop & Timers
    boost::asio::io_context io_ctx_;
    boost::asio::steady_timer poll_timer_;
    boost::asio::steady_timer worker_pool_timer_;
    boost::asio::signal_set signals_;

    // Dynamic Worker Registry & Round-Robin State
    std::unordered_map<int32_t, std::shared_ptr<WorkerInfo>> worker_pool_;
    std::mutex worker_pool_mutex_;

    std::vector<int32_t> worker_pool_keys_;
    std::mutex worker_pool_keys_mutex_;
    size_t round_robin_index_{0};

    // gRPC Server (Implements CoordinatorService)
    std::unique_ptr<CoordinatorServiceImpl> service_impl_;
    std::unique_ptr<grpc::Server> server_;

    // Async Completion Queue for Worker gRPC calls
    grpc::CompletionQueue cq_;
    std::thread cq_thread_;

    std::atomic<bool> running_{false};
};

} // namespace chronos
