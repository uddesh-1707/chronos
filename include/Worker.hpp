#pragma once

#include "Config.h"

#if __has_include("scheduler.grpc.pb.h")
#include "scheduler.grpc.pb.h"
#elif __has_include("../build/generated/scheduler.grpc.pb.h")
#include "../build/generated/scheduler.grpc.pb.h"
#elif __has_include("generated/scheduler.grpc.pb.h")
#include "generated/scheduler.grpc.pb.h"
#endif

#include <grpcpp/grpcpp.h>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <vector>
#include <atomic>
#include <memory>
#include <string>

namespace chronos {

struct QueuedTask {
    int64_t task_id{0};
    std::string command;
};

class Worker;

class WorkerServiceImpl final : public WorkerService::Service {
public:
    explicit WorkerServiceImpl(Worker& worker);

    grpc::Status SubmitTask(grpc::ServerContext* context, 
                            const SubmitTaskRequest* request, 
                            SubmitTaskResponse* response) override;

private:
    Worker& worker_;
};

class Worker {
public:
    explicit Worker(const Config& config, 
                    size_t thread_pool_size = 10, 
                    int32_t worker_id = 1, 
                    int heartbeat_interval = 5);
    ~Worker();

    Worker(const Worker&) = delete;
    Worker& operator=(const Worker&) = delete;

    // Enqueue task received from Coordinator
    bool EnqueueTask(int64_t task_id, const std::string& command);

    // Starts the thread pool, heartbeat thread & gRPC server, blocks until Stop()
    void Run();

    // Initiates graceful shutdown and drains queue
    void Stop();

    // Sends a heartbeat request to Coordinator
    bool SendHeartbeatToCoordinator();

private:
    void StartGrpcServer();
    void WorkerThreadLoop(size_t worker_id);
    void ExecuteTask(size_t worker_id, const QueuedTask& task);
    void HeartbeatLoop();
    
    // Reports lifecycle events (STARTED, COMPLETED, FAILED) back to Coordinator
    bool ReportStatusToCoordinator(int64_t task_id, 
                                   TaskExecutionStatus status, 
                                   const std::string& output = "", 
                                   int exit_code = 0);

    Config config_;
    size_t thread_pool_size_;
    int32_t worker_id_{1};
    std::string address_;
    int heartbeat_interval_{5};

    // Thread-safe task queue
    std::queue<QueuedTask> task_queue_;
    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::atomic<bool> stop_requested_{false};
    std::atomic<bool> running_{false};

    // Worker thread pool
    std::vector<std::thread> thread_pool_;

    // Heartbeat thread
    std::thread heartbeat_thread_;

    // gRPC Server (Listens for SubmitTask from Coordinator)
    std::unique_ptr<WorkerServiceImpl> service_impl_;
    std::unique_ptr<grpc::Server> server_;

    // gRPC Client Stub (Sends Heartbeats & Reports status back to Coordinator)
    std::shared_ptr<grpc::Channel> coordinator_channel_;
    std::unique_ptr<CoordinatorService::Stub> coordinator_stub_;
    std::mutex coordinator_stub_mutex_;
};

} // namespace chronos
