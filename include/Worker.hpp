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

class WorkerServiceImpl;

class Worker {
public:
    explicit Worker(const Config& config, size_t thread_pool_size = 10);
    ~Worker();

    Worker(const Worker&) = delete;
    Worker& operator=(const Worker&) = delete;

    // Enqueue task received from Coordinator
    bool EnqueueTask(int64_t task_id, const std::string& command);

    // Starts the thread pool & gRPC server, blocks until Stop()
    void Run();

    // Initiates graceful shutdown and drains queue
    void Stop();

private:
    void StartGrpcServer();
    void WorkerThreadLoop(size_t worker_id);
    void ExecuteTask(size_t worker_id, const QueuedTask& task);
    
    // Reports lifecycle events (STARTED, COMPLETED, FAILED) back to Coordinator
    bool ReportStatusToCoordinator(int64_t task_id, 
                                   TaskExecutionStatus status, 
                                   const std::string& output = "", 
                                   int exit_code = 0);

    Config config_;
    size_t thread_pool_size_;

    // Thread-safe task queue
    std::queue<QueuedTask> task_queue_;
    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::atomic<bool> stop_requested_{false};
    std::atomic<bool> running_{false};

    // Worker thread pool
    std::vector<std::thread> thread_pool_;

    // gRPC Server (Listens for AssignTask from Coordinator)
    std::unique_ptr<WorkerServiceImpl> service_impl_;
    std::unique_ptr<grpc::Server> server_;

    // gRPC Client Stub (Reports status back to Coordinator)
    std::shared_ptr<grpc::Channel> coordinator_channel_;
    std::unique_ptr<Scheduler::Stub> coordinator_stub_;
    std::mutex coordinator_stub_mutex_;
};

class WorkerServiceImpl final : public Scheduler::Service {
public:
    explicit WorkerServiceImpl(Worker& worker);

    grpc::Status AssignTask(grpc::ServerContext* context, 
                            const AssignTaskRequest* request, 
                            AssignTaskResponse* response) override;

    grpc::Status ReportStatus(grpc::ServerContext* context, 
                              const ReportStatusRequest* request, 
                              ReportStatusResponse* response) override;

private:
    Worker& worker_;
};

} // namespace chronos
