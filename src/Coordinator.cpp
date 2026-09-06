#include "Coordinator.hpp"
#include <spdlog/spdlog.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <chrono>

namespace chronos {

// -------------------------------------------------------------------------
// CoordinatorServiceImpl (gRPC Server implementation on Coordinator)
// -------------------------------------------------------------------------

CoordinatorServiceImpl::CoordinatorServiceImpl(Coordinator& coordinator, std::shared_ptr<DatabaseClient> db_client)
    : coordinator_(coordinator), db_client_(std::move(db_client)) {}

grpc::Status CoordinatorServiceImpl::SendHeartbeat(grpc::ServerContext* /*context*/, 
                                                   const HeartbeatRequest* request, 
                                                   HeartbeatResponse* response) {
    int32_t worker_id = request->worker_id();
    const std::string& address = request->address();

    bool success = coordinator_.RegisterOrRefreshWorker(worker_id, address);
    response->set_acknowledged(success);
    response->set_message(success ? "Heartbeat registered" : "Failed to register worker");
    return grpc::Status::OK;
}

grpc::Status CoordinatorServiceImpl::UpdateTaskStatus(grpc::ServerContext* /*context*/, 
                                                      const UpdateTaskStatusRequest* request, 
                                                      UpdateTaskStatusResponse* response) {
    int64_t task_id = request->task_id();
    TaskExecutionStatus status = request->status();
    int32_t exit_code = request->has_exit_code() ? request->exit_code() : 0;
    std::string output = request->has_output() ? request->output() : "";

    switch (status) {
        case TASK_EXECUTION_STATUS_STARTED:
            spdlog::info("[STATUS UPDATE] Task ID {} -> STARTED on worker.", task_id);
            db_client_->UpdateTaskStarted(task_id);
            break;

        case TASK_EXECUTION_STATUS_COMPLETED:
            spdlog::info("[STATUS UPDATE] Task ID {} -> COMPLETED (exit_code: {}).", task_id, exit_code);
            if (!output.empty()) {
                spdlog::debug("Task ID {} output:\n{}", task_id, output);
            }
            db_client_->UpdateTaskCompleted(task_id);
            break;

        case TASK_EXECUTION_STATUS_FAILED:
            spdlog::warn("[STATUS UPDATE] Task ID {} -> FAILED (exit_code: {}).", task_id, exit_code);
            if (!output.empty()) {
                spdlog::warn("Task ID {} failure output:\n{}", task_id, output);
            }
            db_client_->UpdateTaskFailed(task_id);
            break;

        default:
            spdlog::warn("[STATUS UPDATE] Task ID {} -> Received UNSPECIFIED status.", task_id);
            break;
    }

    response->set_acknowledged(true);
    response->set_message("Status recorded successfully");
    return grpc::Status::OK;
}

// -------------------------------------------------------------------------
// Async gRPC Client Call Structure
// -------------------------------------------------------------------------

struct AsyncSubmitTaskCall {
    int64_t task_id{0};
    int32_t worker_id{0};
    std::string worker_address;
    SubmitTaskResponse response;
    grpc::ClientContext context;
    grpc::Status status;
    std::unique_ptr<grpc::ClientAsyncResponseReader<SubmitTaskResponse>> response_reader;
};

// -------------------------------------------------------------------------
// Coordinator Implementation
// -------------------------------------------------------------------------

Coordinator::Coordinator(const Config& config)
    : config_(config),
      db_client_(std::make_shared<DatabaseClient>(config.db)),
      poll_timer_(io_ctx_),
      worker_pool_timer_(io_ctx_),
      signals_(io_ctx_, SIGINT, SIGTERM) {
    
    // Register signal handlers for graceful termination
    signals_.async_wait([this](const boost::system::error_code& ec, int signal_number) {
        if (!ec) {
            spdlog::info("Received termination signal ({}), shutting down Coordinator...", signal_number);
            Stop();
        }
    });
}

Coordinator::~Coordinator() {
    Stop();
}

bool Coordinator::RegisterOrRefreshWorker(int32_t worker_id, const std::string& address) {
    std::lock_guard<std::mutex> pool_lock(worker_pool_mutex_);

    auto it = worker_pool_.find(worker_id);
    if (it != worker_pool_.end()) {
        // Subsequent heartbeat: reset miss counter
        it->second->heartbeat_misses = 0;
        spdlog::debug("Received heartbeat from Worker ID {} ({}) - miss count reset to 0.", worker_id, address);
        return true;
    }

    // First heartbeat: Register new worker
    spdlog::info("Registering new Worker ID {} at address: {}", worker_id, address);
    auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
    auto stub = WorkerService::NewStub(channel);

    auto worker_info = std::make_shared<WorkerInfo>();
    worker_info->worker_id = worker_id;
    worker_info->address = address;
    worker_info->heartbeat_misses = 0;
    worker_info->channel = std::move(channel);
    worker_info->stub = std::move(stub);

    worker_pool_[worker_id] = worker_info;

    {
        std::lock_guard<std::mutex> keys_lock(worker_pool_keys_mutex_);
        worker_pool_keys_.push_back(worker_id);
    }

    spdlog::info("Worker ID {} registered. Total active workers in pool: {}", worker_id, worker_pool_.size());
    return true;
}

std::shared_ptr<WorkerInfo> Coordinator::GetNextWorker() {
    std::lock_guard<std::mutex> keys_lock(worker_pool_keys_mutex_);
    if (worker_pool_keys_.empty()) {
        return nullptr;
    }

    size_t idx = round_robin_index_ % worker_pool_keys_.size();
    int32_t selected_worker_id = worker_pool_keys_[idx];
    round_robin_index_ = (idx + 1) % worker_pool_keys_.size();

    std::lock_guard<std::mutex> pool_lock(worker_pool_mutex_);
    auto it = worker_pool_.find(selected_worker_id);
    if (it != worker_pool_.end()) {
        return it->second;
    }

    return nullptr;
}

void Coordinator::StartGrpcServer() {
    std::string server_address = config_.coordinator_host + ":" + std::to_string(config_.coordinator_port);
    service_impl_ = std::make_unique<CoordinatorServiceImpl>(*this, db_client_);

    grpc::ServerBuilder builder;
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(service_impl_.get());
    server_ = builder.BuildAndStart();

    if (!server_) {
        spdlog::critical("Failed to start Coordinator gRPC server on {}", server_address);
        throw std::runtime_error("gRPC Server start failure");
    }

    spdlog::info("Coordinator gRPC server listening on {}", server_address);
}

void Coordinator::ScheduleWorkerPoolTimer() {
    if (!running_) return;

    // Check worker health at interval = heartbeat_interval_sec * max_heartbeat_misses
    int check_interval_sec = config_.heartbeat_interval_sec * config_.max_heartbeat_misses;
    if (check_interval_sec <= 0) check_interval_sec = 15;

    worker_pool_timer_.expires_after(std::chrono::seconds(check_interval_sec));
    worker_pool_timer_.async_wait([this](const boost::system::error_code& ec) {
        ManageWorkerPool(ec);
    });
}

void Coordinator::ManageWorkerPool(const boost::system::error_code& ec) {
    if (ec || !running_) {
        return;
    }

    std::vector<int32_t> dead_workers;

    {
        std::lock_guard<std::mutex> pool_lock(worker_pool_mutex_);
        for (auto& [id, info] : worker_pool_) {
            info->heartbeat_misses++;
            spdlog::debug("Worker ID {} heartbeat misses: {}/{}", id, info->heartbeat_misses, config_.max_heartbeat_misses);
            if (info->heartbeat_misses > config_.max_heartbeat_misses) {
                dead_workers.push_back(id);
            }
        }

        for (int32_t dead_id : dead_workers) {
            spdlog::warn("Worker ID {} exceeded max heartbeat misses ({}). Deregistering from pool.",
                         dead_id, config_.max_heartbeat_misses);
            worker_pool_.erase(dead_id);
        }
    }

    if (!dead_workers.empty()) {
        std::lock_guard<std::mutex> keys_lock(worker_pool_keys_mutex_);
        std::lock_guard<std::mutex> pool_lock(worker_pool_mutex_);
        worker_pool_keys_.clear();
        for (const auto& [id, _] : worker_pool_) {
            worker_pool_keys_.push_back(id);
        }
        round_robin_index_ = 0;
        spdlog::info("Rebuilt worker pool keys. Active workers remaining: {}", worker_pool_keys_.size());
    }

    // Schedule next health check
    ScheduleWorkerPoolTimer();
}

void Coordinator::SchedulePollTimer() {
    if (!running_) return;

    poll_timer_.expires_after(std::chrono::milliseconds(config_.poll_interval_ms));
    poll_timer_.async_wait([this](const boost::system::error_code& ec) {
        OnPollTimer(ec);
    });
}

void Coordinator::OnPollTimer(const boost::system::error_code& ec) {
    if (ec || !running_) {
        return;
    }

    ExecuteAllScheduledTasks();

    // Schedule the next tick
    SchedulePollTimer();
}

void Coordinator::ExecuteAllScheduledTasks() {
    spdlog::debug("Tick: Polling database for pending/overdue tasks...");

    // Fetch and lock tasks within lookahead window
    std::vector<Task> tasks = db_client_->FetchAndLockPendingTasks(
        config_.batch_size, 
        config_.lookahead_seconds
    );

    if (tasks.empty()) {
        return;
    }

    spdlog::info("Coordinator acquired {} pending tasks.", tasks.size());

    for (const auto& task : tasks) {
        auto worker = GetNextWorker();
        if (!worker || !worker->stub) {
            spdlog::warn("No active worker available for Task ID {}. Skipping task.", task.id);
            continue;
        }

        DispatchTaskAsync(task, worker);
    }
}

void Coordinator::DispatchTaskAsync(const Task& task, std::shared_ptr<WorkerInfo> worker) {
    spdlog::info("Dispatching task ID {} ('{}') to Worker ID {} at {}", 
                 task.id, task.command, worker->worker_id, worker->address);

    auto* call = new AsyncSubmitTaskCall();
    call->task_id = task.id;
    call->worker_id = worker->worker_id;
    call->worker_address = worker->address;
    
    // Set 5-second deadline for worker response
    call->context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

    SubmitTaskRequest request;
    request.set_task_id(task.id);
    request.set_command(task.command);

    // Asynchronously dispatch to worker via gRPC CompletionQueue
    call->response_reader = worker->stub->AsyncSubmitTask(&call->context, request, &cq_);
    call->response_reader->Finish(&call->response, &call->status, (void*)call);
}

void Coordinator::AsyncGrpcCompletionLoop() {
    void* tag = nullptr;
    bool ok = false;

    while (cq_.Next(&tag, &ok)) {
        if (!tag) continue;
        auto* call = static_cast<AsyncSubmitTaskCall*>(tag);

        // Use boost::asio::post to handle completion on Asio event loop without blocking
        boost::asio::post(io_ctx_, [this, call, ok]() {
            std::unique_ptr<AsyncSubmitTaskCall> call_guard(call);

            if (ok && call->status.ok() && call->response.accepted()) {
                spdlog::info("Worker {} ({}) successfully accepted Task ID {}: {}", 
                             call->worker_id, call->worker_address, call->task_id, call->response.message());
            } else {
                std::string err = call->status.ok() ? call->response.message() : call->status.error_message();
                spdlog::error("Worker {} ({}) rejected or failed to accept Task ID {}: {}", 
                              call->worker_id, call->worker_address, call->task_id, err);
                
                // Mark failed so it is not permanently locked in 'picked' state
                db_client_->UpdateTaskFailed(call->task_id);
            }
        });
    }
}

void Coordinator::Run() {
    if (running_.exchange(true)) {
        return;
    }

    spdlog::info("Starting Chronos Coordinator...");

    // Start gRPC server
    StartGrpcServer();

    // Start background thread for gRPC client completion queue
    cq_thread_ = std::thread([this]() {
        AsyncGrpcCompletionLoop();
    });

    // Kick off worker pool health check timer
    ScheduleWorkerPoolTimer();

    // Kick off task polling loop
    SchedulePollTimer();

    spdlog::info("Coordinator event loop running. Polling interval: {}ms, Lookahead: {}s, Health check interval: {}s",
                 config_.poll_interval_ms, config_.lookahead_seconds, config_.heartbeat_interval_sec * config_.max_heartbeat_misses);

    // Boost.Asio event loop runs on main thread
    io_ctx_.run();

    spdlog::info("Coordinator event loop terminated.");
}

void Coordinator::Stop() {
    if (!running_.exchange(false)) {
        return;
    }

    spdlog::info("Stopping Coordinator...");

    // Cancel timers & signal handling
    boost::system::error_code ec;
    poll_timer_.cancel(ec);
    worker_pool_timer_.cancel(ec);
    signals_.cancel(ec);

    // Shutdown gRPC server
    if (server_) {
        server_->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
    }

    // Shutdown gRPC completion queue & join worker thread
    cq_.Shutdown();
    if (cq_thread_.joinable()) {
        cq_thread_.join();
    }

    // Stop Boost.Asio io_context
    io_ctx_.stop();

    spdlog::info("Coordinator shutdown complete.");
}

} // namespace chronos
