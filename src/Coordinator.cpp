#include "Coordinator.hpp"
#include <spdlog/spdlog.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <chrono>

namespace chronos {

// -------------------------------------------------------------------------
// CoordinatorServiceImpl (gRPC Server implementation)
// -------------------------------------------------------------------------

CoordinatorServiceImpl::CoordinatorServiceImpl(std::shared_ptr<DatabaseClient> db_client)
    : db_client_(std::move(db_client)) {}

grpc::Status CoordinatorServiceImpl::AssignTask(grpc::ServerContext* /*context*/, 
                                                const AssignTaskRequest* /*request*/, 
                                                AssignTaskResponse* response) {
    response->set_accepted(false);
    response->set_message("AssignTask is not supported on Coordinator endpoint.");
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "AssignTask is handled by Workers");
}

grpc::Status CoordinatorServiceImpl::ReportStatus(grpc::ServerContext* /*context*/, 
                                                  const ReportStatusRequest* request, 
                                                  ReportStatusResponse* response) {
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

struct AsyncAssignTaskCall {
    int64_t task_id{0};
    AssignTaskResponse response;
    grpc::ClientContext context;
    grpc::Status status;
    std::unique_ptr<grpc::ClientAsyncResponseReader<AssignTaskResponse>> response_reader;
};

// -------------------------------------------------------------------------
// Coordinator Implementation
// -------------------------------------------------------------------------

Coordinator::Coordinator(const Config& config)
    : config_(config),
      db_client_(std::make_shared<DatabaseClient>(config.db)),
      poll_timer_(io_ctx_),
      signals_(io_ctx_, SIGINT, SIGTERM) {
    
    // Connect gRPC channel to Worker
    spdlog::info("Configuring Worker gRPC target: {}", config_.worker_address);
    channel_ = grpc::CreateChannel(config_.worker_address, grpc::InsecureChannelCredentials());
    stub_ = Scheduler::NewStub(channel_);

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

void Coordinator::StartGrpcServer() {
    std::string server_address = config_.coordinator_host + ":" + std::to_string(config_.coordinator_port);
    service_impl_ = std::make_unique<CoordinatorServiceImpl>(db_client_);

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

    spdlog::debug("Tick: Polling database for pending/overdue tasks...");

    // Secret Sauce: Atomically fetch and lock tasks within lookahead window
    std::vector<Task> tasks = db_client_->FetchAndLockPendingTasks(
        config_.batch_size, 
        config_.lookahead_seconds
    );

    if (!tasks.empty()) {
        spdlog::info("Coordinator acquired {} pending tasks.", tasks.size());
        for (const auto& task : tasks) {
            DispatchTaskAsync(task);
        }
    }

    // Schedule the next tick
    SchedulePollTimer();
}

void Coordinator::DispatchTaskAsync(const Task& task) {
    spdlog::info("Dispatching task ID {} ('{}') to worker at {}", 
                 task.id, task.command, config_.worker_address);

    auto* call = new AsyncAssignTaskCall();
    call->task_id = task.id;
    
    // Set 5-second deadline for worker response
    call->context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

    AssignTaskRequest request;
    request.set_task_id(task.id);
    request.set_command(task.command);

    // Asynchronously dispatch to worker via gRPC CompletionQueue
    call->response_reader = stub_->AsyncAssignTask(&call->context, request, &cq_);
    call->response_reader->Finish(&call->response, &call->status, (void*)call);
}

void Coordinator::AsyncGrpcCompletionLoop() {
    void* tag = nullptr;
    bool ok = false;

    while (cq_.Next(&tag, &ok)) {
        if (!tag) continue;
        auto* call = static_cast<AsyncAssignTaskCall*>(tag);

        // Use boost::asio::post to handle completion on Asio event loop without blocking
        boost::asio::post(io_ctx_, [this, call, ok]() {
            std::unique_ptr<AsyncAssignTaskCall> call_guard(call);

            if (ok && call->status.ok() && call->response.accepted()) {
                spdlog::info("Worker successfully accepted Task ID {}: {}", 
                             call->task_id, call->response.message());
            } else {
                std::string err = call->status.ok() ? call->response.message() : call->status.error_message();
                spdlog::error("Worker rejected or failed to accept Task ID {}: {}", call->task_id, err);
                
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

    // Kick off polling loop
    SchedulePollTimer();

    spdlog::info("Coordinator event loop running. Polling interval: {}ms, Lookahead: {}s",
                 config_.poll_interval_ms, config_.lookahead_seconds);

    // Boost.Asio event loop runs on main thread
    io_ctx_.run();

    spdlog::info("Coordinator event loop terminated.");
}

void Coordinator::Stop() {
    if (!running_.exchange(false)) {
        return;
    }

    spdlog::info("Stopping Coordinator...");

    // Cancel timer & signal handling
    boost::system::error_code ec;
    poll_timer_.cancel(ec);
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
