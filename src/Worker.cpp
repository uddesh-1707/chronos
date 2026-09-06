#include "Worker.hpp"
#include <spdlog/spdlog.h>
#include <boost/process.hpp>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <csignal>
#include <sstream>
#include <chrono>
#include <thread>
#include <functional>

namespace bp = boost::process;

namespace chronos {

// -------------------------------------------------------------------------
// WorkerServiceImpl (gRPC Server implementation on Worker)
// -------------------------------------------------------------------------

WorkerServiceImpl::WorkerServiceImpl(Worker& worker)
    : worker_(worker) {}

grpc::Status WorkerServiceImpl::SubmitTask(grpc::ServerContext* /*context*/, 
                                           const SubmitTaskRequest* request, 
                                           SubmitTaskResponse* response) {
    int64_t task_id = request->task_id();
    const std::string& command = request->command();

    spdlog::info("[gRPC] Received SubmitTask for Task ID {}: '{}'", task_id, command);

    bool accepted = worker_.EnqueueTask(task_id, command);
    response->set_accepted(accepted);
    
    if (accepted) {
        response->set_message("Task queued for execution");
        return grpc::Status::OK;
    } else {
        response->set_message("Worker is shutting down or queue is full");
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Worker rejecting tasks");
    }
}

// -------------------------------------------------------------------------
// Worker Implementation
// -------------------------------------------------------------------------

Worker::Worker(const Config& config, size_t thread_pool_size, int32_t worker_id, int heartbeat_interval)
    : config_(config),
      thread_pool_size_(thread_pool_size > 0 ? thread_pool_size : 10),
      worker_id_(worker_id),
      heartbeat_interval_(heartbeat_interval > 0 ? heartbeat_interval : 5) {
    
    // Determine address to advertise to Coordinator
    address_ = config_.worker_address;
    if (const char* adv_env = std::getenv("WORKER_ADVERTISE_ADDR")) {
        address_ = adv_env;
    } else if (address_.rfind("0.0.0.0:", 0) == 0) {
        address_.replace(0, 7, "127.0.0.1");
    }

    if (const char* wid_env = std::getenv("WORKER_ID")) {
        try { worker_id_ = std::stoi(wid_env); } catch (...) {}
    }

    if (const char* hi_env = std::getenv("HEARTBEAT_INTERVAL_SEC")) {
        try { heartbeat_interval_ = std::stoi(hi_env); } catch (...) {}
    }

    // Connect gRPC client to Coordinator to send heartbeats and report status
    std::string coordinator_endpoint = config_.coordinator_host + ":" + std::to_string(config_.coordinator_port);
    if (coordinator_endpoint.rfind("0.0.0.0:", 0) == 0) {
        coordinator_endpoint.replace(0, 7, "127.0.0.1");
    }
    
    spdlog::info("Worker ID {}: Configuring Coordinator gRPC target: {}", worker_id_, coordinator_endpoint);
    coordinator_channel_ = grpc::CreateChannel(coordinator_endpoint, grpc::InsecureChannelCredentials());
    coordinator_stub_ = CoordinatorService::NewStub(coordinator_channel_);
}

Worker::~Worker() {
    Stop();
}

bool Worker::EnqueueTask(int64_t task_id, const std::string& command) {
    if (stop_requested_) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        task_queue_.push({task_id, command});
    }

    queue_cv_.notify_one();
    spdlog::debug("Enqueued Task ID {} (Queue size: {})", task_id, task_queue_.size());
    return true;
}

void Worker::StartGrpcServer() {
    std::string listen_address = config_.worker_address;
    
    if (const char* bind_env = std::getenv("WORKER_BIND_ADDR")) {
        listen_address = bind_env;
    } else if (listen_address.rfind("localhost:", 0) == 0) {
        listen_address.replace(0, 10, "0.0.0.0:");
    } else if (listen_address.rfind("127.0.0.1:", 0) == 0) {
        listen_address.replace(0, 10, "0.0.0.0:");
    }

    service_impl_ = std::make_unique<WorkerServiceImpl>(*this);

    grpc::ServerBuilder builder;
    builder.AddListeningPort(listen_address, grpc::InsecureServerCredentials());
    builder.RegisterService(service_impl_.get());
    server_ = builder.BuildAndStart();

    if (!server_) {
        spdlog::critical("Failed to start Worker gRPC server on {}", listen_address);
        throw std::runtime_error("Worker gRPC server start failure");
    }

    spdlog::info("Worker gRPC server listening on {}", listen_address);
}

bool Worker::SendHeartbeatToCoordinator() {
    std::lock_guard<std::mutex> lock(coordinator_stub_mutex_);
    if (!coordinator_stub_) {
        spdlog::error("Cannot send heartbeat: Coordinator stub not initialized");
        return false;
    }

    HeartbeatRequest request;
    request.set_worker_id(worker_id_);
    request.set_address(address_);

    HeartbeatResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

    grpc::Status status = coordinator_stub_->SendHeartbeat(&context, request, &response);
    if (status.ok() && response.acknowledged()) {
        spdlog::debug("Worker ID {} heartbeat acknowledged by Coordinator (Address: {})", worker_id_, address_);
        return true;
    } else {
        std::string err = status.ok() ? response.message() : status.error_message();
        spdlog::warn("Heartbeat failed for Worker ID {} (Address: {}): {}", worker_id_, address_, err);
        return false;
    }
}

void Worker::HeartbeatLoop() {
    spdlog::info("Heartbeat loop started for Worker ID {} (interval: {}s, target address: {})", 
                 worker_id_, heartbeat_interval_, address_);

    // Send initial registration heartbeat immediately
    SendHeartbeatToCoordinator();

    while (!stop_requested_) {
        // Sleep in 100ms intervals to respond quickly to shutdown signal
        for (int i = 0; i < heartbeat_interval_ * 10 && !stop_requested_; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        if (stop_requested_) {
            break;
        }

        SendHeartbeatToCoordinator();
    }

    spdlog::debug("Heartbeat loop exiting for Worker ID {}", worker_id_);
}

bool Worker::ReportStatusToCoordinator(int64_t task_id, 
                                       TaskExecutionStatus status, 
                                       const std::string& output, 
                                       int exit_code) {
    std::lock_guard<std::mutex> lock(coordinator_stub_mutex_);
    if (!coordinator_stub_) {
        spdlog::error("Cannot report status for Task ID {}: Coordinator stub not initialized", task_id);
        return false;
    }

    UpdateTaskStatusRequest request;
    request.set_task_id(task_id);
    request.set_status(status);
    if (!output.empty()) {
        request.set_output(output);
    }
    request.set_exit_code(exit_code);

    UpdateTaskStatusResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

    grpc::Status grpc_status = coordinator_stub_->UpdateTaskStatus(&context, request, &response);
    if (!grpc_status.ok()) {
        spdlog::error("Failed to report status to coordinator for Task ID {}: {}", 
                      task_id, grpc_status.error_message());
        return false;
    }

    return response.acknowledged();
}

void Worker::ExecuteTask(size_t worker_thread_id, const QueuedTask& task) {
    // 1. Immediately report STARTED status to the Coordinator
    spdlog::info("[Worker Thread {}] Starting Task ID {}: '{}'", worker_thread_id, task.task_id, task.command);
    ReportStatusToCoordinator(task.task_id, TASK_EXECUTION_STATUS_STARTED);

    std::string output;
    int exit_code = -1;
    bool execution_success = false;

    try {
        bp::ipstream out_stream;
        bp::ipstream err_stream;

        // 2. Launch child process via /bin/sh -c with pipe redirection
        bp::child child_proc(
            "/bin/sh",
            bp::args({"-c", task.command}),
            bp::std_out > out_stream,
            bp::std_err > err_stream
        );

        // Async reader threads to drain pipe buffers and prevent deadlocks
        std::string stdout_str, stderr_str;
        std::thread out_reader([&]() {
            std::string line;
            while (std::getline(out_stream, line)) {
                stdout_str += line + "\n";
            }
        });
        std::thread err_reader([&]() {
            std::string line;
            while (std::getline(err_stream, line)) {
                stderr_str += line + "\n";
            }
        });

        // 3. Execution timeout watchdog (60 seconds)
        auto start_time = std::chrono::steady_clock::now();
        bool timed_out = false;

        while (child_proc.running()) {
            auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::steady_clock::now() - start_time
            ).count();

            if (elapsed > 60) {
                timed_out = true;
                child_proc.terminate();
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }

        child_proc.wait();
        if (out_reader.joinable()) out_reader.join();
        if (err_reader.joinable()) err_reader.join();

        output = stdout_str;
        if (!stderr_str.empty()) {
            output += (output.empty() ? "" : "\n") + stderr_str;
        }

        if (timed_out) {
            spdlog::warn("[Worker Thread {}] Task ID {} timed out after 60s", worker_thread_id, task.task_id);
            output += "\n[Chronos] Process timed out after 60 seconds.";
            exit_code = -1;
            execution_success = false;
        } else {
            exit_code = child_proc.exit_code();
            execution_success = (exit_code == 0);
        }
    } catch (const std::exception& e) {
        spdlog::error("[Worker Thread {}] Exception executing Task ID {}: {}", 
                      worker_thread_id, task.task_id, e.what());
        output += "\n[Chronos Exception] " + std::string(e.what());
        exit_code = -1;
        execution_success = false;
    }

    // 4. Report COMPLETED or FAILED back to Coordinator
    if (execution_success) {
        spdlog::info("[Worker Thread {}] Task ID {} COMPLETED successfully (exit_code: 0)", 
                     worker_thread_id, task.task_id);
        ReportStatusToCoordinator(task.task_id, TASK_EXECUTION_STATUS_COMPLETED, output, exit_code);
    } else {
        spdlog::warn("[Worker Thread {}] Task ID {} FAILED (exit_code: {})", 
                     worker_thread_id, task.task_id, exit_code);
        ReportStatusToCoordinator(task.task_id, TASK_EXECUTION_STATUS_FAILED, output, exit_code);
    }
}

void Worker::WorkerThreadLoop(size_t worker_thread_id) {
    spdlog::debug("[Worker Thread {}] Started and waiting for tasks.", worker_thread_id);

    while (true) {
        QueuedTask task;

        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            queue_cv_.wait(lock, [this]() {
                return stop_requested_ || !task_queue_.empty();
            });

            if (stop_requested_ && task_queue_.empty()) {
                break;
            }

            task = task_queue_.front();
            task_queue_.pop();
        }

        ExecuteTask(worker_thread_id, task);
    }

    spdlog::debug("[Worker Thread {}] Exiting worker loop.", worker_thread_id);
}

void Worker::Run() {
    if (running_.exchange(true)) {
        return;
    }

    spdlog::info("Starting Chronos Worker ID {} with {} execution threads...", worker_id_, thread_pool_size_);

    thread_pool_.reserve(thread_pool_size_);
    for (size_t i = 0; i < thread_pool_size_; ++i) {
        thread_pool_.emplace_back([this, i]() {
            WorkerThreadLoop(i + 1);
        });
    }

    // Start gRPC server
    StartGrpcServer();

    // Start periodic heartbeat thread
    heartbeat_thread_ = std::thread([this]() {
        HeartbeatLoop();
    });

    spdlog::info("Worker ID {} is ready and waiting for assignments.", worker_id_);

    if (server_) {
        server_->Wait();
    }

    spdlog::info("Worker ID {} server has completed execution.", worker_id_);
}

void Worker::Stop() {
    if (!running_.exchange(false)) {
        return;
    }

    spdlog::info("Initiating graceful Worker ID {} shutdown...", worker_id_);

    stop_requested_ = true;
    queue_cv_.notify_all();

    // Join heartbeat thread
    if (heartbeat_thread_.joinable()) {
        heartbeat_thread_.join();
    }

    if (server_) {
        server_->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
    }

    for (auto& t : thread_pool_) {
        if (t.joinable()) {
            t.join();
        }
    }
    thread_pool_.clear();

    spdlog::info("Worker ID {} graceful shutdown complete. All threads joined.", worker_id_);
}

} // namespace chronos
