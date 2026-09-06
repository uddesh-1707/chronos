#ifdef BUILD_WORKER

#include "Worker.hpp"
#include "Config.h"
#include <boost/asio.hpp>
#include <spdlog/spdlog.h>
#include <iostream>
#include <string>
#include <vector>
#include <thread>

static void PrintUsage(const char* prog_name) {
    std::cout << "Usage: " << prog_name << " [options]\n\n"
              << "Options:\n"
              << "  --worker_id=<num>                 Worker unique integer ID (default: 1 or WORKER_ID)\n"
              << "  --coordinator_address=<host:port> Coordinator target address (default: 127.0.0.1:50051)\n"
              << "  --worker_address=<host:port>      Worker listen address (default: 0.0.0.0:50052)\n"
              << "  --threads=<num>                   Thread pool execution capacity (default: 10)\n"
              << "  --heartbeat_interval_sec=<sec>    Heartbeat reporting interval in seconds (default: 5)\n"
              << "  -h, --help                        Show this help message\n";
}

int main(int argc, char** argv) {
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] [Worker] %v");
    spdlog::set_level(spdlog::level::debug);

    // 1. Initialize configuration from environment variables as base
    auto config = chronos::Config::from_env();
    
    // Default coordinator target from config or env
    std::string coordinator_addr = config.coordinator_host + ":" + std::to_string(config.coordinator_port);
    if (coordinator_addr.rfind("0.0.0.0:", 0) == 0) {
        coordinator_addr.replace(0, 7, "127.0.0.1");
    }

    int32_t worker_id = 1;
    if (const char* wid = std::getenv("WORKER_ID")) {
        try { worker_id = std::stoi(wid); } catch (...) {}
    }

    size_t thread_pool_size = 10;
    if (const char* tp = std::getenv("WORKER_THREADS")) {
        try { thread_pool_size = std::stoul(tp); } catch (...) {}
    }

    int heartbeat_interval = 5;
    if (const char* hi = std::getenv("HEARTBEAT_INTERVAL_SEC")) {
        try { heartbeat_interval = std::stoi(hi); } catch (...) {}
    }

    // Default worker listen port to 50052 if it matches default coordinator port
    if (config.worker_address == "localhost:50051" || config.worker_address == "0.0.0.0:50051") {
        config.worker_address = "0.0.0.0:50052";
    }

    // 2. Parse command-line flags to override environment defaults
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            PrintUsage(argv[0]);
            return 0;
        } else if (arg.rfind("--worker_id=", 0) == 0) {
            try { worker_id = std::stoi(arg.substr(12)); } catch (...) {}
        } else if (arg.rfind("--coordinator_address=", 0) == 0) {
            coordinator_addr = arg.substr(22);
            auto colon = coordinator_addr.find(':');
            if (colon != std::string::npos) {
                config.coordinator_host = coordinator_addr.substr(0, colon);
                try {
                    config.coordinator_port = std::stoi(coordinator_addr.substr(colon + 1));
                } catch (...) {}
            } else {
                config.coordinator_host = coordinator_addr;
            }
        } else if (arg.rfind("--worker_address=", 0) == 0) {
            config.worker_address = arg.substr(17);
        } else if (arg.rfind("--threads=", 0) == 0) {
            try { thread_pool_size = std::stoul(arg.substr(10)); } catch (...) {}
        } else if (arg.rfind("--heartbeat_interval_sec=", 0) == 0) {
            try { heartbeat_interval = std::stoi(arg.substr(25)); } catch (...) {}
        } else {
            spdlog::warn("Unrecognized command line argument: {}", arg);
        }
    }

    spdlog::info("=================================================");
    spdlog::info("   Chronos Distributed Task Scheduler           ");
    spdlog::info("   Worker Node {}                                ", worker_id);
    spdlog::info("=================================================");
    spdlog::info("Worker Listen Address: {}", config.worker_address);
    spdlog::info("Coordinator Target:    {}:{}", config.coordinator_host, config.coordinator_port);
    spdlog::info("Thread Pool Workers:   {}", thread_pool_size);
    spdlog::info("Heartbeat Interval:    {}s", heartbeat_interval);

    try {
        // 3. Setup Boost.Asio io_context and signal handling
        boost::asio::io_context io_ctx;
        boost::asio::signal_set signals(io_ctx, SIGINT, SIGTERM);

        chronos::Worker worker(config, thread_pool_size, worker_id, heartbeat_interval);

        // Run Worker in a dedicated thread
        std::thread worker_thread([&worker]() {
            worker.Run();
        });

        // Handle SIGINT and SIGTERM gracefully via Boost.Asio
        signals.async_wait([&](const boost::system::error_code& ec, int signal_number) {
            if (!ec) {
                spdlog::info("Received signal ({}), initiating graceful worker shutdown...", signal_number);
                worker.Stop();
                io_ctx.stop();
            }
        });

        // Block on ASIO event loop
        io_ctx.run();

        // Join worker thread after shutdown
        if (worker_thread.joinable()) {
            worker_thread.join();
        }
    } catch (const std::exception& e) {
        spdlog::critical("Worker encountered a fatal error: {}", e.what());
        return 1;
    }

    spdlog::info("Worker shutdown completed successfully.");
    return 0;
}

#endif // BUILD_WORKER
