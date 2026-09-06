#ifdef BUILD_COORDINATOR

#include "Coordinator.hpp"
#include "Config.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <string>
#include <vector>

static void PrintUsage(const char* prog_name) {
    std::cout << "Usage: " << prog_name << " [options]\n\n"
              << "Options:\n"
              << "  --coordinator_host=<ip>          Coordinator listen host (default: 0.0.0.0)\n"
              << "  --coordinator_port=<port>        Coordinator listen port (default: 50051)\n"
              << "  --poll_interval_ms=<ms>          DB polling interval in ms (default: 2000)\n"
              << "  --lookahead_seconds=<sec>        Overdue task lookahead in seconds (default: 30)\n"
              << "  --batch_size=<num>               Max tasks to lock per poll (default: 10)\n"
              << "  --heartbeat_interval_sec=<sec>   Heartbeat interval in seconds (default: 5)\n"
              << "  --max_heartbeat_misses=<num>     Max heartbeat misses before eviction (default: 3)\n"
              << "  --db_host=<host>                 PostgreSQL host (default: DB_HOST or 127.0.0.1)\n"
              << "  --db_port=<port>                 PostgreSQL port (default: DB_PORT or 5432)\n"
              << "  --db_name=<dbname>               PostgreSQL database (default: DB_NAME or chronos)\n"
              << "  --db_user=<user>                 PostgreSQL user (default: DB_USER or postgres)\n"
              << "  --db_password=<pass>             PostgreSQL password (default: DB_PASSWORD)\n"
              << "  -h, --help                       Show this help message\n";
}

int main(int argc, char** argv) {
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] [Coordinator] %v");
    spdlog::set_level(spdlog::level::debug);

    // 1. Initialize configuration from environment variables as base
    auto config = chronos::Config::from_env();

    // 2. Parse command-line flags to override environment defaults
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            PrintUsage(argv[0]);
            return 0;
        } else if (arg.rfind("--coordinator_host=", 0) == 0) {
            config.coordinator_host = arg.substr(19);
        } else if (arg.rfind("--coordinator_port=", 0) == 0) {
            try { config.coordinator_port = std::stoi(arg.substr(19)); } catch (...) {}
        } else if (arg.rfind("--poll_interval_ms=", 0) == 0) {
            try { config.poll_interval_ms = std::stoi(arg.substr(19)); } catch (...) {}
        } else if (arg.rfind("--lookahead_seconds=", 0) == 0) {
            try { config.lookahead_seconds = std::stoi(arg.substr(20)); } catch (...) {}
        } else if (arg.rfind("--batch_size=", 0) == 0) {
            try { config.batch_size = std::stoi(arg.substr(13)); } catch (...) {}
        } else if (arg.rfind("--heartbeat_interval_sec=", 0) == 0) {
            try { config.heartbeat_interval_sec = std::stoi(arg.substr(25)); } catch (...) {}
        } else if (arg.rfind("--max_heartbeat_misses=", 0) == 0) {
            try { config.max_heartbeat_misses = std::stoi(arg.substr(23)); } catch (...) {}
        } else if (arg.rfind("--db_host=", 0) == 0) {
            config.db.host = arg.substr(10);
        } else if (arg.rfind("--db_port=", 0) == 0) {
            try { config.db.port = std::stoi(arg.substr(10)); } catch (...) {}
        } else if (arg.rfind("--db_name=", 0) == 0) {
            config.db.dbname = arg.substr(10);
        } else if (arg.rfind("--db_user=", 0) == 0) {
            config.db.user = arg.substr(10);
        } else if (arg.rfind("--db_password=", 0) == 0) {
            config.db.password = arg.substr(14);
        } else {
            spdlog::warn("Unrecognized command line argument: {}", arg);
        }
    }

    spdlog::info("=================================================");
    spdlog::info("   Chronos Distributed Task Scheduler           ");
    spdlog::info("   Coordinator Node                              ");
    spdlog::info("=================================================");
    spdlog::info("Coordinator Endpoint:     {}:{}", config.coordinator_host, config.coordinator_port);
    spdlog::info("Poll Interval:            {}ms", config.poll_interval_ms);
    spdlog::info("Lookahead Window:         {}s", config.lookahead_seconds);
    spdlog::info("Batch Limit:              {}", config.batch_size);
    spdlog::info("Heartbeat Interval:       {}s", config.heartbeat_interval_sec);
    spdlog::info("Max Heartbeat Misses:     {}", config.max_heartbeat_misses);
    spdlog::info("Database:                 {}:{}/{}", config.db.host, config.db.port, config.db.dbname);

    try {
        // 3. Instantiate Coordinator and run Boost.Asio event loop
        chronos::Coordinator coordinator(config);
        coordinator.Run();
    } catch (const std::exception& e) {
        spdlog::critical("Coordinator encountered a fatal error: {}", e.what());
        return 1;
    }

    spdlog::info("Coordinator shutdown completed successfully.");
    return 0;
}

#endif // BUILD_COORDINATOR
