#ifdef BUILD_SCHEDULER

#include "Scheduler.hpp"
#include "Config.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <string>
#include <vector>

static void PrintUsage(const char* prog_name) {
    std::cout << "Usage: " << prog_name << " [options]\n\n"
              << "Options:\n"
              << "  --scheduler_host=<ip>            HTTP server listen host (default: 0.0.0.0 or SCHEDULER_HOST)\n"
              << "  --scheduler_port=<port>          HTTP server listen port (default: 8080 or SCHEDULER_PORT)\n"
              << "  --db_host=<host>                 PostgreSQL host (default: DB_HOST or 127.0.0.1)\n"
              << "  --db_port=<port>                 PostgreSQL port (default: DB_PORT or 5432)\n"
              << "  --db_name=<dbname>               PostgreSQL database (default: DB_NAME or chronos)\n"
              << "  --db_user=<user>                 PostgreSQL user (default: DB_USER or postgres)\n"
              << "  --db_password=<pass>             PostgreSQL password (default: DB_PASSWORD)\n"
              << "  -h, --help                       Show this help message\n";
}

int main(int argc, char** argv) {
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] [Scheduler] %v");
    spdlog::set_level(spdlog::level::debug);

    // 1. Initialize configuration from environment variables as base
    auto config = chronos::Config::from_env();

    std::string scheduler_host = "0.0.0.0";
    if (const char* sh = std::getenv("SCHEDULER_HOST")) {
        scheduler_host = sh;
    }

    int scheduler_port = 8080;
    if (const char* sp = std::getenv("SCHEDULER_PORT")) {
        try { scheduler_port = std::stoi(sp); } catch (...) {}
    }

    // 2. Parse command-line flags to override environment defaults
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            PrintUsage(argv[0]);
            return 0;
        } else if (arg.rfind("--scheduler_host=", 0) == 0) {
            scheduler_host = arg.substr(17);
        } else if (arg.rfind("--scheduler_port=", 0) == 0) {
            try { scheduler_port = std::stoi(arg.substr(17)); } catch (...) {}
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
    spdlog::info("   HTTP Scheduler API Gateway                    ");
    spdlog::info("=================================================");
    spdlog::info("HTTP Listen Endpoint:    {}:{}", scheduler_host, scheduler_port);
    spdlog::info("Database:                {}:{}/{}", config.db.host, config.db.port, config.db.dbname);

    try {
        // 3. Instantiate and run HTTP Scheduler
        chronos::Scheduler scheduler(config, scheduler_host, scheduler_port);
        scheduler.Run();
    } catch (const std::exception& e) {
        spdlog::critical("Scheduler encountered a fatal error: {}", e.what());
        return 1;
    }

    spdlog::info("Scheduler shutdown completed successfully.");
    return 0;
}

#endif // BUILD_SCHEDULER
