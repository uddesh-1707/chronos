#pragma once

#include <cstdlib>
#include <sstream>
#include <string>
#include <vector>
#include <cstdint>

namespace chronos {

struct DatabaseConfig {
    std::string host = "127.0.0.1";
    int port = 5432;
    std::string dbname = "chronos";
    std::string user = "postgres";
    std::string password = "";

    [[nodiscard]] std::string get_connection_string() const {
        std::ostringstream oss;
        oss << "host=" << host
            << " port=" << port
            << " dbname=" << dbname
            << " user=" << user;
        if (!password.empty()) {
            oss << " password=" << password;
        }
        return oss.str();
    }

    static DatabaseConfig from_env() {
        DatabaseConfig cfg;

        auto get_env_or = [](const std::vector<const char*>& keys, const std::string& default_val) -> std::string {
            for (const char* key : keys) {
                if (const char* val = std::getenv(key); val && *val != '\0') {
                    return std::string(val);
                }
            }
            return default_val;
        };

        cfg.host = get_env_or({"DB_HOST", "PGHOST"}, "127.0.0.1");
        
        std::string port_str = get_env_or({"DB_PORT", "PGPORT"}, "5432");
        try {
            cfg.port = std::stoi(port_str);
        } catch (...) {
            cfg.port = 5432;
        }

        cfg.dbname = get_env_or({"DB_NAME", "PGDATABASE", "POSTGRES_DB"}, "chronos");
        cfg.user = get_env_or({"DB_USER", "PGUSER", "POSTGRES_USER"}, "postgres");
        cfg.password = get_env_or({"DB_PASSWORD", "PGPASSWORD", "POSTGRES_PASSWORD"}, "");

        return cfg;
    }
};

struct Config {
    DatabaseConfig db;
    std::string coordinator_host = "0.0.0.0";
    int coordinator_port = 50051;
    std::string worker_address = "localhost:50051";
    int poll_interval_ms = 2000;
    int lookahead_seconds = 30;
    int batch_size = 10;
    int heartbeat_interval_sec = 5;
    int max_heartbeat_misses = 3;

    static Config from_env() {
        Config cfg;
        cfg.db = DatabaseConfig::from_env();

        if (const char* h = std::getenv("COORDINATOR_HOST")) cfg.coordinator_host = h;
        if (const char* p = std::getenv("COORDINATOR_PORT")) {
            try { cfg.coordinator_port = std::stoi(p); } catch (...) {}
        }
        if (const char* w = std::getenv("WORKER_TARGET_ADDR")) cfg.worker_address = w;
        if (const char* pi = std::getenv("POLL_INTERVAL_MS")) {
            try { cfg.poll_interval_ms = std::stoi(pi); } catch (...) {}
        }
        if (const char* la = std::getenv("LOOKAHEAD_SECONDS")) {
            try { cfg.lookahead_seconds = std::stoi(la); } catch (...) {}
        }
        if (const char* bs = std::getenv("BATCH_SIZE")) {
            try { cfg.batch_size = std::stoi(bs); } catch (...) {}
        }
        if (const char* hi = std::getenv("HEARTBEAT_INTERVAL_SEC")) {
            try { cfg.heartbeat_interval_sec = std::stoi(hi); } catch (...) {}
        }
        if (const char* mm = std::getenv("MAX_HEARTBEAT_MISSES")) {
            try { cfg.max_heartbeat_misses = std::stoi(mm); } catch (...) {}
        }

        return cfg;
    }
};

} // namespace chronos
