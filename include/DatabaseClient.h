#pragma once

#include "Config.h"
#include <pqxx/pqxx>
#include <memory>
#include <mutex>
#include <string>
#include <vector>
#include <optional>
#include <cstdint>
#include <atomic>

namespace chronos {

struct Task {
    int64_t id{0};
    std::string command;
    std::string scheduled_at;
    std::optional<std::string> picked_at;
    std::optional<std::string> started_at;
    std::optional<std::string> completed_at;
    std::optional<std::string> failed_at;
};

enum class TaskStatusField {
    Started,
    Completed,
    Failed
};

class DatabaseClient {
public:
    explicit DatabaseClient(const DatabaseConfig& config);
    explicit DatabaseClient(std::string connection_string);
    ~DatabaseClient() = default;

    DatabaseClient(const DatabaseClient&) = delete;
    DatabaseClient& operator=(const DatabaseClient&) = delete;
    DatabaseClient(DatabaseClient&&) noexcept = default;
    DatabaseClient& operator=(DatabaseClient&&) noexcept = default;

    // Ensures the database connection is open with up to 5 retries; throws if all fail.
    bool EnsureConnection();

    // Core 'Secret Sauce' Polling Query:
    // Opens a transaction, selects up to 'limit' pending/overdue tasks with FOR UPDATE SKIP LOCKED,
    // immediately stamps picked_at = NOW() inside the same transaction, and commits.
    // Uses RAII to ensure rollback on exceptions.
    std::vector<Task> FetchAndLockPendingTasks(int limit = 10, int lookahead_seconds = 30);

    // Lifecycle timestamp updates
    bool UpdateTaskStatus(int64_t task_id, TaskStatusField status_field);
    bool UpdateTaskStarted(int64_t task_id);
    bool UpdateTaskCompleted(int64_t task_id);
    bool UpdateTaskFailed(int64_t task_id);

    // Queries task by primary key ID
    std::optional<Task> GetTaskById(int64_t task_id);

    // Utility to insert a scheduled task into the database
    int64_t InsertTask(const std::string& command, const std::string& scheduled_at_iso);

private:
    bool EnsureConnectionLocked();
    static Task RowToTask(const pqxx::row& row);

    std::string connection_string_;
    std::unique_ptr<pqxx::connection> conn_;
    std::mutex db_mutex_;
};

} // namespace chronos
