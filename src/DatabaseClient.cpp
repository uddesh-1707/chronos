#include "DatabaseClient.h"
#include <spdlog/spdlog.h>
#include <chrono>
#include <thread>
#include <sstream>

namespace chronos {

DatabaseClient::DatabaseClient(const DatabaseConfig& config)
    : connection_string_(config.get_connection_string()) {
    EnsureConnection();
}

DatabaseClient::DatabaseClient(std::string connection_string)
    : connection_string_(std::move(connection_string)) {
    EnsureConnection();
}

bool DatabaseClient::EnsureConnection() {
    std::lock_guard<std::mutex> lock(db_mutex_);
    return EnsureConnectionLocked();
}

bool DatabaseClient::EnsureConnectionLocked() {
    if (conn_ && conn_->is_open()) {
        return true;
    }

    const int max_retries = 5;
    const int retry_delay_seconds = 5;
    std::string last_error;

    for (int attempt = 1; attempt <= max_retries; ++attempt) {
        try {
            spdlog::info("Attempting to connect to PostgreSQL database (attempt {}/{})...", attempt, max_retries);
            conn_ = std::make_unique<pqxx::connection>(connection_string_);
            if (conn_->is_open()) {
                spdlog::info("Successfully connected to PostgreSQL DB '{}' on attempt {}/{}", 
                             conn_->dbname(), attempt, max_retries);
                return true;
            }
        } catch (const std::exception& e) {
            last_error = e.what();
            spdlog::warn("PostgreSQL connection attempt {}/{} failed: {}", attempt, max_retries, e.what());
            conn_.reset();
        }

        if (attempt < max_retries) {
            spdlog::info("Sleeping for {} seconds before retry...", retry_delay_seconds);
            std::this_thread::sleep_for(std::chrono::seconds(retry_delay_seconds));
        }
    }

    spdlog::critical("Failed to connect to PostgreSQL database after {} attempts. Last error: {}", 
                     max_retries, last_error);
    throw std::runtime_error("PostgreSQL connection failed after 5 retries: " + last_error);
}

Task DatabaseClient::RowToTask(const pqxx::row& row) {
    Task task;
    task.id = row["id"].as<int64_t>();
    task.command = row["command"].c_str();
    task.scheduled_at = row["scheduled_at"].c_str();

    auto get_opt = [](const pqxx::field& f) -> std::optional<std::string> {
        if (f.is_null()) {
            return std::nullopt;
        }
        return std::string(f.c_str());
    };

    task.picked_at = get_opt(row["picked_at"]);
    task.started_at = get_opt(row["started_at"]);
    task.completed_at = get_opt(row["completed_at"]);
    task.failed_at = get_opt(row["failed_at"]);

    return task;
}

std::vector<Task> DatabaseClient::FetchAndLockPendingTasks(int limit, int lookahead_seconds) {
    std::lock_guard<std::mutex> lock(db_mutex_);
    std::vector<Task> tasks;

    try {
        EnsureConnectionLocked();
    } catch (const std::exception& e) {
        spdlog::error("Cannot fetch tasks, DB connection failed: {}", e.what());
        return tasks;
    }

    try {
        // RAII Transaction: If any step throws an exception, work's dtor automatically rolls back.
        pqxx::work txn(*conn_);

        // Secret Sauce Query:
        // Lock rows that are overdue or scheduled within the lookahead window and not yet picked.
        // SKIP LOCKED ensures multiple coordinators do not block or duplicate work.
        std::string query = 
            "SELECT id, command, scheduled_at, picked_at, started_at, completed_at, failed_at "
            "FROM tasks "
            "WHERE scheduled_at < (NOW() + ($1 * INTERVAL '1 second')) "
            "  AND picked_at IS NULL "
            "ORDER BY scheduled_at "
            "LIMIT $2 "
            "FOR UPDATE SKIP LOCKED;";

        pqxx::result res = txn.exec_params(query, lookahead_seconds, limit);

        if (res.empty()) {
            txn.commit();
            return tasks;
        }

        tasks.reserve(res.size());
        std::vector<int64_t> locked_ids;
        locked_ids.reserve(res.size());

        for (const auto& row : res) {
            Task task = RowToTask(row);
            locked_ids.push_back(task.id);
            tasks.push_back(std::move(task));
        }

        // Immediately stamp picked_at = NOW() inside the SAME transaction
        for (int64_t id : locked_ids) {
            txn.exec_params("UPDATE tasks SET picked_at = NOW() WHERE id = $1;", id);
        }

        // Commit transaction to finalize the picked lease and release row locks
        txn.commit();

        spdlog::info("Coordinator picked and locked {} tasks for dispatch.", tasks.size());
    } catch (const std::exception& e) {
        spdlog::error("Error executing FetchAndLockPendingTasks: {}", e.what());
        // Transaction auto-rolls back here via RAII
        tasks.clear();
    }

    return tasks;
}

bool DatabaseClient::UpdateTaskStatus(int64_t task_id, TaskStatusField status_field) {
    switch (status_field) {
        case TaskStatusField::Started:
            return UpdateTaskStarted(task_id);
        case TaskStatusField::Completed:
            return UpdateTaskCompleted(task_id);
        case TaskStatusField::Failed:
            return UpdateTaskFailed(task_id);
    }
    return false;
}

bool DatabaseClient::UpdateTaskStarted(int64_t task_id) {
    std::lock_guard<std::mutex> lock(db_mutex_);
    try {
        EnsureConnectionLocked();
        pqxx::work txn(*conn_);
        txn.exec_params("UPDATE tasks SET started_at = NOW() WHERE id = $1;", task_id);
        txn.commit();
        spdlog::debug("Task {} marked as started (started_at = NOW()).", task_id);
        return true;
    } catch (const std::exception& e) {
        spdlog::error("Failed to update task {} started_at: {}", task_id, e.what());
        return false;
    }
}

bool DatabaseClient::UpdateTaskCompleted(int64_t task_id) {
    std::lock_guard<std::mutex> lock(db_mutex_);
    try {
        EnsureConnectionLocked();
        pqxx::work txn(*conn_);
        txn.exec_params("UPDATE tasks SET completed_at = NOW() WHERE id = $1;", task_id);
        txn.commit();
        spdlog::info("Task {} marked as completed (completed_at = NOW()).", task_id);
        return true;
    } catch (const std::exception& e) {
        spdlog::error("Failed to update task {} completed_at: {}", task_id, e.what());
        return false;
    }
}

bool DatabaseClient::UpdateTaskFailed(int64_t task_id) {
    std::lock_guard<std::mutex> lock(db_mutex_);
    try {
        EnsureConnectionLocked();
        pqxx::work txn(*conn_);
        txn.exec_params("UPDATE tasks SET failed_at = NOW() WHERE id = $1;", task_id);
        txn.commit();
        spdlog::warn("Task {} marked as failed (failed_at = NOW()).", task_id);
        return true;
    } catch (const std::exception& e) {
        spdlog::error("Failed to update task {} failed_at: {}", task_id, e.what());
        return false;
    }
}

std::optional<Task> DatabaseClient::GetTaskById(int64_t task_id) {
    std::lock_guard<std::mutex> lock(db_mutex_);
    try {
        EnsureConnectionLocked();
        pqxx::work txn(*conn_);
        pqxx::result res = txn.exec_params(
            "SELECT id, command, scheduled_at, picked_at, started_at, completed_at, failed_at "
            "FROM tasks WHERE id = $1;",
            task_id
        );
        txn.commit();
        if (!res.empty()) {
            return RowToTask(res[0]);
        }
    } catch (const std::exception& e) {
        spdlog::error("Failed to query task {}: {}", task_id, e.what());
    }
    return std::nullopt;
}

int64_t DatabaseClient::InsertTask(const std::string& command, const std::string& scheduled_at_iso) {
    std::lock_guard<std::mutex> lock(db_mutex_);
    try {
        EnsureConnectionLocked();
        pqxx::work txn(*conn_);
        pqxx::result res = txn.exec_params(
            "INSERT INTO tasks (command, scheduled_at) VALUES ($1, $2::timestamp) RETURNING id;",
            command, scheduled_at_iso
        );
        txn.commit();
        if (!res.empty()) {
            int64_t new_id = res[0]["id"].as<int64_t>();
            spdlog::info("Inserted task ID '{}' scheduled for {}", new_id, scheduled_at_iso);
            return new_id;
        }
    } catch (const std::exception& e) {
        spdlog::error("Failed to insert task: {}", e.what());
    }
    return -1;
}

} // namespace chronos
