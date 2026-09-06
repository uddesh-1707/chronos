#include "Scheduler.hpp"
#include <spdlog/spdlog.h>
#include <boost/beast/version.hpp>
#include <sstream>
#include <thread>
#include <chrono>

namespace chronos {

Scheduler::Scheduler(const Config& config, const std::string& host, int port)
    : config_(config),
      host_(host.empty() ? "0.0.0.0" : host),
      port_(port > 0 ? port : 8080),
      db_client_(std::make_shared<DatabaseClient>(config.db)),
      acceptor_(io_ctx_),
      signals_(io_ctx_, SIGINT, SIGTERM) {
    
    signals_.async_wait([this](const boost::system::error_code& ec, int signal_number) {
        if (!ec) {
            spdlog::info("Received signal ({}), initiating graceful Scheduler shutdown...", signal_number);
            Stop();
        }
    });
}

Scheduler::~Scheduler() {
    Stop();
}

void Scheduler::Run() {
    if (running_.exchange(true)) {
        return;
    }

    try {
        auto address = net::ip::make_address(host_);
        tcp::endpoint endpoint{address, static_cast<unsigned short>(port_)};

        acceptor_.open(endpoint.protocol());
        acceptor_.set_option(net::socket_base::reuse_address(true));
        acceptor_.bind(endpoint);
        acceptor_.listen(net::socket_base::max_listen_connections);

        spdlog::info("Chronos HTTP Scheduler listening on http://{}:{}", host_, port_);
        spdlog::info("Available endpoints: POST /schedule , GET /status?task_id=<id>");

        DoAccept();
        io_ctx_.run();
    } catch (const std::exception& e) {
        spdlog::critical("Scheduler failed to start: {}", e.what());
        Stop();
        throw;
    }
}

void Scheduler::Stop() {
    if (!running_.exchange(false)) {
        return;
    }

    spdlog::info("Stopping Chronos HTTP Scheduler...");

    boost::system::error_code ec;
    acceptor_.close(ec);
    signals_.cancel(ec);
    io_ctx_.stop();

    spdlog::info("HTTP Scheduler shutdown complete.");
}

void Scheduler::DoAccept() {
    acceptor_.async_accept(
        [this](boost::system::error_code ec, tcp::socket socket) {
            if (!ec) {
                std::thread([this, s = std::move(socket)]() mutable {
                    HandleSession(std::move(s));
                }).detach();
            }

            if (running_) {
                DoAccept();
            }
        }
    );
}

void Scheduler::HandleSession(tcp::socket socket) {
    beast::error_code ec;
    beast::flat_buffer buffer;

    while (running_) {
        http::request<http::string_body> req;
        http::read(socket, buffer, req, ec);

        if (ec == http::error::end_of_stream || ec == net::error::eof) {
            break;
        }
        if (ec) {
            break;
        }

        auto res = HandleRequest(req);
        bool keep_alive = res.keep_alive();
        http::write(socket, res, ec);

        if (ec || !keep_alive) {
            break;
        }
    }

    socket.shutdown(tcp::socket::shutdown_send, ec);
}

http::response<http::string_body> Scheduler::HandleRequest(const http::request<http::string_body>& req) {
    std::string target = std::string(req.target());

    if (req.method() == http::verb::post && target == "/schedule") {
        return HandleSchedule(req);
    } else if (req.method() == http::verb::get && (target.rfind("/status", 0) == 0)) {
        return HandleStatus(req);
    }

    // 404 Not Found for unrecognized routes
    http::response<http::string_body> res{http::status::not_found, req.version()};
    res.set(http::field::server, "Chronos Scheduler");
    res.set(http::field::content_type, "application/json");
    res.body() = R"({"error":"Endpoint not found. Valid routes: POST /schedule, GET /status?task_id=<id>"})";
    res.prepare_payload();
    return res;
}

http::response<http::string_body> Scheduler::HandleSchedule(const http::request<http::string_body>& req) {
    http::response<http::string_body> res{http::status::ok, req.version()};
    res.set(http::field::server, "Chronos Scheduler");
    res.set(http::field::content_type, "application/json");

    const std::string& body = req.body();

    // Helper to extract JSON string fields without external parser dependencies
    auto extract_field = [](const std::string& json, const std::string& field) -> std::optional<std::string> {
        std::string key = "\"" + field + "\"";
        auto pos = json.find(key);
        if (pos == std::string::npos) return std::nullopt;
        auto colon = json.find(':', pos + key.length());
        if (colon == std::string::npos) return std::nullopt;
        auto start_quote = json.find('"', colon + 1);
        if (start_quote == std::string::npos) return std::nullopt;
        auto end_quote = json.find('"', start_quote + 1);
        if (end_quote == std::string::npos) return std::nullopt;
        return json.substr(start_quote + 1, end_quote - start_quote - 1);
    };

    auto command = extract_field(body, "command");
    auto scheduled_at = extract_field(body, "scheduled_at");

    if (!command || !scheduled_at || command->empty() || scheduled_at->empty()) {
        res.result(http::status::bad_request);
        res.body() = R"({"error":"Invalid payload: 'command' and 'scheduled_at' (ISO-8601) required"})";
        res.prepare_payload();
        return res;
    }

    int64_t task_id = db_client_->InsertTask(*command, *scheduled_at);
    if (task_id <= 0) {
        res.result(http::status::internal_server_error);
        res.body() = R"({"error":"Failed to persist task in database"})";
        res.prepare_payload();
        return res;
    }

    spdlog::info("HTTP Scheduler: Scheduled Task ID {} ('{}' at {})", task_id, *command, *scheduled_at);

    res.result(http::status::created);
    res.body() = "{\"task_id\":" + std::to_string(task_id) + 
                 ",\"status\":\"scheduled\",\"message\":\"Task scheduled successfully\"}";
    res.prepare_payload();
    return res;
}

http::response<http::string_body> Scheduler::HandleStatus(const http::request<http::string_body>& req) {
    http::response<http::string_body> res{http::status::ok, req.version()};
    res.set(http::field::server, "Chronos Scheduler");
    res.set(http::field::content_type, "application/json");

    std::string target = std::string(req.target());
    auto param_pos = target.find("task_id=");
    if (param_pos == std::string::npos) {
        res.result(http::status::bad_request);
        res.body() = R"({"error":"Missing 'task_id' query parameter in request URL"})";
        res.prepare_payload();
        return res;
    }

    std::string id_str = target.substr(param_pos + 8);
    auto amp_pos = id_str.find('&');
    if (amp_pos != std::string::npos) {
        id_str = id_str.substr(0, amp_pos);
    }

    int64_t task_id = 0;
    try {
        task_id = std::stoll(id_str);
    } catch (...) {
        res.result(http::status::bad_request);
        res.body() = R"({"error":"Invalid 'task_id' parameter format"})";
        res.prepare_payload();
        return res;
    }

    auto task_opt = db_client_->GetTaskById(task_id);
    if (!task_opt) {
        res.result(http::status::not_found);
        res.body() = R"({"error":"Task not found"})";
        res.prepare_payload();
        return res;
    }

    const auto& task = *task_opt;
    auto json_field = [](const std::optional<std::string>& opt) -> std::string {
        if (opt) return "\"" + *opt + "\"";
        return "null";
    };

    std::ostringstream oss;
    oss << "{"
        << "\"task_id\":" << task.id << ","
        << "\"command\":\"" << task.command << "\","
        << "\"scheduled_at\":\"" << task.scheduled_at << "\","
        << "\"picked_at\":" << json_field(task.picked_at) << ","
        << "\"started_at\":" << json_field(task.started_at) << ","
        << "\"completed_at\":" << json_field(task.completed_at) << ","
        << "\"failed_at\":" << json_field(task.failed_at)
        << "}";

    res.body() = oss.str();
    res.prepare_payload();
    return res;
}

} // namespace chronos
