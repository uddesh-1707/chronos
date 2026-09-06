#pragma once

#include "Config.h"
#include "DatabaseClient.h"
#include <boost/asio.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <memory>
#include <string>
#include <atomic>
#include <functional>

namespace chronos {

namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
using tcp = boost::asio::ip::tcp;

class Scheduler {
public:
    explicit Scheduler(const Config& config, const std::string& host = "0.0.0.0", int port = 8080);
    ~Scheduler();

    Scheduler(const Scheduler&) = delete;
    Scheduler& operator=(const Scheduler&) = delete;

    // Starts HTTP server (blocking until shutdown)
    void Run();

    // Initiates graceful shutdown
    void Stop();

private:
    void DoAccept();
    void HandleSession(tcp::socket socket);
    http::response<http::string_body> HandleRequest(const http::request<http::string_body>& req);

    http::response<http::string_body> HandleSchedule(const http::request<http::string_body>& req);
    http::response<http::string_body> HandleStatus(const http::request<http::string_body>& req);

    Config config_;
    std::string host_;
    int port_;
    std::shared_ptr<DatabaseClient> db_client_;

    net::io_context io_ctx_;
    tcp::acceptor acceptor_;
    net::signal_set signals_;
    std::atomic<bool> running_{false};
};

} // namespace chronos
