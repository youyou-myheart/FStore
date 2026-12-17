#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace chunkstore::admin {

struct HttpRequest {
    std::string method;
    std::string path;
    std::string query;
    std::map<std::string, std::string> headers; // lower-cased header names
    std::string body;
    std::string remote_addr;
};

struct HttpResponse {
    int status = 200;
    std::string content_type = "application/json";
    std::string body;

    static HttpResponse json(int code, std::string payload) {
        return HttpResponse{code, "application/json; charset=utf-8", std::move(payload)};
    }
    static HttpResponse text(int code, std::string payload) {
        return HttpResponse{code, "text/plain; version=0.0.4; charset=utf-8", std::move(payload)};
    }
    static HttpResponse error(int code, std::string_view message);
};

struct AuditEntry {
    std::int64_t timestamp_ms = 0;
    std::string actor;
    std::string action;
    std::string target;
    std::string detail;
    bool ok = true;
    std::string error;
};

class AuditLog {
public:
    explicit AuditLog(std::size_t max_entries = 512) : max_entries_(max_entries) {}
    void record(std::string actor, std::string action, std::string target,
                std::string detail, bool ok, std::string error = {});
    std::string snapshot_json(std::size_t limit = 100) const;

private:
    std::size_t max_entries_;
    mutable std::mutex mu_;
    std::deque<AuditEntry> entries_;
};

// Minimal JSON formatting and flat-object parsing helpers (no external JSON dependency).
std::string json_escape(std::string_view s);
std::string json_quote(std::string_view s);
std::optional<std::string> json_get_string(std::string_view body, std::string_view key);
std::optional<bool> json_get_bool(std::string_view body, std::string_view key);
std::optional<std::uint64_t> json_get_u64(std::string_view body, std::string_view key);

using Handler = std::function<HttpResponse(const HttpRequest&)>;

// Lightweight standalone HTTP/1.1 admin & metrics server running on a separate
// port and thread so it never interferes with bRPC data-plane threads.
class Server {
public:
    Server(std::string listen_addr, std::string role, std::string node_id, std::string token = {});
    ~Server();
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    void route(std::string method, std::string path, Handler handler);
    AuditLog& audit() noexcept { return audit_; }
    double uptime_seconds() const;
    std::uint64_t total_requests() const noexcept { return requests_.load(std::memory_order_relaxed); }
    const std::string& bound_address() const noexcept { return bound_addr_; }

    void start();
    void stop();

private:
    void serve_loop(std::stop_token stop);
    void handle_connection(int client_fd, const std::string& remote);
    HttpResponse dispatch(const HttpRequest& req);
    bool authorized(const HttpRequest& req) const;

    std::string listen_addr_;
    std::string bound_addr_;
    std::string role_;
    std::string node_id_;
    std::string token_;
    std::chrono::steady_clock::time_point started_at_;
    AuditLog audit_;
    std::atomic<std::uint64_t> requests_{0};
    int listen_fd_ = -1;
    std::mutex routes_mu_;
    std::map<std::pair<std::string, std::string>, Handler> routes_;
    std::jthread thread_;
};

} // namespace chunkstore::admin
