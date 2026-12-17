#include "common/admin_http.hpp"

#include <arpa/inet.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <sstream>
#include <stdexcept>

namespace chunkstore::admin {

namespace {

std::int64_t now_unix_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::string status_text(int code) {
    switch (code) {
        case 200: return "OK";
        case 400: return "Bad Request";
        case 401: return "Unauthorized";
        case 404: return "Not Found";
        case 405: return "Method Not Allowed";
        case 409: return "Conflict";
        case 500: return "Internal Server Error";
        case 503: return "Service Unavailable";
        default: return "Error";
    }
}

bool constant_time_equal(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    unsigned char diff = 0;
    for (std::size_t i = 0; i < a.size(); ++i) {
        diff |= static_cast<unsigned char>(a[i] ^ b[i]);
    }
    return diff == 0;
}

std::string to_lower(std::string_view s) {
    std::string out(s);
    for (char& c : out) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return out;
}

std::string trim(std::string_view s) {
    std::size_t a = 0, b = s.size();
    while (a < b && std::isspace(static_cast<unsigned char>(s[a]))) ++a;
    while (b > a && std::isspace(static_cast<unsigned char>(s[b - 1]))) --b;
    return std::string(s.substr(a, b - a));
}

bool send_all(int fd, std::string_view data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n <= 0) return false;
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

std::optional<std::size_t> find_json_value_start(std::string_view body, std::string_view key) {
    const std::string needle = "\"" + std::string(key) + "\"";
    std::size_t pos = 0;
    while (pos < body.size()) {
        pos = body.find(needle, pos);
        if (pos == std::string_view::npos) return std::nullopt;
        pos += needle.size();
        while (pos < body.size() && std::isspace(static_cast<unsigned char>(body[pos]))) ++pos;
        if (pos < body.size() && body[pos] == ':') {
            ++pos;
            while (pos < body.size() && std::isspace(static_cast<unsigned char>(body[pos]))) ++pos;
            return pos;
        }
    }
    return std::nullopt;
}

} // namespace

std::string json_escape(std::string_view s) {
    std::string out;
    out.reserve(s.size() + 8);
    for (unsigned char c : s) {
        switch (c) {
            case '"': out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\b': out += "\\b"; break;
            case '\f': out += "\\f"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            default:
                if (c < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned>(c));
                    out += buf;
                } else {
                    out.push_back(static_cast<char>(c));
                }
        }
    }
    return out;
}

std::string json_quote(std::string_view s) {
    return "\"" + json_escape(s) + "\"";
}

std::optional<std::string> json_get_string(std::string_view body, std::string_view key) {
    const auto start = find_json_value_start(body, key);
    if (!start || *start >= body.size() || body[*start] != '"') return std::nullopt;
    std::string out;
    std::size_t i = *start + 1;
    while (i < body.size()) {
        char c = body[i++];
        if (c == '"') return out;
        if (c == '\\') {
            if (i >= body.size()) return std::nullopt;
            char e = body[i++];
            switch (e) {
                case '"': out.push_back('"'); break;
                case '\\': out.push_back('\\'); break;
                case '/': out.push_back('/'); break;
                case 'n': out.push_back('\n'); break;
                case 'r': out.push_back('\r'); break;
                case 't': out.push_back('\t'); break;
                default: out.push_back(e); break;
            }
        } else {
            out.push_back(c);
        }
    }
    return std::nullopt;
}

std::optional<bool> json_get_bool(std::string_view body, std::string_view key) {
    const auto start = find_json_value_start(body, key);
    if (!start) return std::nullopt;
    if (body.substr(*start, 4) == "true") return true;
    if (body.substr(*start, 5) == "false") return false;
    return std::nullopt;
}

std::optional<std::uint64_t> json_get_u64(std::string_view body, std::string_view key) {
    const auto start = find_json_value_start(body, key);
    if (!start || *start >= body.size()) return std::nullopt;
    std::size_t end = *start;
    while (end < body.size() && std::isdigit(static_cast<unsigned char>(body[end]))) ++end;
    if (end == *start) return std::nullopt;
    std::uint64_t val = 0;
    const auto [ptr, ec] = std::from_chars(body.data() + *start, body.data() + end, val);
    if (ec != std::errc{} || ptr != body.data() + end) return std::nullopt;
    return val;
}

HttpResponse HttpResponse::error(int code, std::string_view message) {
    return HttpResponse::json(code, "{\"error\":" + json_quote(message) + "}\n");
}

void AuditLog::record(std::string actor, std::string action, std::string target,
                      std::string detail, bool ok, std::string error) {
    AuditEntry entry{
        .timestamp_ms = now_unix_ms(),
        .actor = std::move(actor),
        .action = std::move(action),
        .target = std::move(target),
        .detail = std::move(detail),
        .ok = ok,
        .error = std::move(error),
    };
    std::ostringstream line;
    line << "{\"audit\":true,\"ts_ms\":" << entry.timestamp_ms
         << ",\"actor\":" << json_quote(entry.actor)
         << ",\"action\":" << json_quote(entry.action)
         << ",\"target\":" << json_quote(entry.target)
         << ",\"detail\":" << json_quote(entry.detail)
         << ",\"ok\":" << (entry.ok ? "true" : "false");
    if (!entry.error.empty()) line << ",\"error\":" << json_quote(entry.error);
    line << "}\n";
    std::fwrite(line.str().data(), 1, line.str().size(), stderr);
    std::fflush(stderr);

    std::lock_guard lock(mu_);
    entries_.push_back(std::move(entry));
    while (entries_.size() > max_entries_) entries_.pop_front();
}

std::string AuditLog::snapshot_json(std::size_t limit) const {
    std::lock_guard lock(mu_);
    if (limit == 0 || limit > entries_.size()) limit = entries_.size();
    std::ostringstream out;
    out << "{\"entries\":[";
    const std::size_t start = entries_.size() - limit;
    bool first = true;
    for (std::size_t i = entries_.size(); i > start; --i) {
        const auto& e = entries_[i - 1];
        if (!first) out << ',';
        first = false;
        out << "{\"ts_ms\":" << e.timestamp_ms
            << ",\"actor\":" << json_quote(e.actor)
            << ",\"action\":" << json_quote(e.action)
            << ",\"target\":" << json_quote(e.target)
            << ",\"detail\":" << json_quote(e.detail)
            << ",\"ok\":" << (e.ok ? "true" : "false");
        if (!e.error.empty()) out << ",\"error\":" << json_quote(e.error);
        out << '}';
    }
    out << "],\"total\":" << entries_.size() << "}\n";
    return out.str();
}

Server::Server(std::string listen_addr, std::string role, std::string node_id, std::string token)
    : listen_addr_(std::move(listen_addr)),
      role_(std::move(role)),
      node_id_(std::move(node_id)),
      token_(std::move(token)),
      started_at_(std::chrono::steady_clock::now()) {
    route("GET", "/healthz", [this](const HttpRequest&) {
        std::ostringstream out;
        out << "{\"status\":\"ok\",\"role\":" << json_quote(role_)
            << ",\"node_id\":" << json_quote(node_id_)
            << ",\"uptime_seconds\":" << uptime_seconds() << "}\n";
        return HttpResponse::json(200, out.str());
    });
    route("GET", "/v1/audit", [this](const HttpRequest& req) {
        std::size_t limit = 100;
        const auto pos = req.query.find("limit=");
        if (pos != std::string::npos) {
            std::size_t val = 0;
            const auto start = pos + 6;
            auto end = req.query.find('&', start);
            if (end == std::string::npos) end = req.query.size();
            const auto [ptr, ec] = std::from_chars(req.query.data() + start, req.query.data() + end, val);
            if (ec == std::errc{} && ptr == req.query.data() + end && val > 0) limit = std::min<std::size_t>(val, 512);
        }
        return HttpResponse::json(200, audit_.snapshot_json(limit));
    });
}

Server::~Server() { stop(); }

void Server::route(std::string method, std::string path, Handler handler) {
    std::lock_guard lock(routes_mu_);
    routes_[{std::move(method), std::move(path)}] = std::move(handler);
}

double Server::uptime_seconds() const {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - started_at_).count();
}

void Server::start() {
    if (listen_addr_.empty()) return;
    const auto colon = listen_addr_.rfind(':');
    if (colon == std::string::npos || colon == 0 || colon + 1 >= listen_addr_.size()) {
        throw std::invalid_argument("invalid --admin-listen address: " + listen_addr_);
    }
    const std::string host = listen_addr_.substr(0, colon);
    const std::string port = listen_addr_.substr(colon + 1);

    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    addrinfo* res = nullptr;
    if (::getaddrinfo(host.c_str(), port.c_str(), &hints, &res) != 0 || !res) {
        throw std::runtime_error("failed to resolve --admin-listen " + listen_addr_);
    }
    int fd = -1;
    for (addrinfo* p = res; p; p = p->ai_next) {
        fd = ::socket(p->ai_family, p->ai_socktype | SOCK_CLOEXEC, p->ai_protocol);
        if (fd < 0) continue;
        int opt = 1;
        ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        if (::bind(fd, p->ai_addr, p->ai_addrlen) == 0 && ::listen(fd, 64) == 0) {
            sockaddr_storage bound{};
            socklen_t len = sizeof(bound);
            if (::getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &len) == 0) {
                char hbuf[NI_MAXHOST]{}, sbuf[NI_MAXSERV]{};
                if (::getnameinfo(reinterpret_cast<sockaddr*>(&bound), len, hbuf, sizeof(hbuf), sbuf, sizeof(sbuf),
                                  NI_NUMERICHOST | NI_NUMERICSERV) == 0) {
                    bound_addr_ = std::string(hbuf) + ":" + std::string(sbuf);
                }
            }
            break;
        }
        ::close(fd);
        fd = -1;
    }
    ::freeaddrinfo(res);
    if (fd < 0) {
        throw std::runtime_error("failed to bind --admin-listen " + listen_addr_);
    }
    listen_fd_ = fd;
    thread_ = std::jthread([this](std::stop_token st) { serve_loop(st); });
}

void Server::stop() {
    if (thread_.joinable()) {
        thread_.request_stop();
        if (listen_fd_ >= 0) {
            ::shutdown(listen_fd_, SHUT_RDWR);
        }
        thread_.join();
    }
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
}

void Server::serve_loop(std::stop_token stop) {
    while (!stop.stop_requested() && listen_fd_ >= 0) {
        pollfd pfd{};
        pfd.fd = listen_fd_;
        pfd.events = POLLIN;
        const int ready = ::poll(&pfd, 1, 200);
        if (ready <= 0) continue;
        if (pfd.revents & (POLLERR | POLLHUP | POLLNVAL)) break;
        sockaddr_storage peer{};
        socklen_t peer_len = sizeof(peer);
        int client_fd = ::accept4(listen_fd_, reinterpret_cast<sockaddr*>(&peer), &peer_len, SOCK_CLOEXEC);
        if (client_fd < 0) continue;
        char host[NI_MAXHOST]{}, serv[NI_MAXSERV]{};
        std::string remote = "unknown";
        if (::getnameinfo(reinterpret_cast<sockaddr*>(&peer), peer_len, host, sizeof(host), serv, sizeof(serv),
                          NI_NUMERICHOST | NI_NUMERICSERV) == 0) {
            remote = std::string(host) + ":" + std::string(serv);
        }
        handle_connection(client_fd, remote);
        ::close(client_fd);
    }
}

bool Server::authorized(const HttpRequest& req) const {
    if (token_.empty() || req.path == "/healthz") return true;
    auto it = req.headers.find("authorization");
    if (it == req.headers.end()) return false;
    return constant_time_equal(it->second, "Bearer " + token_);
}

HttpResponse Server::dispatch(const HttpRequest& req) {
    requests_.fetch_add(1, std::memory_order_relaxed);
    if (!authorized(req)) {
        return HttpResponse::error(401, "unauthorized");
    }
    Handler handler;
    bool path_exists = false;
    {
        std::lock_guard lock(routes_mu_);
        auto it = routes_.find({req.method, req.path});
        if (it != routes_.end()) {
            handler = it->second;
        } else {
            for (const auto& [k, _] : routes_) {
                if (k.second == req.path) {
                    path_exists = true;
                    break;
                }
            }
        }
    }
    if (!handler) {
        return path_exists ? HttpResponse::error(405, "method not allowed")
                           : HttpResponse::error(404, "not found");
    }
    try {
        return handler(req);
    } catch (const std::invalid_argument& e) {
        return HttpResponse::error(400, e.what());
    } catch (const std::exception& e) {
        return HttpResponse::error(500, e.what());
    }
}

void Server::handle_connection(int fd, const std::string& remote) {
    timeval tv{};
    tv.tv_sec = 5;
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    std::string raw;
    raw.reserve(4096);
    char buf[4096];
    std::size_t header_end = std::string::npos;
    constexpr std::size_t max_request_bytes = 1 << 20;
    while (header_end == std::string::npos && raw.size() < max_request_bytes) {
        const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) return;
        raw.append(buf, static_cast<std::size_t>(n));
        header_end = raw.find("\r\n\r\n");
    }
    if (header_end == std::string::npos) {
        send_all(fd, "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        return;
    }

    HttpRequest req;
    req.remote_addr = remote;
    const auto first_line_end = raw.find("\r\n");
    if (first_line_end == std::string::npos) return;
    {
        std::istringstream ls(raw.substr(0, first_line_end));
        std::string target;
        ls >> req.method >> target;
        const auto q = target.find('?');
        if (q != std::string::npos) {
            req.path = target.substr(0, q);
            req.query = target.substr(q + 1);
        } else {
            req.path = target;
        }
    }
    std::size_t content_length = 0;
    std::size_t pos = first_line_end + 2;
    while (pos < header_end) {
        auto next = raw.find("\r\n", pos);
        if (next == std::string::npos || next > header_end) next = header_end;
        const auto colon = raw.find(':', pos);
        if (colon != std::string::npos && colon < next) {
            auto k = to_lower(trim(std::string_view(raw).substr(pos, colon - pos)));
            auto v = trim(std::string_view(raw).substr(colon + 1, next - colon - 1));
            if (k == "content-length") {
                std::from_chars(v.data(), v.data() + v.size(), content_length);
            }
            req.headers[std::move(k)] = std::move(v);
        }
        pos = next + 2;
    }
    if (content_length > max_request_bytes) {
        send_all(fd, "HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        return;
    }
    const std::size_t body_start = header_end + 4;
    while (raw.size() - body_start < content_length) {
        const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) return;
        raw.append(buf, static_cast<std::size_t>(n));
    }
    req.body = raw.substr(body_start, content_length);

    HttpResponse resp = dispatch(req);
    std::ostringstream wire;
    wire << "HTTP/1.1 " << resp.status << ' ' << status_text(resp.status) << "\r\n"
         << "Content-Type: " << resp.content_type << "\r\n"
         << "Content-Length: " << resp.body.size() << "\r\n"
         << "Connection: close\r\n\r\n"
         << resp.body;
    send_all(fd, wire.str());
}

} // namespace chunkstore::admin
