#include "common/admin_http.hpp"

#include <arpa/inet.h>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

#define REQUIRE(cond)                                                                              \
    do {                                                                                           \
        if (!(cond)) {                                                                             \
            std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ << ": " << #cond << "\n";          \
            std::abort();                                                                          \
        }                                                                                          \
    } while (0)

namespace {

std::string raw_http(const std::string& addr, const std::string& req) {
    auto colon = addr.rfind(':');
    REQUIRE(colon != std::string::npos);
    std::string host = addr.substr(0, colon);
    int port = std::stoi(addr.substr(colon + 1));

    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    REQUIRE(fd >= 0);
    sockaddr_in sin{};
    sin.sin_family = AF_INET;
    sin.sin_port = htons(static_cast<uint16_t>(port));
    REQUIRE(::inet_pton(AF_INET, host.c_str(), &sin.sin_addr) == 1);
    REQUIRE(::connect(fd, reinterpret_cast<sockaddr*>(&sin), sizeof(sin)) == 0);

    std::size_t sent = 0;
    while (sent < req.size()) {
        ssize_t n = ::send(fd, req.data() + sent, req.size() - sent, MSG_NOSIGNAL);
        REQUIRE(n > 0);
        sent += static_cast<std::size_t>(n);
    }

    std::string resp;
    char buf[2048];
    for (;;) {
        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) break;
        resp.append(buf, static_cast<std::size_t>(n));
    }
    ::close(fd);
    return resp;
}

} // namespace

int main() {
    using namespace chunkstore::admin;

    // 1) JSON helpers unit assertions
    REQUIRE(json_get_string(R"({"server_id":"s0","n":1})", "server_id") == "s0");
    REQUIRE(json_get_bool(R"({"paused":true})", "paused") == true);
    REQUIRE(json_get_u64(R"({"bytes_per_second":1048576})", "bytes_per_second") == 1048576ULL);
    REQUIRE(!json_get_u64(R"({"bytes_per_second":"bad"})", "bytes_per_second").has_value());

    // 2) Live Admin HTTP server auth, routing, audit, and concurrency test
    Server srv("127.0.0.1:0", "fmaster", "master-test", "unit-admin-secret");
    srv.route("GET", "/v1/ping", [](const HttpRequest&) {
        return HttpResponse::json(200, R"({"pong":true})");
    });
    srv.route("POST", "/v1/echo", [&srv](const HttpRequest& req) {
        auto id = json_get_string(req.body, "id");
        if (!id) {
            return HttpResponse::error(400, "missing id");
        }
        srv.audit().record("tester", "echo", *id, req.body, true);
        return HttpResponse::json(200, R"({"id":)" + json_quote(*id) + "}");
    });
    srv.start();
    const std::string addr = srv.bound_address();
    REQUIRE(!addr.empty());

    // /healthz allowed without token
    auto hz = raw_http(addr, "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    REQUIRE(hz.find("200 OK") != std::string::npos);

    // Protected route rejects missing/wrong token with 401
    auto unauth = raw_http(addr, "GET /v1/ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    REQUIRE(unauth.find("401") != std::string::npos);

    // Valid Bearer token succeeds
    auto ok = raw_http(addr,
        "GET /v1/ping HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer unit-admin-secret\r\nConnection: close\r\n\r\n");
    REQUIRE(ok.find("200 OK") != std::string::npos);
    REQUIRE(ok.find(R"({"pong":true})") != std::string::npos);

    // Invalid POST body returns 400
    std::string bad_body = R"({"wrong":1})";
    auto bad = raw_http(addr,
        "POST /v1/echo HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer unit-admin-secret\r\n"
        "Content-Length: " + std::to_string(bad_body.size()) + "\r\nConnection: close\r\n\r\n" + bad_body);
    REQUIRE(bad.find("400") != std::string::npos);

    // Concurrent valid POST requests + audit verification
    std::vector<std::thread> workers;
    for (int i = 0; i < 8; ++i) {
        workers.emplace_back([&, i]() {
            std::string body = R"({"id":"w)" + std::to_string(i) + R"("})";
            auto r = raw_http(addr,
                "POST /v1/echo HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer unit-admin-secret\r\n"
                "Content-Length: " + std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n" + body);
            REQUIRE(r.find("200 OK") != std::string::npos);
        });
    }
    for (auto& th : workers) th.join();

    auto audit_resp = raw_http(addr,
        "GET /v1/audit HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer unit-admin-secret\r\nConnection: close\r\n\r\n");
    REQUIRE(audit_resp.find("200 OK") != std::string::npos);
    REQUIRE(audit_resp.find("\"action\":\"echo\"") != std::string::npos);

    srv.stop();
    std::cout << "admin_http_test PASSED\n";
    return 0;
}
