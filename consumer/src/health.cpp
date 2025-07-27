// consumer/src/health.cpp
#include "health.h"

#include "lag.h"

#include <atomic>
#include <chrono>
#include <cstring>
#include <string>

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

namespace dlp {
namespace {

std::atomic<bool> g_broker_connected{false};
std::atomic<int> g_assigned_count{0};
std::atomic<bool> g_shutting_down{false};
std::atomic<int64_t> g_last_poll_ms{0};

int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

// Liveness is deliberately dumber than readiness: it only asks "is the poll loop
// still turning". Anything broker-shaped in here would restart the pod during a
// broker outage, which turns a recoverable outage into a crashloop across every
// replica at once.
constexpr int64_t kPollStallMs = 60'000;

}  // namespace

void set_broker_connected(bool v) { g_broker_connected.store(v, std::memory_order_relaxed); }
void set_assigned_partitions(int n) { g_assigned_count.store(n, std::memory_order_relaxed); }
void mark_poll() { g_last_poll_ms.store(now_ms(), std::memory_order_relaxed); }
void begin_shutdown() { g_shutting_down.store(true, std::memory_order_relaxed); }

// Readiness must respect group membership, not just the TCP connection.
//
// A consumer that is connected but holds zero partitions is doing no work. If it
// reported ready, three things break:
//   - a rolling update sees the new pod as ready and kills the next old pod while
//     the group is still rebalancing, so the churn compounds and the group never
//     settles.
//   - HPA/scale-out looks healthy while lag climbs, because every replica claims
//     ready and none of them own a partition.
//   - during a rebalance every member briefly has an empty assignment. Reporting
//     ready through that window hides the one moment when in-flight work is being
//     handed over.
// So: connected AND at least one partition assigned. Draining flips it false
// first, which pulls the pod out of rotation before the group leave.
bool is_ready() {
    if (g_shutting_down.load(std::memory_order_relaxed)) return false;
    if (!g_broker_connected.load(std::memory_order_relaxed)) return false;
    return g_assigned_count.load(std::memory_order_relaxed) > 0;
}

// Live as long as the poll loop ticked recently. A wedged thread gets restarted;
// a broker blip does not.
bool is_live() {
    const int64_t last = g_last_poll_ms.load(std::memory_order_relaxed);
    if (last == 0) return true;  // startup, before the first poll
    return (now_ms() - last) < kPollStallMs;
}

namespace {

struct Response {
    int code;
    const char* status;
    std::string body;
    const char* ctype;
};

Response route(const std::string& path) {
    if (path.rfind("/readyz", 0) == 0) {
        return is_ready() ? Response{200, "OK", "ready\n", "text/plain"}
                          : Response{503, "Service Unavailable", "not ready\n", "text/plain"};
    }
    if (path.rfind("/livez", 0) == 0) {
        return is_live() ? Response{200, "OK", "live\n", "text/plain"}
                         : Response{503, "Service Unavailable", "stalled\n", "text/plain"};
    }
    if (path.rfind("/metrics", 0) == 0) {
        return Response{200, "OK", render_prometheus(last_snapshot()),
                        "text/plain; version=0.0.4"};
    }
    return Response{404, "Not Found", "not found\n", "text/plain"};
}

void serve_one(int fd) {
    char buf[1024];
    const ssize_t n = ::recv(fd, buf, sizeof(buf) - 1, 0);
    if (n <= 0) return;
    buf[n] = '\0';

    // Minimal parse: "GET <path> HTTP/1.1". Probes and the scraper are the only
    // callers; this port is not exposed outside the pod network.
    std::string path = "/";
    const char* sp = std::strchr(buf, ' ');
    if (sp != nullptr) {
        const char* end = std::strchr(sp + 1, ' ');
        if (end != nullptr) path.assign(sp + 1, end);
    }

    const Response r = route(path);
    std::string out = "HTTP/1.1 " + std::to_string(r.code) + " " + r.status + "\r\n";
    out += "Content-Type: " + std::string(r.ctype) + "\r\n";
    out += "Content-Length: " + std::to_string(r.body.size()) + "\r\n";
    out += "Connection: close\r\n\r\n";
    out += r.body;
    ::send(fd, out.data(), out.size(), 0);
}

}  // namespace

// Own thread so a blocked hot path cannot also block the probes. If probes died
// with the worker threads, kubelet would restart on the liveness timeout with no
// signal about what actually stalled.
void run_health_server(int port, const std::atomic<bool>& running) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return;

    int one = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(static_cast<uint16_t>(port));

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
        ::listen(fd, 16) != 0) {
        ::close(fd);
        return;
    }

    while (running.load(std::memory_order_relaxed)) {
        const int cfd = ::accept(fd, nullptr, nullptr);
        if (cfd < 0) continue;
        serve_one(cfd);
        ::close(cfd);
    }
    ::close(fd);
}

}  // namespace dlp
