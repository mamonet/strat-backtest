// consumer/src/main.cpp
//
// Consumer entrypoint. Owns process lifecycle only: config, signals, the health
// thread, and the shutdown ordering. All Kafka work is in consume.cpp so bench/
// and tests/ can link the loop without linking a main().

#include "config.h"
#include "health.h"
#include "lag.h"

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <string>
#include <thread>

#include <unistd.h>

namespace dlp {

// consume.cpp: subscribes, polls, dispatches, commits after processing, and
// drains + commits synchronously before returning. Returns the process exit code.
int run_consume_loop(const Config& cfg, const std::atomic<bool>& running);

namespace {

// Namespace scope and never destroyed: the health thread is detached below and
// still reads this while main unwinds. A function-local would be a use-after-free
// on the way out.
std::atomic<bool> g_running{true};

// Handler runs on the signal stack. Storing to an atomic is the only thing that
// is safe here; no logging, no allocation, no rdkafka calls.
void on_signal(int) {
    if (!g_running.exchange(false)) {
        // Second signal while already draining: the operator wants out now.
        _exit(130);
    }
}

int env_int(const char* name, int fallback) {
    const char* v = std::getenv(name);
    if (v == nullptr || *v == '\0') return fallback;
    const int n = std::atoi(v);
    return n > 0 ? n : fallback;
}

}  // namespace
}  // namespace dlp

int main(int argc, char** argv) {
    dlp::Config cfg;
    try {
        cfg = dlp::load_config(argc, argv);
        cfg.validate_consumer();
    } catch (const std::exception& e) {
        std::cerr << "config: " << e.what() << "\n";
        return 2;  // config is wrong; restarting will not fix it
    }
    std::cerr << "starting consumer " << cfg.describe() << "\n";

    // A probe hanging up mid-write must not kill the process.
    std::signal(SIGPIPE, SIG_IGN);
    std::signal(SIGINT, dlp::on_signal);
    std::signal(SIGTERM, dlp::on_signal);  // what the kubelet actually sends

    // Health first, before the consumer exists. Readiness reports false until
    // partitions are assigned, so an early probe gets an honest 503 rather than a
    // connection refused that looks like a crash.
    const int health_port = dlp::env_int("HEALTH_PORT", 8080);
    std::thread health([health_port] { dlp::run_health_server(health_port, dlp::g_running); });
    std::cerr << "health listening on :" << health_port << "\n";

    int rc = 1;
    try {
        rc = dlp::run_consume_loop(cfg, dlp::g_running);
    } catch (const std::exception& e) {
        std::cerr << "fatal: " << e.what() << "\n";
        dlp::g_running.store(false, std::memory_order_relaxed);
        rc = 1;
    }

    // run_consume_loop has already drained in-flight work, committed
    // synchronously, and left the group. Readiness went false at the top of that
    // drain, which is what pulls the pod from Service endpoints before it stops
    // fetching.
    dlp::begin_shutdown();

    // Detached, not joined: the server sits in accept() with no wakeup, so
    // joining would block until some probe happens to connect. Keeping it live
    // through exit means the drain window still answers 503 instead of refusing
    // connections, which reads as a crash in the events feed.
    health.detach();

    const dlp::MetricsSnapshot s = dlp::last_snapshot();
    std::cerr << "exiting rc=" << rc << " processed=" << s.processed_total
              << " lag_total=" << s.total_lag << "\n";
    return rc;
}
