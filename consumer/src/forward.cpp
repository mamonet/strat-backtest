// consumer/src/forward.cpp
//
// Downstream write. Takes an enriched record and pushes it to the sink (an HTTP
// ingest endpoint, batched).
//
// Writes are buffered and flushed on size or age so we are not doing one request
// per record.

#include <chrono>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>
#include <vector>

namespace dlp {

struct EnrichedView;  // process.cpp

struct SinkRow {
    std::string key;
    std::string service;
    std::string level;
    std::string message;
    int64_t timestamp = 0;
    int64_t latency_ms = 0;
    int64_t offset = 0;
    int32_t partition = 0;
};

namespace {

constexpr size_t kFlushRows = 500;
constexpr std::chrono::milliseconds kFlushAge{200};

std::mutex g_mu;
std::vector<SinkRow> g_buffer;
std::chrono::steady_clock::time_point g_last_flush = std::chrono::steady_clock::now();
uint64_t g_written = 0;
uint64_t g_failed = 0;

// Serializes the buffer as newline-delimited JSON and POSTs it. The transport is
// behind sink_post so tests can swap it.
bool sink_post(const std::string& body);

std::string encode(const std::vector<SinkRow>& rows) {
    std::string body;
    body.reserve(rows.size() * 160);
    for (const auto& r : rows) {
        body += "{\"key\":\"";
        body += r.key;
        body += "\",\"service\":\"";
        body += r.service;
        body += "\",\"level\":\"";
        body += r.level;
        body += "\",\"ts\":";
        body += std::to_string(r.timestamp);
        body += ",\"latency_ms\":";
        body += std::to_string(r.latency_ms);
        body += ",\"msg\":\"";
        body += r.message;
        body += "\"}\n";
    }
    return body;
}

// Caller holds g_mu.
void flush_locked() {
    if (g_buffer.empty()) return;

    std::string body = encode(g_buffer);
    if (sink_post(body)) {
        g_written += g_buffer.size();
    } else {
        g_failed += g_buffer.size();
        std::cerr << "sink write failed for " << g_buffer.size() << " rows\n";
    }

    g_buffer.clear();
    g_last_flush = std::chrono::steady_clock::now();
}

}  // namespace

void forward(const EnrichedView& e);  // defined in the translation unit that sees the type

void forward_row(SinkRow row) {
    std::lock_guard<std::mutex> lk(g_mu);
    g_buffer.push_back(std::move(row));

    auto age = std::chrono::steady_clock::now() - g_last_flush;
    if (g_buffer.size() >= kFlushRows || age >= kFlushAge) {
        flush_locked();
    }
}

// Called before a commit: nothing may be committed while rows are still buffered
// here, or a crash would lose them after their offsets were marked done.
void flush_forward() {
    std::lock_guard<std::mutex> lk(g_mu);
    flush_locked();
}

uint64_t forward_written() { return g_written; }
uint64_t forward_failed() { return g_failed; }

}  // namespace dlp
