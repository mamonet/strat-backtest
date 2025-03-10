// consumer/src/process.cpp
//
// Per-record processing: parse the payload, enrich with derived fields, fold into
// per-key aggregates, hand the result downstream.
//
// Payload is a logfmt-ish line: `level=info svc=api latency_ms=12 msg="..."`.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "record.h"

namespace dlp {

// forward.cpp
struct Enriched;
void forward(const Enriched& e);

struct Enriched {
    std::string key;
    std::string service;
    std::string level;
    int64_t timestamp = 0;
    int64_t latency_ms = 0;
    std::string message;
    int32_t partition = 0;
    int64_t offset = 0;
};

struct Aggregate {
    uint64_t count = 0;
    uint64_t errors = 0;
    uint64_t latency_sum = 0;
    int64_t last_seen = 0;
};

namespace {

std::mutex g_agg_mu;
std::map<std::string, Aggregate> g_aggregates;
std::atomic<uint64_t> g_inflight{0};
std::atomic<uint64_t> g_parse_failures{0};

// Splits `a=b c=d` into pairs. Quoted values may contain spaces.
std::vector<std::pair<std::string, std::string>> parse_fields(const std::string& payload) {
    std::vector<std::pair<std::string, std::string>> fields;
    size_t i = 0;
    while (i < payload.size()) {
        while (i < payload.size() && payload[i] == ' ') ++i;
        size_t eq = payload.find('=', i);
        if (eq == std::string::npos) break;

        std::string name = payload.substr(i, eq - i);
        size_t vs = eq + 1;
        std::string value;

        if (vs < payload.size() && payload[vs] == '"') {
            size_t close = payload.find('"', vs + 1);
            if (close == std::string::npos) break;
            value = payload.substr(vs + 1, close - vs - 1);
            i = close + 1;
        } else {
            size_t end = payload.find(' ', vs);
            if (end == std::string::npos) end = payload.size();
            value = payload.substr(vs, end - vs);
            i = end;
        }
        fields.emplace_back(std::move(name), std::move(value));
    }
    return fields;
}

std::string field_or(const std::vector<std::pair<std::string, std::string>>& fields,
                     const std::string& name, const std::string& fallback) {
    for (const auto& f : fields) {
        if (f.first == name) return f.second;
    }
    return fallback;
}

void update_aggregate(const Enriched& e) {
    std::lock_guard<std::mutex> lk(g_agg_mu);
    Aggregate& a = g_aggregates[e.key];
    ++a.count;
    if (e.level == "error" || e.level == "fatal") ++a.errors;
    a.latency_sum += static_cast<uint64_t>(e.latency_ms);
    a.last_seen = e.timestamp;
}

}  // namespace

void process_record(const Record& rec, int32_t partition, int64_t offset) {
    g_inflight.fetch_add(1, std::memory_order_acq_rel);

    auto fields = parse_fields(rec.payload);
    if (fields.empty()) {
        g_parse_failures.fetch_add(1, std::memory_order_relaxed);
        g_inflight.fetch_sub(1, std::memory_order_acq_rel);
        return;
    }

    Enriched e;
    e.key = rec.key;
    e.timestamp = rec.timestamp;
    e.partition = partition;
    e.offset = offset;
    e.service = field_or(fields, "svc", "unknown");
    e.level = field_or(fields, "level", "info");
    e.message = field_or(fields, "msg", "");
    e.latency_ms = std::atoll(field_or(fields, "latency_ms", "0").c_str());

    // Producer-side origin header wins over the payload if present.
    std::string_view src = header(rec, "source");
    if (!src.empty()) e.service = std::string(src);

    update_aggregate(e);
    forward(e);

    g_inflight.fetch_sub(1, std::memory_order_acq_rel);
}

// Called on shutdown before close().
void drain_inflight() {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (g_inflight.load(std::memory_order_acquire) > 0) {
        if (std::chrono::steady_clock::now() >= deadline) {
            std::cerr << "drain: " << g_inflight.load(std::memory_order_acquire)
                      << " records still in flight\n";
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

}  // namespace dlp
