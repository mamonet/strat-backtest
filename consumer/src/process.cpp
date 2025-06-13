// consumer/src/process.cpp
//
// Per-record processing: parse, enrich, aggregate, forward.
//
// This is the hot path. At target throughput it runs several hundred thousand times
// a second per pod, so anything allocated per record shows up directly as CPU and
// as allocator contention across worker threads.
//
// What the first cut did per record, and what replaced it:
//   - built a vector<pair<string,string>> of fields: two allocations per field,
//     plus the vector. Now parsed into string_view over the payload buffer and
//     looked up in place; the parser touches the input once and copies nothing.
//   - substr() for every name and value. string_view slices instead.
//   - a std::map<string, Aggregate> keyed by a fresh std::string, which allocates
//     on every lookup even for an existing key. Now an unordered_map with
//     heterogeneous lookup, so a string_view probe does not construct a string.
//   - a global mutex around the aggregate map. Now thread_local per worker: the
//     partition owner is the only writer for its keys (worker_pool.cpp), so the
//     lock was pure contention with no correctness value.
//   - a fresh Enriched (six strings) per record. Now a thread_local scratch object
//     with buffers reused across records; capacity settles after warmup and the
//     steady state allocates nothing.
//
// Rule for anything added here: no allocation on the steady-state path. Take
// string_view, reuse buffers, keep per-thread state thread_local.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "record.h"

namespace dlp {

// Views into the record buffer. Valid only for the duration of one process_record
// call; forward.cpp copies what it needs to keep.
struct EnrichedView {
    std::string_view key;
    std::string_view service;
    std::string_view level;
    std::string_view message;
    int64_t timestamp = 0;
    int64_t latency_ms = 0;
    int32_t partition = 0;
    int64_t offset = 0;
};

void forward(const EnrichedView& e);

struct Aggregate {
    uint64_t count = 0;
    uint64_t errors = 0;
    uint64_t latency_sum = 0;
    int64_t last_seen = 0;
};

namespace {

std::atomic<uint64_t> g_inflight{0};
std::atomic<uint64_t> g_parse_failures{0};

// Transparent hash so an unordered_map<string, V> can be probed with a string_view
// without materializing a string. Requires the is_transparent tags on both.
struct SvHash {
    using is_transparent = void;
    size_t operator()(std::string_view s) const noexcept {
        return std::hash<std::string_view>{}(s);
    }
};
struct SvEq {
    using is_transparent = void;
    bool operator()(std::string_view a, std::string_view b) const noexcept { return a == b; }
};

using AggregateMap = std::unordered_map<std::string, Aggregate, SvHash, SvEq>;

// Fixed-capacity field table. Records have a handful of fields; a static array
// removes the vector and its growth. Overflow fields are dropped, which is fine
// for a log line and is counted below.
constexpr size_t kMaxFields = 24;

struct Field {
    std::string_view name;
    std::string_view value;
};

// One scratch block per worker thread. No sharing, no locking, no false sharing:
// thread_local storage is per-thread by construction.
struct Scratch {
    Field fields[kMaxFields];
    size_t field_count = 0;
    AggregateMap aggregates;
    uint64_t dropped_fields = 0;

    Scratch() { aggregates.reserve(4096); }  // avoid rehash storms during warmup
};

thread_local Scratch t_scratch;

// Single pass, no allocation. Splits `a=b c="d e"` into views over payload.
void parse_fields(std::string_view payload, Scratch& s) {
    s.field_count = 0;
    size_t i = 0;
    const size_t n = payload.size();

    while (i < n) {
        while (i < n && payload[i] == ' ') ++i;
        if (i >= n) break;

        size_t eq = payload.find('=', i);
        if (eq == std::string_view::npos) break;

        std::string_view name = payload.substr(i, eq - i);
        size_t vs = eq + 1;
        std::string_view value;

        if (vs < n && payload[vs] == '"') {
            size_t close = payload.find('"', vs + 1);
            if (close == std::string_view::npos) break;
            value = payload.substr(vs + 1, close - vs - 1);
            i = close + 1;
        } else {
            size_t end = payload.find(' ', vs);
            if (end == std::string_view::npos) end = n;
            value = payload.substr(vs, end - vs);
            i = end;
        }

        if (s.field_count < kMaxFields) {
            s.fields[s.field_count++] = Field{name, value};
        } else {
            ++s.dropped_fields;
        }
    }
}

// Linear scan. Faster than a map for this cardinality: the whole table fits in a
// cache line or two and there is no hashing.
std::string_view field_or(const Scratch& s, std::string_view name, std::string_view fallback) {
    for (size_t i = 0; i < s.field_count; ++i) {
        if (s.fields[i].name == name) return s.fields[i].value;
    }
    return fallback;
}

// strtoll on a non-terminated view without copying it out.
int64_t to_int(std::string_view v) {
    int64_t out = 0;
    bool neg = false;
    size_t i = 0;
    if (i < v.size() && (v[i] == '-' || v[i] == '+')) {
        neg = v[i] == '-';
        ++i;
    }
    for (; i < v.size(); ++i) {
        unsigned char c = static_cast<unsigned char>(v[i]);
        if (c < '0' || c > '9') break;
        out = out * 10 + (c - '0');
    }
    return neg ? -out : out;
}

void update_aggregate(Scratch& s, const EnrichedView& e) {
    // Heterogeneous find: no string constructed on the hit path, which is nearly
    // every record once the key set is warm.
    auto it = s.aggregates.find(e.key);
    if (it == s.aggregates.end()) {
        it = s.aggregates.emplace(std::string(e.key), Aggregate{}).first;  // miss only
    }
    Aggregate& a = it->second;
    ++a.count;
    if (e.level == "error" || e.level == "fatal") ++a.errors;
    a.latency_sum += static_cast<uint64_t>(e.latency_ms);
    a.last_seen = e.timestamp;
}

}  // namespace

// rec is owned by the caller and outlives this call, so views into rec.payload and
// rec.key are safe for its duration.
void process_record(const Record& rec, int32_t partition, int64_t offset) {
    g_inflight.fetch_add(1, std::memory_order_relaxed);
    Scratch& s = t_scratch;

    parse_fields(rec.payload, s);
    if (s.field_count == 0) {
        g_parse_failures.fetch_add(1, std::memory_order_relaxed);
        g_inflight.fetch_sub(1, std::memory_order_release);
        return;
    }

    EnrichedView e;
    e.key = rec.key;
    e.timestamp = rec.timestamp;
    e.partition = partition;
    e.offset = offset;
    e.service = field_or(s, "svc", "unknown");
    e.level = field_or(s, "level", "info");
    e.message = field_or(s, "msg", {});
    e.latency_ms = to_int(field_or(s, "latency_ms", "0"));

    std::string_view src = header(rec, "source");
    if (!src.empty()) e.service = src;

    update_aggregate(s, e);
    forward(e);

    g_inflight.fetch_sub(1, std::memory_order_release);
}

void drain_inflight() {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (g_inflight.load(std::memory_order_acquire) > 0) {
        if (std::chrono::steady_clock::now() >= deadline) {
            std::cerr << "drain: " << g_inflight.load(std::memory_order_acquire)
                      << " records still in flight\n";
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

uint64_t parse_failures() { return g_parse_failures.load(std::memory_order_relaxed); }

}  // namespace dlp
