// consumer/src/forward.cpp
//
// Downstream write, idempotent.
//
// This is where at-least-once becomes effectively-once. The consumer commits after
// processing, so a crash, a rebalance, or a retried batch replays records that were
// already written. The first cut appended rows, so every replay double-counted.
//
// Fix: every row carries an idempotency key derived from the record's identity, and
// the sink upserts on it. Replaying a row overwrites it with itself, which is a
// no-op. Concretely:
//
//   idempotency key = topic:partition:offset
//
// Not a hash of the content, and not a UUID generated here. Partition and offset
// are the record's permanent address in the log: the same record replayed is the
// same coordinates, and two different records can never collide. A content hash
// would collapse two genuinely identical log lines into one row, which is wrong;
// a fresh UUID per attempt would defeat the whole mechanism.
//
// The sink contract this depends on:
//   - INSERT ... ON CONFLICT (idem_key) DO UPDATE, or the sink's equivalent upsert
//   - the write is committed atomically per batch
//   - a retried batch with the same keys is accepted, not rejected as a conflict
//
// Anything that is not expressible as an upsert (counters, "append to a list")
// cannot be made replay-safe this way and has to be derived from the upserted rows
// downstream, not incremented here. That is why the aggregates in process.cpp are
// per-worker state and are not written through this path.

#include <chrono>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace dlp {

// dedup.cpp
bool seen_before(std::string_view idem_key);
void mark_seen(std::string_view idem_key);

struct EnrichedView;

struct SinkRow {
    std::string idem_key;  // topic:partition:offset, primary key at the sink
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
constexpr int kMaxAttempts = 4;

std::mutex g_mu;
std::vector<SinkRow> g_buffer;
std::chrono::steady_clock::time_point g_last_flush = std::chrono::steady_clock::now();
uint64_t g_written = 0;
uint64_t g_failed = 0;
uint64_t g_suppressed = 0;

bool sink_upsert(const std::string& body);  // transport, seam for tests

void append_escaped(std::string& out, std::string_view s) {
    for (char c : s) {
        if (c == '"' || c == '\\') out += '\\';
        if (static_cast<unsigned char>(c) < 0x20) {
            out += ' ';
            continue;
        }
        out += c;
    }
}

// NDJSON. idem_key first so the sink's conflict target is obvious in a capture.
std::string encode(const std::vector<SinkRow>& rows) {
    std::string body;
    body.reserve(rows.size() * 192);
    for (const auto& r : rows) {
        body += "{\"idem_key\":\"";
        append_escaped(body, r.idem_key);
        body += "\",\"key\":\"";
        append_escaped(body, r.key);
        body += "\",\"service\":\"";
        append_escaped(body, r.service);
        body += "\",\"level\":\"";
        append_escaped(body, r.level);
        body += "\",\"ts\":";
        body += std::to_string(r.timestamp);
        body += ",\"latency_ms\":";
        body += std::to_string(r.latency_ms);
        body += ",\"partition\":";
        body += std::to_string(r.partition);
        body += ",\"offset\":";
        body += std::to_string(r.offset);
        body += ",\"msg\":\"";
        append_escaped(body, r.message);
        body += "\"}\n";
    }
    return body;
}

// Caller holds g_mu. Retries in place: because the write is an upsert, a retry
// after an ambiguous failure (timeout, connection reset, where the batch may or
// may not have landed) is safe. Without idempotency this retry would be the single
// biggest source of duplicates in the pipeline.
void flush_locked() {
    if (g_buffer.empty()) return;

    std::string body = encode(g_buffer);
    bool ok = false;
    for (int attempt = 1; attempt <= kMaxAttempts && !ok; ++attempt) {
        ok = sink_upsert(body);
        if (!ok && attempt < kMaxAttempts) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50 * attempt));
        }
    }

    if (ok) {
        g_written += g_buffer.size();
        for (const auto& r : g_buffer) mark_seen(r.idem_key);
    } else {
        // Do not clear on failure without surfacing it. These offsets must not be
        // committed; note_processed is only called after forward succeeds.
        g_failed += g_buffer.size();
        std::cerr << "sink upsert failed after " << kMaxAttempts << " attempts, "
                  << g_buffer.size() << " rows\n";
    }

    g_buffer.clear();
    g_last_flush = std::chrono::steady_clock::now();
}

}  // namespace

std::string make_idem_key(std::string_view topic, int32_t partition, int64_t offset) {
    std::string k;
    k.reserve(topic.size() + 24);
    k.append(topic);
    k += ':';
    k += std::to_string(partition);
    k += ':';
    k += std::to_string(offset);
    return k;
}

void forward_row(SinkRow row) {
    // Cheap local suppression before the network. Bounded, so it catches the recent
    // replay window (a rebalance, a restart) and nothing older. It is an
    // optimization: correctness still rests on the sink-side upsert, because this
    // set is empty after a process restart.
    if (seen_before(row.idem_key)) {
        std::lock_guard<std::mutex> lk(g_mu);
        ++g_suppressed;
        return;
    }

    std::lock_guard<std::mutex> lk(g_mu);
    g_buffer.push_back(std::move(row));

    auto age = std::chrono::steady_clock::now() - g_last_flush;
    if (g_buffer.size() >= kFlushRows || age >= kFlushAge) {
        flush_locked();
    }
}

// Must run before any commit. Offsets for rows still sitting in this buffer are not
// durable anywhere, so committing them would lose the rows on a crash.
void flush_forward() {
    std::lock_guard<std::mutex> lk(g_mu);
    flush_locked();
}

uint64_t forward_written() { return g_written; }
uint64_t forward_failed() { return g_failed; }
uint64_t forward_suppressed() { return g_suppressed; }

}  // namespace dlp
