// consumer/src/batch.cpp
//
// Batching for fetch and commit, sized against a latency target rather than a fixed
// record count.
//
// Two knobs pull in opposite directions:
//   bigger batches  -> fewer broker round trips, fewer commits, higher throughput
//   smaller batches -> lower end-to-end latency, less replay after a crash
//
// A fixed batch size picks one and is wrong whenever traffic changes: at 10x the
// rate a 500-record batch fills in 5ms and wastes the round trip; at 1/10th it takes
// 5 seconds and blows the latency budget. So the batch closes on whichever comes
// first, size or age, and the size target is re-derived from observed throughput to
// land near the configured latency budget.
//
// Commit batching is bounded separately: a longer commit interval only costs more
// replay on a crash, never loss (offsets are committed after processing), but replay
// is not free downstream, so it is capped.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <mutex>

namespace dlp {

namespace {

using Clock = std::chrono::steady_clock;
using Ms = std::chrono::milliseconds;

struct Limits {
    // Wall-clock budget from "record polled" to "record forwarded". The batch never
    // waits longer than this to fill.
    Ms latency_target{200};
    // Floor and ceiling on the derived size. The floor keeps per-record overhead
    // from dominating at low rates; the ceiling bounds memory and replay volume.
    size_t min_records = 32;
    size_t max_records = 5000;
    // Independent cap on commit frequency: how much replay we accept on a crash.
    Ms max_commit_interval{5000};
    Ms min_commit_interval{200};
};

Limits g_limits;

std::mutex g_mu;
size_t g_target_size = 256;
Clock::time_point g_batch_opened = Clock::now();
size_t g_batch_count = 0;
Clock::time_point g_last_commit = Clock::now();

// Smoothed records/sec. EWMA so a burst does not swing the target; alpha is low
// because we want the size to track sustained rate, not spikes.
double g_rate_ewma = 0.0;
constexpr double kAlpha = 0.15;

size_t clamp_size(double v) {
    if (v < static_cast<double>(g_limits.min_records)) return g_limits.min_records;
    if (v > static_cast<double>(g_limits.max_records)) return g_limits.max_records;
    return static_cast<size_t>(v);
}

// records that fit in the latency budget at the current rate.
void recompute_target_locked(size_t closed_count, Ms elapsed) {
    if (elapsed.count() <= 0) return;
    double rate = static_cast<double>(closed_count) * 1000.0 / static_cast<double>(elapsed.count());
    g_rate_ewma = (g_rate_ewma == 0.0) ? rate : (kAlpha * rate + (1.0 - kAlpha) * g_rate_ewma);

    // Aim to fill in half the budget, leaving the other half for processing and the
    // downstream write. Filling the whole budget would put every record at the limit.
    double want = g_rate_ewma * (static_cast<double>(g_limits.latency_target.count()) / 2000.0);
    g_target_size = clamp_size(want);
}

}  // namespace

void batch_configure(int latency_target_ms, int max_commit_interval_ms) {
    std::lock_guard<std::mutex> lk(g_mu);
    if (latency_target_ms > 0) g_limits.latency_target = Ms(latency_target_ms);
    if (max_commit_interval_ms > 0) g_limits.max_commit_interval = Ms(max_commit_interval_ms);
    g_target_size = clamp_size(static_cast<double>(g_target_size));
}

void batch_configure_from_env() {
    const char* lat = std::getenv("DLP_LATENCY_TARGET_MS");
    const char* ci = std::getenv("DLP_COMMIT_INTERVAL_MS");
    batch_configure(lat ? std::atoi(lat) : 0, ci ? std::atoi(ci) : 0);
}

// Called once per record accepted from the poll loop.
void batch_record_added() {
    std::lock_guard<std::mutex> lk(g_mu);
    if (g_batch_count == 0) g_batch_opened = Clock::now();
    ++g_batch_count;
}

// True when the current batch should be closed and flushed downstream.
// Size OR age, never size alone: a quiet partition must still flush.
bool batch_should_flush() {
    std::lock_guard<std::mutex> lk(g_mu);
    if (g_batch_count == 0) return false;
    if (g_batch_count >= g_target_size) return true;
    auto age = std::chrono::duration_cast<Ms>(Clock::now() - g_batch_opened);
    return age >= g_limits.latency_target;
}

// Called after the flush completes; feeds the size back into the target.
void batch_closed() {
    std::lock_guard<std::mutex> lk(g_mu);
    if (g_batch_count == 0) return;
    auto elapsed = std::chrono::duration_cast<Ms>(Clock::now() - g_batch_opened);
    recompute_target_locked(g_batch_count, elapsed);
    g_batch_count = 0;
}

// Commit cadence. Separate from the flush decision because a commit is more
// expensive (coordinator round trip) and is safe to do less often.
bool batch_should_commit() {
    std::lock_guard<std::mutex> lk(g_mu);
    auto since = std::chrono::duration_cast<Ms>(Clock::now() - g_last_commit);
    if (since < g_limits.min_commit_interval) return false;
    if (since >= g_limits.max_commit_interval) return true;

    // Between the bounds, commit once roughly every 8 batches. Ties commit volume
    // to throughput instead of to a timer that ignores load.
    return g_batch_count == 0 && since >= g_limits.max_commit_interval / 8;
}

void batch_committed() {
    std::lock_guard<std::mutex> lk(g_mu);
    g_last_commit = Clock::now();
}

// Fetch-side hints, applied to the consumer conf at startup. Derived from the same
// latency target so the fetch does not sit on data the batch is waiting for.
void batch_fetch_conf(int& fetch_wait_max_ms, int& fetch_min_bytes) {
    std::lock_guard<std::mutex> lk(g_mu);
    // Broker must not hold a fetch longer than a quarter of the budget.
    fetch_wait_max_ms = std::max(10, static_cast<int>(g_limits.latency_target.count() / 4));
    // Assume ~200 bytes/record; ask for roughly a target-sized batch, capped so a
    // low-rate topic does not stall waiting for bytes that are not coming.
    fetch_min_bytes = static_cast<int>(std::min<size_t>(g_target_size * 200, 1u << 20));
}

size_t batch_target_size() {
    std::lock_guard<std::mutex> lk(g_mu);
    return g_target_size;
}

double batch_observed_rate() {
    std::lock_guard<std::mutex> lk(g_mu);
    return g_rate_ewma;
}

}  // namespace dlp
