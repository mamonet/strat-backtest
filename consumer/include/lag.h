// consumer/include/lag.h
#pragma once

// Consumer lag and the process metrics built on top of it.
//
// Lag is high watermark - COMMITTED offset, per partition. Committed, not the
// in-memory position: position counts work this process has read but may not have
// finished, so it under-reports exactly when a straggler is holding the commit
// back. Committed is what a replacement consumer would resume from, which is the
// number that matters during a rebalance or after a crash.
//
// Only assigned partitions are queried. Reporting on partitions this member does
// not own would fold another member's backlog into ours.

#include <cstdint>
#include <string>
#include <vector>

namespace RdKafka {
class KafkaConsumer;
}

namespace dlp {

struct PartitionLag {
    std::string topic;
    int32_t partition = -1;
    int64_t high_watermark = 0;
    int64_t committed = 0;  // RdKafka::Topic::OFFSET_INVALID if nothing committed yet
    int64_t lag = 0;        // clamped at 0; watermark and commit can race
};

struct MetricsSnapshot {
    std::vector<PartitionLag> per_partition;
    int64_t total_lag = 0;
    uint64_t processed_total = 0;
    double records_per_sec = 0.0;
    int assigned_partitions = 0;
};

// Workers bump this from their own threads. Relaxed: only the delta between two
// scrape ticks is ever read.
void record_processed(uint64_t n);

// Blocking broker calls (committed + watermarks). Poll thread only, never a
// worker. Returns empty while unassigned, which is normal mid-rebalance.
std::vector<PartitionLag> query_lag(RdKafka::KafkaConsumer* consumer, int timeout_ms);
int64_t total_lag(const std::vector<PartitionLag>& lags);

// One scrape tick. Rate comes from the delta since the previous call, not a
// lifetime average, so a stall shows up immediately instead of being smoothed
// away. Stores the result for last_snapshot().
MetricsSnapshot sample_metrics(RdKafka::KafkaConsumer* consumer, int timeout_ms);

// Latest stored snapshot. Safe from any thread; this is what the /metrics handler
// in health.cpp serves, so it never blocks a probe on a broker call.
MetricsSnapshot last_snapshot();

// Single structured line per interval, to stdout. A log pipeline is already
// running here, and a collector tailing these needs no second port secured.
void log_metrics(const MetricsSnapshot& s);

// Prometheus text exposition. Lives with lag so these numbers have one owner.
std::string render_prometheus(const MetricsSnapshot& s);

}  // namespace dlp
