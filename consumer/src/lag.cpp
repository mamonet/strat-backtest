// consumer/src/lag.cpp
#include "lag.h"

#include <rdkafkacpp.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

namespace dlp {
namespace {

// Records processed since start. Workers bump this from their own threads, so
// relaxed is enough: we only ever read a delta between two scrape ticks.
std::atomic<uint64_t> g_processed{0};

std::mutex g_snapshot_mu;
MetricsSnapshot g_snapshot;

using clock_t_ = std::chrono::steady_clock;

}  // namespace

void record_processed(uint64_t n) {
    g_processed.fetch_add(n, std::memory_order_relaxed);
}

// Lag is high watermark - committed offset, per partition. Two things matter:
//   - use the COMMITTED offset, not the in-memory position. Position counts work
//     the process has read but may not have finished; committed is what a
//     replacement consumer would resume from after a rebalance or crash.
//   - query watermarks per assigned partition only. Asking about partitions this
//     member does not own reports another member's backlog as ours.
std::vector<PartitionLag> query_lag(RdKafka::KafkaConsumer* consumer, int timeout_ms) {
    std::vector<PartitionLag> out;

    std::vector<RdKafka::TopicPartition*> assignment;
    if (consumer->assignment(assignment) != RdKafka::ERR_NO_ERROR) return out;
    if (assignment.empty()) return out;

    if (consumer->committed(assignment, timeout_ms) != RdKafka::ERR_NO_ERROR) {
        RdKafka::TopicPartition::destroy(assignment);
        return out;
    }

    out.reserve(assignment.size());
    for (RdKafka::TopicPartition* tp : assignment) {
        int64_t lo = 0, hi = 0;
        if (consumer->query_watermark_offsets(tp->topic(), tp->partition(), &lo, &hi,
                                              timeout_ms) != RdKafka::ERR_NO_ERROR) {
            continue;
        }

        PartitionLag pl;
        pl.topic = tp->topic();
        pl.partition = tp->partition();
        pl.high_watermark = hi;
        pl.committed = tp->offset();
        pl.lag = (pl.committed == RdKafka::Topic::OFFSET_INVALID) ? (hi - lo)
                                                                  : (hi - pl.committed);
        if (pl.lag < 0) pl.lag = 0;
        out.push_back(pl);
    }

    RdKafka::TopicPartition::destroy(assignment);
    return out;
}

int64_t total_lag(const std::vector<PartitionLag>& lags) {
    int64_t sum = 0;
    for (const PartitionLag& l : lags) sum += l.lag;
    return sum;
}

// Called on the poll thread every scrape_interval. Computes records/sec from the
// delta since the previous tick rather than a lifetime average, so a stall shows
// up immediately instead of being smoothed away.
MetricsSnapshot sample_metrics(RdKafka::KafkaConsumer* consumer, int timeout_ms) {
    static clock_t_::time_point last_at = clock_t_::now();
    static uint64_t last_count = 0;

    const clock_t_::time_point now = clock_t_::now();
    const uint64_t count = g_processed.load(std::memory_order_relaxed);

    const double secs =
        std::chrono::duration<double>(now - last_at).count();

    MetricsSnapshot s;
    s.per_partition = query_lag(consumer, timeout_ms);
    s.total_lag = total_lag(s.per_partition);
    s.processed_total = count;
    s.records_per_sec = (secs > 0.0) ? static_cast<double>(count - last_count) / secs : 0.0;
    s.assigned_partitions = static_cast<int>(s.per_partition.size());

    last_at = now;
    last_count = count;

    {
        std::lock_guard<std::mutex> lk(g_snapshot_mu);
        g_snapshot = s;
    }
    return s;
}

MetricsSnapshot last_snapshot() {
    std::lock_guard<std::mutex> lk(g_snapshot_mu);
    return g_snapshot;
}

// Single structured line per scrape interval. Cheap, and a log pipeline is
// already guaranteed to be running here. A collector tails these; there is no
// second HTTP port to secure just for numbers.
void log_metrics(const MetricsSnapshot& s) {
    std::ostringstream os;
    os << "metric=consumer"
       << " records_per_sec=" << s.records_per_sec
       << " processed_total=" << s.processed_total
       << " lag_total=" << s.total_lag
       << " partitions=" << s.assigned_partitions;
    for (const PartitionLag& l : s.per_partition) {
        os << " lag{p=" << l.partition << "}=" << l.lag;
    }
    std::fputs(os.str().c_str(), stdout);
    std::fputc('\n', stdout);
    std::fflush(stdout);
}

// Prometheus text exposition for the metrics handler in health.cpp. Kept here so
// lag stays the single owner of these numbers.
std::string render_prometheus(const MetricsSnapshot& s) {
    std::ostringstream os;
    os << "# TYPE dlp_consumer_records_per_second gauge\n"
       << "dlp_consumer_records_per_second " << s.records_per_sec << "\n"
       << "# TYPE dlp_consumer_records_processed_total counter\n"
       << "dlp_consumer_records_processed_total " << s.processed_total << "\n"
       << "# TYPE dlp_consumer_lag_total gauge\n"
       << "dlp_consumer_lag_total " << s.total_lag << "\n"
       << "# TYPE dlp_consumer_partitions_assigned gauge\n"
       << "dlp_consumer_partitions_assigned " << s.assigned_partitions << "\n"
       << "# TYPE dlp_consumer_lag gauge\n";
    for (const PartitionLag& l : s.per_partition) {
        os << "dlp_consumer_lag{topic=\"" << l.topic << "\",partition=\"" << l.partition
           << "\"} " << l.lag << "\n";
    }
    return os.str();
}

}  // namespace dlp
