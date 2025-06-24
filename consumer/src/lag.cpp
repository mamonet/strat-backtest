// consumer/src/lag.cpp
#include "lag.h"

#include <rdkafkacpp.h>

#include <string>
#include <vector>

namespace dlp {

// Lag is high watermark - committed offset, per partition. Two things matter:
//   - use the COMMITTED offset, not the in-memory position. Position counts work
//     the process has read but may not have finished; committed is what a
//     replacement consumer would resume from after a rebalance or crash.
//   - query watermarks per assigned partition only. Asking about partitions this
//     member does not own reports another member's backlog as ours.
std::vector<PartitionLag> query_lag(RdKafka::KafkaConsumer* consumer, int timeout_ms) {
    std::vector<PartitionLag> out;

    std::vector<RdKafka::TopicPartition*> assignment;
    if (consumer->assignment(assignment) != RdKafka::ERR_NO_ERROR) {
        return out;  // unassigned (rebalancing); no lag to report this tick
    }
    if (assignment.empty()) return out;

    // Fills in the offsets this group has actually committed.
    RdKafka::ErrorCode err = consumer->committed(assignment, timeout_ms);
    if (err != RdKafka::ERR_NO_ERROR) {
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

        if (pl.committed == RdKafka::Topic::OFFSET_INVALID) {
            // Nothing committed yet: the whole retained range is outstanding.
            pl.lag = hi - lo;
        } else {
            pl.lag = hi - pl.committed;
        }
        if (pl.lag < 0) pl.lag = 0;  // watermark and commit race; clamp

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

}  // namespace dlp
