// consumer/src/offsets.cpp
//
// Manual offset commit, after processing. Tracks the highest processed offset per
// partition and commits those positions on an interval.
//
// Kafka commits are "next offset to read", so committing for a record at offset N
// means storing N+1. Off-by-one here reprocesses or skips exactly one record per
// partition per restart, which is easy to miss in testing.

#include <librdkafka/rdkafkacpp.h>

#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace dlp {

namespace {

struct PartitionState {
    int64_t highest_processed = -1;  // last offset handed back from processing
    int64_t last_committed = -1;     // last offset we committed (as offset, not +1)
};

std::mutex g_mu;
std::unordered_map<int32_t, PartitionState> g_state;
std::string g_topic;

}  // namespace

void set_offset_topic(const std::string& topic) {
    std::lock_guard<std::mutex> lk(g_mu);
    g_topic = topic;
}

// Called by the consume loop after process_record returns for this offset.
void note_processed(int32_t partition, int64_t offset) {
    std::lock_guard<std::mutex> lk(g_mu);
    PartitionState& st = g_state[partition];
    if (offset > st.highest_processed) st.highest_processed = offset;
}

// Builds the commit list: one entry per partition with uncommitted progress.
std::vector<RdKafka::TopicPartition*> build_commit_list() {
    std::vector<RdKafka::TopicPartition*> out;
    std::lock_guard<std::mutex> lk(g_mu);
    for (auto& kv : g_state) {
        PartitionState& st = kv.second;
        if (st.highest_processed < 0 || st.highest_processed <= st.last_committed) continue;
        // +1: commit the position to resume from, not the record just done.
        out.push_back(RdKafka::TopicPartition::create(g_topic, kv.first, st.highest_processed + 1));
    }
    return out;
}

void mark_committed(const std::vector<RdKafka::TopicPartition*>& committed) {
    std::lock_guard<std::mutex> lk(g_mu);
    for (const auto* tp : committed) {
        auto it = g_state.find(tp->partition());
        if (it != g_state.end()) it->second.last_committed = tp->offset() - 1;
    }
}

void free_list(std::vector<RdKafka::TopicPartition*>& list) {
    for (auto* tp : list) delete tp;
    list.clear();
}

// force=true does a synchronous commit (shutdown, revoke); otherwise async so the
// poll loop is not blocked on the coordinator.
bool commit_ready(RdKafka::KafkaConsumer* consumer, bool force) {
    auto list = build_commit_list();
    if (list.empty()) return true;

    RdKafka::ErrorCode ec = force ? consumer->commitSync(list) : consumer->commitAsync(list);
    if (ec != RdKafka::ERR_NO_ERROR) {
        std::cerr << "commit failed: " << RdKafka::err2str(ec) << "\n";
        free_list(list);
        return false;
    }

    // Async only reports queueing errors here; a later failure surfaces via the
    // offset commit callback. Either way the offsets stay tracked and are retried
    // on the next interval.
    if (force) mark_committed(list);
    free_list(list);
    return true;
}

bool commit_partitions_sync(RdKafka::KafkaConsumer* consumer,
                            const std::vector<int32_t>& partitions) {
    std::vector<RdKafka::TopicPartition*> list;
    {
        std::lock_guard<std::mutex> lk(g_mu);
        for (int32_t p : partitions) {
            auto it = g_state.find(p);
            if (it == g_state.end()) continue;
            PartitionState& st = it->second;
            if (st.highest_processed < 0 || st.highest_processed <= st.last_committed) continue;
            list.push_back(RdKafka::TopicPartition::create(g_topic, p, st.highest_processed + 1));
        }
    }
    if (list.empty()) return true;

    RdKafka::ErrorCode ec = consumer->commitSync(list);
    bool ok = (ec == RdKafka::ERR_NO_ERROR);
    if (!ok) std::cerr << "sync commit failed: " << RdKafka::err2str(ec) << "\n";
    else mark_committed(list);
    free_list(list);
    return ok;
}

// Drop state for partitions we no longer own. Keeping it would let a stale
// highest_processed be committed if we are reassigned the partition later.
void forget_partitions(const std::vector<int32_t>& partitions) {
    std::lock_guard<std::mutex> lk(g_mu);
    for (int32_t p : partitions) g_state.erase(p);
}

int64_t committed_offset(int32_t partition) {
    std::lock_guard<std::mutex> lk(g_mu);
    auto it = g_state.find(partition);
    return it == g_state.end() ? -1 : it->second.last_committed;
}

}  // namespace dlp
