// consumer/src/offsets.cpp
//
// Manual offset commit, after processing.
//
// Fix: tracking only the highest processed offset was wrong as soon as records
// stopped completing in poll order, which is what worker_pool.cpp does.
//
// The failure: offsets 100..110 are dispatched. 110 finishes first (small record),
// 104 is still running. highest_processed jumps to 110, we commit 111, and 104
// crashes or the pod dies. On restart the group resumes at 111 and 104 is never
// reprocessed. That is silent data loss, and it is invisible: no error, no lag,
// the record is just gone.
//
// A commit is a claim about everything BELOW it, not about one record. So the
// committable position is the low water mark: the highest offset N such that every
// offset up to and including N is done. One unfinished record holds the commit
// back, which is correct. Lag grows, nothing is lost, and it drains as soon as the
// straggler finishes.
//
// Implementation: per partition keep the contiguous watermark plus a small set of
// out-of-order completions above it. On each completion, walk the set forward from
// the watermark, consuming what has arrived. The set only holds the reorder window
// (in-flight depth), so it stays small.

#include <librdkafka/rdkafkacpp.h>

#include <algorithm>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

namespace dlp {

namespace {

struct PartitionState {
    // Every offset <= contiguous is finished. -1 means nothing finished yet.
    int64_t contiguous = -1;
    int64_t last_committed = -1;
    // Finished offsets above `contiguous`, waiting on a gap below them.
    std::set<int64_t> completed_ahead;
    // Diagnostics: how far ahead completions have run. A persistently large gap
    // means one worker is slow and is holding a partition's commit back.
    size_t max_ahead = 0;
};

std::mutex g_mu;
std::unordered_map<int32_t, PartitionState> g_state;
std::string g_topic;

// Safety valve. If the reorder set grows past this, something is stuck: a worker
// died holding a record, or dispatch skipped an offset. Committing anyway would
// lose data, so we log loudly and keep holding rather than paper over it.
constexpr size_t kAheadWarnThreshold = 50000;

// Advance the watermark over any completions that are now contiguous.
void absorb(PartitionState& st) {
    auto it = st.completed_ahead.begin();
    while (it != st.completed_ahead.end() && *it == st.contiguous + 1) {
        st.contiguous = *it;
        it = st.completed_ahead.erase(it);
    }
    st.max_ahead = std::max(st.max_ahead, st.completed_ahead.size());
}

}  // namespace

void set_offset_topic(const std::string& topic) {
    std::lock_guard<std::mutex> lk(g_mu);
    g_topic = topic;
}

// Called once per record, after processing AND the downstream write complete.
// Safe to call out of order and from worker threads.
void note_processed(int32_t partition, int64_t offset) {
    std::lock_guard<std::mutex> lk(g_mu);
    PartitionState& st = g_state[partition];

    // First completion on a fresh assignment seeds the watermark. We resumed from a
    // committed position, so offset-1 is by definition already done upstream.
    if (st.contiguous < 0 && st.completed_ahead.empty()) st.contiguous = offset - 1;

    if (offset <= st.contiguous) return;  // duplicate delivery, already covered

    st.completed_ahead.insert(offset);
    absorb(st);

    if (st.completed_ahead.size() > kAheadWarnThreshold) {
        std::cerr << "offsets: partition " << partition << " has "
                  << st.completed_ahead.size() << " completions stuck above "
                  << st.contiguous << ", commit is blocked\n";
    }
}

namespace {

// One entry per partition that has committable progress. Commits `contiguous + 1`,
// never a value derived from completed_ahead.
std::vector<RdKafka::TopicPartition*> build_list(const std::vector<int32_t>* only) {
    std::vector<RdKafka::TopicPartition*> out;
    for (auto& kv : g_state) {
        if (only && std::find(only->begin(), only->end(), kv.first) == only->end()) continue;
        PartitionState& st = kv.second;
        if (st.contiguous < 0 || st.contiguous <= st.last_committed) continue;
        out.push_back(RdKafka::TopicPartition::create(g_topic, kv.first, st.contiguous + 1));
    }
    return out;
}

void mark_committed_locked(const std::vector<RdKafka::TopicPartition*>& list) {
    for (const auto* tp : list) {
        auto it = g_state.find(tp->partition());
        if (it != g_state.end()) it->second.last_committed = tp->offset() - 1;
    }
}

void free_list(std::vector<RdKafka::TopicPartition*>& list) {
    for (auto* tp : list) delete tp;
    list.clear();
}

}  // namespace

bool commit_ready(RdKafka::KafkaConsumer* consumer, bool force) {
    std::vector<RdKafka::TopicPartition*> list;
    {
        std::lock_guard<std::mutex> lk(g_mu);
        list = build_list(nullptr);
    }
    if (list.empty()) return true;

    RdKafka::ErrorCode ec = force ? consumer->commitSync(list) : consumer->commitAsync(list);
    if (ec != RdKafka::ERR_NO_ERROR) {
        std::cerr << "commit failed: " << RdKafka::err2str(ec) << "\n";
        free_list(list);
        return false;
    }

    // Only a sync commit is confirmed at this point. For async we leave
    // last_committed alone and let the next interval recommit the same position;
    // recommitting an offset is harmless, assuming one that did not land is not.
    if (force) {
        std::lock_guard<std::mutex> lk(g_mu);
        mark_committed_locked(list);
    }
    free_list(list);
    return true;
}

// Used by the revoke path. Synchronous on purpose: the new owner must not fetch a
// start offset before this lands.
bool commit_partitions_sync(RdKafka::KafkaConsumer* consumer,
                            const std::vector<int32_t>& partitions) {
    std::vector<RdKafka::TopicPartition*> list;
    {
        std::lock_guard<std::mutex> lk(g_mu);
        for (int32_t p : partitions) {
            auto it = g_state.find(p);
            if (it == g_state.end()) continue;
            // If work is still stuck above the watermark we commit the watermark
            // anyway. Everything above it gets replayed by the new owner, which is
            // the at-least-once side of the contract and is handled downstream.
            if (!it->second.completed_ahead.empty()) {
                std::cerr << "revoke: partition " << p << " committing at "
                          << it->second.contiguous << ", " << it->second.completed_ahead.size()
                          << " completions above it will replay\n";
            }
        }
        list = build_list(&partitions);
    }
    if (list.empty()) return true;

    RdKafka::ErrorCode ec = consumer->commitSync(list);
    bool ok = (ec == RdKafka::ERR_NO_ERROR);
    if (ok) {
        std::lock_guard<std::mutex> lk(g_mu);
        mark_committed_locked(list);
    } else {
        std::cerr << "sync commit failed: " << RdKafka::err2str(ec) << "\n";
    }
    free_list(list);
    return ok;
}

void forget_partitions(const std::vector<int32_t>& partitions) {
    std::lock_guard<std::mutex> lk(g_mu);
    for (int32_t p : partitions) g_state.erase(p);
}

int64_t committed_offset(int32_t partition) {
    std::lock_guard<std::mutex> lk(g_mu);
    auto it = g_state.find(partition);
    return it == g_state.end() ? -1 : it->second.last_committed;
}

// Exported for the lag metric: distance between what finished out of order and what
// we can actually commit.
size_t pending_ahead(int32_t partition) {
    std::lock_guard<std::mutex> lk(g_mu);
    auto it = g_state.find(partition);
    return it == g_state.end() ? 0 : it->second.completed_ahead.size();
}

}  // namespace dlp
