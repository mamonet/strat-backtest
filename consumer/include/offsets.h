// consumer/include/offsets.h
#pragma once

// Manual offset commit, after processing.
//
// A commit is a claim about every offset BELOW it, not about one record. Records
// finish out of order (worker_pool.cpp), so the committable position is the
// contiguous watermark: the highest N where everything up to and including N is
// done. One straggler holds the commit back. That costs lag and replay, never
// loss, which is the at-least-once side of the contract.
//
// Two layers here:
//   - OffsetTracker: the rule itself, templated on a committer so tests can drive
//     it with an in-memory fake and no broker.
//   - the free functions below: the process-wide instance wired to
//     RdKafka::KafkaConsumer, defined in offsets.cpp.

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <vector>

namespace RdKafka {
class KafkaConsumer;
}

namespace dlp {

// Committer concept: void commit(const std::map<int32_t, int64_t>& offsets),
// where the value is the NEXT offset to read, Kafka's convention.
//
// Not internally synchronized. One tracker belongs to one poll thread; completions
// from workers arrive through the offsets.cpp façade, which holds the lock.
class OffsetTracker {
public:
    // Called as records are handed out. Seeds the watermark on first sight of a
    // partition: we resumed from a committed position, so offset-1 is done by
    // definition and must not be recommitted.
    void on_received(int32_t partition, int64_t offset) { seed(partition, offset); }

    // Called after processing AND the downstream write complete. Safe out of
    // order; a late duplicate for already-covered work is ignored so the
    // committed position can never move backwards.
    void on_processed(int32_t partition, int64_t offset) {
        auto it = parts_.find(partition);
        if (it == parts_.end()) return;  // revoked, or never received: drop it

        Part& st = it->second;
        if (offset <= st.contiguous) return;  // already covered
        st.ahead.insert(offset);
        absorb(st);
    }

    // Rebalance assign. start_offset is where this member resumes.
    void on_assign(int32_t partition, int64_t start_offset) {
        Part& st = parts_[partition];
        st.contiguous = start_offset - 1;
        st.last_committed = start_offset - 1;
        st.ahead.clear();
    }

    // Rebalance revoke: commit what finished, then drop the partition. Sync by
    // contract, so the new owner cannot fetch a start offset before this lands.
    // Anything above the watermark replays there, which dedup absorbs.
    //
    // State is cleared, so a completion arriving after revoke is discarded rather
    // than committed against a partition we no longer own.
    template <typename Committer>
    void on_revoke(int32_t partition, Committer& committer) {
        auto it = parts_.find(partition);
        if (it == parts_.end()) return;

        Part& st = it->second;
        if (st.contiguous > st.last_committed) {
            std::map<int32_t, int64_t> one;
            one[partition] = st.contiguous + 1;
            committer.commit(one);
        }
        parts_.erase(it);
    }

    // Commits every partition that advanced since its last commit. No-op when
    // nothing finished: an empty commit is a wasted coordinator round trip, and a
    // test asserting "nothing committed yet" needs it to actually not happen.
    template <typename Committer>
    void maybe_commit(Committer& committer) {
        std::map<int32_t, int64_t> offsets;
        for (auto& kv : parts_) {
            Part& st = kv.second;
            if (st.contiguous > st.last_committed) offsets[kv.first] = st.contiguous + 1;
        }
        if (offsets.empty()) return;

        committer.commit(offsets);
        for (const auto& kv : offsets) parts_[kv.first].last_committed = kv.second - 1;
    }

    // Next offset to read for a partition, or -1 if untracked. Diagnostics.
    int64_t committable(int32_t partition) const {
        auto it = parts_.find(partition);
        return it == parts_.end() ? -1 : it->second.contiguous + 1;
    }

    // Completions stranded above the watermark. A persistently large value means
    // one worker is slow and is blocking that partition's commit.
    std::size_t pending_ahead(int32_t partition) const {
        auto it = parts_.find(partition);
        return it == parts_.end() ? 0 : it->second.ahead.size();
    }

private:
    struct Part {
        int64_t contiguous = -1;      // everything <= this is done
        int64_t last_committed = -1;  // highest offset already committed
        std::set<int64_t> ahead;      // finished, waiting on a gap below
    };

    // First sight of a partition anchors both marks just below the offset, so
    // nothing below the resume point is ever claimed as ours.
    Part& seed(int32_t partition, int64_t offset) {
        auto it = parts_.find(partition);
        if (it != parts_.end()) return it->second;

        Part& st = parts_[partition];
        st.contiguous = offset - 1;
        st.last_committed = offset - 1;
        return st;
    }

    // Walk the reorder set forward over completions that are now contiguous.
    static void absorb(Part& st) {
        auto it = st.ahead.begin();
        while (it != st.ahead.end() && *it == st.contiguous + 1) {
            st.contiguous = *it;
            it = st.ahead.erase(it);
        }
    }

    std::map<int32_t, Part> parts_;
};

// Process-wide instance, offsets.cpp. Topic is set once so commits can name it.
void set_offset_topic(const std::string& topic);
void note_processed(int32_t partition, int64_t offset);

// force=true commits synchronously (shutdown, revoke); async otherwise. Returns
// false on a failed commit; the position is held, not advanced.
bool commit_ready(RdKafka::KafkaConsumer* consumer, bool force);
bool commit_partitions_sync(RdKafka::KafkaConsumer* consumer,
                            const std::vector<int32_t>& partitions);
void forget_partitions(const std::vector<int32_t>& partitions);

int64_t committed_offset(int32_t partition);
std::size_t pending_ahead(int32_t partition);

}  // namespace dlp
